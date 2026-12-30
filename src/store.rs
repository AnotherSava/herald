//! The database: who the senders are, what each wants shown, and which Telegram messages show it.
//!
//! A notification is `active` while its sender wants it shown. Clearing it turns `active` off and
//! keeps the row until every one of its messages is dealt with, so a restart or a failed deletion
//! loses none of them.

use std::collections::HashSet;
use std::path::Path;
use std::sync::{Mutex, MutexGuard};

use rusqlite::{Connection, OptionalExtension, Row, Transaction, params};
use serde::Serialize;

use crate::sha256_hex;
use crate::telegram::{ALBUM_LIMIT, Destination, TEXT_LIMIT, truncate};

/// How long to wait before repeating a send that may have been delivered. Telegram offers no way
/// to ask, and a short wait would repeat the message throughout an outage.
pub const MAYBE_SENT_HOLD_MS: i64 = 5 * 60 * 1000;
/// How long an event's key is remembered once it is gone, so that a late retry does not show it again.
const SPENT_KEPT_MS: i64 = 7 * 24 * 60 * 60 * 1000;
/// The most the stored images may take together, so that a sender gone wrong cannot fill the disk
/// of a server it shares.
const IMAGES_LIMIT_BYTES: usize = 200 * 1024 * 1024;
/// The most notifications one bot may have, for the same reason.
const NOTIFICATIONS_LIMIT: usize = 1000;
/// How long an uploaded image waits for the notification that names it.
const IMAGE_KEPT_MS: i64 = 60 * 60 * 1000;

const SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS bots (
    id INTEGER PRIMARY KEY,
    token TEXT NOT NULL
) STRICT;
CREATE TABLE IF NOT EXISTS senders (
    name TEXT PRIMARY KEY,
    token_sha256 TEXT NOT NULL UNIQUE,
    bot_id INTEGER NOT NULL REFERENCES bots (id),
    chat_id INTEGER NOT NULL,
    thread_id INTEGER,
    silent_after_seconds INTEGER,
    last_heard INTEGER NOT NULL,
    revision INTEGER
) STRICT;
CREATE TABLE IF NOT EXISTS notifications (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    sender TEXT NOT NULL,
    key TEXT NOT NULL,
    occurrence TEXT NOT NULL,
    text TEXT NOT NULL,
    expires_in_ms INTEGER,
    bot_id INTEGER NOT NULL REFERENCES bots (id),
    chat_id INTEGER NOT NULL,
    thread_id INTEGER,
    created_at INTEGER NOT NULL,
    active INTEGER NOT NULL DEFAULT 1,
    parts_done INTEGER NOT NULL DEFAULT 0,
    first_sent_at INTEGER,
    sent_text TEXT,
    sending INTEGER NOT NULL DEFAULT 0,
    hold_until INTEGER,
    failure TEXT
) STRICT;
CREATE UNIQUE INDEX IF NOT EXISTS one_active_per_key ON notifications (sender, key) WHERE active = 1;
CREATE TABLE IF NOT EXISTS notification_images (
    notification INTEGER NOT NULL REFERENCES notifications (id) ON DELETE CASCADE,
    position INTEGER NOT NULL,
    image TEXT NOT NULL,
    PRIMARY KEY (notification, position)
) STRICT;
CREATE TABLE IF NOT EXISTS images (
    id TEXT PRIMARY KEY,
    bytes BLOB NOT NULL,
    uploaded_at INTEGER NOT NULL
) STRICT;
CREATE TABLE IF NOT EXISTS messages (
    notification INTEGER NOT NULL REFERENCES notifications (id),
    message_id INTEGER NOT NULL,
    is_text INTEGER NOT NULL,
    PRIMARY KEY (notification, message_id)
) STRICT;
CREATE TABLE IF NOT EXISTS spent_events (
    sender TEXT NOT NULL,
    key TEXT NOT NULL,
    occurrence TEXT NOT NULL,
    forget_at INTEGER NOT NULL,
    PRIMARY KEY (sender, key, occurrence)
) STRICT;
";

/// One sender as it is registered.
#[derive(Clone, Debug, Serialize)]
pub struct Registration {
    pub name: String,
    #[serde(skip)]
    pub token_sha256: String,
    pub chat_id: i64,
    pub thread_id: Option<i64>,
    /// How long the sender may stay silent before its messages say so. Absent: they never do.
    pub silent_after_seconds: Option<u32>,
}

/// A chat as one bot sees it. Each has its own delivery loop.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct BotChat {
    pub bot_id: i64,
    pub chat_id: i64,
}

/// One notification as its sender describes it.
#[derive(Clone, Debug, Default)]
pub struct Wanted {
    pub key: String,
    pub text: String,
    /// The same value edits the message in place; a new one sends it again, so the phone reacts.
    pub occurrence: String,
    /// Ids of uploaded images.
    pub images: Vec<String>,
    /// Set for an event, which removes itself this long after it was sent.
    pub expires_in_ms: Option<i64>,
}

#[derive(Debug)]
pub enum StoreError {
    /// No sender has this name, or it is registered under another bot.
    UnknownSender,
    NameTaken,
    TokenTaken,
    TooMany,
    UnknownImage(String),
    ImagesChanged(String),
    ImagesFull,
    StaleRevision(i64),
    Database(rusqlite::Error),
}

impl From<rusqlite::Error> for StoreError {
    fn from(error: rusqlite::Error) -> Self {
        Self::Database(error)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Shown {
    Accepted,
    /// The event was shown before and is gone, so it is not shown again.
    Spent,
}

/// One active notification, as its sender can read it back.
#[derive(Debug, Serialize)]
pub struct Listed {
    pub key: String,
    pub occurrence: String,
    pub text: String,
    /// Whether its text was sent, and each of its images was sent or refused.
    pub sent: bool,
    /// What Telegram refused, when it refused something.
    pub failure: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Message {
    pub notification: i64,
    pub message_id: i64,
    pub is_text: bool,
}

/// The next call a chat needs.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Action {
    Remove { message: Message, text: String, sender_gone: bool },
    Edit { message: Message, text: String },
    SendText { notification: i64, to: Destination, text: String },
    SendPhotos { notification: i64, to: Destination, images: Vec<String> },
}

pub struct Store {
    connection: Mutex<Connection>,
}

struct Active {
    id: i64,
    occurrence: String,
    event: bool,
}

impl Store {
    pub fn open(path: &Path) -> anyhow::Result<Self> {
        let connection = Connection::open(path)?;
        connection.pragma_update(None, "foreign_keys", true)?;
        // A cleared notification's text does not stay behind: not in the file's free space, and not in
        // a write-ahead log, which would keep it until a checkpoint.
        connection.pragma_update(None, "journal_mode", "DELETE")?;
        connection.pragma_update(None, "secure_delete", true)?;
        connection.execute_batch(SCHEMA)?;
        Ok(Self { connection: Mutex::new(connection) })
    }

    fn lock(&self) -> MutexGuard<'_, Connection> {
        self.connection.lock().expect("a database call panicked")
    }

    /// Brings the database in line with a new process.
    pub fn start(&self, now: i64) -> Result<(), StoreError> {
        let mut connection = self.lock();
        let tx = connection.transaction()?;
        // The last process stopped during these sends, so whether they arrived is unknown.
        tx.execute("UPDATE notifications SET sending = 0, hold_until = ?1 WHERE sending = 1", [now + MAYBE_SENT_HOLD_MS])?;
        // Silence is counted from the start at the earliest: nobody could report while this was down.
        tx.execute("UPDATE senders SET last_heard = ?1", [now])?;
        tx.commit()?;
        Ok(())
    }

    /// Registers a sender, or changes one registered under the same bot. The caller has checked
    /// with Telegram that `bot_token` is valid and belongs to `bot_id`; it replaces the bot's last
    /// one, for every sender of that bot.
    pub fn register(&self, bot_id: i64, bot_token: &str, sender: &Registration, now: i64) -> Result<(), StoreError> {
        let mut connection = self.lock();
        let tx = connection.transaction()?;
        let owner: Option<i64> = tx.query_row("SELECT bot_id FROM senders WHERE name = ?1", [&sender.name], |row| row.get(0)).optional()?;
        if owner.is_some_and(|owner| owner != bot_id) {
            return Err(StoreError::NameTaken);
        }
        if tx.prepare("SELECT 1 FROM senders WHERE token_sha256 = ?1 AND name != ?2")?.exists([&sender.token_sha256, &sender.name])? {
            return Err(StoreError::TokenTaken);
        }
        tx.execute("INSERT INTO bots VALUES (?1, ?2) ON CONFLICT (id) DO UPDATE SET token = excluded.token", params![bot_id, bot_token])?;
        tx.execute(
            "INSERT INTO senders (name, token_sha256, bot_id, chat_id, thread_id, silent_after_seconds, last_heard)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
             ON CONFLICT (name) DO UPDATE SET token_sha256 = excluded.token_sha256, chat_id = excluded.chat_id,
             thread_id = excluded.thread_id, silent_after_seconds = excluded.silent_after_seconds, last_heard = excluded.last_heard",
            params![sender.name, sender.token_sha256, bot_id, sender.chat_id, sender.thread_id, sender.silent_after_seconds, now],
        )?;
        // What Telegram refused may be fixed by the change.
        tx.execute("UPDATE notifications SET failure = NULL WHERE sender = ?1", [&sender.name])?;
        let elsewhere: Vec<i64> = tx
            .prepare("SELECT id FROM notifications WHERE sender = ?1 AND active = 1 AND (chat_id != ?2 OR thread_id IS NOT ?3)")?
            .query_map(params![sender.name, sender.chat_id, sender.thread_id], |row| row.get(0))?
            .collect::<Result<_, _>>()?;
        for id in elsewhere {
            retire(&tx, id)?;
            tx.execute(
                "INSERT INTO notifications (sender, key, occurrence, text, expires_in_ms, bot_id, chat_id, thread_id, created_at)
                 SELECT sender, key, occurrence, text, expires_in_ms, bot_id, ?2, ?3, created_at FROM notifications WHERE id = ?1",
                params![id, sender.chat_id, sender.thread_id],
            )?;
            tx.execute(
                "INSERT INTO notification_images SELECT ?2, position, image FROM notification_images WHERE notification = ?1",
                [id, tx.last_insert_rowid()],
            )?;
        }
        tx.commit()?;
        Ok(())
    }

    /// Forgets a sender of this bot and clears everything it shows. The token is checked as for
    /// `register`, and is the one the clearing uses.
    pub fn unregister(&self, bot_id: i64, bot_token: &str, name: &str) -> Result<(), StoreError> {
        let mut connection = self.lock();
        let tx = connection.transaction()?;
        if tx.execute("DELETE FROM senders WHERE name = ?1 AND bot_id = ?2", params![name, bot_id])? == 0 {
            return Err(StoreError::UnknownSender);
        }
        tx.execute("UPDATE bots SET token = ?2 WHERE id = ?1", params![bot_id, bot_token])?;
        tx.execute("UPDATE notifications SET active = 0 WHERE sender = ?1", [name])?;
        tx.execute("DELETE FROM spent_events WHERE sender = ?1", [name])?;
        forget_unused_bots(&tx)?;
        tx.commit()?;
        Ok(())
    }

    pub fn senders(&self, bot_id: i64) -> Result<Vec<Registration>, StoreError> {
        let connection = self.lock();
        let mut statement = connection
            .prepare("SELECT name, token_sha256, chat_id, thread_id, silent_after_seconds FROM senders WHERE bot_id = ?1 ORDER BY name")?;
        let senders = statement.query_map([bot_id], |row| {
            Ok(Registration {
                name: row.get(0)?,
                token_sha256: row.get(1)?,
                chat_id: row.get(2)?,
                thread_id: row.get(3)?,
                silent_after_seconds: row.get(4)?,
            })
        })?;
        Ok(senders.collect::<Result<_, _>>()?)
    }

    /// The name of the sender a token belongs to.
    pub fn sender_of_token(&self, token: &str) -> Result<Option<String>, StoreError> {
        let sql = "SELECT name FROM senders WHERE token_sha256 = ?1";
        Ok(self.lock().query_row(sql, [sha256_hex(token.as_bytes())], |row| row.get(0)).optional()?)
    }

    pub fn bot_token(&self, bot_id: i64) -> Result<Option<String>, StoreError> {
        Ok(self.lock().query_row("SELECT token FROM bots WHERE id = ?1", [bot_id], |row| row.get(0)).optional()?)
    }

    /// Every registered bot, with its token.
    pub fn bots(&self) -> Result<Vec<(i64, String)>, StoreError> {
        let connection = self.lock();
        let mut statement = connection.prepare("SELECT id, token FROM bots ORDER BY id")?;
        Ok(statement.query_map([], |row| Ok((row.get(0)?, row.get(1)?)))?.collect::<Result<_, _>>()?)
    }

    /// Every chat with something to show or remove.
    pub fn chats(&self) -> Result<HashSet<BotChat>, StoreError> {
        let connection = self.lock();
        let mut statement = connection.prepare("SELECT DISTINCT bot_id, chat_id FROM notifications")?;
        Ok(statement.query_map([], |row| Ok(BotChat { bot_id: row.get(0)?, chat_id: row.get(1)? }))?.collect::<Result<_, _>>()?)
    }

    pub fn add_image(&self, bytes: &[u8], now: i64) -> Result<String, StoreError> {
        let id = sha256_hex(bytes);
        let connection = self.lock();
        let others = "SELECT coalesce(sum(length(bytes)), 0) FROM images WHERE id != ?1";
        let stored: usize = connection.query_row(others, [&id], |row| row.get(0))?;
        if stored + bytes.len() > IMAGES_LIMIT_BYTES {
            return Err(StoreError::ImagesFull);
        }
        connection.execute(
            "INSERT INTO images VALUES (?1, ?2, ?3) ON CONFLICT (id) DO UPDATE SET uploaded_at = excluded.uploaded_at",
            params![id, bytes, now],
        )?;
        Ok(id)
    }

    pub fn image(&self, id: &str) -> Result<Vec<u8>, StoreError> {
        Ok(self.lock().query_row("SELECT bytes FROM images WHERE id = ?1", [id], |row| row.get(0))?)
    }

    pub fn show(&self, sender: &str, wanted: &Wanted, now: i64) -> Result<Shown, StoreError> {
        let mut connection = self.lock();
        let tx = connection.transaction()?;
        heard(&tx, sender, now)?;
        let shown = show(&tx, sender, wanted, now)?;
        tx.commit()?;
        Ok(shown)
    }

    /// Clears one notification; whether there was one.
    pub fn clear(&self, sender: &str, key: &str, now: i64) -> Result<bool, StoreError> {
        let mut connection = self.lock();
        let tx = connection.transaction()?;
        heard(&tx, sender, now)?;
        let active = find_active(&tx, sender, key)?;
        if let Some(active) = &active {
            spend(&tx, active, now)?;
        }
        tx.commit()?;
        Ok(active.is_some())
    }

    /// Makes `wanted` everything the sender shows, its events aside. A request older than the last
    /// one accepted is refused: it was delayed on the way and would bring back what was cleared.
    pub fn replace(&self, sender: &str, revision: i64, wanted: &[Wanted], now: i64) -> Result<(), StoreError> {
        let mut connection = self.lock();
        let tx = connection.transaction()?;
        heard(&tx, sender, now)?;
        let last: Option<i64> = tx.query_row("SELECT revision FROM senders WHERE name = ?1", [sender], |row| row.get(0))?;
        if let Some(last) = last.filter(|last| *last > revision) {
            return Err(StoreError::StaleRevision(last));
        }
        tx.execute("UPDATE senders SET revision = ?2 WHERE name = ?1", params![sender, revision])?;
        let keys: HashSet<&str> = wanted.iter().map(|w| w.key.as_str()).collect();
        let standing: Vec<(i64, String)> = tx
            .prepare("SELECT id, key FROM notifications WHERE sender = ?1 AND active = 1 AND expires_in_ms IS NULL")?
            .query_map([sender], |row| Ok((row.get(0)?, row.get(1)?)))?
            .collect::<Result<_, _>>()?;
        for (id, _) in standing.iter().filter(|(_, key)| !keys.contains(key.as_str())) {
            retire(&tx, *id)?;
        }
        for wanted in wanted {
            show(&tx, sender, wanted, now)?;
        }
        tx.commit()?;
        Ok(())
    }

    pub fn list(&self, sender: &str) -> Result<Vec<Listed>, StoreError> {
        let connection = self.lock();
        let mut statement = connection.prepare(
            "SELECT key, occurrence, text, parts_done, failure,
                    (SELECT count(*) FROM notification_images WHERE notification = notifications.id)
             FROM notifications WHERE sender = ?1 AND active = 1 ORDER BY id",
        )?;
        let listed = statement.query_map([sender], |row| {
            let images: usize = row.get(5)?;
            Ok(Listed {
                key: row.get(0)?,
                occurrence: row.get(1)?,
                text: row.get(2)?,
                sent: row.get::<_, usize>(3)? == parts(images),
                failure: row.get(4)?,
            })
        })?;
        Ok(listed.collect::<Result<_, _>>()?)
    }

    /// Ends the events that have run out and forgets what is no longer needed.
    pub fn sweep(&self, now: i64) -> Result<(), StoreError> {
        let mut connection = self.lock();
        let tx = connection.transaction()?;
        // Counted from the first send, so an event raised during an outage is still seen. One that
        // Telegram refused has no send to count from.
        let ended: Vec<Active> = tx
            .prepare(
                "SELECT id, occurrence, 1 FROM notifications WHERE active = 1 AND expires_in_ms IS NOT NULL
                 AND coalesce(first_sent_at, CASE WHEN failure IS NOT NULL THEN created_at END) + expires_in_ms <= ?1",
            )?
            .query_map([now], read_active)?
            .collect::<Result<_, _>>()?;
        for event in &ended {
            spend(&tx, event, now)?;
        }
        forget_unused_bots(&tx)?;
        tx.execute("DELETE FROM spent_events WHERE forget_at <= ?1", [now])?;
        tx.execute(
            "DELETE FROM images WHERE uploaded_at <= ?1 AND id NOT IN (SELECT image FROM notification_images)",
            [now - IMAGE_KEPT_MS],
        )?;
        tx.commit()?;
        Ok(())
    }

    /// The next call a chat needs, removals first. `may_send` is false while the chat's pace
    /// leaves no room for a new message, which holds back neither removals nor edits.
    pub fn next_action(&self, chat: BotChat, may_send: bool, now: i64) -> Result<Option<Action>, StoreError> {
        let connection = self.lock();
        let here = [chat.bot_id, chat.chat_id];
        let removal = connection
            .query_row(
                "SELECT m.notification, m.message_id, m.is_text, n.text, n.sender NOT IN (SELECT name FROM senders)
                 FROM messages m JOIN notifications n ON n.id = m.notification
                 WHERE n.active = 0 AND n.bot_id = ?1 AND n.chat_id = ?2 ORDER BY m.message_id LIMIT 1",
                here,
                |row| {
                    let message = Message { notification: row.get(0)?, message_id: row.get(1)?, is_text: row.get(2)? };
                    Ok(Action::Remove { message, text: row.get(3)?, sender_gone: row.get(4)? })
                },
            )
            .optional()?;
        if removal.is_some() {
            return Ok(removal);
        }
        let forgotten: Vec<(String, String, bool)> = connection
            .prepare(
                "DELETE FROM notifications WHERE active = 0 AND sending = 0 AND bot_id = ?1 AND chat_id = ?2
                 AND id NOT IN (SELECT notification FROM messages) RETURNING sender, key, hold_until IS NOT NULL",
            )?
            .query_map(here, |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))?
            .collect::<Result<_, _>>()?;
        for (sender, key, _) in forgotten.iter().filter(|(_, _, unconfirmed)| *unconfirmed) {
            tracing::warn!(chat = chat.chat_id, sender, key, "cleared after a send Telegram never confirmed; its message may remain");
        }

        let mut statement = connection.prepare(
            "SELECT n.id, CASE WHEN ?3 - s.last_heard > s.silent_after_seconds * 1000 THEN (s.silent_after_seconds + 59) / 60 END,
                    n.text, n.thread_id, n.parts_done, n.sent_text, n.hold_until, n.failure, m.message_id
             FROM notifications n JOIN senders s ON s.name = n.sender LEFT JOIN messages m ON m.notification = n.id AND m.is_text = 1
             WHERE n.active = 1 AND n.bot_id = ?1 AND n.chat_id = ?2 ORDER BY n.id",
        )?;
        let mut rows = statement.query([chat.bot_id, chat.chat_id, now])?;
        let mut send = None;
        while let Some(row) = rows.next()? {
            let id: i64 = row.get(0)?;
            let text = with_silence(row.get(2)?, row.get(1)?);
            let done: usize = row.get(4)?;
            if let Some(message_id) = row.get::<_, Option<i64>>(8)?
                && row.get::<_, Option<String>>(5)?.as_ref() != Some(&text)
            {
                return Ok(Some(Action::Edit { message: Message { notification: id, message_id, is_text: true }, text }));
            }
            let held = row.get::<_, Option<i64>>(6)?.is_some_and(|until| now < until);
            let failed_text = done == 0 && row.get::<_, Option<String>>(7)?.is_some();
            if send.is_some() || !may_send || held || failed_text {
                continue;
            }
            let to = Destination { chat_id: chat.chat_id, thread_id: row.get(3)? };
            if done == 0 {
                send = Some(Action::SendText { notification: id, to, text });
                continue;
            }
            let images: Vec<String> = connection
                .prepare_cached("SELECT image FROM notification_images WHERE notification = ?1 ORDER BY position LIMIT ?2 OFFSET ?3")?
                .query_map(params![id, ALBUM_LIMIT, (done - 1) * ALBUM_LIMIT], |row| row.get(0))?
                .collect::<Result<_, _>>()?;
            if !images.is_empty() {
                send = Some(Action::SendPhotos { notification: id, to, images });
            }
        }
        Ok(send)
    }

    /// Records that a send is about to be made, so that a crash during it leaves a trace.
    pub fn sending(&self, notification: i64) -> Result<(), StoreError> {
        self.lock().execute("UPDATE notifications SET sending = 1, hold_until = NULL WHERE id = ?1", [notification])?;
        Ok(())
    }

    /// Records the messages one send produced; `text` is what was sent, or `None` for photos.
    pub fn sent(&self, notification: i64, message_ids: &[i64], text: Option<&str>, now: i64) -> Result<(), StoreError> {
        let mut connection = self.lock();
        let tx = connection.transaction()?;
        for message_id in message_ids {
            tx.execute("INSERT INTO messages VALUES (?1, ?2, ?3)", params![notification, message_id, text.is_some()])?;
        }
        tx.execute(
            "UPDATE notifications SET sending = 0, parts_done = parts_done + 1, sent_text = coalesce(?2, sent_text),
             first_sent_at = coalesce(first_sent_at, ?3) WHERE id = ?1",
            params![notification, text, now],
        )?;
        tx.commit()?;
        Ok(())
    }

    /// Records a send that failed without being refused; `hold_until` when it may have arrived.
    pub fn not_sent(&self, notification: i64, hold_until: Option<i64>) -> Result<(), StoreError> {
        self.lock().execute("UPDATE notifications SET sending = 0, hold_until = ?2 WHERE id = ?1", params![notification, hold_until])?;
        Ok(())
    }

    /// Records a send Telegram refused. Refused text stops the notification until its text changes
    /// or the sender registers again; refused photos are skipped.
    pub fn send_refused(&self, notification: i64, photos: bool, failure: &str) -> Result<(), StoreError> {
        self.lock().execute(
            "UPDATE notifications SET sending = 0, parts_done = parts_done + ?2, failure = ?3 WHERE id = ?1",
            params![notification, photos, failure],
        )?;
        Ok(())
    }

    /// Records the text a message now shows, or would show had Telegram not refused the edit.
    pub fn edited(&self, notification: i64, text: &str, failure: Option<&str>) -> Result<(), StoreError> {
        self.lock().execute("UPDATE notifications SET sent_text = ?2, failure = ?3 WHERE id = ?1", params![notification, text, failure])?;
        Ok(())
    }

    pub fn removed(&self, message: &Message) -> Result<(), StoreError> {
        self.lock()
            .execute("DELETE FROM messages WHERE notification = ?1 AND message_id = ?2", [message.notification, message.message_id])?;
        Ok(())
    }
}

/// The number of sends a notification takes: its text, then its images an album at a time.
fn parts(images: usize) -> usize {
    1 + images.div_ceil(ALBUM_LIMIT)
}

fn with_silence(text: String, silent_minutes: Option<i64>) -> String {
    let Some(minutes) = silent_minutes else { return text };
    let note = format!("\n\n⚠ May be out of date: its sender has been silent for over {minutes} min.");
    truncate(&text, TEXT_LIMIT - note.encode_utf16().count()) + &note
}

fn heard(tx: &Transaction, sender: &str, now: i64) -> Result<(), StoreError> {
    if tx.execute("UPDATE senders SET last_heard = ?2 WHERE name = ?1", params![sender, now])? == 0 {
        return Err(StoreError::UnknownSender);
    }
    Ok(())
}

fn read_active(row: &Row) -> rusqlite::Result<Active> {
    Ok(Active { id: row.get(0)?, occurrence: row.get(1)?, event: row.get(2)? })
}

fn find_active(tx: &Transaction, sender: &str, key: &str) -> Result<Option<Active>, StoreError> {
    let sql = "SELECT id, occurrence, expires_in_ms IS NOT NULL FROM notifications WHERE sender = ?1 AND key = ?2 AND active = 1";
    Ok(tx.query_row(sql, [sender, key], read_active).optional()?)
}

fn show(tx: &Transaction, sender: &str, wanted: &Wanted, now: i64) -> Result<Shown, StoreError> {
    let active = find_active(tx, sender, &wanted.key)?;
    if let Some(active) = &active
        && active.occurrence == wanted.occurrence
    {
        let images: Vec<String> = tx
            .prepare("SELECT image FROM notification_images WHERE notification = ?1 ORDER BY position")?
            .query_map([active.id], |row| row.get(0))?
            .collect::<Result<_, _>>()?;
        if images != wanted.images {
            return Err(StoreError::ImagesChanged(wanted.key.clone()));
        }
        tx.execute(
            "UPDATE notifications SET text = ?2, expires_in_ms = ?3, failure = CASE WHEN text = ?2 THEN failure END WHERE id = ?1",
            params![active.id, wanted.text, wanted.expires_in_ms],
        )?;
        return Ok(Shown::Accepted);
    }
    if wanted.expires_in_ms.is_some() {
        let sql = "SELECT 1 FROM spent_events WHERE sender = ?1 AND key = ?2 AND occurrence = ?3 AND forget_at > ?4";
        if tx.prepare(sql)?.exists(params![sender, wanted.key, wanted.occurrence, now])? {
            return Ok(Shown::Spent);
        }
    }
    if let Some(active) = &active {
        spend(tx, active, now)?;
    }
    let of_bot = "SELECT count(*) FROM notifications WHERE bot_id = (SELECT bot_id FROM senders WHERE name = ?1)";
    if tx.query_row(of_bot, [sender], |row| row.get::<_, usize>(0))? >= NOTIFICATIONS_LIMIT {
        return Err(StoreError::TooMany);
    }
    tx.execute(
        "INSERT INTO notifications (sender, key, occurrence, text, expires_in_ms, bot_id, chat_id, thread_id, created_at)
         SELECT name, ?2, ?3, ?4, ?5, bot_id, chat_id, thread_id, ?6 FROM senders WHERE name = ?1",
        params![sender, wanted.key, wanted.occurrence, wanted.text, wanted.expires_in_ms, now],
    )?;
    let id = tx.last_insert_rowid();
    for (position, image) in wanted.images.iter().enumerate() {
        if !tx.prepare("SELECT 1 FROM images WHERE id = ?1")?.exists([image])? {
            return Err(StoreError::UnknownImage(image.clone()));
        }
        tx.execute("INSERT INTO notification_images VALUES (?1, ?2, ?3)", params![id, position, image])?;
    }
    Ok(Shown::Accepted)
}

/// A bot's token is kept while a sender uses it or a message of it remains to be removed.
fn forget_unused_bots(tx: &Transaction) -> Result<(), StoreError> {
    let sql = "DELETE FROM bots WHERE id NOT IN (SELECT bot_id FROM senders UNION SELECT bot_id FROM notifications)";
    tx.execute(sql, [])?;
    Ok(())
}

fn retire(tx: &Transaction, id: i64) -> Result<(), StoreError> {
    tx.execute("UPDATE notifications SET active = 0 WHERE id = ?1", [id])?;
    Ok(())
}

/// Retires a notification and, when it is an event, remembers its key.
fn spend(tx: &Transaction, active: &Active, now: i64) -> Result<(), StoreError> {
    if active.event {
        tx.execute(
            "INSERT OR REPLACE INTO spent_events SELECT sender, key, occurrence, ?2 FROM notifications WHERE id = ?1",
            [active.id, now + SPENT_KEPT_MS],
        )?;
    }
    retire(tx, active.id)
}
