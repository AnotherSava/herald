//! The service against a stand-in for Telegram that keeps the messages a chat would show.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex};

use axum::body::Bytes;
use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::{Json, Router};
use serde_json::{Value, json};
use tokio::sync::Notify;

use super::{Chat, Delivery, Problems};
use crate::api::router;
use crate::sha256_hex;
use crate::store::{BotChat, Registration, Shown, Store, StoreError, Wanted};
use crate::telegram::Telegram;

const BOT: i64 = 7;
pub const CHAT: i64 = -100;
const MINUTE: i64 = 60_000;

#[derive(Default)]
pub struct Fake {
    next_id: i64,
    /// What the chat shows: message id to text, or "photo".
    messages: BTreeMap<i64, String>,
    calls: Vec<String>,
    /// Answers for the next calls, used up before normal behaviour resumes.
    failures: Vec<(u16, Value)>,
    /// Act on the call, then answer with the failure.
    act_before_failing: bool,
    /// Refuse deletions, as Telegram does past 48 hours.
    too_old: bool,
    /// The token Telegram accepts now.
    pub token: String,
}

pub type Shared = Arc<Mutex<Fake>>;

fn refusal(description: &str) -> (StatusCode, Json<Value>) {
    (StatusCode::BAD_REQUEST, Json(json!({"ok": false, "error_code": 400, "description": description})))
}

async fn bot_api(State(fake): State<Shared>, Path((token, method)): Path<(String, String)>, body: Bytes) -> (StatusCode, Json<Value>) {
    let mut fake = fake.lock().unwrap();
    fake.calls.push(method.clone());
    if token != format!("bot{}", fake.token) {
        return (StatusCode::UNAUTHORIZED, Json(json!({"ok": false, "error_code": 401, "description": "Unauthorized"})));
    }
    let failure = if fake.failures.is_empty() { None } else { Some(fake.failures.remove(0)) };
    if let Some((status, answer)) = &failure
        && !fake.act_before_failing
    {
        return (StatusCode::from_u16(*status).unwrap(), Json(answer.clone()));
    }
    let form = String::from_utf8_lossy(&body).into_owned();
    let request: Value = serde_json::from_slice(&body).unwrap_or_default();
    let id = request["message_id"].as_i64().unwrap_or_default();
    let text = request["text"].as_str().unwrap_or("photo").to_owned();
    let mut add = |text: String| {
        fake.next_id += 1;
        let id = fake.next_id;
        fake.messages.insert(id, text);
        json!({"message_id": id})
    };
    let result = match method.as_str() {
        "getMe" => json!({"id": token[3..].split(':').next().unwrap().parse::<i64>().unwrap(), "username": "herald_bot"}),
        "getChat" if request["chat_id"] == -404 => return refusal("Bad Request: chat not found"),
        "getChat" => json!({"id": request["chat_id"], "type": "channel"}),
        "getChatMember" => json!({"status": "administrator", "can_post_messages": request["chat_id"] != -403}),
        "sendMessage" | "sendPhoto" => add(text),
        "sendMediaGroup" => (0..form.matches("filename=").count()).map(|_| add("photo".to_owned())).collect(),
        "deleteMessage" if fake.too_old => return refusal("Bad Request: message can't be deleted"),
        "deleteMessage" if fake.messages.remove(&id).is_none() => return refusal("Bad Request: message to delete not found"),
        "deleteMessage" => json!(true),
        "editMessageText" => match fake.messages.get_mut(&id) {
            None => return refusal("Bad Request: message to edit not found"),
            Some(shown) if *shown == text => return refusal("Bad Request: message is not modified"),
            Some(shown) => {
                *shown = text;
                json!({"message_id": id})
            }
        },
        other => panic!("unexpected call {other}"),
    };
    match failure {
        Some((status, answer)) => (StatusCode::from_u16(status).unwrap(), Json(answer)),
        None => (StatusCode::OK, Json(json!({"ok": true, "result": result}))),
    }
}

pub async fn serve(app: Router) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    address
}

/// A database file of its own, beside the test program. One left by an earlier run is replaced.
pub fn new_database() -> PathBuf {
    static COUNT: AtomicU32 = AtomicU32::new(0);
    let path = std::env::current_exe().unwrap().with_file_name(format!("test-{}.db", COUNT.fetch_add(1, Ordering::Relaxed)));
    let _ = std::fs::remove_file(&path);
    path
}

fn sender(name: &str, chat_id: i64) -> Registration {
    let token_sha256 = sha256_hex(token_of(name).as_bytes());
    Registration { name: name.to_owned(), token_sha256, chat_id, thread_id: None, silent_after_seconds: None }
}

fn token_of(sender: &str) -> String {
    format!("{sender}-{}", "x".repeat(32))
}

pub struct Setup {
    chat: Chat,
    pub delivery: Delivery,
    store: Arc<Store>,
    pub fake: Shared,
    now: i64,
    database: PathBuf,
}

impl Setup {
    /// Two registered senders, `bot` and `other`, that show in the same chat.
    pub async fn new() -> Self {
        let database = new_database();
        let fake = Shared::default();
        fake.lock().unwrap().token = "7:first".to_owned();
        let base = serve(Router::new().route("/{token}/{method}", axum::routing::post(bot_api)).with_state(fake.clone())).await;
        let store = Arc::new(Store::open(&database).unwrap());
        let telegram = Arc::new(Telegram::new(&base).unwrap());
        let delivery =
            Delivery { store: store.clone(), telegram, problems: Arc::new(Problems::default()), changed: Arc::new(Notify::new()) };
        let chat = Chat::new(BotChat { bot_id: BOT, chat_id: CHAT }, delivery.clone());
        let s = Self { chat, delivery, store, fake, now: 1_000_000_000, database };
        s.register(sender("bot", CHAT));
        s.register(sender("other", CHAT));
        s
    }

    fn register(&self, sender: Registration) {
        let token = self.fake.lock().unwrap().token.clone();
        self.store.register(BOT, &token, &sender, self.now).unwrap();
    }

    /// Opens the database again, as a new process would.
    fn restart(&mut self) {
        self.store = Arc::new(Store::open(&self.database).unwrap());
        self.store.start(self.now).unwrap();
        self.delivery.store = self.store.clone();
        self.move_to(CHAT);
    }

    fn move_to(&mut self, chat_id: i64) {
        self.chat = Chat::new(BotChat { bot_id: BOT, chat_id }, self.delivery.clone());
    }

    pub fn show(&self, wanted: Wanted) -> Shown {
        self.store.show("bot", &wanted, self.now).unwrap()
    }

    fn replace(&self, sender: &str, revision: i64, keys: &[&str]) -> Result<(), StoreError> {
        let wanted: Vec<Wanted> = keys.iter().map(|key| note(key, key)).collect();
        self.store.replace(sender, revision, &wanted, self.now)
    }

    /// Lets the chat work for `ms`, a second at a time.
    pub async fn run(&mut self, ms: i64) {
        for _ in 0..=ms / 1000 {
            while self.chat.step(self.now).await.unwrap() {}
            self.now += 1000;
        }
    }

    fn shown(&self) -> Vec<String> {
        self.fake.lock().unwrap().messages.values().cloned().collect()
    }

    fn calls(&self, method: &str) -> usize {
        self.fake.lock().unwrap().calls.iter().filter(|call| *call == method).count()
    }

    pub fn fail(&self, status: u16, answer: Value) {
        self.fake.lock().unwrap().failures.push((status, answer));
    }
}

pub fn note(key: &str, text: &str) -> Wanted {
    Wanted { key: key.to_owned(), text: text.to_owned(), ..Wanted::default() }
}

#[tokio::test]
async fn a_notification_appears_changes_quietly_and_disappears() {
    let mut s = Setup::new().await;
    s.show(note("k", "one"));
    s.run(5000).await;
    assert_eq!(s.shown(), ["one"]);
    s.show(note("k", "two"));
    s.run(5000).await;
    assert_eq!(s.shown(), ["two"]);
    assert_eq!((s.calls("sendMessage"), s.calls("editMessageText")), (1, 1));
    assert!(s.store.clear("bot", "k", s.now).unwrap());
    s.run(5000).await;
    assert!(s.shown().is_empty());
    assert!(s.store.chats().unwrap().is_empty());
}

#[tokio::test]
async fn a_new_occurrence_is_sent_again_and_the_same_one_is_not() {
    let mut s = Setup::new().await;
    for occurrence in ["1", "1", "2", "2"] {
        s.show(Wanted { occurrence: occurrence.to_owned(), ..note("k", "blocked") });
        s.run(3000).await;
    }
    assert_eq!(s.shown(), ["blocked"]);
    assert_eq!((s.calls("sendMessage"), s.calls("deleteMessage")), (2, 1));
}

#[tokio::test]
async fn a_set_clears_what_it_leaves_out_and_nothing_else() {
    let mut s = Setup::new().await;
    s.show(Wanted { expires_in_ms: Some(10 * MINUTE), ..note("event", "event") });
    s.replace("other", 1, &["theirs"]).unwrap();
    s.replace("bot", 1, &["a", "b"]).unwrap();
    s.run(10_000).await;
    s.replace("bot", 2, &["b", "c"]).unwrap();
    s.run(10_000).await;
    assert_eq!(s.shown(), ["event", "theirs", "b", "c"]);
    assert_eq!(s.calls("sendMessage"), 5);
    assert!(matches!(s.replace("bot", 1, &["a"]), Err(StoreError::StaleRevision(2))));
    s.replace("bot", 2, &["b", "c"]).unwrap();
    s.run(5000).await;
    assert_eq!(s.calls("sendMessage"), 5);
}

#[tokio::test]
async fn an_event_ends_by_itself_and_a_late_retry_does_not_repeat_it() {
    let mut s = Setup::new().await;
    let event = Wanted { expires_in_ms: Some(MINUTE), ..note("e", "failed") };
    s.show(event.clone());
    s.run(30_000).await;
    assert_eq!(s.shown(), ["failed"]);
    s.run(40_000).await;
    assert!(s.shown().is_empty());
    assert_eq!(s.show(event), Shown::Spent);
    s.run(5000).await;
    assert_eq!(s.calls("sendMessage"), 1);
}

#[tokio::test]
async fn an_event_raised_in_an_outage_is_still_shown_in_full() {
    let mut s = Setup::new().await;
    s.fail(429, json!({"ok": false, "description": "Too Many Requests", "parameters": {"retry_after": 600}}));
    s.show(Wanted { expires_in_ms: Some(MINUTE), ..note("e", "failed") });
    s.run(9 * MINUTE).await;
    assert_eq!(s.calls("sendMessage"), 1, "the wait Telegram named is kept");
    assert_eq!(s.delivery.problems.current().len(), 1);
    s.run(MINUTE + 5000).await;
    assert_eq!(s.shown(), ["failed"]);
    assert!(s.delivery.problems.current().is_empty());
}

#[tokio::test]
async fn a_restart_forgets_no_message() {
    let mut s = Setup::new().await;
    s.show(note("kept", "kept"));
    s.show(note("gone", "gone"));
    s.run(5000).await;
    s.store.clear("bot", "gone", s.now).unwrap();
    s.restart();
    s.run(5000).await;
    assert_eq!(s.shown(), ["kept"]);
    assert_eq!(s.calls("sendMessage"), 2);
}

#[tokio::test]
async fn a_failed_deletion_is_tried_again() {
    let mut s = Setup::new().await;
    s.show(note("k", "text"));
    s.run(2000).await;
    s.fail(502, json!("bad gateway"));
    s.fail(403, json!({"ok": false, "description": "Forbidden: bot was kicked"}));
    s.store.clear("bot", "k", s.now).unwrap();
    s.run(10_000).await;
    assert!(s.shown().is_empty());
    assert_eq!(s.calls("deleteMessage"), 3);
}

#[tokio::test]
async fn a_message_too_old_to_delete_is_marked_resolved() {
    let mut s = Setup::new().await;
    let image = s.store.add_image(b"png", s.now).unwrap();
    s.show(Wanted { images: vec![image], ..note("k", "Disk low\n3 GB free") });
    s.run(5000).await;
    s.fake.lock().unwrap().too_old = true;
    s.store.clear("bot", "k", s.now).unwrap();
    s.run(5000).await;
    assert_eq!(s.shown(), ["✓ Resolved: Disk low", "photo"]);
    assert!(s.store.chats().unwrap().is_empty());
}

#[tokio::test]
async fn a_send_that_may_have_arrived_waits_before_it_is_repeated() {
    let mut s = Setup::new().await;
    s.fake.lock().unwrap().act_before_failing = true;
    s.fail(502, json!("bad gateway"));
    s.show(note("k", "text"));
    s.run(4 * MINUTE).await;
    assert_eq!(s.calls("sendMessage"), 1);
    s.run(2 * MINUTE).await;
    assert_eq!(s.calls("sendMessage"), 2);
}

#[tokio::test]
async fn a_send_cut_short_by_a_crash_waits_too() {
    let mut s = Setup::new().await;
    s.show(note("k", "text"));
    s.store.sending(1).unwrap();
    s.restart();
    s.run(4 * MINUTE).await;
    assert_eq!(s.calls("sendMessage"), 0);
    s.run(2 * MINUTE).await;
    assert_eq!(s.shown(), ["text"]);
}

#[tokio::test]
async fn a_refused_message_is_not_retried_and_does_not_hold_up_others() {
    let mut s = Setup::new().await;
    s.fail(400, json!({"ok": false, "description": "Bad Request: message is too long"}));
    s.show(note("bad", "bad"));
    s.show(note("good", "good"));
    s.run(5 * MINUTE).await;
    assert_eq!(s.shown(), ["good"]);
    assert_eq!(s.calls("sendMessage"), 2);
    let listed = s.store.list("bot").unwrap();
    assert_eq!((listed[0].sent, listed[0].failure.as_deref()), (false, Some("Bad Request: message is too long")));
    s.show(note("bad", "better"));
    s.run(5000).await;
    assert_eq!(s.shown(), ["good", "better"]);
}

#[tokio::test]
async fn images_follow_the_text_and_leave_with_it() {
    let mut s = Setup::new().await;
    let images: Vec<String> = (0..11u8).map(|i| s.store.add_image(&[i], s.now).unwrap()).collect();
    s.show(Wanted { images: images.clone(), ..note("k", "text") });
    s.run(5000).await;
    assert_eq!(s.shown().len(), 12);
    assert_eq!((s.calls("sendMediaGroup"), s.calls("sendPhoto")), (1, 1));
    let fewer = Wanted { images: images[..2].to_vec(), ..note("k", "text") };
    assert!(matches!(s.store.show("bot", &fewer, s.now), Err(StoreError::ImagesChanged(_))));
    let unknown = Wanted { images: vec!["nope".to_owned()], ..note("new", "text") };
    assert!(matches!(s.store.show("bot", &unknown, s.now), Err(StoreError::UnknownImage(_))));
    s.store.clear("bot", "k", s.now).unwrap();
    s.run(5000).await;
    assert!(s.shown().is_empty());
    s.store.sweep(s.now + 120 * MINUTE).unwrap();
    assert!(s.store.image(&images[0]).is_err());
}

#[tokio::test]
async fn a_cleared_text_leaves_the_database_file() {
    let mut s = Setup::new().await;
    s.show(note("k", "confidential"));
    s.run(2000).await;
    let holds_text = |path: &PathBuf| std::fs::read(path).unwrap().windows(12).any(|bytes| bytes == b"confidential");
    assert!(holds_text(&s.database));
    s.store.clear("bot", "k", s.now).unwrap();
    s.run(2000).await;
    assert!(!holds_text(&s.database));
    assert!(!s.database.with_extension("db-wal").exists());
}

#[tokio::test]
async fn images_cannot_fill_the_disk() {
    let s = Setup::new().await;
    s.store.add_image(&vec![0; 200 * 1024 * 1024], s.now).unwrap();
    assert!(matches!(s.store.add_image(b"one more", s.now), Err(StoreError::ImagesFull)));
    s.store.sweep(s.now + 120 * MINUTE).unwrap();
    s.store.add_image(b"one more", s.now).unwrap();
}

#[tokio::test]
async fn sending_keeps_to_the_pace_telegram_asks_for() {
    let mut s = Setup::new().await;
    let keys: Vec<String> = (0..30).map(|i| format!("k{i}")).collect();
    s.replace("bot", 1, &keys.iter().map(String::as_str).collect::<Vec<_>>()).unwrap();
    s.run(9000).await;
    assert_eq!(s.shown().len(), 10);
    s.run(45_000).await;
    assert_eq!(s.shown().len(), 20);
    s.run(MINUTE).await;
    assert_eq!(s.shown().len(), 30);
}

#[tokio::test]
async fn a_silent_sender_is_marked_until_it_reports_again() {
    let mut s = Setup::new().await;
    s.register(Registration { silent_after_seconds: Some(600), ..sender("bot", CHAT) });
    s.replace("bot", 1, &["k"]).unwrap();
    s.run(9 * MINUTE).await;
    assert_eq!(s.shown(), ["k"]);
    s.run(2 * MINUTE).await;
    assert_eq!(s.shown(), ["k\n\n⚠ May be out of date: its sender has been silent for over 10 min."]);
    s.replace("bot", 2, &["k"]).unwrap();
    s.run(2000).await;
    assert_eq!(s.shown(), ["k"]);
    assert_eq!(s.calls("sendMessage"), 1);
}

#[tokio::test]
async fn a_changed_channel_moves_what_is_shown() {
    let mut s = Setup::new().await;
    s.show(note("k", "text"));
    s.run(2000).await;
    s.register(sender("bot", -200));
    s.run(2000).await;
    assert!(s.shown().is_empty());
    s.move_to(-200);
    s.run(2000).await;
    assert_eq!(s.shown(), ["text"]);
}

#[tokio::test]
async fn a_new_bot_token_takes_over_at_once() {
    let mut s = Setup::new().await;
    s.show(note("old", "old"));
    s.run(2000).await;
    s.fake.lock().unwrap().token = "7:second".to_owned();
    s.store.clear("bot", "old", s.now).unwrap();
    s.run(20 * MINUTE).await;
    assert_eq!((s.shown().len(), s.delivery.problems.current().len()), (1, 1));
    s.register(sender("other", CHAT));
    s.run(1000).await;
    assert!(s.shown().is_empty(), "the new token serves every sender of the bot");
    assert!(s.delivery.problems.current().is_empty());
}

#[tokio::test]
async fn an_unregistered_sender_leaves_nothing_behind() {
    let mut s = Setup::new().await;
    s.show(note("k", "mine"));
    s.replace("other", 1, &["theirs"]).unwrap();
    s.run(3000).await;
    assert!(matches!(s.store.unregister(8, "8:x", "bot"), Err(StoreError::UnknownSender)));
    s.store.unregister(BOT, "7:first", "bot").unwrap();
    assert!(matches!(s.store.show("bot", &note("k", "t"), s.now), Err(StoreError::UnknownSender)));
    s.run(3000).await;
    assert_eq!(s.shown(), ["theirs"]);
    s.store.unregister(BOT, "7:first", "other").unwrap();
    assert!(s.store.bot_token(BOT).unwrap().is_some(), "still needed to remove the message");
    s.run(3000).await;
    assert!(s.shown().is_empty());
    assert_eq!(s.store.bot_token(BOT).unwrap(), None);
}

#[tokio::test]
async fn a_restart_with_nothing_to_show_still_forgets_the_bot_token() {
    let mut s = Setup::new().await;
    s.show(note("k", "text"));
    for name in ["bot", "other"] {
        s.store.unregister(BOT, "7:first", name).unwrap();
    }
    // Drops the notification, and the process stops before the next clean-up.
    assert!(s.store.next_action(s.chat.chat, true, s.now).unwrap().is_none());
    s.restart();
    assert!(s.store.bot_token(BOT).unwrap().is_some());
    let running = tokio::spawn(s.delivery.clone().run());
    for _ in 0..100 {
        if s.store.bot_token(BOT).unwrap().is_none() {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    running.abort();
    assert!(s.store.bot_token(BOT).unwrap().is_none());
}

#[tokio::test]
async fn an_unregistered_sender_whose_chat_is_lost_is_given_up() {
    let mut s = Setup::new().await;
    s.show(note("k", "text"));
    s.run(2000).await;
    s.store.unregister(BOT, "7:first", "bot").unwrap();
    s.fail(403, json!({"ok": false, "description": "Forbidden: bot was kicked"}));
    s.run(3000).await;
    assert!(s.store.chats().unwrap().is_empty());
    assert!(s.delivery.problems.current().is_empty());
}

#[tokio::test]
async fn a_name_and_a_token_belong_to_one_sender() {
    let s = Setup::new().await;
    assert!(matches!(s.store.register(8, "8:x", &sender("bot", CHAT), s.now), Err(StoreError::NameTaken)));
    let copied = Registration { name: "new".to_owned(), ..sender("bot", CHAT) };
    assert!(matches!(s.store.register(BOT, "7:first", &copied, s.now), Err(StoreError::TokenTaken)));
}

#[tokio::test]
async fn one_bot_cannot_store_without_limit() {
    let s = Setup::new().await;
    let keys: Vec<String> = (0..1000).map(|i| i.to_string()).collect();
    s.replace("bot", 1, &keys.iter().map(String::as_str).collect::<Vec<_>>()).unwrap();
    assert!(matches!(s.replace("other", 1, &["one more"]), Err(StoreError::TooMany)));
}

#[tokio::test]
async fn the_http_routes_drive_the_service() {
    let s = Setup::new().await;
    tokio::spawn(s.delivery.clone().run());
    let base = serve(router(s.delivery.clone())).await;
    let client = reqwest::Client::new();
    let call = async |method: &str, path: &str, token: &str, body: Value| {
        let request = client.request(method.parse().unwrap(), format!("{base}{path}")).bearer_auth(token);
        let answer = if body.is_null() { request } else { request.json(&body) }.send().await.unwrap();
        (answer.status().as_u16(), answer.json::<Value>().await.unwrap())
    };
    let wait_for = async |expected: &[&str]| {
        for _ in 0..100 {
            if s.fake.lock().unwrap().messages.values().collect::<Vec<_>>() == expected {
                return;
            }
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
        panic!("the chat shows {:?}, not {expected:?}", s.fake.lock().unwrap().messages);
    };

    // Registering takes the bot's current token and a chat it may post in.
    let mine = token_of("site");
    let site = |chat_id: i64| json!({"token": mine, "chat_id": chat_id});
    let path = "/v1/senders/site%2Fpc";
    assert_eq!(call("PUT", path, "7:revoked", site(-5)).await.1["error"], "unknown_bot");
    assert_eq!(call("PUT", path, "../7:first", site(-5)).await.1["error"], "unknown_bot");
    assert_eq!(call("PUT", path, "7:first", site(-404)).await.0, 422);
    assert_eq!(call("PUT", path, "7:first", site(-403)).await.0, 422);
    assert_eq!(call("PUT", path, "7:first", json!({"token": "short", "chat_id": -5})).await.0, 422);
    assert_eq!(call("PUT", path, "7:first", site(-5)).await, (200, json!({"outcome": "registered", "bot": "herald_bot"})));
    let senders = call("GET", "/v1/senders", "7:first", Value::Null).await.1;
    assert_eq!(senders["senders"][2], json!({"name": "site/pc", "chat_id": -5, "thread_id": null, "silent_after_seconds": null}));
    assert!(!senders.to_string().contains(&sha256_hex(mine.as_bytes())));

    // The bot's token does not send, and a sender's token does not register.
    let note = "/v1/notifications/a%2Fb";
    assert_eq!(call("PUT", note, "7:first", json!({"text": "t"})).await.1["error"], "unknown_token");
    assert_eq!(call("PUT", path, &mine, site(-5)).await.1["error"], "unknown_bot");

    assert_eq!(call("PUT", note, &mine, json!({"text": " "})).await.0, 422);
    assert_eq!(call("PUT", note, &mine, json!({"text": "t", "expires_in_seconds": 172_800})).await.0, 422);
    assert_eq!(call("PUT", note, &mine, json!({"text": "t", "typo": 1})).await.1["error"], "invalid");

    // A chat first used while the service runs gets its loop.
    assert_eq!(call("PUT", note, &mine, json!({"text": "one"})).await, (200, json!({"outcome": "accepted"})));
    wait_for(&["one"]).await;
    let set = json!({"revision": 5, "notifications": [{"key": "a/b", "text": "two"}]});
    assert_eq!(call("PUT", "/v1/notifications", &mine, set).await.0, 200);
    wait_for(&["two"]).await;
    let stale = json!({"revision": 4, "notifications": []});
    assert_eq!(call("PUT", "/v1/notifications", &mine, stale).await.1["error"], "stale_revision");

    // Another sender can neither see nor clear it.
    let other = token_of("other");
    assert_eq!(call("DELETE", note, &other, Value::Null).await.1["outcome"], "absent");
    assert_eq!(call("GET", "/v1/notifications", &other, Value::Null).await.1["notifications"], json!([]));
    let expected = json!([{"key": "a/b", "occurrence": "", "text": "two", "sent": true, "failure": null}]);
    assert_eq!(call("GET", "/v1/notifications", &mine, Value::Null).await.1["notifications"], expected);

    assert_eq!(call("DELETE", path, "7:first", Value::Null).await.1["outcome"], "unregistered");
    wait_for(&[]).await;
    assert_eq!(call("PUT", note, &mine, json!({"text": "t"})).await.0, 401);
    assert_eq!(call("GET", "/health", "", Value::Null).await, (200, json!({"service": "herald", "ok": true, "failing_chats": 0})));
}
