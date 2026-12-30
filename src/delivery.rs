//! One loop per bot and chat, which makes the calls that bring Telegram in line with the database.

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::sync::Notify;
use tokio::task::JoinSet;

use crate::now_ms;
use crate::store::{Action, BotChat, MAYBE_SENT_HOLD_MS, Store, StoreError};
use crate::telegram::{Bot, CallError, Telegram, truncate};

#[cfg(test)]
pub(crate) mod tests;

/// Telegram's published limits: a message a second in one chat, and 20 a minute in a group. It does
/// not say whether a channel counts as a group, so every chat keeps to both.
const SEND_SPACING_MS: i64 = 1000;
const SENDS_PER_MINUTE: usize = 20;
/// The longest a chat waits between tries when Telegram names no wait of its own.
const MAX_BACKOFF_MS: i64 = 5 * 60 * 1000;
/// How often a chat looks for what no request announces: an event running out, a hold ending, a
/// sender gone silent.
const IDLE_CHECK: Duration = Duration::from_secs(5);
/// How often what is no longer needed is forgotten when no chat's loop does it, because none runs yet
/// or every one is backing off. Any other loop does it on each step, at least every `IDLE_CHECK`
/// when idle.
const SWEEP_EVERY: Duration = Duration::from_secs(60);
/// The length of the line a message that cannot be deleted is reduced to.
const RESOLVED_LIMIT: usize = 200;

/// The chats whose last call failed, each with what went wrong.
#[derive(Default)]
pub struct Problems(Mutex<HashMap<BotChat, String>>);

impl Problems {
    fn set(&self, chat: BotChat, problem: Option<String>) {
        let mut problems = self.0.lock().expect("a holder of the lock panicked");
        match problem {
            Some(problem) => problems.insert(chat, problem),
            None => problems.remove(&chat),
        };
    }

    pub fn current(&self) -> HashMap<BotChat, String> {
        self.0.lock().expect("a holder of the lock panicked").clone()
    }
}

/// What every chat's loop works with.
#[derive(Clone)]
pub struct Delivery {
    pub store: Arc<Store>,
    pub telegram: Arc<Telegram>,
    pub problems: Arc<Problems>,
    /// Woken after every change, so the chats look for work at once.
    pub changed: Arc<Notify>,
}

impl Delivery {
    /// Runs a loop for every chat, each started once the chat first has something to show or
    /// remove. Returns only when the database fails or a loop panics.
    pub async fn run(self) -> anyhow::Result<()> {
        let mut running = HashSet::new();
        let mut loops = JoinSet::new();
        loop {
            let notified = self.changed.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            // Here as well as in every chat's step, since no chat runs after a restart with nothing to show.
            self.store.sweep(now_ms()).map_err(|error| anyhow::anyhow!("{error:?}"))?;
            for chat in self.store.chats().map_err(|error| anyhow::anyhow!("{error:?}"))? {
                if running.insert(chat) {
                    loops.spawn(Chat::new(chat, self.clone()).run());
                }
            }
            tokio::select! {
                () = notified => {}
                () = tokio::time::sleep(SWEEP_EVERY) => {}
                Some(ended) = loops.join_next() => anyhow::bail!("a delivery loop stopped: {ended:?}"),
            }
        }
    }
}

struct Chat {
    chat: BotChat,
    delivery: Delivery,
    /// When each message of the last minute was sent.
    sends: VecDeque<i64>,
    failures: u32,
    blocked_until: i64,
    /// The bot token the last failed call used. A new one ends the wait.
    failed_token: Option<String>,
}

impl Chat {
    fn new(chat: BotChat, delivery: Delivery) -> Self {
        Self { chat, delivery, sends: VecDeque::new(), failures: 0, blocked_until: 0, failed_token: None }
    }

    /// Runs until the database fails, which ends the process.
    async fn run(mut self) -> Result<(), StoreError> {
        loop {
            // Registered before the step reads the database, so a change made meanwhile is not missed.
            let changed = self.delivery.changed.clone();
            let notified = changed.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.step(now_ms()).await? {
                continue;
            }
            let wait = Duration::from_millis((self.blocked_until - now_ms()).max(0) as u64);
            if wait > Duration::ZERO {
                // In pieces, so that a new bot token is noticed.
                tokio::time::sleep(wait.min(IDLE_CHECK)).await;
            } else {
                let check = if self.sends.is_empty() { IDLE_CHECK } else { Duration::from_millis(SEND_SPACING_MS as u64) };
                let _ = tokio::time::timeout(check, notified).await;
            }
        }
    }

    /// Makes the next call the chat needs; false when there is none to make now.
    async fn step(&mut self, now: i64) -> Result<bool, StoreError> {
        let token = self.delivery.store.bot_token(self.chat.bot_id)?;
        if now < self.blocked_until && token == self.failed_token {
            return Ok(false);
        }
        self.delivery.store.sweep(now)?;
        while self.sends.front().is_some_and(|at| now - at >= 60_000) {
            self.sends.pop_front();
        }
        let may_send = self.sends.len() < SENDS_PER_MINUTE && self.sends.back().is_none_or(|at| now - at >= SEND_SPACING_MS);
        let Some(action) = self.delivery.store.next_action(self.chat, may_send, now)? else {
            self.delivery.problems.set(self.chat, None);
            return Ok(false);
        };
        // Read before the bot was registered; the next step has it.
        let Some(token) = token else { return Ok(true) };
        let telegram = self.delivery.telegram.clone();
        match self.perform(&telegram.bot(&token), action, now).await? {
            Ok(()) => {
                self.failures = 0;
                self.blocked_until = 0;
                self.delivery.problems.set(self.chat, None);
            }
            Err(error) => {
                let retry_after = match &error {
                    CallError::Temporary { retry_after: Some(wait), .. } => Some(wait.as_millis() as i64),
                    _ => None,
                };
                let wait = retry_after.unwrap_or_else(|| (1000 << self.failures.min(10)).min(MAX_BACKOFF_MS));
                self.failures += 1;
                self.failed_token = Some(token);
                self.blocked_until = now + wait;
                tracing::warn!(chat = self.chat.chat_id, wait_ms = wait, "{error}");
                self.delivery.problems.set(self.chat, Some(error.to_string()));
            }
        }
        Ok(true)
    }

    /// Makes one call and records its outcome. The inner error is one that holds up the whole chat.
    async fn perform(&mut self, bot: &Bot<'_>, action: Action, now: i64) -> Result<Result<(), CallError>, StoreError> {
        match action {
            Action::Remove { message, text, sender_gone } => {
                let outcome = match bot.delete(self.chat.chat_id, message.message_id).await {
                    // Past 48 hours Telegram refuses to delete a message and still allows an edit.
                    Err(CallError::Refused { description }) if !description.contains("not found") => {
                        if message.is_text {
                            let resolved = truncate(&format!("✓ Resolved: {}", text.lines().next().unwrap_or_default()), RESOLVED_LIMIT);
                            bot.edit_text(self.chat.chat_id, message.message_id, &resolved).await
                        } else {
                            tracing::warn!(chat = self.chat.chat_id, message = message.message_id, "photo left in place: {description}");
                            Ok(())
                        }
                    }
                    outcome => outcome,
                };
                if let Err(CallError::Refused { description }) = &outcome {
                    tracing::info!(chat = self.chat.chat_id, message = message.message_id, "nothing left to remove: {description}");
                }
                // Nobody is left to give the bot its access back.
                let given_up = sender_gone && matches!(outcome, Err(CallError::NoAccess { .. }));
                if given_up {
                    tracing::warn!(
                        chat = self.chat.chat_id,
                        message = message.message_id,
                        "left in place: its sender is unregistered and the bot has no access"
                    );
                }
                if given_up || matches!(outcome, Ok(()) | Err(CallError::Refused { .. })) {
                    self.delivery.store.removed(&message)?;
                    return Ok(Ok(()));
                }
                Ok(outcome)
            }
            Action::Edit { message, text } => {
                let failure = match bot.edit_text(self.chat.chat_id, message.message_id, &text).await {
                    Ok(()) => None,
                    Err(CallError::Refused { description }) if description.contains("not modified") => None,
                    Err(CallError::Refused { description }) => {
                        tracing::warn!(chat = self.chat.chat_id, message = message.message_id, "edit refused: {description}");
                        Some(description)
                    }
                    Err(error) => return Ok(Err(error)),
                };
                self.delivery.store.edited(message.notification, &text, failure.as_deref())?;
                Ok(Ok(()))
            }
            Action::SendText { notification, to, text } => {
                self.delivery.store.sending(notification)?;
                let sent = bot.send_text(to, &text).await.map(|id| vec![id]);
                self.record_send(notification, sent, Some(&text), now)
            }
            Action::SendPhotos { notification, to, images } => {
                let photos = images.iter().map(|id| self.delivery.store.image(id)).collect::<Result<_, _>>()?;
                self.delivery.store.sending(notification)?;
                let sent = bot.send_photos(to, photos).await;
                self.record_send(notification, sent, None, now)
            }
        }
    }

    fn record_send(
        &mut self,
        notification: i64,
        sent: Result<Vec<i64>, CallError>,
        text: Option<&str>,
        now: i64,
    ) -> Result<Result<(), CallError>, StoreError> {
        match sent {
            Ok(message_ids) => {
                self.sends.extend(message_ids.iter().map(|_| now));
                self.delivery.store.sent(notification, &message_ids, text, now)?;
                Ok(Ok(()))
            }
            Err(CallError::Refused { description }) => {
                tracing::error!(chat = self.chat.chat_id, notification, "send refused: {description}");
                self.delivery.store.send_refused(notification, text.is_none(), &description)?;
                Ok(Ok(()))
            }
            Err(error) => {
                let hold = matches!(error, CallError::MaybeDone { .. }).then_some(now + MAYBE_SENT_HOLD_MS);
                self.delivery.store.not_sent(notification, hold)?;
                Ok(Err(error))
            }
        }
    }
}
