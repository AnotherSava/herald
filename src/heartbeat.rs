//! Tells an outside monitor at a fixed interval that notifications can be delivered. The monitor
//! raises the alarm when it is told otherwise, and when it hears nothing.

use std::collections::HashSet;
use std::time::Duration;

use crate::delivery::Delivery;
use crate::store::{BotChat, StoreError};
use crate::telegram::CallError;

#[cfg(test)]
mod tests;

const INTERVAL: Duration = Duration::from_secs(5 * 60);
const PING_TIMEOUT: Duration = Duration::from_secs(20);

/// What a fault is about.
#[derive(PartialEq, Eq, Hash)]
enum Place {
    Telegram,
    Bot(i64),
    Chat(BotChat),
}

/// Pings a healthchecks.io address: the address itself when all is well and `/1` under it for a
/// fault. A fault first seen at this check is often gone by the next, so it goes to `/log`, which
/// records it and neither raises the alarm nor counts as being well.
pub struct Heartbeat {
    delivery: Delivery,
    client: reqwest::Client,
    url: String,
    /// Where the last check found a fault.
    last: HashSet<Place>,
}

impl Heartbeat {
    pub fn new(delivery: Delivery, url: &str) -> anyhow::Result<Self> {
        let client = reqwest::Client::builder().timeout(PING_TIMEOUT).build()?;
        Ok(Self { delivery, client, url: url.trim_end_matches('/').to_owned(), last: HashSet::new() })
    }

    /// Runs until the database fails.
    pub async fn run(mut self) -> Result<(), StoreError> {
        loop {
            self.beat().await?;
            tokio::time::sleep(INTERVAL).await;
        }
    }

    async fn beat(&mut self) -> Result<(), StoreError> {
        let faults = self.faults().await?;
        let lasting = faults.iter().any(|(place, _)| self.last.contains(place));
        let (path, report) = if faults.is_empty() {
            ("", "ok".to_owned())
        } else {
            (if lasting { "/1" } else { "/log" }, faults.iter().map(|(_, fault)| fault.as_str()).collect::<Vec<_>>().join("\n"))
        };
        self.last = faults.into_iter().map(|(place, _)| place).collect();
        let answer =
            self.client.post(format!("{}{path}", self.url)).body(report).send().await.and_then(reqwest::Response::error_for_status);
        // Only a note: an unsent ping is itself what the monitor reports. The address is a secret,
        // and the error's text would repeat it.
        if let Err(error) = answer {
            tracing::warn!("heartbeat not sent: {}", error.without_url());
        }
        Ok(())
    }

    async fn faults(&self) -> Result<Vec<(Place, String)>, StoreError> {
        let mut faults = Vec::new();
        let bots = self.delivery.store.bots()?;
        for (id, token) in &bots {
            if let Err(error) = self.delivery.telegram.bot(token).identity().await {
                faults.push((Place::Bot(*id), format!("bot {id}: {error}")));
            }
        }
        // With no bot registered, a refusal still shows that Telegram can be reached.
        if bots.is_empty()
            && let Err(error) = self.delivery.telegram.bot("0:none").identity().await
            && !matches!(error, CallError::NoAccess { .. })
        {
            faults.push((Place::Telegram, format!("Telegram: {error}")));
        }
        let failing = self.delivery.problems.current();
        faults.extend(failing.into_iter().map(|(chat, problem)| (Place::Chat(chat), format!("chat {}: {problem}", chat.chat_id))));
        Ok(faults)
    }
}
