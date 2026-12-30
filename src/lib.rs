//! Shows a notification in Telegram and removes it once its sender says it no longer applies.
//!
//! A request changes only the database (`api`, `store`). One loop per bot and chat compares what the
//! database says should be shown with what was sent, and makes the next Telegram call (`delivery`).

pub mod api;
pub mod delivery;
pub mod heartbeat;
pub mod store;
pub mod telegram;

use sha2::{Digest, Sha256};

pub fn sha256_hex(bytes: &[u8]) -> String {
    Sha256::digest(bytes).iter().map(|byte| format!("{byte:02x}")).collect()
}

/// Milliseconds since the Unix epoch, the unit of every time in the database.
pub fn now_ms() -> i64 {
    let since_epoch = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH);
    since_epoch.expect("the clock is set before 1970").as_millis() as i64
}
