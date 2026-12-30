use std::sync::{Arc, Mutex};

use axum::Router;
use axum::extract::State;
use serde_json::json;

use super::Heartbeat;
use crate::delivery::Delivery;
use crate::delivery::tests::{CHAT, Setup, new_database, note, serve};
use crate::store::Store;

/// The path and body of each call to the stand-in for the monitor.
type Pings = Arc<Mutex<Vec<(String, String)>>>;

#[tokio::test]
async fn the_heartbeat_reports_what_stops_delivery() {
    let mut s = Setup::new().await;
    let pings: Pings = Arc::default();
    let record = async |State(pings): State<Pings>, uri: axum::http::Uri, body: String| {
        pings.lock().unwrap().push((uri.path().to_owned(), body));
    };
    let monitor = serve(Router::new().fallback(record).with_state(pings.clone())).await;
    let mut heartbeat = Heartbeat::new(s.delivery.clone(), &format!("{monitor}/id")).unwrap();
    let last = || pings.lock().unwrap().last().unwrap().clone();

    heartbeat.beat().await.unwrap();
    assert_eq!(last(), ("/id".to_owned(), "ok".to_owned()));

    // One failure may pass by itself; one still there at the next check is a fault.
    s.fail(403, json!({"ok": false, "description": "Forbidden: bot was kicked"}));
    s.show(note("k", "text"));
    s.run(0).await;
    heartbeat.beat().await.unwrap();
    assert_eq!(last().0, "/id/log");
    heartbeat.beat().await.unwrap();
    assert_eq!(last(), ("/id/1".to_owned(), format!("chat {CHAT}: no access: Forbidden: bot was kicked")));
    s.run(5000).await;

    s.fake.lock().unwrap().token = "7:second".to_owned();
    heartbeat.beat().await.unwrap();
    assert_eq!(last().0, "/id/log");
    heartbeat.beat().await.unwrap();
    assert_eq!(last(), ("/id/1".to_owned(), "bot 7: no access: Unauthorized".to_owned()));

    // With nobody registered, reaching Telegram is all there is to check.
    let empty = Delivery { store: Arc::new(Store::open(&new_database()).unwrap()), problems: Arc::default(), ..s.delivery.clone() };
    Heartbeat::new(empty, &format!("{monitor}/id")).unwrap().beat().await.unwrap();
    assert_eq!(last().0, "/id");
}
