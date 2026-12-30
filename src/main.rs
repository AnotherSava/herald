use std::path::Path;
use std::sync::Arc;

use anyhow::{Context, anyhow};
use tokio::sync::Notify;

use herald::api::router;
use herald::delivery::{Delivery, Problems};
use herald::heartbeat::Heartbeat;
use herald::now_ms;
use herald::store::Store;
use herald::telegram::{API, Telegram};

fn optional(name: &str) -> Option<String> {
    std::env::var(name).ok().filter(|value| !value.is_empty())
}

fn required(name: &str) -> anyhow::Result<String> {
    optional(name).with_context(|| format!("{name} is not set"))
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let filter = tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into());
    tracing_subscriber::fmt().with_env_filter(filter).init();

    let store = Arc::new(Store::open(Path::new(&required("HERALD_DATABASE")?))?);
    store.start(now_ms()).map_err(|error| anyhow!("{error:?}"))?;
    let delivery = Delivery {
        store,
        telegram: Arc::new(Telegram::new(API)?),
        problems: Arc::new(Problems::default()),
        changed: Arc::new(Notify::new()),
    };
    let listener = tokio::net::TcpListener::bind(required("HERALD_LISTEN")?).await.context("cannot listen on HERALD_LISTEN")?;
    tracing::info!("listening on {}", listener.local_addr()?);
    let api = router(delivery.clone());
    let heartbeat = optional("HERALD_HEARTBEAT_URL").map(|url| Heartbeat::new(delivery.clone(), &url)).transpose()?;
    if heartbeat.is_none() {
        tracing::warn!("HERALD_HEARTBEAT_URL is not set: nothing will notice if this service stops");
    }
    tokio::select! {
        served = async { axum::serve(listener, api).await } => served.context("the HTTP server stopped"),
        // A service that takes requests and delivers nothing looks healthy, so it stops instead.
        ended = delivery.run() => ended,
        Some(ended) = async { Some(heartbeat?.run().await) } => ended.map_err(|error| anyhow!("{error:?}")),
        () = stop_requested() => Ok(()),
    }
}

async fn stop_requested() {
    let interrupt = async { tokio::signal::ctrl_c().await.expect("cannot listen for Ctrl-C") };
    #[cfg(unix)]
    {
        let mut terminate = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()).expect("cannot listen for SIGTERM");
        tokio::select! {
            () = interrupt => {}
            _ = terminate.recv() => {}
        }
    }
    #[cfg(not(unix))]
    interrupt.await;
}
