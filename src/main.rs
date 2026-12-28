mod api;
mod collector;
mod config;
mod detector;
mod error;
mod storage;
mod ui;

use std::{
    net::{Ipv4Addr, SocketAddr},
    process::ExitCode,
    sync::{Arc, atomic::AtomicI64},
};

use tokio::{
    net::TcpListener,
    signal::unix::{SignalKind, signal},
    sync::{broadcast, watch},
};
use tracing_subscriber::EnvFilter;

use crate::{
    api::ApiState, collector::Collector, config::Config, error::AppError, storage::Storage,
};

const ROUND_BUFFER: usize = 16;
const ANOMALY_BUFFER: usize = 256;

#[tokio::main]
async fn main() -> ExitCode {
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    tracing_subscriber::fmt().with_env_filter(filter).init();
    match run().await {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            tracing::error!(%error, "dockpulse stopped");
            ExitCode::FAILURE
        }
    }
}

async fn run() -> Result<(), AppError> {
    let config = Config::from_env()?;
    let storage = Storage::open(&config.db_path)?;
    let (rounds, _) = broadcast::channel(ROUND_BUFFER);
    let (anomalies, _) = broadcast::channel(ANOMALY_BUFFER);
    let (shutdown_sender, shutdown) = watch::channel(false);
    let last_collection = Arc::new(AtomicI64::new(0));

    let collector = Collector::connect(
        storage.clone(),
        rounds.clone(),
        anomalies.clone(),
        Arc::clone(&last_collection),
    )
    .await?;
    let listener =
        TcpListener::bind(SocketAddr::from((Ipv4Addr::UNSPECIFIED, config.port))).await?;
    let mut interrupt = signal(SignalKind::interrupt())?;
    let mut terminate = signal(SignalKind::terminate())?;

    let collector_task = tokio::spawn(collector.run(config.poll_interval, shutdown.clone()));
    let retention_task = tokio::spawn(storage::run_retention(
        storage.clone(),
        config.retention,
        shutdown.clone(),
    ));

    let app = api::router(ApiState {
        storage,
        rounds,
        anomalies,
        last_collection,
        poll_interval: config.poll_interval,
        shutdown,
    })
    .merge(ui::router());
    tracing::info!(port = config.port, db_path = %config.db_path.display(), "dockpulse started");
    axum::serve(listener, app)
        .with_graceful_shutdown(async move {
            tokio::select! {
                _ = interrupt.recv() => {}
                _ = terminate.recv() => {}
            }
            tracing::info!("shutting down");
            shutdown_sender.send_replace(true);
        })
        .await?;

    collector_task.await?;
    retention_task.await?;
    Ok(())
}
