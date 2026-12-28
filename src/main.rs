mod api;
mod collector;
mod config;
mod detector;
mod error;
mod notifier;
mod storage;
mod ui;

use std::{
    env,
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
    api::ApiState, collector::Collector, config::Config, error::AppError, notifier::Notifier,
    storage::Storage,
};

const SECRET_SAFE_DIRECTIVE: &str = "bollard=info";
const ROUND_BUFFER: usize = 16;
const ANOMALY_BUFFER: usize = 256;

#[tokio::main]
async fn main() -> ExitCode {
    let filter = log_filter(env::var(EnvFilter::DEFAULT_ENV).ok().as_deref());
    tracing_subscriber::fmt().with_env_filter(filter).init();
    match run().await {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            tracing::error!(%error, "dockpulse stopped");
            ExitCode::FAILURE
        }
    }
}

fn log_filter(requested: Option<&str>) -> EnvFilter {
    let directives = requested
        .filter(|directives| !directives.trim().is_empty())
        .unwrap_or("info");
    EnvFilter::new(format!("{directives},{SECRET_SAFE_DIRECTIVE}"))
}

async fn run() -> Result<(), AppError> {
    let config = Config::from_env()?;
    let storage = Storage::open(&config.db_path)?;
    let (rounds, _) = broadcast::channel(ROUND_BUFFER);
    let (anomalies, _) = broadcast::channel(ANOMALY_BUFFER);
    let (shutdown_sender, shutdown) = watch::channel(false);
    let last_collection = Arc::new(AtomicI64::new(0));

    let collector = Collector::connect(
        &config.docker_host,
        storage.clone(),
        rounds.clone(),
        anomalies.clone(),
        Arc::clone(&last_collection),
    )
    .await?;
    let notifier = config
        .webhook
        .map(|webhook| Notifier::new(webhook, anomalies.subscribe()))
        .transpose()?;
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

    let notifier_task = notifier.map(|notifier| tokio::spawn(notifier.run(shutdown.clone())));

    let app = api::router(ApiState {
        storage,
        rounds,
        anomalies,
        last_collection,
        poll_interval: config.poll_interval,
        shutdown,
    })
    .merge(ui::router());
    tracing::info!(port = config.port, db_path = %config.db_path.display(), docker_host = %config.docker_host, "dockpulse started");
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
    if let Some(task) = notifier_task {
        task.await?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn docker_client_never_logs_container_environments() {
        for requested in [None, Some(""), Some("debug"), Some("trace,bollard=trace")] {
            let filter = log_filter(requested).to_string();
            assert!(filter.contains("bollard=info"), "{filter}");
            assert!(!filter.contains("bollard=trace"), "{filter}");
        }
    }
}
