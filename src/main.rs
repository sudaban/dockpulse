mod config;
mod error;
mod storage;

use std::process::ExitCode;

use tracing_subscriber::EnvFilter;

use crate::{config::Config, error::AppError, storage::Storage};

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
    tracing::info!(?config, "configuration loaded");
    Storage::open(&config.db_path)?;
    Ok(())
}
