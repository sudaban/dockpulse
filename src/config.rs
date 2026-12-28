use std::{env, ops::RangeInclusive, path::PathBuf, time::Duration};

use crate::{error::AppError, notifier::Webhook};

const DEFAULT_PORT: u64 = 8080;
const DEFAULT_DB_PATH: &str = "/data/dockpulse.db";
const DEFAULT_POLL_INTERVAL_SECS: u64 = 5;
const DEFAULT_RETENTION_DAYS: u64 = 7;
const SECONDS_PER_DAY: u64 = 86_400;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Config {
    pub port: u16,
    pub db_path: PathBuf,
    pub poll_interval: Duration,
    pub retention: Duration,
    pub webhook: Option<Webhook>,
}

impl Config {
    pub fn from_env() -> Result<Self, AppError> {
        Self::from_lookup(|name| env::var(name).ok())
    }

    fn from_lookup(lookup: impl Fn(&str) -> Option<String>) -> Result<Self, AppError> {
        let port = parse_number(&lookup, "DOCKPULSE_PORT", DEFAULT_PORT, 1..=65_535)?;
        let poll_interval_secs = parse_number(
            &lookup,
            "DOCKPULSE_POLL_INTERVAL_SECS",
            DEFAULT_POLL_INTERVAL_SECS,
            1..=SECONDS_PER_DAY,
        )?;
        let retention_days = parse_number(
            &lookup,
            "DOCKPULSE_RETENTION_DAYS",
            DEFAULT_RETENTION_DAYS,
            1..=36_500,
        )?;
        let db_path = lookup("DOCKPULSE_DB_PATH")
            .filter(|path| !path.trim().is_empty())
            .unwrap_or_else(|| DEFAULT_DB_PATH.to_owned());
        let webhook = lookup("DOCKPULSE_WEBHOOK_URL")
            .filter(|address| !address.trim().is_empty())
            .map(|address| Webhook::parse(address.trim()))
            .transpose()
            .map_err(|problem| AppError::Config(format!("DOCKPULSE_WEBHOOK_URL {problem}")))?;

        Ok(Self {
            port: port as u16,
            db_path: PathBuf::from(db_path),
            poll_interval: Duration::from_secs(poll_interval_secs),
            retention: Duration::from_secs(retention_days * SECONDS_PER_DAY),
            webhook,
        })
    }
}

fn parse_number(
    lookup: &impl Fn(&str) -> Option<String>,
    name: &str,
    default: u64,
    allowed: RangeInclusive<u64>,
) -> Result<u64, AppError> {
    let Some(raw) = lookup(name).filter(|value| !value.trim().is_empty()) else {
        return Ok(default);
    };
    raw.trim()
        .parse()
        .ok()
        .filter(|value| allowed.contains(value))
        .ok_or_else(|| {
            AppError::Config(format!(
                "{name} must be an integer between {} and {}, got {raw:?}",
                allowed.start(),
                allowed.end()
            ))
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn config_with(name: &'static str, value: &'static str) -> Result<Config, AppError> {
        Config::from_lookup(|requested| (requested == name).then(|| value.to_owned()))
    }

    #[test]
    fn uses_defaults_without_environment() {
        let config = Config::from_lookup(|_| None).unwrap();
        assert_eq!(config.port, 8080);
        assert_eq!(config.db_path, PathBuf::from("/data/dockpulse.db"));
        assert_eq!(config.poll_interval, Duration::from_secs(5));
        assert_eq!(config.retention, Duration::from_secs(7 * 86_400));
        assert_eq!(config.webhook, None);
    }

    #[test]
    fn reads_overrides_and_ignores_blank_values() {
        assert_eq!(config_with("DOCKPULSE_PORT", " 9000 ").unwrap().port, 9000);
        assert_eq!(config_with("DOCKPULSE_PORT", "").unwrap().port, 8080);
    }

    #[test]
    fn webhook_errors_do_not_reveal_the_address() {
        assert!(
            config_with("DOCKPULSE_WEBHOOK_URL", "")
                .unwrap()
                .webhook
                .is_none()
        );
        let error = config_with("DOCKPULSE_WEBHOOK_URL", "htps://example.org/secret").unwrap_err();
        assert!(error.to_string().contains("DOCKPULSE_WEBHOOK_URL"));
        assert!(!error.to_string().contains("secret"));
    }

    #[test]
    fn rejects_invalid_values() {
        assert!(config_with("DOCKPULSE_PORT", "70000").is_err());
        assert!(config_with("DOCKPULSE_PORT", "0").is_err());
        assert!(config_with("DOCKPULSE_POLL_INTERVAL_SECS", "0").is_err());
        assert!(config_with("DOCKPULSE_RETENTION_DAYS", "week").is_err());
    }
}
