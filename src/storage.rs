use std::{
    fs,
    path::Path,
    sync::{Arc, Mutex, PoisonError},
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use rusqlite::{
    Connection, OptionalExtension, Row, Transaction, params,
    types::{FromSql, FromSqlError, FromSqlResult, ValueRef},
};
use serde::Serialize;
use tokio::{sync::watch, time};

use crate::error::AppError;

const REMOVED_STATE: &str = "removed";
const RETENTION_CHECK_INTERVAL: Duration = Duration::from_secs(3_600);
const BUSY_TIMEOUT: Duration = Duration::from_secs(5);
const MIGRATIONS: [&str; 2] = [
    "
CREATE TABLE IF NOT EXISTS containers (
  id INTEGER PRIMARY KEY,
  docker_id TEXT NOT NULL UNIQUE,
  name TEXT NOT NULL,
  image TEXT NOT NULL,
  state TEXT NOT NULL,
  restart_count INTEGER NOT NULL DEFAULT 0,
  first_seen_at INTEGER NOT NULL,
  last_seen_at INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS metrics (
  container_id INTEGER NOT NULL REFERENCES containers(id) ON DELETE CASCADE,
  collected_at INTEGER NOT NULL,
  cpu_percent REAL,
  memory_usage_bytes INTEGER NOT NULL,
  memory_limit_bytes INTEGER NOT NULL,
  network_rx_bytes INTEGER NOT NULL,
  network_tx_bytes INTEGER NOT NULL,
  restart_count INTEGER NOT NULL,
  PRIMARY KEY (container_id, collected_at)
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS idx_metrics_collected_at ON metrics(collected_at);
",
    "
CREATE TABLE anomalies (
  id INTEGER PRIMARY KEY,
  container_id INTEGER NOT NULL REFERENCES containers(id) ON DELETE CASCADE,
  kind TEXT NOT NULL,
  severity TEXT NOT NULL,
  message TEXT NOT NULL,
  observed_value REAL,
  threshold_value REAL,
  started_at INTEGER NOT NULL,
  resolved_at INTEGER
);
CREATE UNIQUE INDEX idx_anomalies_open
  ON anomalies(container_id, kind) WHERE resolved_at IS NULL;
CREATE INDEX idx_anomalies_started_at ON anomalies(started_at);
",
];

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct ContainerRecord {
    pub id: String,
    pub name: String,
    pub image: String,
    pub state: String,
    pub restart_count: i64,
    pub first_seen_at: i64,
    pub last_seen_at: i64,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct MetricSample {
    pub collected_at: i64,
    pub cpu_percent: Option<f64>,
    pub memory_usage_bytes: i64,
    pub memory_limit_bytes: i64,
    pub network_rx_bytes: i64,
    pub network_tx_bytes: i64,
    pub restart_count: i64,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct ContainerSnapshot {
    pub id: String,
    pub name: String,
    pub image: String,
    pub state: String,
    pub restart_count: Option<i64>,
    pub metrics: Option<MetricSample>,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct CollectionRound {
    pub collected_at: i64,
    pub containers: Vec<ContainerSnapshot>,
}

#[derive(Debug, Clone, Copy)]
pub struct TimeRange {
    pub from: i64,
    pub to: i64,
    pub limit: u32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum AnomalyKind {
    MemoryNearLimit,
    CpuSpike,
    MemorySpike,
    RestartLoop,
    UnexpectedExit,
}

impl AnomalyKind {
    const ALL: [Self; 5] = [
        Self::MemoryNearLimit,
        Self::CpuSpike,
        Self::MemorySpike,
        Self::RestartLoop,
        Self::UnexpectedExit,
    ];

    pub fn as_str(self) -> &'static str {
        match self {
            Self::MemoryNearLimit => "memory_near_limit",
            Self::CpuSpike => "cpu_spike",
            Self::MemorySpike => "memory_spike",
            Self::RestartLoop => "restart_loop",
            Self::UnexpectedExit => "unexpected_exit",
        }
    }

    pub fn severity(self) -> &'static str {
        match self {
            Self::CpuSpike | Self::MemorySpike => "warning",
            Self::MemoryNearLimit | Self::RestartLoop | Self::UnexpectedExit => "critical",
        }
    }
}

impl FromSql for AnomalyKind {
    fn column_result(value: ValueRef<'_>) -> FromSqlResult<Self> {
        let name = value.as_str()?;
        Self::ALL
            .into_iter()
            .find(|kind| kind.as_str() == name)
            .ok_or(FromSqlError::InvalidType)
    }
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct AnomalyRecord {
    pub id: i64,
    pub container_id: String,
    pub container_name: String,
    pub kind: AnomalyKind,
    pub severity: String,
    pub message: String,
    pub observed_value: Option<f64>,
    pub threshold_value: Option<f64>,
    pub started_at: i64,
    pub resolved_at: Option<i64>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct AnomalyChange {
    pub container_id: String,
    pub kind: AnomalyKind,
    pub action: AnomalyAction,
}

#[derive(Debug, Clone, PartialEq)]
pub enum AnomalyAction {
    Open {
        message: String,
        observed_value: f64,
        threshold_value: Option<f64>,
        started_at: i64,
    },
    RaisePeak {
        message: String,
        observed_value: f64,
    },
    Resolve {
        resolved_at: i64,
    },
}

#[derive(Debug, Clone, Default)]
pub struct AnomalyFilter {
    pub container_id: Option<String>,
    pub is_open: Option<bool>,
}

#[derive(Debug, Clone)]
pub struct ContainerHistory {
    pub container_id: String,
    pub state: String,
    pub samples: Vec<MetricSample>,
    pub open_anomalies: Vec<AnomalyRecord>,
}

#[derive(Clone)]
pub struct Storage {
    connection: Arc<Mutex<Connection>>,
}

impl Storage {
    pub fn open(path: &Path) -> Result<Self, AppError> {
        if let Some(parent) = path.parent().filter(|dir| !dir.as_os_str().is_empty()) {
            fs::create_dir_all(parent)?;
        }
        Self::initialize(Connection::open(path)?)
    }

    #[cfg(test)]
    pub fn open_in_memory() -> Result<Self, AppError> {
        Self::initialize(Connection::open_in_memory()?)
    }

    fn initialize(mut connection: Connection) -> Result<Self, AppError> {
        connection.busy_timeout(BUSY_TIMEOUT)?;
        connection.pragma_update(None, "journal_mode", "WAL")?;
        connection.pragma_update(None, "synchronous", "NORMAL")?;
        connection.pragma_update(None, "foreign_keys", true)?;
        migrate(&mut connection)?;
        Ok(Self {
            connection: Arc::new(Mutex::new(connection)),
        })
    }

    async fn run<T, F>(&self, operation: F) -> Result<T, AppError>
    where
        T: Send + 'static,
        F: FnOnce(&mut Connection) -> rusqlite::Result<T> + Send + 'static,
    {
        let connection = Arc::clone(&self.connection);
        let result = tokio::task::spawn_blocking(move || {
            let mut guard = connection.lock().unwrap_or_else(PoisonError::into_inner);
            operation(&mut guard)
        })
        .await?;
        Ok(result?)
    }

    pub async fn ping(&self) -> Result<(), AppError> {
        self.run(|connection| connection.query_row("SELECT 1", params![], |_| Ok(())))
            .await
    }

    pub async fn record_round(
        &self,
        round: Arc<CollectionRound>,
        changes: Vec<AnomalyChange>,
    ) -> Result<Vec<AnomalyRecord>, AppError> {
        self.run(move |connection| {
            let transaction = connection.transaction()?;
            insert_round(&transaction, &round)?;
            let transitions = apply_anomaly_changes(&transaction, &changes)?;
            transaction.commit()?;
            Ok(transitions)
        })
        .await
    }

    pub async fn list_anomalies(
        &self,
        filter: AnomalyFilter,
        range: TimeRange,
    ) -> Result<Option<Vec<AnomalyRecord>>, AppError> {
        self.run(move |connection| {
            let container_id = match &filter.container_id {
                Some(docker_id) => match find_container_id(connection, docker_id)? {
                    Some(container_id) => Some(container_id),
                    None => return Ok(None),
                },
                None => None,
            };
            connection
                .prepare_cached(
                    "SELECT a.id, c.docker_id, c.name, a.kind, a.severity, a.message,
                            a.observed_value, a.threshold_value, a.started_at, a.resolved_at
                     FROM anomalies a JOIN containers c ON c.id = a.container_id
                     WHERE (?1 IS NULL OR a.container_id = ?1)
                       AND (?2 IS NULL OR (a.resolved_at IS NULL) = ?2)
                       AND a.started_at BETWEEN ?3 AND ?4
                     ORDER BY a.started_at DESC, a.id DESC LIMIT ?5",
                )?
                .query_map(
                    params![
                        container_id,
                        filter.is_open,
                        range.from,
                        range.to,
                        range.limit
                    ],
                    read_anomaly,
                )?
                .collect::<rusqlite::Result<Vec<_>>>()
                .map(Some)
        })
        .await
    }

    pub async fn load_history(&self, since: i64) -> Result<Vec<ContainerHistory>, AppError> {
        self.run(move |connection| {
            let containers = connection
                .prepare("SELECT id, docker_id, state FROM containers WHERE state <> ?1")?
                .query_map(params![REMOVED_STATE], |row| {
                    Ok((row.get(0)?, row.get(1)?, row.get(2)?))
                })?
                .collect::<rusqlite::Result<Vec<(i64, String, String)>>>()?;
            containers
                .into_iter()
                .map(|(id, container_id, state)| {
                    Ok(ContainerHistory {
                        container_id,
                        state,
                        samples: load_samples_since(connection, id, since)?,
                        open_anomalies: load_open_anomalies(connection, id)?,
                    })
                })
                .collect()
        })
        .await
    }

    pub async fn list_containers(&self) -> Result<Vec<ContainerRecord>, AppError> {
        self.run(|connection| {
            connection
                .prepare_cached(
                    "SELECT docker_id, name, image, state, restart_count, first_seen_at, last_seen_at
                     FROM containers ORDER BY name, docker_id",
                )?
                .query_map(params![], read_container)?
                .collect()
        })
        .await
    }

    pub async fn find_metrics(
        &self,
        docker_id: String,
        range: TimeRange,
    ) -> Result<Option<Vec<MetricSample>>, AppError> {
        self.run(move |connection| {
            let Some(container_id) = find_container_id(connection, &docker_id)? else {
                return Ok(None);
            };
            let mut samples = connection
                .prepare_cached(
                    "SELECT collected_at, cpu_percent, memory_usage_bytes, memory_limit_bytes,
                            network_rx_bytes, network_tx_bytes, restart_count
                     FROM metrics
                     WHERE container_id = ?1 AND collected_at BETWEEN ?2 AND ?3
                     ORDER BY collected_at DESC LIMIT ?4",
                )?
                .query_map(
                    params![container_id, range.from, range.to, range.limit],
                    read_sample,
                )?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            samples.reverse();
            Ok(Some(samples))
        })
        .await
    }

    pub async fn purge_before(&self, cutoff: i64) -> Result<usize, AppError> {
        self.run(move |connection| {
            let transaction = connection.transaction()?;
            let deleted = transaction.execute(
                "DELETE FROM metrics WHERE collected_at < ?1",
                params![cutoff],
            )?;
            transaction.execute(
                "DELETE FROM anomalies WHERE resolved_at < ?1",
                params![cutoff],
            )?;
            transaction.execute(
                "DELETE FROM containers WHERE last_seen_at < ?1",
                params![cutoff],
            )?;
            transaction.commit()?;
            Ok(deleted)
        })
        .await
    }
}

pub fn now_millis() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |elapsed| elapsed.as_millis() as i64)
}

pub async fn run_retention(
    storage: Storage,
    retention: Duration,
    mut shutdown: watch::Receiver<bool>,
) {
    let mut ticker = time::interval(RETENTION_CHECK_INTERVAL);
    loop {
        tokio::select! {
            _ = shutdown.wait_for(|stopping| *stopping) => return,
            _ = ticker.tick() => {}
        }
        let cutoff = now_millis() - retention.as_millis() as i64;
        match storage.purge_before(cutoff).await {
            Ok(0) => {}
            Ok(deleted) => tracing::info!(deleted, "expired metrics removed"),
            Err(error) => tracing::warn!(%error, "retention cleanup failed"),
        }
    }
}

fn migrate(connection: &mut Connection) -> Result<(), AppError> {
    let supported = MIGRATIONS.len() as u32;
    let current: u32 = connection.pragma_query_value(None, "user_version", |row| row.get(0))?;
    if current > supported {
        return Err(AppError::UnsupportedSchema {
            found: current,
            supported,
        });
    }
    for (version, migration) in (1_u32..).zip(MIGRATIONS) {
        if version <= current {
            continue;
        }
        let transaction = connection.transaction()?;
        transaction.execute_batch(migration)?;
        transaction.pragma_update(None, "user_version", version)?;
        transaction.commit()?;
    }
    Ok(())
}

fn insert_round(transaction: &Transaction<'_>, round: &CollectionRound) -> rusqlite::Result<()> {
    let mut upsert_container = transaction.prepare_cached(
        "INSERT INTO containers
               (docker_id, name, image, state, restart_count, first_seen_at, last_seen_at)
             VALUES (?1, ?2, ?3, ?4, COALESCE(?5, 0), ?6, ?6)
             ON CONFLICT(docker_id) DO UPDATE SET
               name = excluded.name,
               image = excluded.image,
               state = excluded.state,
               restart_count = COALESCE(?5, restart_count),
               last_seen_at = excluded.last_seen_at
             RETURNING id",
    )?;
    let mut insert_metric = transaction.prepare_cached(
        "INSERT OR REPLACE INTO metrics
               (container_id, collected_at, cpu_percent, memory_usage_bytes, memory_limit_bytes,
                network_rx_bytes, network_tx_bytes, restart_count)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
    )?;
    for container in &round.containers {
        let container_id: i64 = upsert_container.query_row(
            params![
                container.id,
                container.name,
                container.image,
                container.state,
                container.restart_count,
                round.collected_at
            ],
            |row| row.get(0),
        )?;
        if let Some(sample) = &container.metrics {
            insert_metric.execute(params![
                container_id,
                sample.collected_at,
                sample.cpu_percent,
                sample.memory_usage_bytes,
                sample.memory_limit_bytes,
                sample.network_rx_bytes,
                sample.network_tx_bytes,
                sample.restart_count
            ])?;
        }
    }
    transaction.execute(
        "UPDATE containers SET state = ?1 WHERE last_seen_at <> ?2 AND state <> ?1",
        params![REMOVED_STATE, round.collected_at],
    )?;
    Ok(())
}

fn apply_anomaly_changes(
    transaction: &Transaction<'_>,
    changes: &[AnomalyChange],
) -> rusqlite::Result<Vec<AnomalyRecord>> {
    let mut transitions = Vec::new();
    for change in changes {
        let Some(container_id) = find_container_id(transaction, &change.container_id)? else {
            continue;
        };
        let changed_id = apply_anomaly_change(transaction, container_id, change)?;
        if let Some(id) = changed_id {
            transitions.push(load_anomaly(transaction, id)?);
        }
    }
    Ok(transitions)
}

fn apply_anomaly_change(
    transaction: &Transaction<'_>,
    container_id: i64,
    change: &AnomalyChange,
) -> rusqlite::Result<Option<i64>> {
    let kind = change.kind.as_str();
    match &change.action {
        AnomalyAction::Open {
            message,
            observed_value,
            threshold_value,
            started_at,
        } => transaction
            .prepare_cached(
                "INSERT INTO anomalies
                   (container_id, kind, severity, message, observed_value, threshold_value, started_at)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
                 ON CONFLICT(container_id, kind) WHERE resolved_at IS NULL DO NOTHING
                 RETURNING id",
            )?
            .query_row(
                params![
                    container_id,
                    kind,
                    change.kind.severity(),
                    message,
                    observed_value,
                    threshold_value,
                    started_at
                ],
                |row| row.get(0),
            )
            .optional(),
        AnomalyAction::RaisePeak {
            message,
            observed_value,
        } => {
            transaction
                .prepare_cached(
                    "UPDATE anomalies SET message = ?3, observed_value = ?4
                     WHERE container_id = ?1 AND kind = ?2 AND resolved_at IS NULL",
                )?
                .execute(params![container_id, kind, message, observed_value])?;
            Ok(None)
        }
        AnomalyAction::Resolve { resolved_at } => transaction
            .prepare_cached(
                "UPDATE anomalies SET resolved_at = ?3
                 WHERE container_id = ?1 AND kind = ?2 AND resolved_at IS NULL
                 RETURNING id",
            )?
            .query_row(params![container_id, kind, resolved_at], |row| row.get(0))
            .optional(),
    }
}

fn load_anomaly(connection: &Connection, id: i64) -> rusqlite::Result<AnomalyRecord> {
    connection
        .prepare_cached(
            "SELECT a.id, c.docker_id, c.name, a.kind, a.severity, a.message,
                    a.observed_value, a.threshold_value, a.started_at, a.resolved_at
             FROM anomalies a JOIN containers c ON c.id = a.container_id
             WHERE a.id = ?1",
        )?
        .query_row(params![id], read_anomaly)
}

fn load_open_anomalies(
    connection: &Connection,
    container_id: i64,
) -> rusqlite::Result<Vec<AnomalyRecord>> {
    connection
        .prepare_cached(
            "SELECT a.id, c.docker_id, c.name, a.kind, a.severity, a.message,
                    a.observed_value, a.threshold_value, a.started_at, a.resolved_at
             FROM anomalies a JOIN containers c ON c.id = a.container_id
             WHERE a.container_id = ?1 AND a.resolved_at IS NULL",
        )?
        .query_map(params![container_id], read_anomaly)?
        .collect()
}

fn load_samples_since(
    connection: &Connection,
    container_id: i64,
    since: i64,
) -> rusqlite::Result<Vec<MetricSample>> {
    connection
        .prepare_cached(
            "SELECT collected_at, cpu_percent, memory_usage_bytes, memory_limit_bytes,
                    network_rx_bytes, network_tx_bytes, restart_count
             FROM metrics WHERE container_id = ?1 AND collected_at >= ?2
             ORDER BY collected_at",
        )?
        .query_map(params![container_id, since], read_sample)?
        .collect()
}

fn find_container_id(connection: &Connection, docker_id: &str) -> rusqlite::Result<Option<i64>> {
    connection
        .prepare_cached(
            "SELECT id FROM containers
             WHERE docker_id = ?1
                OR (length(?1) >= 12 AND substr(docker_id, 1, length(?1)) = ?1)
             LIMIT 1",
        )?
        .query_row(params![docker_id], |row| row.get(0))
        .optional()
}

fn read_container(row: &Row<'_>) -> rusqlite::Result<ContainerRecord> {
    Ok(ContainerRecord {
        id: row.get(0)?,
        name: row.get(1)?,
        image: row.get(2)?,
        state: row.get(3)?,
        restart_count: row.get(4)?,
        first_seen_at: row.get(5)?,
        last_seen_at: row.get(6)?,
    })
}

fn read_sample(row: &Row<'_>) -> rusqlite::Result<MetricSample> {
    Ok(MetricSample {
        collected_at: row.get(0)?,
        cpu_percent: row.get(1)?,
        memory_usage_bytes: row.get(2)?,
        memory_limit_bytes: row.get(3)?,
        network_rx_bytes: row.get(4)?,
        network_tx_bytes: row.get(5)?,
        restart_count: row.get(6)?,
    })
}

fn read_anomaly(row: &Row<'_>) -> rusqlite::Result<AnomalyRecord> {
    Ok(AnomalyRecord {
        id: row.get(0)?,
        container_id: row.get(1)?,
        container_name: row.get(2)?,
        kind: row.get(3)?,
        severity: row.get(4)?,
        message: row.get(5)?,
        observed_value: row.get(6)?,
        threshold_value: row.get(7)?,
        started_at: row.get(8)?,
        resolved_at: row.get(9)?,
    })
}

#[cfg(test)]
pub mod tests {
    use super::*;

    pub const CONTAINER_ID: &str = "0123456789abcdef0123456789abcdef";

    pub fn round_at(collected_at: i64) -> Arc<CollectionRound> {
        Arc::new(CollectionRound {
            collected_at,
            containers: vec![ContainerSnapshot {
                id: CONTAINER_ID.into(),
                name: "web".into(),
                image: "nginx".into(),
                state: "running".into(),
                restart_count: Some(2),
                metrics: Some(MetricSample {
                    collected_at,
                    cpu_percent: Some(1.5),
                    memory_usage_bytes: 100,
                    memory_limit_bytes: 200,
                    network_rx_bytes: 10,
                    network_tx_bytes: 20,
                    restart_count: 2,
                }),
            }],
        })
    }

    fn range(from: i64, to: i64, limit: u32) -> TimeRange {
        TimeRange { from, to, limit }
    }

    async fn timestamps(storage: &Storage, id: &str, range: TimeRange) -> Option<Vec<i64>> {
        let samples = storage.find_metrics(id.into(), range).await.unwrap()?;
        Some(samples.iter().map(|sample| sample.collected_at).collect())
    }

    #[tokio::test]
    async fn returns_latest_samples_in_chronological_order() {
        let storage = Storage::open_in_memory().unwrap();
        for collected_at in [1, 2, 3, 4] {
            storage
                .record_round(round_at(collected_at), vec![])
                .await
                .unwrap();
        }
        let all = range(0, i64::MAX, 2);
        assert_eq!(
            timestamps(&storage, CONTAINER_ID, all).await,
            Some(vec![3, 4])
        );
        let bounded = range(2, 3, 10);
        assert_eq!(
            timestamps(&storage, &CONTAINER_ID[..12], bounded).await,
            Some(vec![2, 3])
        );
        assert_eq!(timestamps(&storage, "%", all).await, None);
        assert_eq!(timestamps(&storage, "' OR 1=1 --", all).await, None);
    }

    #[tokio::test]
    async fn keeps_restart_count_when_unknown_and_marks_missing_containers_removed() {
        let storage = Storage::open_in_memory().unwrap();
        storage.record_round(round_at(1), vec![]).await.unwrap();
        let mut unknown = (*round_at(2)).clone();
        unknown.containers[0].restart_count = None;
        unknown.containers[0].metrics = None;
        storage
            .record_round(Arc::new(unknown), vec![])
            .await
            .unwrap();
        let container = storage.list_containers().await.unwrap().remove(0);
        assert_eq!((container.first_seen_at, container.last_seen_at), (1, 2));
        assert_eq!(container.restart_count, 2);

        let empty = CollectionRound {
            collected_at: 3,
            containers: vec![],
        };
        storage.record_round(Arc::new(empty), vec![]).await.unwrap();
        assert_eq!(storage.list_containers().await.unwrap()[0].state, "removed");
    }

    #[tokio::test]
    async fn purges_expired_metrics_then_expired_containers() {
        let storage = Storage::open_in_memory().unwrap();
        storage.record_round(round_at(10), vec![]).await.unwrap();
        storage.record_round(round_at(20), vec![]).await.unwrap();
        assert_eq!(storage.purge_before(15).await.unwrap(), 1);
        assert_eq!(storage.list_containers().await.unwrap().len(), 1);
        assert_eq!(storage.purge_before(21).await.unwrap(), 1);
        assert!(storage.list_containers().await.unwrap().is_empty());
    }

    pub fn anomaly_change(action: AnomalyAction) -> AnomalyChange {
        AnomalyChange {
            container_id: CONTAINER_ID.into(),
            kind: AnomalyKind::CpuSpike,
            action,
        }
    }

    pub fn open_at(started_at: i64) -> AnomalyChange {
        anomaly_change(AnomalyAction::Open {
            message: "high".into(),
            observed_value: 90.0,
            threshold_value: Some(50.0),
            started_at,
        })
    }

    async fn anomalies(storage: &Storage, is_open: Option<bool>) -> Vec<AnomalyRecord> {
        let filter = AnomalyFilter {
            is_open,
            ..Default::default()
        };
        let all = range(0, i64::MAX, 10);
        storage.list_anomalies(filter, all).await.unwrap().unwrap()
    }

    #[tokio::test]
    async fn keeps_one_row_per_anomaly_from_open_to_resolve() {
        let storage = Storage::open_in_memory().unwrap();
        let opened = storage
            .record_round(round_at(10), vec![open_at(5)])
            .await
            .unwrap();
        assert_eq!((opened.len(), opened[0].resolved_at), (1, None));

        let peak = anomaly_change(AnomalyAction::RaisePeak {
            message: "higher".into(),
            observed_value: 95.0,
        });
        let repeated = storage
            .record_round(round_at(11), vec![open_at(6), peak])
            .await
            .unwrap();
        assert!(repeated.is_empty());
        let open = anomalies(&storage, Some(true)).await;
        assert_eq!((open.len(), open[0].observed_value), (1, Some(95.0)));
        assert_eq!(
            storage.load_history(11).await.unwrap()[0].open_anomalies,
            open
        );

        let resolve = anomaly_change(AnomalyAction::Resolve { resolved_at: 12 });
        let resolved = storage
            .record_round(round_at(12), vec![resolve])
            .await
            .unwrap();
        assert_eq!(resolved[0].resolved_at, Some(12));
        assert!(anomalies(&storage, Some(true)).await.is_empty());
        assert_eq!(anomalies(&storage, Some(false)).await, resolved);
    }

    #[tokio::test]
    async fn retention_keeps_open_anomalies() {
        let storage = Storage::open_in_memory().unwrap();
        storage
            .record_round(round_at(10), vec![open_at(5)])
            .await
            .unwrap();
        storage.purge_before(10).await.unwrap();
        assert_eq!(anomalies(&storage, None).await.len(), 1);
        let resolve = anomaly_change(AnomalyAction::Resolve { resolved_at: 11 });
        storage
            .record_round(round_at(20), vec![resolve])
            .await
            .unwrap();
        storage.purge_before(15).await.unwrap();
        assert!(anomalies(&storage, None).await.is_empty());
        assert_eq!(storage.list_containers().await.unwrap().len(), 1);
    }

    #[tokio::test]
    async fn upgrades_first_release_database_without_losing_data() {
        let connection = Connection::open_in_memory().unwrap();
        connection.execute_batch(MIGRATIONS[0]).unwrap();
        connection
            .execute(
                "INSERT INTO containers VALUES (1, ?1, 'web', 'nginx', 'running', 0, 1, 1)",
                params![CONTAINER_ID],
            )
            .unwrap();
        let storage = Storage::initialize(connection).unwrap();
        assert_eq!(storage.list_containers().await.unwrap().len(), 1);
        let opened = storage
            .record_round(round_at(2), vec![open_at(2)])
            .await
            .unwrap();
        assert_eq!(opened.len(), 1);
    }

    #[test]
    fn rejects_database_from_newer_release() {
        let connection = Connection::open_in_memory().unwrap();
        connection.pragma_update(None, "user_version", 99).unwrap();
        assert!(matches!(
            Storage::initialize(connection),
            Err(AppError::UnsupportedSchema { found: 99, .. })
        ));
    }
}
