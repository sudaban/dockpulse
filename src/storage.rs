use std::{
    fs,
    path::Path,
    sync::{Arc, Mutex, PoisonError},
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use rusqlite::{Connection, OptionalExtension, Row, params};
use serde::Serialize;
use tokio::{sync::watch, time};

use crate::error::AppError;

const RETENTION_CHECK_INTERVAL: Duration = Duration::from_secs(3_600);
const BUSY_TIMEOUT: Duration = Duration::from_secs(5);
const SCHEMA: &str = "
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
";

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
pub struct MetricRange {
    pub from: i64,
    pub to: i64,
    pub limit: u32,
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

    fn initialize(connection: Connection) -> Result<Self, AppError> {
        connection.busy_timeout(BUSY_TIMEOUT)?;
        connection.pragma_update(None, "journal_mode", "WAL")?;
        connection.pragma_update(None, "synchronous", "NORMAL")?;
        connection.pragma_update(None, "foreign_keys", true)?;
        connection.execute_batch(SCHEMA)?;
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

    pub async fn record_round(&self, round: Arc<CollectionRound>) -> Result<(), AppError> {
        self.run(move |connection| insert_round(connection, &round))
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
        range: MetricRange,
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

fn insert_round(connection: &mut Connection, round: &CollectionRound) -> rusqlite::Result<()> {
    let transaction = connection.transaction()?;
    {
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
            params!["removed", round.collected_at],
        )?;
    }
    transaction.commit()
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

    fn range(from: i64, to: i64, limit: u32) -> MetricRange {
        MetricRange { from, to, limit }
    }

    async fn timestamps(storage: &Storage, id: &str, range: MetricRange) -> Option<Vec<i64>> {
        let samples = storage.find_metrics(id.into(), range).await.unwrap()?;
        Some(samples.iter().map(|sample| sample.collected_at).collect())
    }

    #[tokio::test]
    async fn returns_latest_samples_in_chronological_order() {
        let storage = Storage::open_in_memory().unwrap();
        for collected_at in [1, 2, 3, 4] {
            storage.record_round(round_at(collected_at)).await.unwrap();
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
        storage.record_round(round_at(1)).await.unwrap();
        let mut unknown = (*round_at(2)).clone();
        unknown.containers[0].restart_count = None;
        unknown.containers[0].metrics = None;
        storage.record_round(Arc::new(unknown)).await.unwrap();
        let container = storage.list_containers().await.unwrap().remove(0);
        assert_eq!((container.first_seen_at, container.last_seen_at), (1, 2));
        assert_eq!(container.restart_count, 2);

        let empty = CollectionRound {
            collected_at: 3,
            containers: vec![],
        };
        storage.record_round(Arc::new(empty)).await.unwrap();
        assert_eq!(storage.list_containers().await.unwrap()[0].state, "removed");
    }

    #[tokio::test]
    async fn purges_expired_metrics_then_expired_containers() {
        let storage = Storage::open_in_memory().unwrap();
        storage.record_round(round_at(10)).await.unwrap();
        storage.record_round(round_at(20)).await.unwrap();
        assert_eq!(storage.purge_before(15).await.unwrap(), 1);
        assert_eq!(storage.list_containers().await.unwrap().len(), 1);
        assert_eq!(storage.purge_before(21).await.unwrap(), 1);
        assert!(storage.list_containers().await.unwrap().is_empty());
    }
}
