use std::{
    collections::HashMap,
    error::Error,
    future::Future,
    sync::{
        Arc,
        atomic::{AtomicI64, Ordering},
    },
    time::Duration,
};

use bollard::{
    API_DEFAULT_VERSION, Docker,
    models::{
        ContainerInspectResponse, ContainerMemoryStats, ContainerStatsResponse, ContainerSummary,
    },
    query_parameters::{
        InspectContainerOptions, ListContainersOptionsBuilder, StatsOptionsBuilder,
    },
};
use futures_util::{StreamExt, stream};
use tokio::{
    sync::{broadcast, watch},
    time::{self, MissedTickBehavior},
};

use crate::{
    config::DockerHost,
    detector::{Detector, ExitStatus, HISTORY_WINDOW_MILLIS},
    error::AppError,
    storage::{
        AnomalyRecord, CollectionRound, ContainerSnapshot, MetricSample, Storage, now_millis,
    },
};

const DOCKER_TIMEOUT: Duration = Duration::from_secs(10);
const DOCKER_CLIENT_TIMEOUT_SECS: u64 = 60;
const CONCURRENT_CONTAINERS: usize = 8;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct CpuReading {
    container_total: u64,
    system_total: u64,
    online_cpus: u32,
}

struct Observation {
    snapshot: ContainerSnapshot,
    cpu_reading: Option<CpuReading>,
    exit: Option<ExitStatus>,
}

pub struct Collector {
    docker: Docker,
    storage: Storage,
    rounds: broadcast::Sender<Arc<CollectionRound>>,
    anomalies: broadcast::Sender<Arc<AnomalyRecord>>,
    last_collection: Arc<AtomicI64>,
    previous_cpu: HashMap<String, CpuReading>,
    detector: Option<Detector>,
}

impl Collector {
    pub async fn connect(
        docker_host: &DockerHost,
        storage: Storage,
        rounds: broadcast::Sender<Arc<CollectionRound>>,
        anomalies: broadcast::Sender<Arc<AnomalyRecord>>,
        last_collection: Arc<AtomicI64>,
    ) -> Result<Self, AppError> {
        let docker =
            open_client(docker_host)
                .await
                .map_err(|error| AppError::DockerUnreachable {
                    host: docker_host.to_string(),
                    reason: describe_error(&error),
                })?;
        Ok(Self {
            docker,
            storage,
            rounds,
            anomalies,
            last_collection,
            previous_cpu: HashMap::new(),
            detector: None,
        })
    }

    pub async fn run(mut self, poll_interval: Duration, mut shutdown: watch::Receiver<bool>) {
        let mut ticker = time::interval(poll_interval);
        ticker.set_missed_tick_behavior(MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                _ = shutdown.wait_for(|stopping| *stopping) => return,
                _ = ticker.tick() => {}
            }
            tokio::select! {
                _ = shutdown.wait_for(|stopping| *stopping) => return,
                result = self.collect_round() => {
                    if let Err(error) = result {
                        tracing::warn!(%error, "collection round failed");
                    }
                }
            }
        }
    }

    async fn collect_round(&mut self) -> Result<(), AppError> {
        let options = ListContainersOptionsBuilder::default().all(true).build();
        let summaries = with_timeout(self.docker.list_containers(Some(options))).await?;
        let collected_at = now_millis();

        let docker = &self.docker;
        let previous_cpu = &self.previous_cpu;
        let observations: Vec<_> = stream::iter(summaries)
            .map(|summary| observe_container(docker, previous_cpu, summary, collected_at))
            .buffer_unordered(CONCURRENT_CONTAINERS)
            .filter_map(std::future::ready)
            .collect()
            .await;

        let mut current_cpu = HashMap::with_capacity(observations.len());
        let mut containers = Vec::with_capacity(observations.len());
        let mut exits = HashMap::new();
        for observation in observations {
            let id = &observation.snapshot.id;
            if let Some(reading) = observation.cpu_reading {
                current_cpu.insert(id.clone(), reading);
            }
            if let Some(exit) = observation.exit {
                exits.insert(id.clone(), exit);
            }
            containers.push(observation.snapshot);
        }
        self.previous_cpu = current_cpu;

        let round = Arc::new(CollectionRound {
            collected_at,
            containers,
        });
        let mut detector = match self.detector.take() {
            Some(detector) => detector,
            None => self.restore_detector(collected_at).await?,
        };
        let changes = detector.evaluate(&round, &exits);
        let transitions = self
            .storage
            .record_round(Arc::clone(&round), changes)
            .await?;
        self.detector = Some(detector);
        self.last_collection.store(collected_at, Ordering::Relaxed);
        tracing::debug!(
            containers = round.containers.len(),
            "collection round stored"
        );
        let _ = self.rounds.send(round);
        for anomaly in transitions {
            log_transition(&anomaly);
            let _ = self.anomalies.send(Arc::new(anomaly));
        }
        Ok(())
    }

    async fn restore_detector(&self, now: i64) -> Result<Detector, AppError> {
        let history = self
            .storage
            .load_history(now - HISTORY_WINDOW_MILLIS)
            .await?;
        Ok(Detector::from_history(&history, now))
    }
}

fn log_transition(anomaly: &AnomalyRecord) {
    let container = anomaly.container_name.as_str();
    let kind = anomaly.kind.as_str();
    let message = anomaly.message.as_str();
    if anomaly.resolved_at.is_some() {
        tracing::info!(container, kind, "anomaly resolved: {message}");
    } else {
        tracing::warn!(container, kind, "anomaly detected: {message}");
    }
}

async fn open_client(docker_host: &DockerHost) -> Result<Docker, AppError> {
    let client = match docker_host {
        DockerHost::Unix(path) => {
            Docker::connect_with_unix(path, DOCKER_CLIENT_TIMEOUT_SECS, API_DEFAULT_VERSION)
        }
        DockerHost::Tcp(address) => {
            Docker::connect_with_http(address, DOCKER_CLIENT_TIMEOUT_SECS, API_DEFAULT_VERSION)
        }
    }?;
    with_timeout(client.negotiate_version()).await
}

fn describe_error(error: &dyn Error) -> String {
    let mut description = error.to_string();
    let mut source = error.source();
    while let Some(cause) = source {
        let cause_description = cause.to_string();
        if !description.contains(&cause_description) {
            description = format!("{description}: {cause_description}");
        }
        source = cause.source();
    }
    description
}

async fn with_timeout<T>(
    request: impl Future<Output = Result<T, bollard::errors::Error>>,
) -> Result<T, AppError> {
    time::timeout(DOCKER_TIMEOUT, request)
        .await
        .map_err(|_| AppError::DockerTimeout)?
        .map_err(AppError::from)
}

async fn observe_container(
    docker: &Docker,
    previous_cpu: &HashMap<String, CpuReading>,
    summary: ContainerSummary,
    collected_at: i64,
) -> Option<Observation> {
    let mut observation = Observation {
        snapshot: describe_container(summary)?,
        cpu_reading: None,
        exit: None,
    };
    let snapshot = &mut observation.snapshot;
    match inspect(docker, &snapshot.id).await {
        Ok(details) => {
            snapshot.restart_count = Some(details.restart_count.unwrap_or_default());
            observation.exit = read_exit(&details);
        }
        Err(error) => {
            tracing::warn!(container = %snapshot.name, %error, "container inspect failed");
            return Some(observation);
        }
    }
    if !matches!(snapshot.state.as_str(), "running" | "paused") {
        return Some(observation);
    }
    match fetch_stats(docker, &snapshot.id).await {
        Ok(Some(stats)) => {
            observation.cpu_reading = read_cpu(&stats);
            let cpu_percent = previous_cpu
                .get(&snapshot.id)
                .zip(observation.cpu_reading.as_ref())
                .and_then(|(previous, current)| cpu_percent(previous, current));
            snapshot.metrics = build_sample(
                &stats,
                cpu_percent,
                snapshot.restart_count.unwrap_or_default(),
                collected_at,
            );
        }
        Ok(None) => {}
        Err(error) => {
            tracing::warn!(container = %snapshot.name, %error, "container stats failed");
        }
    }
    Some(observation)
}

fn describe_container(summary: ContainerSummary) -> Option<ContainerSnapshot> {
    let id = summary.id?;
    let name = summary
        .names
        .and_then(|names| names.into_iter().next())
        .map_or_else(
            || id.chars().take(12).collect(),
            |name| name.trim_start_matches('/').to_owned(),
        );
    Some(ContainerSnapshot {
        id,
        name,
        image: summary.image.unwrap_or_default(),
        state: summary
            .state
            .map_or_else(|| "unknown".to_owned(), |state| state.to_string()),
        restart_count: None,
        metrics: None,
    })
}

async fn inspect(docker: &Docker, id: &str) -> Result<ContainerInspectResponse, AppError> {
    with_timeout(docker.inspect_container(id, None::<InspectContainerOptions>)).await
}

fn read_exit(details: &ContainerInspectResponse) -> Option<ExitStatus> {
    let state = details.state.as_ref()?;
    if state.running.unwrap_or_default() {
        return None;
    }
    Some(ExitStatus {
        code: state.exit_code?,
        oom_killed: state.oom_killed.unwrap_or_default(),
    })
}

async fn fetch_stats(
    docker: &Docker,
    id: &str,
) -> Result<Option<ContainerStatsResponse>, AppError> {
    let options = StatsOptionsBuilder::default()
        .stream(false)
        .one_shot(true)
        .build();
    let mut responses = docker.stats(id, Some(options));
    with_timeout(async { responses.next().await.transpose() }).await
}

fn read_cpu(stats: &ContainerStatsResponse) -> Option<CpuReading> {
    let cpu = stats.cpu_stats.as_ref()?;
    let usage = cpu.cpu_usage.as_ref()?;
    let online_cpus = cpu.online_cpus.filter(|count| *count > 0).or_else(|| {
        let per_cpu = usage.percpu_usage.as_ref()?;
        u32::try_from(per_cpu.len()).ok().filter(|count| *count > 0)
    })?;
    Some(CpuReading {
        container_total: usage.total_usage?,
        system_total: cpu.system_cpu_usage?,
        online_cpus,
    })
}

fn cpu_percent(previous: &CpuReading, current: &CpuReading) -> Option<f64> {
    let container_delta = current
        .container_total
        .checked_sub(previous.container_total)?;
    let system_delta = current
        .system_total
        .checked_sub(previous.system_total)
        .filter(|delta| *delta > 0)?;
    Some(container_delta as f64 / system_delta as f64 * f64::from(current.online_cpus) * 100.0)
}

fn memory_usage(memory: &ContainerMemoryStats) -> u64 {
    let usage = memory.usage.unwrap_or_default();
    let reclaimable = memory
        .stats
        .as_ref()
        .and_then(|stats| {
            stats
                .get("total_inactive_file")
                .or_else(|| stats.get("inactive_file"))
        })
        .copied()
        .unwrap_or_default();
    usage.checked_sub(reclaimable).unwrap_or(usage)
}

fn build_sample(
    stats: &ContainerStatsResponse,
    cpu_percent: Option<f64>,
    restart_count: i64,
    collected_at: i64,
) -> Option<MetricSample> {
    let memory = stats.memory_stats.clone().unwrap_or_default();
    if memory.usage.is_none() && read_cpu(stats).is_none() {
        return None;
    }
    let (received, transmitted) = stats.networks.iter().flat_map(HashMap::values).fold(
        (0_u64, 0_u64),
        |(received, transmitted), network| {
            (
                received.saturating_add(network.rx_bytes.unwrap_or_default()),
                transmitted.saturating_add(network.tx_bytes.unwrap_or_default()),
            )
        },
    );
    Some(MetricSample {
        collected_at,
        cpu_percent,
        memory_usage_bytes: to_signed(memory_usage(&memory)),
        memory_limit_bytes: to_signed(memory.limit.unwrap_or_default()),
        network_rx_bytes: to_signed(received),
        network_tx_bytes: to_signed(transmitted),
        restart_count,
    })
}

fn to_signed(value: u64) -> i64 {
    i64::try_from(value).unwrap_or(i64::MAX)
}

#[cfg(test)]
mod tests {
    use super::*;
    use bollard::models::{ContainerNetworkStats, ContainerState};

    fn reading(container_total: u64, system_total: u64) -> CpuReading {
        CpuReading {
            container_total,
            system_total,
            online_cpus: 4,
        }
    }

    #[test]
    fn computes_cpu_percent_across_all_cpus() {
        assert_eq!(
            cpu_percent(&reading(100, 1_000), &reading(200, 1_400)),
            Some(100.0)
        );
    }

    #[test]
    fn skips_cpu_percent_after_counter_reset_or_without_elapsed_time() {
        assert_eq!(cpu_percent(&reading(200, 1_000), &reading(10, 1_400)), None);
        assert_eq!(
            cpu_percent(&reading(100, 1_000), &reading(200, 1_000)),
            None
        );
    }

    #[test]
    fn reads_exit_status_only_from_stopped_containers() {
        let details = |running| ContainerInspectResponse {
            state: Some(ContainerState {
                running: Some(running),
                exit_code: Some(137),
                oom_killed: Some(true),
                ..Default::default()
            }),
            ..Default::default()
        };
        let stopped = ExitStatus {
            code: 137,
            oom_killed: true,
        };
        assert_eq!(read_exit(&details(false)), Some(stopped));
        assert_eq!(read_exit(&details(true)), None);
    }

    #[test]
    fn subtracts_reclaimable_cache_from_memory() {
        let memory = |inactive_file| ContainerMemoryStats {
            usage: Some(1_000),
            stats: Some(HashMap::from([("inactive_file".to_owned(), inactive_file)])),
            ..Default::default()
        };
        assert_eq!(memory_usage(&memory(300)), 700);
        assert_eq!(memory_usage(&memory(2_000)), 1_000);
    }

    #[test]
    fn sums_networks_and_ignores_empty_stats() {
        let network = |rx_bytes, tx_bytes| ContainerNetworkStats {
            rx_bytes: Some(rx_bytes),
            tx_bytes: Some(tx_bytes),
            ..Default::default()
        };
        let stats = ContainerStatsResponse {
            memory_stats: Some(ContainerMemoryStats {
                usage: Some(5),
                ..Default::default()
            }),
            networks: Some(HashMap::from([
                ("eth0".to_owned(), network(1, 2)),
                ("eth1".to_owned(), network(10, 20)),
            ])),
            ..Default::default()
        };
        let sample = build_sample(&stats, None, 3, 42).unwrap();
        assert_eq!((sample.network_rx_bytes, sample.network_tx_bytes), (11, 22));
        assert_eq!((sample.restart_count, sample.collected_at), (3, 42));
        assert!(build_sample(&ContainerStatsResponse::default(), None, 0, 0).is_none());
    }
}
