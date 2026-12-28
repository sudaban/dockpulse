use std::{
    convert::Infallible,
    sync::{
        Arc,
        atomic::{AtomicI64, Ordering},
    },
    time::Duration,
};

use axum::{
    Json, Router,
    extract::{Path, Query, State, rejection::QueryRejection},
    http::StatusCode,
    response::sse::{Event, KeepAlive, Sse},
    routing::get,
};
use futures_util::{Stream, stream};
use serde::{Deserialize, Serialize};
use tokio::sync::{
    broadcast::{self, error::RecvError},
    watch,
};

use crate::{
    error::AppError,
    storage::{
        AnomalyFilter, AnomalyRecord, CollectionRound, ContainerRecord, MetricSample, Storage,
        TimeRange, now_millis,
    },
};

const DEFAULT_LIMIT: u32 = 500;
const MAX_LIMIT: u32 = 5_000;
const STALE_AFTER_MISSED_ROUNDS: u32 = 3;
const COLLECTION_GRACE: Duration = Duration::from_secs(30);

#[derive(Clone)]
pub struct ApiState {
    pub storage: Storage,
    pub rounds: broadcast::Sender<Arc<CollectionRound>>,
    pub anomalies: broadcast::Sender<Arc<AnomalyRecord>>,
    pub last_collection: Arc<AtomicI64>,
    pub poll_interval: Duration,
    pub shutdown: watch::Receiver<bool>,
}

#[derive(Debug, Serialize)]
struct Health {
    status: &'static str,
    last_collection_at: Option<i64>,
}

#[derive(Debug, Deserialize)]
struct HealthQuery {
    #[serde(default)]
    strict: bool,
}

#[derive(Debug, Deserialize)]
struct MetricsQuery {
    limit: Option<u32>,
    from: Option<i64>,
    to: Option<i64>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
enum AnomalyStatus {
    Open,
    Resolved,
}

#[derive(Debug, Deserialize)]
struct AnomaliesQuery {
    status: Option<AnomalyStatus>,
    container: Option<String>,
    limit: Option<u32>,
    from: Option<i64>,
    to: Option<i64>,
}

struct Subscription {
    rounds: broadcast::Receiver<Arc<CollectionRound>>,
    anomalies: broadcast::Receiver<Arc<AnomalyRecord>>,
    shutdown: watch::Receiver<bool>,
}

fn build_range(
    limit: Option<u32>,
    from: Option<i64>,
    to: Option<i64>,
) -> Result<TimeRange, AppError> {
    let range = TimeRange {
        from: from.unwrap_or(0),
        to: to.unwrap_or(i64::MAX),
        limit: limit.unwrap_or(DEFAULT_LIMIT),
    };
    if !(1..=MAX_LIMIT).contains(&range.limit) {
        return Err(AppError::BadRequest(format!(
            "limit must be between 1 and {MAX_LIMIT}"
        )));
    }
    if range.from > range.to {
        return Err(AppError::BadRequest(
            "from must not be greater than to".to_owned(),
        ));
    }
    Ok(range)
}

fn accept_query<T>(query: Result<Query<T>, QueryRejection>) -> Result<T, AppError> {
    query
        .map(|Query(query)| query)
        .map_err(|rejection| AppError::BadRequest(rejection.body_text()))
}

fn container_not_found() -> AppError {
    AppError::NotFound("container not found".to_owned())
}

pub fn router(state: ApiState) -> Router {
    Router::new()
        .route("/api/health", get(health))
        .route("/api/containers", get(list_containers))
        .route("/api/containers/{id}/metrics", get(container_metrics))
        .route("/api/anomalies", get(list_anomalies))
        .route("/api/stream", get(stream_events))
        .with_state(state)
}

async fn health(
    State(state): State<ApiState>,
    query: Result<Query<HealthQuery>, QueryRejection>,
) -> Result<(StatusCode, Json<Health>), AppError> {
    let query = accept_query(query)?;
    state.storage.ping().await?;
    let last_collection = state.last_collection.load(Ordering::Relaxed);
    let tolerance = state.poll_interval * STALE_AFTER_MISSED_ROUNDS + COLLECTION_GRACE;
    let is_fresh = now_millis() - last_collection <= tolerance.as_millis() as i64;
    let http_status = if query.strict && !is_fresh {
        StatusCode::SERVICE_UNAVAILABLE
    } else {
        StatusCode::OK
    };
    let health = Health {
        status: if is_fresh { "ok" } else { "degraded" },
        last_collection_at: (last_collection > 0).then_some(last_collection),
    };
    Ok((http_status, Json(health)))
}

async fn list_containers(
    State(state): State<ApiState>,
) -> Result<Json<Vec<ContainerRecord>>, AppError> {
    Ok(Json(state.storage.list_containers().await?))
}

async fn container_metrics(
    State(state): State<ApiState>,
    Path(id): Path<String>,
    query: Result<Query<MetricsQuery>, QueryRejection>,
) -> Result<Json<Vec<MetricSample>>, AppError> {
    let query = accept_query(query)?;
    let range = build_range(query.limit, query.from, query.to)?;
    state
        .storage
        .find_metrics(id, range)
        .await?
        .map(Json)
        .ok_or_else(container_not_found)
}

async fn list_anomalies(
    State(state): State<ApiState>,
    query: Result<Query<AnomaliesQuery>, QueryRejection>,
) -> Result<Json<Vec<AnomalyRecord>>, AppError> {
    let query = accept_query(query)?;
    let range = build_range(query.limit, query.from, query.to)?;
    let filter = AnomalyFilter {
        container_id: query.container,
        is_open: query.status.map(|status| status == AnomalyStatus::Open),
    };
    state
        .storage
        .list_anomalies(filter, range)
        .await?
        .map(Json)
        .ok_or_else(container_not_found)
}

async fn stream_events(
    State(state): State<ApiState>,
) -> Sse<impl Stream<Item = Result<Event, Infallible>>> {
    let subscription = Subscription {
        rounds: state.rounds.subscribe(),
        anomalies: state.anomalies.subscribe(),
        shutdown: state.shutdown,
    };
    let events = stream::unfold(subscription, |mut subscription| async move {
        let event = subscription.next_event().await?;
        Some((Ok(event), subscription))
    });
    Sse::new(events).keep_alive(KeepAlive::default())
}

impl Subscription {
    async fn next_event(&mut self) -> Option<Event> {
        tokio::select! {
            _ = self.shutdown.wait_for(|stopping| *stopping) => None,
            round = receive_latest(&mut self.rounds) => {
                round.map(|round| json_event("metrics", &*round))
            }
            anomaly = receive_latest(&mut self.anomalies) => {
                anomaly.map(|anomaly| json_event("anomaly", &*anomaly))
            }
        }
    }
}

fn json_event(name: &str, payload: &impl Serialize) -> Event {
    Event::default()
        .event(name)
        .json_data(payload)
        .unwrap_or_else(|error| Event::default().event("error").data(error.to_string()))
}

async fn receive_latest<T: Clone>(receiver: &mut broadcast::Receiver<T>) -> Option<T> {
    loop {
        match receiver.recv().await {
            Ok(message) => return Some(message),
            Err(RecvError::Lagged(skipped)) => {
                tracing::debug!(skipped, "slow stream client skipped events");
            }
            Err(RecvError::Closed) => return None,
        }
    }
}

#[cfg(test)]
mod tests {
    use std::{
        io::{Read, Write},
        net::{SocketAddr, TcpStream},
    };

    use super::*;
    use crate::storage::tests::{CONTAINER_ID, open_at, round_at};

    struct TestServer {
        address: SocketAddr,
        storage: Storage,
        last_collection: Arc<AtomicI64>,
        rounds: broadcast::Sender<Arc<CollectionRound>>,
        anomalies: broadcast::Sender<Arc<AnomalyRecord>>,
        shutdown: watch::Sender<bool>,
    }

    async fn start_server() -> TestServer {
        let storage = Storage::open_in_memory().unwrap();
        storage.record_round(round_at(1), vec![]).await.unwrap();
        storage.record_round(round_at(2), vec![]).await.unwrap();
        let (rounds, _) = broadcast::channel(4);
        let (anomalies, _) = broadcast::channel(4);
        let last_collection = Arc::new(AtomicI64::new(0));
        let (shutdown, shutdown_receiver) = watch::channel(false);
        let app = router(ApiState {
            storage: storage.clone(),
            rounds: rounds.clone(),
            anomalies: anomalies.clone(),
            last_collection: Arc::clone(&last_collection),
            poll_interval: Duration::from_secs(5),
            shutdown: shutdown_receiver,
        });
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await });
        TestServer {
            address,
            storage,
            last_collection,
            rounds,
            anomalies,
            shutdown,
        }
    }

    async fn request(address: SocketAddr, path: String) -> String {
        tokio::task::spawn_blocking(move || {
            let mut connection = TcpStream::connect(address).unwrap();
            connection
                .set_read_timeout(Some(Duration::from_secs(5)))
                .unwrap();
            write!(
                connection,
                "GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n"
            )
            .unwrap();
            let mut response = String::new();
            connection.read_to_string(&mut response).unwrap();
            response
        })
        .await
        .unwrap()
    }

    #[tokio::test]
    async fn serves_health_containers_and_metrics() {
        let server = start_server().await;
        let health = request(server.address, "/api/health".into()).await;
        assert!(health.starts_with("HTTP/1.1 200"));
        assert!(health.contains(r#""status":"degraded""#));

        let containers = request(server.address, "/api/containers".into()).await;
        assert!(containers.contains(CONTAINER_ID));

        let metrics_path = format!("/api/containers/{CONTAINER_ID}/metrics?limit=1");
        let metrics = request(server.address, metrics_path).await;
        assert!(metrics.contains(r#""collected_at":2"#));
        assert!(!metrics.contains(r#""collected_at":1"#));
    }

    #[tokio::test]
    async fn strict_health_fails_only_when_degraded() {
        let server = start_server().await;
        let fetch = |query: &str| request(server.address, format!("/api/health{query}"));
        for (query, status) in [("", 200), ("?strict=false", 200), ("?strict=true", 503)] {
            let response = fetch(query).await;
            assert!(
                response.starts_with(&format!("HTTP/1.1 {status}")),
                "{query}"
            );
            assert!(response.contains(r#""status":"degraded""#), "{query}");
        }
        assert!(fetch("?strict=maybe").await.starts_with("HTTP/1.1 400"));

        server
            .last_collection
            .store(now_millis(), Ordering::Relaxed);
        let healthy = fetch("?strict=true").await;
        assert!(healthy.starts_with("HTTP/1.1 200"));
        assert!(healthy.contains(r#""status":"ok""#));
    }

    #[tokio::test]
    async fn rejects_invalid_queries_and_unknown_containers() {
        let server = start_server().await;
        for query in ["limit=0", "limit=5001", "limit=abc", "from=5&to=1"] {
            let path = format!("/api/containers/{CONTAINER_ID}/metrics?{query}");
            let response = request(server.address, path).await;
            assert!(response.starts_with("HTTP/1.1 400"), "{query}: {response}");
        }
        let missing = request(server.address, "/api/containers/missing/metrics".into()).await;
        assert!(missing.starts_with("HTTP/1.1 404"));
    }

    #[tokio::test]
    async fn filters_anomalies() {
        let server = start_server().await;
        let recorded = server.storage.record_round(round_at(3), vec![open_at(3)]);
        assert_eq!(recorded.await.unwrap().len(), 1);
        let fetch = |query: &str| request(server.address, format!("/api/anomalies{query}"));
        assert!(fetch("").await.contains(r#""kind":"cpu_spike""#));
        let open = fetch(&format!("?status=open&container={CONTAINER_ID}")).await;
        assert!(open.contains(r#""resolved_at":null"#));
        assert!(fetch("?status=resolved").await.ends_with("[]"));
        assert!(fetch("?from=4").await.ends_with("[]"));
        assert!(fetch("?status=unknown").await.starts_with("HTTP/1.1 400"));
        assert!(
            fetch("?container=missing")
                .await
                .starts_with("HTTP/1.1 404")
        );
    }

    #[tokio::test]
    async fn streams_rounds_and_anomalies_until_shutdown() {
        let server = start_server().await;
        let response = tokio::spawn(request(server.address, "/api/stream".into()));
        while server.anomalies.receiver_count() == 0 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        server.rounds.send(round_at(7)).unwrap();
        let opened = server
            .storage
            .record_round(round_at(7), vec![open_at(7)])
            .await
            .unwrap()
            .remove(0);
        server.anomalies.send(Arc::new(opened)).unwrap();
        tokio::time::sleep(Duration::from_millis(100)).await;
        server.shutdown.send_replace(true);
        let response = response.await.unwrap();
        assert!(response.contains("text/event-stream"));
        assert!(response.contains("event: metrics"));
        assert!(response.contains(r#""collected_at":7"#));
        assert!(response.contains("event: anomaly"));
    }
}
