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
    storage::{CollectionRound, ContainerRecord, MetricSample, Storage, TimeRange, now_millis},
};

const DEFAULT_LIMIT: u32 = 500;
const MAX_LIMIT: u32 = 5_000;
const STALE_AFTER_MISSED_ROUNDS: u32 = 3;
const COLLECTION_GRACE: Duration = Duration::from_secs(30);

#[derive(Clone)]
pub struct ApiState {
    pub storage: Storage,
    pub rounds: broadcast::Sender<Arc<CollectionRound>>,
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
struct MetricsQuery {
    limit: Option<u32>,
    from: Option<i64>,
    to: Option<i64>,
}

impl MetricsQuery {
    fn into_range(self) -> Result<TimeRange, AppError> {
        let range = TimeRange {
            from: self.from.unwrap_or(0),
            to: self.to.unwrap_or(i64::MAX),
            limit: self.limit.unwrap_or(DEFAULT_LIMIT),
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
}

pub fn router(state: ApiState) -> Router {
    Router::new()
        .route("/api/health", get(health))
        .route("/api/containers", get(list_containers))
        .route("/api/containers/{id}/metrics", get(container_metrics))
        .route("/api/stream", get(stream_rounds))
        .with_state(state)
}

async fn health(State(state): State<ApiState>) -> Result<Json<Health>, AppError> {
    state.storage.ping().await?;
    let last_collection = state.last_collection.load(Ordering::Relaxed);
    let tolerance = state.poll_interval * STALE_AFTER_MISSED_ROUNDS + COLLECTION_GRACE;
    let is_fresh = now_millis() - last_collection <= tolerance.as_millis() as i64;
    Ok(Json(Health {
        status: if is_fresh { "ok" } else { "degraded" },
        last_collection_at: (last_collection > 0).then_some(last_collection),
    }))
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
    let Query(query) = query.map_err(|rejection| AppError::BadRequest(rejection.body_text()))?;
    let range = query.into_range()?;
    state
        .storage
        .find_metrics(id, range)
        .await?
        .map(Json)
        .ok_or_else(|| AppError::NotFound("container not found".to_owned()))
}

async fn stream_rounds(
    State(state): State<ApiState>,
) -> Sse<impl Stream<Item = Result<Event, Infallible>>> {
    let subscription = (state.rounds.subscribe(), state.shutdown);
    let events = stream::unfold(subscription, |(mut rounds, mut shutdown)| async move {
        let round = tokio::select! {
            _ = shutdown.wait_for(|stopping| *stopping) => None,
            round = next_round(&mut rounds) => round,
        }?;
        let event = Event::default()
            .event("metrics")
            .json_data(&*round)
            .unwrap_or_else(|error| Event::default().event("error").data(error.to_string()));
        Some((Ok(event), (rounds, shutdown)))
    });
    Sse::new(events).keep_alive(KeepAlive::default())
}

async fn next_round(
    rounds: &mut broadcast::Receiver<Arc<CollectionRound>>,
) -> Option<Arc<CollectionRound>> {
    loop {
        match rounds.recv().await {
            Ok(round) => return Some(round),
            Err(RecvError::Lagged(skipped)) => {
                tracing::debug!(skipped, "slow stream client skipped rounds");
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
    use crate::storage::tests::{CONTAINER_ID, round_at};

    struct TestServer {
        address: SocketAddr,
        rounds: broadcast::Sender<Arc<CollectionRound>>,
        shutdown: watch::Sender<bool>,
    }

    async fn start_server() -> TestServer {
        let storage = Storage::open_in_memory().unwrap();
        storage.record_round(round_at(1), vec![]).await.unwrap();
        storage.record_round(round_at(2), vec![]).await.unwrap();
        let (rounds, _) = broadcast::channel(4);
        let (shutdown, shutdown_receiver) = watch::channel(false);
        let app = router(ApiState {
            storage,
            rounds: rounds.clone(),
            last_collection: Arc::new(AtomicI64::new(0)),
            poll_interval: Duration::from_secs(5),
            shutdown: shutdown_receiver,
        });
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await });
        TestServer {
            address,
            rounds,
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
    async fn streams_rounds_until_shutdown() {
        let server = start_server().await;
        let response = tokio::spawn(request(server.address, "/api/stream".into()));
        while server.rounds.receiver_count() == 0 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        server.rounds.send(round_at(7)).unwrap();
        tokio::time::sleep(Duration::from_millis(100)).await;
        server.shutdown.send_replace(true);
        let response = response.await.unwrap();
        assert!(response.contains("text/event-stream"));
        assert!(response.contains("event: metrics"));
        assert!(response.contains(r#""collected_at":7"#));
    }
}
