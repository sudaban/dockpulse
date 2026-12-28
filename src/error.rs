use axum::{
    Json,
    http::StatusCode,
    response::{IntoResponse, Response},
};
use serde_json::json;
use thiserror::Error;

#[derive(Debug, Error)]
pub enum AppError {
    #[error("invalid configuration: {0}")]
    Config(String),
    #[error("database error: {0}")]
    Database(#[from] rusqlite::Error),
    #[error(
        "database schema version {found} is newer than the supported version {supported}; upgrade dockpulse or use another DOCKPULSE_DB_PATH"
    )]
    UnsupportedSchema { found: u32, supported: u32 },
    #[error("docker error: {0}")]
    Docker(#[from] bollard::errors::Error),
    #[error("could not set up notifications: {0}")]
    NotificationClient(String),
    #[error("cannot reach Docker at {host}: {reason}")]
    DockerUnreachable { host: String, reason: String },
    #[error("docker did not respond in time")]
    DockerTimeout,
    #[error("io error: {0}")]
    Io(#[from] std::io::Error),
    #[error("background task failed: {0}")]
    Task(#[from] tokio::task::JoinError),
    #[error("{0}")]
    BadRequest(String),
    #[error("{0}")]
    NotFound(String),
}

impl IntoResponse for AppError {
    fn into_response(self) -> Response {
        let (status, message) = match self {
            Self::BadRequest(message) => (StatusCode::BAD_REQUEST, message),
            Self::NotFound(message) => (StatusCode::NOT_FOUND, message),
            internal => {
                tracing::error!(error = %internal, "request failed");
                (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "internal server error".to_owned(),
                )
            }
        };
        (status, Json(json!({ "error": message }))).into_response()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn maps_errors_to_http_statuses() {
        let status = |error: AppError| error.into_response().status();
        assert_eq!(status(AppError::BadRequest("x".into())), 400);
        assert_eq!(status(AppError::NotFound("x".into())), 404);
        assert_eq!(status(AppError::DockerTimeout), 500);
    }
}
