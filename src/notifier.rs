use std::{error::Error, fmt, sync::Arc, time::Duration};

use reqwest::{
    Client, Response, StatusCode, Url,
    header::{CONTENT_TYPE, RETRY_AFTER},
    redirect::Policy,
};
use serde_json::json;
use tokio::{
    sync::{
        broadcast::{self, error::RecvError},
        watch,
    },
    time,
};

use crate::{
    error::AppError,
    storage::{AnomalyKind, AnomalyRecord},
};

const REQUEST_TIMEOUT: Duration = Duration::from_secs(10);
const RETRY_DELAYS: [Duration; 3] = [
    Duration::from_secs(2),
    Duration::from_secs(10),
    Duration::from_secs(30),
];
const MAX_RETRY_AFTER: Duration = Duration::from_secs(60);
const USER_AGENT: &str = concat!("dockpulse/", env!("CARGO_PKG_VERSION"));
const NTFY_PREFIX: &str = "ntfy+";
const RED: u32 = 0xc9_2f33;
const AMBER: u32 = 0xe0_a100;
const GREEN: u32 = 0x2e_9e5b;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Service {
    Discord,
    Slack,
    Ntfy,
    Json,
}

impl Service {
    fn detect(url: &Url) -> Self {
        let host = url.host_str().unwrap_or_default();
        let is_discord = ["discord.com", "discordapp.com"]
            .iter()
            .any(|domain| host == *domain || host.ends_with(&format!(".{domain}")));
        if is_discord && url.path().starts_with("/api/") {
            Self::Discord
        } else if host == "hooks.slack.com" {
            Self::Slack
        } else if host == "ntfy.sh" || host.starts_with("ntfy.") {
            Self::Ntfy
        } else {
            Self::Json
        }
    }

    fn name(self) -> &'static str {
        match self {
            Self::Discord => "discord",
            Self::Slack => "slack",
            Self::Ntfy => "ntfy",
            Self::Json => "json",
        }
    }
}

#[derive(Clone, PartialEq, Eq)]
pub struct Webhook {
    url: Url,
    service: Service,
}

impl fmt::Debug for Webhook {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("Webhook")
            .field("service", &self.service)
            .finish_non_exhaustive()
    }
}

impl Webhook {
    pub fn parse(address: &str) -> Result<Self, &'static str> {
        let (address, is_ntfy) = match address.strip_prefix(NTFY_PREFIX) {
            Some(address) => (address, true),
            None => (address, false),
        };
        let url = Url::parse(address).map_err(|_| "is not a valid URL")?;
        if !matches!(url.scheme(), "http" | "https") {
            return Err("must start with https://, http://, ntfy+https:// or ntfy+http://");
        }
        let service = if is_ntfy {
            Service::Ntfy
        } else {
            Service::detect(&url)
        };
        if service == Service::Ntfy && url.path().trim_matches('/').is_empty() {
            return Err("is missing the ntfy topic, as in https://ntfy.sh/my-topic");
        }
        Ok(Self { url, service })
    }
}

#[derive(Debug, PartialEq)]
struct Message {
    headers: Vec<(&'static str, String)>,
    body: String,
}

impl Message {
    fn json(body: String) -> Self {
        Self {
            headers: vec![(CONTENT_TYPE.as_str(), "application/json".to_owned())],
            body,
        }
    }
}

#[derive(Debug, PartialEq)]
enum Failure {
    Temporary {
        reason: String,
        retry_after: Option<Duration>,
    },
    Permanent {
        reason: String,
    },
}

pub struct Notifier {
    client: Client,
    webhook: Webhook,
    anomalies: broadcast::Receiver<Arc<AnomalyRecord>>,
    retry_delays: Vec<Duration>,
}

impl Notifier {
    pub fn new(
        webhook: Webhook,
        anomalies: broadcast::Receiver<Arc<AnomalyRecord>>,
    ) -> Result<Self, AppError> {
        let client = Client::builder()
            .user_agent(USER_AGENT)
            .timeout(REQUEST_TIMEOUT)
            .redirect(Policy::none())
            .build()
            .map_err(|error| AppError::NotificationClient(describe_error(error)))?;
        Ok(Self {
            client,
            webhook,
            anomalies,
            retry_delays: RETRY_DELAYS.to_vec(),
        })
    }

    pub async fn run(mut self, mut shutdown: watch::Receiver<bool>) {
        tracing::info!(
            service = self.webhook.service.name(),
            "notifications enabled"
        );
        tokio::select! {
            _ = shutdown.wait_for(|stopping| *stopping) => {}
            () = self.forward_anomalies() => {}
        }
    }

    async fn forward_anomalies(&mut self) {
        loop {
            match self.anomalies.recv().await {
                Ok(anomaly) => self.deliver(&anomaly).await,
                Err(RecvError::Lagged(skipped)) => {
                    tracing::warn!(skipped, "notifications dropped because the webhook is slow");
                }
                Err(RecvError::Closed) => return,
            }
        }
    }

    async fn deliver(&self, anomaly: &AnomalyRecord) {
        let message = compose(self.webhook.service, anomaly);
        let container = anomaly.container_name.as_str();
        let mut delays = self.retry_delays.iter();
        loop {
            let (reason, retry_after) = match self.send(&message).await {
                Ok(()) => return,
                Err(Failure::Permanent { reason }) => {
                    tracing::error!(container, reason, "notification rejected");
                    return;
                }
                Err(Failure::Temporary {
                    reason,
                    retry_after,
                }) => (reason, retry_after),
            };
            let Some(delay) = delays.next() else {
                tracing::error!(container, reason, "notification not delivered");
                return;
            };
            let delay = retry_after.unwrap_or(*delay).min(MAX_RETRY_AFTER);
            tracing::warn!(
                container,
                reason,
                retry_in_secs = delay.as_secs(),
                "notification failed"
            );
            time::sleep(delay).await;
        }
    }

    async fn send(&self, message: &Message) -> Result<(), Failure> {
        let request = message.headers.iter().fold(
            self.client.post(self.webhook.url.clone()),
            |request, (name, value)| request.header(*name, value),
        );
        match request.body(message.body.clone()).send().await {
            Ok(response) => check_response(&response),
            Err(error) => Err(Failure::Temporary {
                reason: describe_error(error),
                retry_after: None,
            }),
        }
    }
}

fn check_response(response: &Response) -> Result<(), Failure> {
    let status = response.status();
    if status.is_success() {
        return Ok(());
    }
    let reason = format!("webhook answered {status}");
    let is_temporary = status.is_server_error()
        || matches!(
            status,
            StatusCode::TOO_MANY_REQUESTS | StatusCode::REQUEST_TIMEOUT
        );
    if !is_temporary {
        return Err(Failure::Permanent { reason });
    }
    let retry_after = response
        .headers()
        .get(RETRY_AFTER)
        .and_then(|value| value.to_str().ok()?.parse().ok())
        .map(Duration::from_secs);
    Err(Failure::Temporary {
        reason,
        retry_after,
    })
}

fn describe_error(error: reqwest::Error) -> String {
    let error = error.without_url();
    let mut description = error.to_string();
    let mut source = error.source();
    while let Some(cause) = source {
        description = format!("{description}: {cause}");
        source = cause.source();
    }
    description
}

fn compose(service: Service, anomaly: &AnomalyRecord) -> Message {
    let title = title(anomaly);
    let text = text(anomaly);
    let is_resolved = anomaly.resolved_at.is_some();
    let is_critical = anomaly.severity == "critical";
    match service {
        Service::Discord => {
            let color = match (is_resolved, is_critical) {
                (true, _) => GREEN,
                (false, true) => RED,
                (false, false) => AMBER,
            };
            let embed = json!({
                "title": escape_discord(&title),
                "description": escape_discord(&text),
                "color": color,
            });
            Message::json(json!({ "embeds": [embed] }).to_string())
        }
        Service::Slack => {
            let content = format!("*{}*\n{}", escape_slack(&title), escape_slack(&text));
            Message::json(json!({ "text": content }).to_string())
        }
        Service::Ntfy => {
            let (priority, tag) = match (is_resolved, is_critical) {
                (true, _) => ("default", "white_check_mark"),
                (false, true) => ("high", "rotating_light"),
                (false, false) => ("default", "warning"),
            };
            Message {
                headers: vec![
                    ("title", title),
                    ("priority", priority.to_owned()),
                    ("tags", tag.to_owned()),
                ],
                body: text,
            }
        }
        Service::Json => Message::json(json!(anomaly).to_string()),
    }
}

fn title(anomaly: &AnomalyRecord) -> String {
    let problem = match anomaly.kind {
        AnomalyKind::MemoryNearLimit => "memory near limit",
        AnomalyKind::CpuSpike => "CPU spike",
        AnomalyKind::MemorySpike => "memory spike",
        AnomalyKind::RestartLoop => "restart loop",
        AnomalyKind::UnexpectedExit => "unexpected exit",
    };
    let suffix = if anomaly.resolved_at.is_some() {
        " resolved"
    } else {
        ""
    };
    format!("{}: {problem}{suffix}", anomaly.container_name)
}

fn text(anomaly: &AnomalyRecord) -> String {
    let message = &anomaly.message;
    match anomaly.resolved_at {
        Some(resolved_at) => {
            let duration = format_duration(resolved_at - anomaly.started_at);
            format!("{message}. Lasted {duration}.")
        }
        None => format!("{message}."),
    }
}

fn format_duration(milliseconds: i64) -> String {
    let seconds = milliseconds.max(0) / 1_000;
    let (minutes, hours) = (seconds / 60, seconds / 3_600);
    match seconds {
        0..60 => format!("{seconds} s"),
        60..3_600 => format!("{minutes} min"),
        3_600..172_800 => format!("{hours} h {} min", minutes % 60),
        _ => format!("{} days", hours / 24),
    }
}

fn escape_discord(text: &str) -> String {
    text.chars()
        .flat_map(|character| {
            let needs_escape = matches!(character, '\\' | '*' | '_' | '~' | '`' | '|');
            needs_escape.then_some('\\').into_iter().chain([character])
        })
        .collect()
}

fn escape_slack(text: &str) -> String {
    text.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use axum::{Router, extract::State, http::HeaderMap, routing::post};
    use serde_json::Value;

    use super::*;

    type Received = Arc<Mutex<Vec<(HeaderMap, String)>>>;

    fn anomaly(resolved_at: Option<i64>) -> AnomalyRecord {
        AnomalyRecord {
            id: 1,
            container_id: "abc".into(),
            container_name: "my_app".into(),
            kind: AnomalyKind::CpuSpike,
            severity: "warning".into(),
            message: "CPU usage reached 90.0% (threshold 50.0%)".into(),
            observed_value: Some(90.0),
            threshold_value: Some(50.0),
            started_at: 0,
            resolved_at,
        }
    }

    fn body(service: Service, resolved_at: Option<i64>) -> Value {
        serde_json::from_str(&compose(service, &anomaly(resolved_at)).body).unwrap()
    }

    #[test]
    fn detects_services_from_the_address() {
        let service = |address| Webhook::parse(address).unwrap().service;
        assert_eq!(
            service("https://discord.com/api/webhooks/1/token"),
            Service::Discord
        );
        assert_eq!(
            service("https://canary.discord.com/api/webhooks/1/token"),
            Service::Discord
        );
        assert_eq!(
            service("https://hooks.slack.com/services/T/B/x"),
            Service::Slack
        );
        assert_eq!(service("https://ntfy.sh/topic"), Service::Ntfy);
        assert_eq!(service("https://ntfy.example.org/topic"), Service::Ntfy);
        assert_eq!(service("ntfy+http://10.0.0.2:8080/topic"), Service::Ntfy);
        assert_eq!(service("https://notdiscord.com/api/x"), Service::Json);
        assert_eq!(service("http://10.0.0.2:8080/hook"), Service::Json);
    }

    #[test]
    fn rejects_unusable_addresses() {
        for address in [
            "discord",
            "ftp://example.org/x",
            "https://ntfy.sh/",
            "ntfy+x",
        ] {
            assert!(Webhook::parse(address).is_err(), "{address}");
        }
    }

    #[test]
    fn never_prints_the_address() {
        let webhook = Webhook::parse("https://discord.com/api/webhooks/1/secret").unwrap();
        let printed = format!("{webhook:?}");
        assert!(!printed.contains("secret") && !printed.contains("discord.com"));
    }

    #[test]
    fn formats_messages_for_each_service() {
        let discord = &body(Service::Discord, None)["embeds"][0];
        assert_eq!(discord["title"], r"my\_app: CPU spike");
        assert_eq!(discord["color"], AMBER);

        let slack = &body(Service::Slack, Some(240_000))["text"];
        assert_eq!(
            slack,
            "*my_app: CPU spike resolved*\nCPU usage reached 90.0% (threshold 50.0%). Lasted 4 min."
        );

        let ntfy = compose(Service::Ntfy, &anomaly(None));
        assert!(
            ntfy.headers
                .contains(&("title", "my_app: CPU spike".to_owned()))
        );

        let generic = body(Service::Json, None);
        assert_eq!(generic["kind"], "cpu_spike");
        assert!(generic["resolved_at"].is_null());
    }

    #[test]
    fn formats_durations() {
        assert_eq!(format_duration(59_000), "59 s");
        assert_eq!(format_duration(3_599_000), "59 min");
        assert_eq!(format_duration(5_400_000), "1 h 30 min");
        assert_eq!(format_duration(259_200_000), "3 days");
    }

    async fn deliver_with_responses(statuses: &[u16]) -> Vec<(HeaderMap, String)> {
        let received = Received::default();
        let responses: Vec<_> = statuses
            .iter()
            .map(|status| StatusCode::from_u16(*status).unwrap())
            .collect();
        let handler = move |State(received): State<Received>, headers: HeaderMap, body: String| {
            let mut received = received.lock().unwrap();
            let status = responses[received.len()];
            received.push((headers, body));
            std::future::ready(status)
        };
        let app = Router::new()
            .route("/topic", post(handler))
            .with_state(Arc::clone(&received));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await });

        let (_sender, anomalies) = broadcast::channel(1);
        let webhook = Webhook::parse(&format!("ntfy+http://{address}/topic")).unwrap();
        let mut notifier = Notifier::new(webhook, anomalies).unwrap();
        notifier.retry_delays = vec![Duration::ZERO; 2];
        notifier.deliver(&anomaly(None)).await;
        std::mem::take(&mut *received.lock().unwrap())
    }

    #[tokio::test]
    async fn retries_temporary_failures_until_delivered() {
        let received = deliver_with_responses(&[503, 429, 200]).await;
        assert_eq!(received.len(), 3);
        let (headers, body) = &received[2];
        assert_eq!(headers["title"], "my_app: CPU spike");
        assert_eq!(headers["user-agent"], USER_AGENT);
        assert_eq!(body, "CPU usage reached 90.0% (threshold 50.0%).");
    }

    #[tokio::test]
    async fn gives_up_on_permanent_failures_and_after_last_retry() {
        assert_eq!(deliver_with_responses(&[404]).await.len(), 1);
        assert_eq!(deliver_with_responses(&[500, 500, 500]).await.len(), 3);
    }

    #[tokio::test]
    async fn connection_errors_do_not_reveal_the_address() {
        let (_sender, anomalies) = broadcast::channel(1);
        let webhook = Webhook::parse("http://127.0.0.1:1/secret-token").unwrap();
        let notifier = Notifier::new(webhook, anomalies).unwrap();
        let message = compose(Service::Json, &anomaly(None));
        let Err(Failure::Temporary { reason, .. }) = notifier.send(&message).await else {
            panic!("expected a temporary failure");
        };
        assert!(reason.contains("refused"), "{reason}");
        assert!(!reason.contains("secret-token"), "{reason}");
    }
}
