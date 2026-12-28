# dockpulse

[![CI](https://github.com/sudaban/dockpulse/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/sudaban/dockpulse/actions/workflows/ci.yml)
[![Version](https://img.shields.io/github/v/tag/sudaban/dockpulse?label=version)](https://github.com/sudaban/dockpulse/tags)
[![License: MIT](https://img.shields.io/github/license/sudaban/dockpulse)](LICENSE)

dockpulse watches the containers on a Docker host, keeps a week of metrics in SQLite, and tells you when one is misbehaving. It is a single Rust binary with a built-in web page and an HTTP API. There is nothing to configure and no agent, time-series database or message broker to run next to it.

It is meant for one machine: a home server, a VPS, a small production box. If you already run Prometheus and Grafana, you probably don't need it.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/screenshot-dark.png">
  <img src="docs/screenshot-light.png" alt="The dockpulse page: open problems at the top, then one row per container with a CPU trace on a shared time axis">
</picture>

## Quick start

You need Docker with Compose on Linux, on amd64 or arm64.

```sh
mkdir dockpulse && cd dockpulse
curl -fsSLO https://raw.githubusercontent.com/sudaban/dockpulse/main/docker-compose.yml
docker compose up -d
```

Open <http://127.0.0.1:8080>. The first data arrives within a few seconds.

Every container on the host is picked up automatically, including stopped ones and dockpulse itself.

To update, run `docker compose pull && docker compose up -d`. Metrics live in a named volume and survive the update.

## The web page

Containers with open anomalies come first, and the anomaly is shaded on the trace where it happened. All traces share one time axis: point at a moment and every row shows its readings from that moment, which helps when one container's trouble is caused by another.

Click a container for its CPU, memory and network charts. The page covers the last 15 minutes or the last hour. Older samples are in the API.

Everything is served from the binary. The page loads nothing from other hosts.

## What it detects

| Kind | Severity | Opens when |
|---|---|---|
| `memory_near_limit` | critical | Memory stays at or above 90% of the limit for 30 seconds |
| `cpu_spike` | warning | CPU stays far above the container's own baseline for 30 seconds |
| `memory_spike` | warning | Memory stays far above the container's own baseline for 30 seconds |
| `restart_loop` | critical | Docker restarts the container 3 or more times within 10 minutes |
| `unexpected_exit` | critical | The container is OOM-killed or stops with an error exit code |

"Far above" means four standard deviations over a moving average, plus a minimum rise so that a quiet container doesn't trigger on noise: 25 points and at least 50% for CPU (100% is one core), 64 MiB for memory. The spike rules stay silent for a container's first 10 minutes while the baseline builds up.

An anomaly is one record that opens, tracks its peak and gets resolved. A container that stays broken for an hour does not produce hundreds of alerts:

```json
{
  "id": 2,
  "container_id": "3b31e39126ee9e0e13cfe36c78be9f752cba45e1e4916e2a5441574778f35560",
  "container_name": "dp-oom",
  "kind": "unexpected_exit",
  "severity": "critical",
  "message": "Container ran out of memory and stopped with exit code 137",
  "observed_value": 137.0,
  "threshold_value": null,
  "started_at": 1798464805333,
  "resolved_at": null
}
```

Some behavior worth knowing:

- Exit codes 0, 130, 137 and 143 count as a normal stop unless Docker reports an OOM kill. `docker stop` often ends in 137, so a manual `kill -9` goes unreported.
- A spike that lasts an hour is treated as the new normal. It is marked resolved and the baseline starts over, even if usage never dropped.
- Thresholds are fixed in the code for now.

## Notifications

Set `DOCKPULSE_WEBHOOK_URL` to get a message when an anomaly opens and another when it is resolved. Put it in a file named `.env` next to `docker-compose.yml`, then run `docker compose up -d` again:

```sh
DOCKPULSE_WEBHOOK_URL=https://ntfy.sh/pick-a-long-random-topic
```

The message format follows from the address:

| Address | Format |
|---|---|
| `https://discord.com/api/webhooks/...` | Discord embed |
| `https://hooks.slack.com/...` | Slack message |
| `https://ntfy.sh/...` or a host starting with `ntfy.` | ntfy, with high priority for critical anomalies |
| `ntfy+http://192.168.1.5:8080/my-topic` | ntfy on any other host. The `ntfy+` prefix is removed before sending |
| Anything else | The anomaly as JSON, in the same shape as the API |

To check that it works, start a container that fails:

```sh
docker run --name notify-test alpine sh -c "sleep 10; exit 1"
docker rm notify-test
```

The first command triggers an `unexpected_exit` message within a few seconds of the exit. Removing the container resolves it.

If the webhook is unreachable or overloaded, dockpulse tries three more times over about 40 seconds and then logs an error. Pending messages are not kept across a restart.

## API

All timestamps are Unix epoch milliseconds in UTC. Rejected requests return `{"error": "..."}`.

| Endpoint | Returns |
|---|---|
| `GET /api/health` | `ok`, or `degraded` when collection has stalled. The HTTP status is 200 in both cases. With `?strict=true`, `degraded` returns 503, for uptime monitors that only look at the status |
| `GET /api/containers` | Known containers with state, image and restart count |
| `GET /api/containers/{id}/metrics` | CPU, memory, network and restart samples, oldest first |
| `GET /api/anomalies` | Anomalies, newest first |
| `GET /api/stream` | Server-Sent Events: `metrics` after every collection, `anomaly` when one opens or resolves |

`{id}` is the full container ID or its first 12 or more characters.

Both list queries accept `from`, `to` and `limit` (default 500, maximum 5000). `/api/anomalies` also takes `status=open` or `status=resolved`, and `container={id}`.

```sh
curl "http://127.0.0.1:8080/api/anomalies?status=open"
curl -N http://127.0.0.1:8080/api/stream
```

`cpu_percent` is `null` in a container's first sample because CPU usage is a difference between two readings. Network values are running totals since the container started. The unit of `observed_value` depends on the anomaly: percent for `cpu_spike` and `memory_near_limit`, bytes for `memory_spike`, a count for `restart_loop`, the exit code for `unexpected_exit`.

## Configuration

The defaults are fine for most hosts. To change them, edit the environment in `docker-compose.yml`.

| Variable | Default | Meaning |
|---|---|---|
| `DOCKER_HOST` | `unix:///var/run/docker.sock` | Docker address. `tcp://host:port` works without TLS, meant for a socket proxy |
| `DOCKPULSE_PORT` | `8080` | HTTP port. Under Compose, change the `ports` mapping to match |
| `DOCKPULSE_DB_PATH` | `/data/dockpulse.db` | SQLite file |
| `DOCKPULSE_POLL_INTERVAL_SECS` | `5` | Seconds between collections |
| `DOCKPULSE_RETENTION_DAYS` | `7` | Days to keep metrics and resolved anomalies |
| `DOCKPULSE_WEBHOOK_URL` | empty | Where to send notifications. Empty turns them off |
| `RUST_LOG` | `info` | Log level |

## Resource usage

Measured with 13 running containers (11 idle ones and two dockpulse instances), polling every 5 seconds:

| | |
|---|---|
| CPU | 0.26% of one core |
| Memory | 6.0 MiB |
| Image size | 20 MB |
| Disk | about 8 MB per running container at 7 days of retention |

CPU and memory come from one 40-second run on WSL2, read from the container's cgroup; the higher of the two instances is shown. The image size is for amd64. Disk is measured on a generated database with a full week of samples. Expect CPU to grow with the number of containers, since each one costs up to two Docker API calls per collection.

## Security

**Access to the Docker socket is close to root access on the host.** The default Compose file mounts it with `:ro`, but that only protects the socket file. It does not stop a process from sending write requests to the Docker API. dockpulse only makes read calls: list, inspect and stats. If you want that enforced rather than promised, use the hardened setup.

The page and the API have no authentication. Compose publishes them on `127.0.0.1` only. Put a reverse proxy with authentication in front before exposing them any further.

In the default setup the process runs as root inside its container, because the group that owns the Docker socket differs from host to host. The image is distroless and has no shell.

### Hardened setup

`docker-compose.hardened.yml` puts [docker-socket-proxy](https://github.com/Tecnativa/docker-socket-proxy) between dockpulse and Docker. To install it instead of the default file:

```sh
mkdir dockpulse && cd dockpulse
curl -fsSL https://raw.githubusercontent.com/sudaban/dockpulse/main/docker-compose.hardened.yml -o docker-compose.yml
docker compose up -d
```

- dockpulse has no access to the socket. It runs as an unprivileged user with a read-only filesystem and no capabilities.
- The proxy rejects every request that would change something, such as starting, stopping, creating or deleting containers. It is reachable only from dockpulse, over an internal network.
- The proxy does not limit what can be read about containers. That includes their environment variables, logs and files, so a compromised dockpulse could still read secrets.
- The proxy itself still holds the socket, and uses about 40 MiB of memory.

If you already run the default setup, hand the existing data over to the unprivileged user before switching:

```sh
docker compose down
docker run --rm -v dockpulse_dockpulse-data:/data alpine chown -R 65532:65532 /data
```

## Development

Requires Rust 1.89 or newer and a C compiler for the bundled SQLite.

```sh
DOCKPULSE_DB_PATH=./dockpulse.db cargo run
cargo test
cargo clippy --all-targets -- -D warnings
```

To build the image from a checkout instead of pulling it, run `docker compose up --build -d`.

Outside Compose, dockpulse listens on all interfaces. The tests don't need Docker.

| File | Responsibility |
|---|---|
| `src/collector.rs` | Talks to Docker and turns responses into samples |
| `src/detector.rs` | Anomaly rules, with no Docker or SQLite calls, so they can be tested on simulated time |
| `src/storage.rs` | SQLite schema, migrations, queries and retention |
| `src/notifier.rs` | Webhook messages, formats and retries |
| `src/api.rs` | HTTP routes and the event stream |
| `src/ui.rs`, `src/ui/` | The web page, in plain HTML, CSS and JavaScript with no build step |

## Roadmap

- Configurable anomaly thresholds
- Charts for the last 24 hours and 7 days
- A Telegram format for notifications
- Optional basic authentication for the page and the API

## License

[MIT](LICENSE)
