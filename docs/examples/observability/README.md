# lite-server Observability Bundle

A self-contained Prometheus + Grafana starter kit for lite-server: scrape
config, recording/alerting rules, a Grafana dashboard, and a Compose stack.

Everything here targets the metric names emitted by lite-server's Prometheus
registry as documented in [docs/observability.md](../../observability.md) and
[docs/configuration.md](../../configuration.md). No metric is invented by this
bundle.

| File | Purpose |
|---|---|
| `prometheus.yml` | Scrape job for the dedicated metrics listener. |
| `rules.yml` | Recording rules and alert rules (SLO burn rate, latency, queue, resilience, memory). |
| `grafana-dashboard.json` | Grafana dashboard, UID `lite-server-observability`, title "lite-server Observability". |
| `docker-compose.yml` | Prometheus + Grafana, with optional commented Loki/OTel collector services. |
| `grafana/provisioning/` | Datasource and dashboard provider files used by Compose. |

## Ports and exposure

lite-server defaults:

| Listener | Default | Notes |
|---|---|---|
| HTTP | `server.http_port: 8000` | Inference + admin routes. |
| gRPC | `server.grpc_port: 8001` | Inference + LiteAdmin service. |
| Metrics | `server.metrics_port: 8002` | Dedicated Prometheus listener. |

- The dedicated listener at `:8002/metrics` is **plaintext and
  unauthenticated by design**, so a Prometheus scraper needs no credentials.
  Bind it to a private interface (`metrics.host`) and restrict the port at the
  network layer. The server warns at startup when the resolved bind address is
  not loopback.
- The main-port `/metrics` route is an **Admin-class** endpoint. It is always
  mounted and is *not* controlled by `metrics.enabled`; with no explicit
  `access_control.admin` configuration it is fail-closed to loopback. Prefer
  the dedicated listener for scraping.
- `metrics.host` defaults to unset, which follows `server.host`
  (default `0.0.0.0`). If you set it to `127.0.0.1`, a Prometheus container
  cannot reach it; either scrape from the host or bind to an address reachable
  from the scraper.

## Quick start

1. Start lite-server with the dedicated listener enabled (the default):

   ```yaml
   metrics:
     enabled: true
     # host: 127.0.0.1   # loopback only; scrape from the same host
     # host: 0.0.0.0     # reachable from a container/network; firewall it
   ```

2. Start the stack:

   ```sh
   cd docs/examples/observability
   docker compose up -d
   ```

3. Open Grafana at <http://localhost:3000> (anonymous Viewer; the local admin
   account is `admin` / `admin`, change it before exposing the port).
   The dashboard "lite-server Observability" is provisioned automatically.
   Prometheus is at <http://localhost:9090>.

The Compose stack scrapes `host.docker.internal:8002`. On Docker Desktop that
name resolves to the host automatically; on Linux it is enabled by the
`extra_hosts: host.docker.internal:host-gateway` entry. If lite-server runs in
the same Compose project, change the target in `prometheus.yml` to
`lite-server:8002` and attach the service to the same network.

To use an existing Prometheus instead:

```yaml
# prometheus.yml
rule_files:
  - /path/to/rules.yml

scrape_configs:
  - job_name: lite-server
    metrics_path: /metrics
    static_configs:
      - targets: ["127.0.0.1:8002"]
```

The rules use the `job="lite-server"` label in the scrape-health alert; keep
the job name or adjust that alert.

### Reloading rules

With `--web.enable-lifecycle` (set in Compose):

```sh
curl -X POST http://localhost:9090/-/reload
```

Validate first:

```sh
promtool check rules rules.yml        # if promtool is installed
docker compose config                 # validates the Compose file
```

## Metrics used by this bundle

Labels in parentheses are the ones this bundle relies on. All series are
scraped from `/metrics`; process metrics refresh at scrape time.

### Traffic and latency

| Metric | Type | Semantics |
|---|---|---|
| `liteserver_requests_total` (`model`, `version`, `status`) | counter | Status is a 2xx/3xx/4xx/5xx family. Streaming requests count once at close (or pre-open rejection); client-disconnected streams stay 2xx with `liteserver_stream_cancelled_total` carrying the distinction. |
| `liteserver_request_duration_seconds` (`model`, `version`) | histogram | End-to-end duration. It **mixes unary and streaming** requests, and long streams dominate the tail; use TTFT/TBT for stream responsiveness. |
| `liteserver_request_outcome_duration_seconds` (`outcome`) | histogram | Same durations split by `success` (2xx/3xx) / `fail` (4xx/5xx). |
| `liteserver_info` (`version`) | gauge | Always 1; used as a "the registry is alive" sentinel. |

### Queue, concurrency, and workers

| Metric | Type | Semantics |
|---|---|---|
| `liteserver_queue_depth` (`model`, `version`) | gauge | Requests waiting in the dispatch queue. |
| `liteserver:total_queued_requests` (`model`, `version`) | gauge | GIE/EPP-compatible mirror of queue depth. The `liteserver` namespace is `metrics.metric_namespace` (default). |
| `liteserver_in_flight_requests` (`model`, `version`) | gauge | Accepted but not completed (queued + processing). |
| `liteserver_active_workers` (`model`, `version`) | gauge | Alive inference workers. |
| `liteserver_worker_saturation` (`model`, `version`) | gauge | Concurrent in-flight batches on the hottest worker. |
| `liteserver_worker_resident_memory_bytes` (`model`, `version`, `worker_id`) | gauge | RSS of one worker process. |
| `liteserver_workers_resident_memory_bytes` (`model`, `version`) | gauge | RSS summed over live workers. |

### Streaming responsiveness

| Metric | Type | Semantics |
|---|---|---|
| `liteserver_streaming_ttft_seconds` (`model`, `version`, `protocol`) | histogram | Time to first token. Gated by `features.streaming_metrics` (default on). |
| `liteserver_streaming_tbt_seconds` (`model`, `version`, `protocol`) | histogram | Time between tokens. Same gate. |

### Resilience and lifecycle

| Metric | Type | Semantics |
|---|---|---|
| `liteserver_retries_total` (`model`, `version`) | counter | Retried dispatch attempts. |
| `liteserver_worker_ejections_total` (`model`, `version`) | counter | Worker ejections after consecutive failures. |
| `liteserver_worker_respawns_total` (`model`, `version`, `reason`) | counter | Successful respawns. |
| `liteserver_worker_respawn_failures_total` (`model`, `version`, `reason`) | counter | Failed respawn attempts (counterpart to the success counter). |
| `liteserver_model_warmup_total` (`model`, `version`, `status`) | counter | Terminal warmup runs: `success` / `failure` / `timeout`. |
| `liteserver_model_warmup_duration_seconds` (`model`, `version`) | histogram | Warmup wall time on success and failure. |
| `liteserver_model_ready` (`model`, `version`) | gauge | 1 while serving (Ready/Impaired), 0 otherwise (including WarmingUp/Failed). |

Warmup traffic is synthetic and does not feed the real-traffic latency,
batch, queue-wait, or retry series.

## SLO guidance

The rules assume a **99.9% availability SLO over 30 days** (0.1% error
budget). The error signal is `liteserver_requests_total{status="5xx"}`.
`4xx` is excluded from the availability SLO because it includes client errors
and overload rejections (for example `429` stream rejections); the dashboard
shows the combined `4xx+5xx` ratio for visibility. If your contract treats
overload rejection as an availability failure, use `4xx|5xx` and tighten the
budget.

Multi-window burn-rate alerts (standard Google SRE constants):

| Alert | Windows | Burn rate | Budget consumed | Severity |
|---|---|---|---|---|
| Fast | 1h **and** 5m | 14.4x | 2% in 1h | critical |
| Slow | 6h **and** 30m | 6x | 5% in 6h | warning |

Both windows in a pair must breach before the alert fires, which suppresses
short spikes. `0.001` is the error-budget fraction; change it with the SLO.

Other thresholds are conservative starting points, not universal truth:

| Signal | Threshold | Rationale |
|---|---|---|
| End-to-end p99 | 2s for 10m | Mixed unary/stream histogram; tune per model and stream mix. |
| Streaming TTFT p99 | 5s for 10m | Cold-start tolerance for large models. |
| Streaming TBT p99 | 1s for 10m | Slow decode is usually capacity or backpressure. |
| Queue depth | >100 warning, >500 critical | Matches `alerts.queue_depth_warning` / `queue_depth_critical` defaults. |
| Worker saturation | hottest worker >=1 batch **and** queue >0 for 10m | Saturation alone is normal under load; a simultaneous backlog is the actionable condition. |
| Retry ratio | >5% for 10m | High retries amplify load and often precede ejection. |
| Ejections | any rate for 5m | Ejection means consecutive worker failures. |
| Respawn failures | any rate for 5m | A slot that cannot come back stays out of the pool. |
| Warmup failures/timeouts | any rate for 5m | Failed load-time warmup leaves the version not ready; failed respawn re-warm force-ejects the slot. |
| Model not ready | 0 for 15m | Failed or stuck-loading versions stay visible as 0. |
| Worker RSS | aggregate >8 GiB for 15m | Illustrative; set from host/GPU memory headroom. |

Note that the end-to-end p99 uses the process-lifetime histogram; it is not a
sliding window and is dominated by the largest observed streams.

## Importing the dashboard and rules

### Provisioned (recommended)

`docker compose up` mounts `prometheus.yml` and `rules.yml` into Prometheus and
provisions the datasource (`uid: prometheus`) and the dashboard JSON into
Grafana. No manual import is needed.

### Manual

- **Rules**: add `rules.yml` to Prometheus's `rule_files`, then reload.
- **Dashboard**: Grafana → Dashboards → New → Import → upload
  `grafana-dashboard.json` → select your Prometheus data source. The dashboard
  declares a `${datasource}` template variable and a `$model` filter
  (`label_values(liteserver_requests_total, model)`).

If `metrics.metric_namespace` is changed from the default `liteserver`, update
`liteserver:total_queued_requests` (rule and dashboard) to match the new
`<namespace>:total_queued_requests` name.

## Validating the bundle

```sh
cd docs/examples/observability
python -m json.tool grafana-dashboard.json > /dev/null
python -c 'import sys, yaml; [yaml.safe_load(open(f)) for f in sys.argv[1:]]' \
  prometheus.yml rules.yml docker-compose.yml grafana/provisioning/datasources/prometheus.yml grafana/provisioning/dashboards/lite-server.yml
promtool check rules rules.yml   # recommended if promtool is available
docker compose config > /dev/null
```
