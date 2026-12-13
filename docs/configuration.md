# Configuration Reference

[中文版](zh/configuration.md)

lite-server uses three layers of configuration: **server config** (YAML file or CLI), **model config** (per-model `config.yaml`), and **orchestration config** (`orchestration` section in `server.yaml`). CLI flags override YAML values.

> **Upgrading from a previous major?** Breaking changes and old→new mappings: [migration.md](migration.md).

## Server Configuration (`server.yaml`)

Path: `server.yaml` (passed via `--config` or `-c`)

```yaml
server:
  http_port: 8000              # HTTP server port
  grpc_port: 8001              # gRPC server port
  metrics_port: 8002           # Prometheus metrics port
  host: 0.0.0.0                # Bind address (supports unix:/path/to/sock for UDS)
  timeout: 30.0                # Global request timeout (seconds). Bounds unary requests and
                               # pre-dispatch waits; it does NOT truncate streaming responses —
                               # a stream's overall deadline activates only via a client-specified
                               # x-lite-timeout / grpc-timeout. To govern long/idle streams use
                               # decoupled_idle_timeout_secs and max_concurrent_streams instead.
  threads: null                # Tokio worker threads (null = auto = CPU cores)
  cache_registry: false        # Snapshot registry (strategy + active-version pins) to
                               # <repo>/.lite-server-registry.json on shutdown; restore on
                               # startup. Corrupt-file tolerant; delete the file to reset.
  graceful_timeout: 30.0       # Max seconds to wait for in-flight requests during shutdown
  shutdown_stream_grace_ms: 2000  # Negotiated-close window (ms) for in-flight streams at
                               # shutdown: near the end of the drain window every open stream
                               # is asked to wrap up (same protocol as the recycle grace
                               # cancel) so clients see a normal stream end; survivors are
                               # evicted with a terminal error. 0 = legacy hard-cut
  keepalive_timeout: 5.0       # HTTP keep-alive timeout (seconds); idle connections are
                               # reaped after this window (h1 idle reaper + slowloris-header
                               # guard). 0 = disable keep-alive entirely (h1-only; on TLS
                               # the h2 ALPN offer is dropped — h2 has no close semantic)
  stream_keepalive_interval_secs: 30.0  # Server-initiated liveness frames on streams
                               # (WS Ping / SSE `: keepalive` comment); 0 = off. Detects dead
                               # peers on silent streams and keeps NAT/LB state warm
  stream_channel_size: 64      # Per-stream chunk channel depth (worker->server, SSE, gRPC);
                               # a consumer lagging by more truncates the stream. Raise for
                               # burst tolerance (memory ~= size x chunk x concurrent streams)
  request_body_timeout_secs: 0.0  # Idle timeout for request-body reads (slowloris-body
                               # guard); resets as bytes flow, so large uploads are safe.
                               # 0 = off. h2 /bidi request bodies are exempt (idle is legal)
  http2_keepalive_interval_secs: null  # HTTP h2 PING interval (dead-peer detection only);
                               # null = off. Distinct from grpc.http2_keepalive_*
  http2_keepalive_timeout_secs: null   # h2 PING ack timeout (needs the interval set)
  max_connections: 0           # Hard cap on open HTTP connections (TCP+TLS); over-cap
                               # closed at accept. 0 = unlimited (default)
  compression: false           # gzip HTTP responses; SSE excluded, WS unaffected
  request_decompression: false # gzip request bodies decoded before handlers (all HTTP
                               # routes except h2 /bidi, which stays 415). Decompressed
                               # bytes count against max_request_body_bytes (zip-bomb
                               # guard). Only gzip; other encodings → 415.
  socket_mode: 0o666           # chmod for a unix: UDS host. The HTTP UDS also serves
                               # admin, so on multi-tenant hosts set 0o600 (owner-only).
  # TLS/mTLS (see "TLS / mTLS" section below) — all optional, off by default
  tls_cert_path: null          # Server certificate chain PEM; requires tls_key_path
  tls_key_path: null           # Server private key PEM; requires tls_cert_path
  mtls_ca_path: null           # Client CA bundle PEM; when set, client certs are REQUIRED (mTLS)
  tls_min_version: null        # "1.2" (default) or "1.3"
  # sequence_id — opt-in per request via x-sequence-id / the gRPC sequence_id
  # field (routing affinity) and the KServe parameters.sequence_start/end
  # markers (lifecycle state machine); absence leaves routing and admission
  # exactly as before.
  sequence_ttl_secs: 3600.0    # Seconds a sequence entry is kept after last use:
                               # the affinity mapping AND the lifecycle Open/Closed
                               # state (closed ids stay reserved this long so a new
                               # sequence cannot silently reuse them). Per-process
                               # memory only — a restart forgets every sequence.
  max_sequences: 65536         # Upper bound on tracked sequence entries (approx LRU
                               # for the affinity map). Lifecycle entries live in a
                               # separate map with the same bound and are never
                               # evicted live: at capacity, new lifecycle sequences
                               # are rejected (503) after expired cleanup instead of
                               # forgetting state. Multi-instance fleets do not share
                               # either map.
  balance_abs_threshold: 2     # Abandon a sticky worker once its in-flight exceeds the
                               # least-loaded by this many (SGLang --balance-abs-threshold; 0 = off)
  balance_rel_threshold: 1.5   # Relative complement (...* multiplier; 0.0 = off)
  decoupled_idle_timeout_secs: 300.0  # Idle timeout (s) for a DecoupledInfer stream — no
                               # chunk within this window → server closes + cancels the worker.
                               # 0 = disabled (stream lives until model close / client cancel)
  stream_first_chunk_timeout_secs: 0.0  # Time-to-first-chunk bound (s) for every streaming
                               # transport (SSE, WebSocket, gRPC stream/decoupled/bidi, custom
                               # routes, ensemble steps). Applies only until the first chunk:
                               # a stream that yields its first chunk in time is unaffected
                               # afterwards (the normal deadline/idle bounds take over).
                               # 0 = disabled (default).
  # Overload protection
  max_inflight: 4096          # Global in-flight inference cap. Inference beyond this concurrent
                               # count is rejected 503 / gRPC Unavailable + Retry-After. Health/admin
                               # endpoints are exempt (probes stay reachable). 0 = unlimited.
  max_request_body_bytes: 67108864 # Per-request body cap (bytes). Oversized → HTTP 413 / gRPC
                               # ResourceExhausted. Default 64 MiB; null = platform default
                               # (axum 2MB / tonic 4MB). Memory budget: value × in-flight requests.
                               # Inference bodies only — artifact uploads are NOT gated by this.
  max_upload_bytes: null       # Model-repository UPLOAD cap (bytes): total per upload request,
                               # enforced mid-stream (HTTP multipart) / per message (gRPC
                               # UploadModel). Oversized → HTTP 413 / gRPC ResourceExhausted.
                               # null (default) = unlimited — artifacts are legitimately GB-scale.
  max_concurrent_streaming_dags: 128  # Global cap on concurrent STREAMING ensemble DAGs. Streaming
                               # steps bypass the queue (no backpressure), so this semaphore is the
                               # memory bound: worst-case residency ≈ value × 64 × max chunk size.
                               # Excess requests are rejected immediately (HTTP 429 / gRPC
                               # ResourceExhausted, no queueing). 0 = unlimited.
  # Trusted-proxy client-IP cleansing — fail-safe by default.
  trusted_proxies: []          # CIDRs/IPs of fronting proxies whose X-Forwarded-For /
                               # X-Real-IP are honored. Empty (default) = the direct TCP peer is
                               # always used and client proxy headers are IGNORED (prevents forged-
                               # IP rate-limit bypass). List your gateway/proxy here for its
  trusted_origins: []         # Extra exact origins (scheme://host[:port]) admitted by the admin
                               # CSRF guard. Needed when a reverse proxy relays the browser Origin
                               # but rewrites Host. Empty (default) = Host match only.
                               # forwarded client IPs to reach key=ip rate-limiting.
  # Global CORS policy (applied when no per-model policies.cors matches, and
  # to non-model routes). null (default) = CORS pass-through (no headers attached).
  # Same shape as the per-model policies.cors (allow_origins/methods/headers,
  # expose_headers, allow_credentials, max_age_secs).
  cors: null

logging:
  level: info                  # Log level: trace, debug, info, warn, error. Runtime-adjustable
                               # for the Rust core via GET/POST /v2/logging (never persisted;
                               # a valid RUST_LOG locks the endpoint with 409)
  format: text                 # text | json. Applies to stdout and both file sinks; json
                               # emits one object per line for Loki/Elastic/CloudWatch.
  info_output: null            # Separate file for info-level logs
  error_output: null           # Separate file for error-level logs (error-only, not runtime-adjustable)
  rotation: none               # none, size, daily, hourly
  max_size: 100                # Max log file size in MB (rotation=size)
  backup_count: 7              # Number of rotated log files to keep
  hostname_in_log_name: false  # Inject system hostname: server.log -> server-<host>.log
  # Process-global: the tracing subscriber and its log-file writers are installed
  # once per process. An in-process re-serve (for example a runtime restart during
  # a config reload) reuses the first serve's logging configuration; runtime level
  # changes still apply, but a different logging block (new files, format,
  # rotation) takes effect only in a new process.

grpc:
  enabled: true                # Enable gRPC server
  host: null                   # gRPC bind host; null = follow server.host ("unix:/path" = UDS)
  # Separate bind for the LiteAdmin service only. UDS recommended — a UDS
  # admin socket is created owner-only (0o600) by default.
  admin_bind: null             # e.g. unix:/var/run/lite-admin.sock or 127.0.0.1:9001
  http2_keepalive_interval_secs: null  # HTTP/2 PING interval; null = disabled
  http2_keepalive_timeout_secs: null   # PING ack timeout (needs the interval set)
  http2_adaptive_window: false         # BDP-adaptive HTTP/2 flow-control window
  http2_max_frame_size: null           # Max HTTP/2 frame payload (bytes); null = tonic default
  response_compression: false          # gzip gRPC responses; inference service only
  reflection: false                    # gRPC server reflection (opt-in): grpcurl/grpcui service discovery; carries the Admin access class (fail-closed to loopback unless access_control admin is configured)
  socket_mode: 0o666                   # chmod for a unix: gRPC UDS
  # TLS/mTLS — same semantics as the server.* TLS keys, applied to the gRPC listener
  tls_cert_path: null          # Server certificate chain PEM; requires tls_key_path
  tls_key_path: null           # Server private key PEM; requires tls_cert_path
  mtls_ca_path: null           # Client CA bundle PEM; when set, client certs are REQUIRED (mTLS)
  tls_min_version: null        # "1.2" (default) or "1.3"

metrics:
  enabled: true                # Run the dedicated Prometheus listener (server.metrics_port,
                               # plaintext — see TLS notes below). Scope note: the main-port
                               # /metrics route is ALWAYS mounted (Admin endpoint class) and is
                               # NOT affected by this switch.
  host: 127.0.0.1              # Bind address for that listener. UNSET = follow server.host,
                               # which defaults to 0.0.0.0 — so by default /metrics is readable
                               # by anyone who can route to the port, with NO authentication
                               # (the listener has none by design, so Prometheus can scrape it).
                               # Startup warns whenever the resolved address is not loopback.
  # GIE/EPP-compatible metric namespace: exposes
  # {namespace}:total_queued_requests / {namespace}:kv_cache_utilization on /metrics
  # (vllm-compatible naming for the Kubernetes LLM-autoscaler ecosystem).
  # Invalid namespaces fail fast at startup.
  metric_namespace: liteserver
  # /metrics/timeline window (per model/version ring buffer)
  timeline_max_points: 30      # data points kept per series (30 × interval = history depth)
  timeline_sample_interval_secs: 10  # sampling interval; also the /metrics/timeline resolution
  # /metrics/timeline p99 sliding window (per model/version latency samples)
  p99_window_max_samples: 1000 # sample cap; high-QPS versions reach it quickly
  p99_window_max_age_secs: 0   # age bound for samples; 0 = off (count-bounded only).
                               # Set it on low-QPS deployments so p99 cannot go stale for hours.

alerts:
  # /alerts evaluation thresholds (features.alerts stays the on/off switch).
  # Defaults shown; the engine evaluates on demand per GET /alerts.
  queue_depth_warning: 100
  queue_depth_critical: 500
  p99_ms_warning: 500
  p99_ms_critical: 2000
  # Counter-derived rules read the /metrics/timeline fields.
  error_ratio_warning: 0.05          # errors_per_s / max(qps, epsilon)
  error_ratio_critical: 0.2
  retries_per_s_warning: 1.0
  retries_per_s_critical: 10.0
  ejections_per_s_warning: 0.1
  ejections_per_s_critical: 1.0
  stream_errors_per_s_warning: 1.0
  stream_errors_per_s_critical: 10.0
  warmup_failures_per_s_warning: 0.01
  warmup_failures_per_s_critical: 0.1
  load_failures_per_s_warning: 0.01
  load_failures_per_s_critical: 0.1
  respawn_failures_per_s_warning: 0.01
  respawn_failures_per_s_critical: 0.1
  # Optional rules: 0 disables each threshold (both 0 = rule off).
  worker_rss_mb_warning: 0
  worker_rss_mb_critical: 0
  ttft_p99_ms_warning: 0
  ttft_p99_ms_critical: 0
  tbt_p99_ms_warning: 0
  tbt_p99_ms_critical: 0

health:
  # /readyz and the aggregate gRPC Health service "".
  # any (default): one serving (Ready|Impaired) version is enough.
  # all: every loaded version must be serving; a Pending/Loading/WarmingUp/
  #      Failed/Degraded version makes the server not-ready.
  readiness_policy: any

rate_limit:
  max_buckets: 65536           # Max distinct rate-limit buckets (per IP/route key).
                               # Bounds memory under spoofed-source floods.
                               # 0 = unlimited.
                               # In-process (per-instance): N replicas → effective
                               # limit = N× configured value; use the upstream
                               # gateway for fleet-wide limits.

model_repository:
  path: ./model_repo           # Path to the model repository directory

features:
  # Breaking (migration M3): honor the x-lite-version canary-pin request
  # header. Default false = the header is IGNORED (clients cannot pin themselves
  # onto canary versions). Enable only in gray/debug environments.
  canary_override: false
  timeline: false              # Mount /metrics/timeline* and run the background sampler
  custom_metrics: false        # Register worker-declared custom metrics (opt-in)
  alerts: true                 # Mount /metrics/alerts
  version_compare: false       # Mount /v2/models/:model_name/compare
  streaming: true              # Master switch for SSE + WebSocket routes
  grpc_streaming: true         # stream_infer / decoupled_infer / bidi_stream RPCs (else Unimplemented)
  sse: true                    # SSE routes (also requires streaming: true)
  websocket_streaming: true    # WebSocket routes (also requires streaming: true)
  http_bidi: true              # h2 /bidi endpoint (also requires streaming: true)
  decoupled: true             # SSE /decoupled + WS /decoupled-stream (also requires streaming + transport toggle)
  streaming_metrics: true      # Streaming lifecycle metrics family (liteserver_stream*/streaming_*).
                               # Gating boundary + exempt metrics: observability.md §Streaming metrics.
                               # Independent of metrics.enabled — that one controls the dedicated
                               # listener, this one controls which series are recorded.
  accelerator_metrics: true    # Vendor-neutral accelerator families (liteserver_accelerator_*,
                               # device/accel labels) + GET /metrics/accelerator. Record path and
                               # route are gated together; zero cost until a model reports via
                               # lit_api.report_accelerator_metrics. observability.md §Accelerator metrics.

model_defaults:                # CLI-level defaults applied to all models
  max_queue_size: null         # Override max_queue_size for all models
  max_requests: null           # Override max_requests for all models
  max_requests_jitter: null    # Override max_requests_jitter for all models
  recycle_max_percent: null    # Override recycle_max_percent for all models
  request_timeout: null        # Override request_timeout for all models
  health_check_interval: null  # Override health_check_interval for all models
  max_retries: null            # Override max_retries for all models
  ejection_error_threshold: null   # Override ejection_error_threshold for all models
  ejection_timeout: null       # Override ejection_timeout for all models
  ejection_max_percent: null   # Override ejection_max_percent for all models
  ejection_max_timeout: null   # Override ejection_max_timeout for all models
  startup_timeout: null        # Override startup_timeout for all models
  health_check_timeout: null   # Override health_check_timeout for all models
  health_check_kill_threshold: null  # Override health_check_kill_threshold for all models
  worker_kill_timeout: null    # Override worker_kill_timeout for all models
  respawn_max_retries: null    # Override respawn_max_retries for all models
  crash_restart_enabled: null  # Override crash_restart_enabled for all models
  crash_restart_initial_delay_secs: null      # Override the first crash-restart backoff for all models
  crash_restart_max_delay_secs: null          # Override the exponential backoff cap for all models
  crash_restart_max_fast_attempts: null       # Override the fast-attempt count before the slow interval
  crash_restart_slow_delay_secs: null         # Override the slow crash-restart interval for all models
  crash_restart_reset_secs: null              # Override the crash-free reset window for all models
  crash_restart_rate_limit_per_minute: null   # Override the process-wide crash-restart budget
  health_check_kill_slow_interval_secs: null  # Override the post-cap health-kill interval
  hook_http_timeout: null      # Override hook_http_timeout for all models

tunables:                      # Server-level knobs (defaults shown; rarely need tuning)
  reconcile_coalesce_secs: 2.0     # Coalesce window: a burst of fs events -> one reconcile
  hot_reload_cooldown_secs: 3.0    # Cooldown between hot reloads per model/version
  watcher_debounce_secs: 2.5       # File watcher debounce window
  file_changed_timeout_secs: 60.0  # Timeout for one worker's FILE_CHANGED round-trip
  worker_stderr_tail_bytes: 65536  # Max stderr bytes retained for crash diagnostics
  worker_stderr_drain_secs: 5.0    # Wait for an exited worker to flush stderr
  unpack_timeout_secs: 120.0       # Upper bound for one .lma unpack invocation
```

## TLS / mTLS

Both listeners (HTTP `server.*` and gRPC `grpc.*`) support TLS and mutual TLS with rustls (pure-Rust, ring provider). TLS is opt-in per listener: set `tls_cert_path` + `tls_key_path` together.

```yaml
server:
  tls_cert_path: /etc/lite/tls/server.crt   # PEM chain (leaf first)
  tls_key_path: /etc/lite/tls/server.key    # PEM private key (chmod 600 recommended)
  mtls_ca_path: /etc/lite/tls/clients-ca.crt # optional: REQUIRE client certificates (mTLS)
  tls_min_version: "1.3"                     # optional; default "1.2"
grpc:
  tls_cert_path: /etc/lite/tls/server.crt   # independent settings from the HTTP listener
  tls_key_path: /etc/lite/tls/server.key
```

Rules enforced at startup:

- `tls_cert_path` / `tls_key_path` must be set **as a pair** — one without the other is a startup error.
- `mtls_ca_path` requires the pair (mTLS without a server certificate is meaningless).
- TLS is **mutually exclusive with UDS** (`unix:` host) — a Unix socket is already peer-credentialed.
- `tls_min_version` accepts `"1.2"` (default) or `"1.3"` only. TLS 1.3 is recommended.
- Invalid PEM, a key that does not match the certificate, or an empty CA bundle fail startup.

**Hot rotation (no restart).** The server watches the PEM files (10-second content poll, plus instant `SIGHUP` on Unix): when the files change — e.g. a cert-manager/Let's Encrypt renewal or a k8s secret-volume symlink swap — new connections use the new certificate, without dropping established connections. A failed reload (corrupt files, key/cert mismatch mid-rotation) keeps serving the previous certificate and logs an error; the next poll retries. The mTLS CA bundle rotates the same way.

**ALPN.** The gRPC listener advertises `h2` only; the HTTP listener advertises `h2` and `http/1.1`, so health probes and simple HTTPS clients keep working.

**mTLS client identity.** The verified client-certificate principal (URI SAN, else DNS SAN, else subject DN, else SHA-256 fingerprint) is recorded in the request context for access logs/audit. Access control does not consume it yet — API-key auth is configured separately per model (`policies.auth`).

**Deliberate policy notes:**

- **No CRL/OCSP revocation checking** — revocation is out of scope; rotate the CA bundle to exclude a compromised client.
- The `metrics_port` listener stays **plaintext and unauthenticated** — bind it to an internal network or loopback. With TLS enabled, the main port's Prometheus/probe/internal clients must use HTTPS (ALPN includes `http/1.1` for simple clients).
- The server warns at startup if the private key file is group/world-readable (`chmod 600` recommended); this is a warning, not a failure, to allow group-based deployments.

## Access Control

Endpoint classes: `admin` (HTTP `/admin/*` + gRPC LiteAdmin service), `inference`, `health`. `admin` / `inference` are configured per protocol (`http` / `grpc`); `health` takes a single shorthand applied to both.

- **Defaults (fail-closed admin)**: unconfigured `admin` → **loopback only** (UDS counts as loopback); unconfigured `inference` / `health` → public. Breaking change — see [migration.md](migration.md) M4.
- **Modes** (`mode` tag): `public` (explicitly open — the escape hatch) or `key` (API key: `key` = header name; secret from `value` / `value_env` / `value_file`, first present wins, resolved at startup — a missing source fails fast).
- Key comparison is constant-time. Denials: HTTP 401 / gRPC Unauthenticated. The `metrics_port` listener is not covered — scrape Prometheus there.
- **Always combine `key` mode with TLS** (P5-1) — without TLS the API key travels in cleartext and can be intercepted off the wire.
- **Key rotation**: secrets are resolved once at startup. Rotate by updating the secret source (`value_env` / `value_file`) and performing a rolling restart; prefer a secret source over inline `value` so rotation touches the secret store, not the config file.

```yaml
access_control:
  admin:
    http: { mode: key, key: x-admin-key, value_env: ADMIN_KEY }
    grpc: { mode: key, key: x-admin-key, value_env: ADMIN_KEY }
  inference:
    http: { mode: public }       # explicit — same as the default
  health: { mode: public }       # shorthand, applies to http + grpc
```

Per-model `policies.auth` is independent and stacks after this endpoint-level control.

## OpenAI-Compact (`/v1`) Auth

The `openai_compact.auth` gate (openai-compact protocol, stage 6) locks **only the 5 `/v1` endpoints** (`/v1/chat/completions`, `/v1/completions`, `/v1/embeddings`, `/v1/models`, `/v1/models/{model}`). KServe `/v2`, gRPC, custom routes and admin are untouched; **no loopback exemption** (once configured, every `/v1` request must carry the key).

- Same `mode` tag and secret sources as `access_control` (`value` / `value_env` / `value_file`, first present wins, resolved at startup — a missing source fails fast). Single key; rotate via the secret source + rolling restart.
- With the default header `authorization`, both `Authorization: Bearer <key>` (RFC 6750, what the official `openai` SDK sends) and the bare value are accepted, compared in constant time. A custom header name (e.g. `x-api-key`) is full-value comparison only.
- Denials: 401 with an OpenAI-shaped error body (`{"error": {message, type, param, code}}`). Unconfigured → current behavior (public, zero change).
- Independent of, and stacking with, both `access_control` and per-model `policies.auth`.

```yaml
openai_compact:
  auth:
    mode: key
    key: authorization            # OpenAI standard: Authorization: Bearer <key>
    value_env: OPENAI_API_KEY     # or value: "sk-..." / value_file: <path>
```

## CORS

Configured globally via `server.cors` or per model via `policies.cors` (per-model
overrides the global policy; omitting it falls back to `server.cors`, and `null`
defaults to pass-through — no headers attached). CORS is **not**
`tower-http::cors`: per-model policy override requires resolving the model from
the path at request time, which a statically-mounted `CorsLayer` cannot do. The
middleware resolves the effective policy (per-model → global) and applies the
rules below.

```yaml
server:
  cors:
    allow_origins: ["https://example.com"]  # exact match; "*" = any; "*.example.com" = subdomain wildcard
    allow_methods: ["GET", "POST"]
    allow_headers: ["Content-Type", "Authorization"]
    expose_headers: ["x-request-id", "x-processing-time-ms"]  # response headers visible to JS
    allow_credentials: false     # true → ACAC: true; forbidden with "*"
    max_age_secs: 7200           # preflight cache (s); Chrome caps at 7200
```

Eight security properties are enforced:

1. **Exact Origin match** — `Origin` is matched exactly against the configured
   `allow_origins` after normalization (lowercase scheme/host, default port
   stripped). No fuzzy matching.
2. **No reflection** — `Access-Control-Allow-Origin` is never set to the
   request's raw `Origin` as an echo. It is set only to (a) a configured origin
   that the request matched, or (b) the literal `*`. An unconfigured origin
   gets **no** ACAO.
3. **Reject `null`** — An `Origin: null` header (sandboxed iframes, `file://`,
   data URIs) is treated as no origin — no CORS headers are attached.
4. **No suffix confusion** — `https://evil-example.com` does not match
   `https://example.com`, and `https://a.notexample.com` does not match
   `https://*.example.com`. Subdomain wildcards (`*.example.com`) require a
   leading label (`a.example.com`) and never match the apex (`example.com`).
5. **Credentials + `*` rejected** — When `allow_credentials: true`, a wildcard
   `*` origin is **not** reflected — no ACAO is emitted (browsers forbid
   `Access-Control-Allow-Origin: *` together with
   `Access-Control-Allow-Credentials: true`). Configure explicit origins.
6. **`Vary: Origin` always** — Every CORS-relevant response carries
   `Vary: Origin` (preflight additionally carries
   `Vary: Access-Control-Request-Method` / `-Headers`) so a shared cache does
   not serve a response obtained for one Origin to a different Origin.
7. **Preflight validates method + headers** — A preflight (`OPTIONS` +
   `Access-Control-Request-Method`) attaches CORS headers **only** when the
   Origin is allowed **and** the requested method (`ACRM`) and every requested
   header (`ACRH`) are in the configured `allow_methods` / `allow_headers`. A
   non-qualifying preflight returns 204 with **no** CORS headers.
8. **`max_age` ≤ 7200** — `max_age_secs` defaults to 7200 — Chrome's cap on
   the preflight cache. Values above it are clamped by the browser anyway;
   configure ≤ 7200.

**Layering** — the CORS middleware is mounted **outside** access control: a
preflight `OPTIONS` short-circuits with 204 before authentication runs
(preflight carries no credentials). It is inside observability so the 204
carries `x-request-id`.

**WebSocket** — Browsers send no preflight and do not enforce ACAO on a
WebSocket handshake, so the CORS middleware cannot stop cross-site WebSocket
hijacking (CSWSH). The WS upgrade handler independently checks `Origin` against
the same engine (`ws_origin_allowed`). When no CORS policy is configured, WS
security relies entirely on access-control key authentication.

**Admin endpoints** — Admin-class endpoints are not browser-facing; the CORS
middleware skips them (no ACAO attached). Configure a global `server.cors`
policy only if you need cross-origin admin access.

**Admin CSRF guard & reverse proxies** — Unsafe-method admin requests riding
the loopback exemption are rejected when the announced `Origin`/`Referer` does
not match `Host` (a loopback address is not a loopback caller). A reverse
proxy that relays the browser's `Origin` but rewrites `Host` (the default
nginx `proxy_pass` shape) can never match; either preserve the original Host
(`proxy_set_header Host $host`) or list the UI's exact origin in
`server.trusted_origins` (normalized `scheme://host[:port]` entries, e.g.
`https://console.example`).

## Telemetry / OpenTelemetry

Full OpenTelemetry tracing + metrics SDK, exported over **OTLP/gRPC**. Two-level opt-in: a build-time cargo feature (`--features telemetry`) and a runtime switch (`telemetry.enabled`, default `false` → zero overhead). Both off ⇒ no OTel layer, no propagator, no exporter; the server behaves exactly as without OTel. Trace context reaches the Python worker via the existing `RequestMeta.headers` map (W3C `traceparent`/`tracestate`/`baggage`) — the worker reads it to correlate but creates no span (Rust-only; see [observability.md](observability.md)).

```yaml
callbacks:
  timeout_secs: 0.0            # Per-callback execution timeout; 0 = off. Dispatch is
                               # always bounded (64 in-flight; over-cap drops are counted
                               # in liteserver_callback_dispatch_dropped_total)

telemetry:
  enabled: false                       # opt-in. false = no OTel (zero overhead).
  otlp_endpoint: "http://localhost:4317"  # OTLP/gRPC collector (4317).
  protocol: grpc                       # grpc only this period; http = startup fail-fast (reserved, M6).
  sample_ratio: 1.0                    # ParentBased(TraceIdRatioBased(ratio)).
  health_admin_sample_ratio: 0.0       # Per-class ratio for health/admin spans (0 = probes not sampled).
  service_name: "lite-server"
  resource_attributes: {}              # merged with OTEL_RESOURCE_ATTRIBUTES env.
  otlp_headers: {}                     # OTLP auth, e.g. {"Authorization":"Bearer ..."}.
  export_interval_millis: 5000
  max_queue_size: 2048
  metrics_enabled: false               # OTel metrics SDK overlay (C4 exemplars).
  exemplars_enabled: false             # (reserved) exemplar filter — see observability.md.
  # Inbound W3C baggage is untrusted (M6): only allowlisted keys are kept and
  # forwarded to workers. Default [] = drop ALL inbound baggage.
  baggage_allowlist: []                # e.g. ["tenant", "experiment"]
  baggage_max_entries: 16              # Cap on kept baggage entries.
  baggage_max_entry_bytes: 128         # Per-entry key+value byte cap.
```

- **Build**: `cargo build --features telemetry` (and `cargo test --features telemetry` for telemetry tests). The default build does not compile the OTel SDK/exporter.
- **Sampling**: roots sampled at `sample_ratio`; child spans honour the inbound sampled flag. Health/admin roots use the independent `health_admin_sample_ratio` (default `0.0`) so high-frequency probes do not burn collector quota.
- **Exemplars (C4)**: with `metrics_enabled`, an `liteserver.request.duration` histogram is recorded over OTLP/metrics alongside the existing `/metrics`. Note: `opentelemetry_sdk 0.30` stubs exemplar reservoirs; real trace-linked exemplars need an SDK upgrade (tracked). Prometheus exemplar-storage + Grafana complete the metrics→trace link.
- **Shutdown**: traces/metrics are force-flushed with a 5s cap during graceful shutdown.

## Model Configuration

Path: `model_repo/{model_name}/{version}/config.yaml`

All fields are optional. Omitted fields use defaults.

```yaml
# Backend
backend: python                # Runtime that executes this version: python (default) | rust
                               # ("external" is reserved and rejected at validation).
                               # Orthogonal to the model type (plain model vs ensemble).
backend_manifest: null         # backend=rust only: manifest file inside the version directory
                               # (typically worker.toml), passed to the worker via --manifest.
                               # Optional; when omitted no --manifest is emitted. Ignored for python.
backend_executable: null       # backend=rust only: worker binary the supervisor spawns and
                               # respawns, relative to the version directory (e.g. bin/my_model).
                               # Optional; defaults to bin/<model_name> with the platform
                               # executable suffix (.exe on Windows). Ignored for python. Both
                               # paths must be relative and stay inside the version directory —
                               # absolute paths and ".." segments are rejected (see
                               # "Backend Selection").

# Batching
max_batch_size: 1              # Max requests per batch (1 = no batching)
batch_timeout: 0.0             # Max seconds to wait for a forming batch to fill when
                               # traffic is sparse (0 = no waiting). Not a strict
                               # high-load upper bound: the biased collector drains
                               # the queue first, so under a sustained backlog a
                               # batch keeps filling to max_batch_size and flushes
                               # on size; 0 does not force per-request dispatch
                               # while the queue keeps producing items.
adaptive_batching: false       # Dynamically adjust batch timeout based on queue pressure
min_batch_timeout: 0.001       # Minimum batch timeout when adaptive_batching is enabled
adaptive_queue_threshold: 10   # Queue depth threshold for adaptive batching

# Streaming
stream: false                  # Enable streaming output (requires stream_predict in model.py)

# Continuous Batching (LLM)
continuous_batching: false     # Enable continuous batching mode

# Worker Management
accelerator: null              # Device type label, passed through to device string (e.g. "cuda:0"); null = cpu
devices: null                  # Device assignment. Forms:
                               #   null / "auto"   → single device 0
                               #   4               → devices 0-3, round-robin
                               #   [1, 3]          → only devices 1 and 3
                               #   { "1": 2 }      → 2 workers on device 1 (explicit
                               #                     per-device counts; cannot combine
                               #                     with workers_per_device > 1)
                               # Each form is multiplied by workers_per_device except
                               # the map form. Under continuous_batching each unique
                               # device gets exactly one worker. A respawned/recycled
                               # worker always lands back on its original device.
workers_per_device: null       # Workers per device (null = 1)
startup_concurrency: null      # Max workers spawned+handshaken concurrently at load
                               # (null = 1, serial). >1 overlaps weight loading across
                               # workers; same-device workers then load concurrently,
                               # so size it against GPU memory headroom.
max_queue_size: 1000           # Max pending requests per worker
request_timeout: 0.0           # Per-request execution budget in seconds (0 = disabled).
                               # Independent of the request deadline: the server/client
                               # deadline (server.timeout fallback, overridden by
                               # x-lite-timeout / grpc-timeout) bounds the whole wait,
                               # while this bounds the worker dispatch/execution stage.
                               # Whichever expires first fails the request as 504 (gRPC
                               # DeadlineExceeded); queue_timeout_action=reject is the
                               # separate 503 path. With 0, a request routed to a worker
                               # that dies without its exit being classified as a crash
                               # (e.g. mid rolling-recycle / ejection windows) has no
                               # dispatch bound — the server/client deadline still applies,
                               # and the ZMQ response backstop (300 s) remains the final
                               # bound. Set a non-zero value if callers cannot tolerate
                               # waits until those backstops.
# Overload queue control. Per request, set the
# `x-lite-priority` header (integer, default 0). Client-supplied positive
# values are clamped to 0 — negative values deprioritize the request behind
# default traffic; a client can never preempt default-priority traffic.
queue_timeout_secs: 0.0        # Max enqueue age (seconds) before
                               # queue_timeout_action applies: covers the
                               # channel wait, batch buffering, and waiting
                               # for a replacement worker, up to the FIRST
                               # worker execution attempt (0 = disabled,
                               # default). Once an execution attempt has been
                               # made, retries/backoff are governed by
                               # request_timeout and the retry policy.
queue_timeout_action: delay    # delay (default; let request_timeout govern) | reject
                               # (each expired request returns 503 /
                               # gRPC Unavailable once queue_timeout_secs elapses)
max_requests: 0                # Rolling recycle: each worker restarts after serving N
                               # requests (0 = disabled); siblings keep serving.
                               # Streaming requests count too: one per stream open
                               # (SSE/WS/gRPC/bidi/decoupled/custom-route, and one
                               # per ensemble DAG node). The recycle drain waits for
                               # in-flight streams on the slot (see
                               # recycle_stream_drain_timeout_secs).
                               # Crossed workers beyond the recycle_max_percent cap
                               # keep serving and wait their turn, relaying once a
                               # replacement is ready (workers may serve over budget
                               # when recycling is slower than crossing, but requests
                               # are never rejected because of a recycle)
max_requests_jitter: 0         # Per-worker jitter for max_requests (staggers recycles)
recycle_max_percent: 10        # Max % of workers roll-recycling at once (1-100);
                               # cap = workers × percent / 100, at least 1
count_streams_toward_max_requests: true
                               # Count streaming requests toward max_requests at
                               # stream open (default true). false = legacy behavior
                               # (pure-streaming workers never roll-recycle).
recycle_stream_drain_timeout_secs: 60.0
                               # Seconds the recycle drain waits for in-flight
                               # STREAMS on the slot before force-evicting them
                               # (client-visible terminal error frame) and stopping
                               # the worker. Independent of the batch drain bound.
max_concurrent_streams: 0      # Max concurrent streams per version (0 = unlimited,
                               # default). Streams bypass the queue, so without a
                               # cap a stream flood has no memory bound. Over-cap
                               # opens are rejected 429 / ResourceExhausted +
                               # Retry-After.
recycle_stream_grace_ms: 2000  # Grace window (ms) after the recycle stream-drain
                               # timeout: in-flight streams are asked to wrap up
                               # and close themselves (client sees a normal Done
                               # instead of an eviction error). 0 = evict
                               # immediately.
health_check_interval: 15.0    # Active health check interval in seconds (0 = disabled)

# Worker Resilience
max_retries: 3                 # Total dispatch attempts for a failed batch across
                               # workers: the first attempt plus retries on OTHER
                               # workers. 0 or 1 = first attempt only (no retry);
                               # 2 = first attempt + 1 retry; 3 (default) = first
                               # attempt + 2 retries. With a single worker there is
                               # no other worker to retry on, so only the first
                               # attempt happens regardless of this value. This is
                               # the total attempt count, not a count of retries
                               # after the first attempt.
ejection_error_threshold: 3    # Consecutive errors before ejecting a worker (0 = disable)
ejection_timeout: 30.0         # Base seconds an ejected worker stays out; backoff grows
                               # ×2 per consecutive ejection (half-open probe after each
                               # backoff: one success closes, one failure re-opens longer)
ejection_max_timeout: 300.0    # Cap for the per-worker circuit-breaker backoff (B1)
ejection_max_percent: 50       # Max % of workers ejectable at once (1-100). An approximate
                               # cap under concurrent ejections (the live count is a racy
                               # snapshot), and a tiny fleet always allows at least one worker
                               # even when the percentage rounds to zero.
startup_timeout: 60.0          # Max seconds to wait for a worker "ready" handshake;
                               # a timed-out replacement is killed and its stderr tail is
                               # attached to the error
health_check_timeout: 5.0      # Seconds per health-check probe before timing out
health_check_kill_threshold: 0 # probe failures before kill+respawn (0=disabled); on reaching it the worker is killed and respawned, reusing its bound ZMQ socket
worker_kill_timeout: 10.0      # Graceful-stop budget: on unload/shutdown the worker receives a
                               # stop message and has this long to run teardown() and exit before
                               # SIGKILL; also the OS reap wait after the kill
respawn_max_retries: 2         # Retries after a failed worker respawn (timeout/crash/spawn
                               # error) before the slot is left out; delay doubles from 2s.
                               # 0 = no retry
crash_restart_enabled: true    # Respawn a worker that exits unexpectedly; false leaves the slot
                               # out of rotation until a manual reload
crash_restart_initial_delay_secs: 2.0   # First crash-restart backoff; doubles per consecutive crash
crash_restart_max_delay_secs: 60.0      # Cap for the exponential crash-restart backoff
crash_restart_max_fast_attempts: 5      # Fast exponential attempts before switching to the slow
                                        # interval
crash_restart_slow_delay_secs: 300.0    # Interval between crash restarts past the fast-attempt cap;
                                        # retries never stop while the model stays configured
crash_restart_reset_secs: 600.0         # Crash-free seconds after which a slot's crash streak resets
crash_restart_rate_limit_per_minute: 6  # Process-wide crash-restart budget per sliding minute;
                                        # excess restarts defers to the slow interval (0 = unlimited)
health_check_kill_slow_interval_secs: 300.0  # Minimum seconds between health kills after the
                                             # consecutive-kill cap; 0 = stop escalating permanently

# A crashed or OOM-killed worker is restarted by default (crash_restart_*).
# `health_check_kill_threshold` stays opt-in because a synchronous model
# method blocks the worker's event loop, so a legitimately busy worker and a
# hung one both stop answering probes. Enable it when synchronous work is
# bounded (or the model is async): repeated probe failures then kill and
# respawn a genuinely wedged worker instead of only ejecting it from routing.

# Worker Lifecycle Hooks
hooks:
  on_ready: null               # Shell command on worker ready
  on_exit: null                # Shell command on worker exit
  on_error: null               # Shell command on worker error
  on_ready_http: null          # HTTP callback on worker ready
  on_exit_http: null           # HTTP callback on worker exit
  on_error_http: null          # HTTP callback on worker error
  hook_http_timeout: 5.0       # Seconds for a lifecycle HTTP hook request
  # HTTP hook format:
  # on_ready_http:
  #   url: "http://notify.internal/worker-ready"
  #   method: POST             # GET or POST (default: POST)
  #   body_template: '{"model":"$MODEL","worker":$WORKER_ID}'
  # Available variables: $MODEL, $VERSION, $WORKER_ID, $EXIT_CODE, $REASON

# Hot Reload
hot_reload: false              # Enable file watching for hot reload
hot_reload_patterns:           # Glob patterns to watch
  - "*.py"

# Policies (enforced by the Rust server, per model version)
policies:
  auth: { header: "X-API-Key", keys: ["${API_KEYS}"] }  # ${VAR} = env var; empty keys = any non-empty value
  rate_limit: { requests_per_minute: 60, key: ip, burst: 100 }  # key: "route" | "ip"
  cors:                          # Per-model policy (overrides server.cors). Omit = fall back to global.
    allow_origins: ["https://example.com"]  # exact match; "*" = any; "*.example.com" = subdomain wildcard
    allow_methods: ["GET", "POST"]
    allow_headers: ["Content-Type", "Authorization"]
    expose_headers: ["x-request-id", "x-processing-time-ms"]  # response headers visible to JS
    allow_credentials: false     # true → ACAC: true; forbidden with "*"
    max_age_secs: 7200           # preflight cache (s); Chrome caps at 7200
  request_log: {}                # Access log: method, path, status, elapsed
  warmup:                        # Warm the engine before serving (default off)
    enabled: true                #   false = version goes straight to Ready (no behavior change)
    scope: worker                #   worker (default) = full sample set on EVERY worker process;
                                 #   version = keep the configured total, round-robin across workers
    respawn: true                #   re-warm a replacement worker after respawn (default true); the
                                 #   re-warm runs in the background (respawn never blocks crash
                                 #   recovery); a failed re-warm force-ejects the slot (version → Impaired)
    samples:                     #   dummy inputs, consumed in order — one file per input
                                 #   shape/batch (M7; legacy dummy_input_ref/iterations removed)
      - input_ref: warmup/batch1.json   # dummy request-body JSON, relative to the model dir
        iterations: 3            #   dummy inferences for this sample (default 1)
        route: /predict          #   target route (default /predict); any other absolute path
                                 #   invokes a custom @route handler directly on the pinned worker,
                                 #   preferring POST when declared, otherwise the first declared method
        headers: {}              #   extra request headers carried on this sample
        mode: unary              #   unary (default) | stream (uni-stream via StreamOpen)
        completion: first_chunk  #   stream only: first_chunk (default; cancel after the first
                                 #   chunk — bounded cost) | drain (consume to Done)
      - input_ref: warmup/batch8.json   # another shape/batch (default iterations: 1)
    timeout_secs: 30.0           #   per-ITERATION budget (0 = fall back to request_timeout; 0 there = no bound)
    total_timeout_secs: 0        #   whole-run budget across all units (0 = none, default).
                                 #   With 0, a worker that accepts but never answers blocks the
                                 #   load-path warmup indefinitely; the respawn re-warm is still
                                 #   bounded by a fallback of max(startup_timeout, 300s)
    concurrency: 1               #   dummy inferences in flight per worker group (default 1 = serial)
    retries: 0                   #   retries per failed unit, 500ms apart (default 0 = fail-fast)

# Callbacks (data hooks around the inference pipeline)
callbacks:                     # Callback class paths loaded at worker startup
  - my_package.callbacks.AuditLogger
```

> **Note on `hot_reload` scope:** it restarts (or, with an
> `on_file_changed` hook, refreshes in-process) workers of
> **already-loaded** versions when their files change. A change to
> `config.yaml` itself bypasses the `on_file_changed` hook and always
> restarts the workers from the on-disk config (`max_batch_size` and other
> constructor parameters cannot be refreshed in-process); a reload that
> fails validation is refused **before** unloading, so the previous workers
> keep serving. With
> `control_mode: "auto"`, adding/removing version directories is handled
> exclusively by the reconcile task. The legacy behavior of auto-**loading**
> brand-new versions under `hot_reload: true` with a non-auto
> `control_mode` was **removed in 0.7.7** — only a **directory Create
> event** logs a WARN that a new version appeared (never auto-loaded);
> editing files inside an existing unloaded version directory is debug-level
> only, so normal development is not noisy. Load explicitly via the Admin
> API or switch to `control_mode: "auto"`.

### Backend Selection (Python vs Rust)

`backend` names the runtime that executes the version. `python` (the default
when omitted) runs `model.py` through the Python worker; `rust` spawns the
compiled worker binary named by `backend_executable`, defaulting to
`bin/<model_name>` (authoring guide:
[rust-worker.md](rust-worker.md)). `external` is reserved and rejected at
validation.

Rules enforced on load and on every reload:

- `backend: rust` treats both fields as optional. `backend_executable`
  defaults to `bin/<model_name>` with the platform executable suffix;
  `backend_manifest`, when set, is forwarded as `--manifest` (omitted
  otherwise). Either way each path must be a **relative path inside the
  version directory**. Absolute paths and `..` segments are rejected, so a
  stale or hand-edited config cannot execute a file outside the model
  repository.
- `backend: python` ignores both fields; `model.py` is the program.
- Repository discovery follows the same split: a version declaring a
  non-Python backend is discovered from its executable, so a Rust version
  directory needs no `model.py`. An unreadable or malformed `config.yaml`
  probes as the Python default and is then rejected by the loader.

The core launches an explicitly declared executable path **verbatim** — there
is no platform suffix rewriting, so on Windows an explicit value must name the
`.exe` file (e.g. `bin/my_model.exe`). Only the default (`backend_executable`
omitted) adds the suffix automatically.

**Content-addressed binary deploys.** Projects from
`lite-server init --template rust` never overwrite a running binary:
`make build` runs `deploy.py`, which copies the executable to
`bin/<name>-<hash12>` (keeping the `.exe` suffix on Windows) and then
atomically rewrites only the `backend_executable:` line in `config.yaml`.
With `hot_reload: true` and `hot_reload_patterns: [config.yaml]` (the
generated default) the file watcher turns that single-line change into a
model reload onto the new binary. Full flow and cleanup:
[deployment.md](deployment.md#updating-a-rust-backend-binary).

## Orchestration Configuration

Path: `server.yaml` (`orchestration` section)

Controls which models and versions to load at startup.

```yaml
control_mode: explicit         # "explicit", "auto" (reconcile repo changes), or "all" (load all models in repo)
poll_interval: 30              # Resync interval in seconds (when control_mode=auto)
load_models:                   # List of model names to load
  - my_model
  - another_model
models:                        # Per-model version strategies
  - name: my_model
    load_policy: explicit      # "explicit", "latest", or "all"
    versions_to_load:          # Versions to load (when load_policy=explicit)
      - "1"
      - "2"
    default_version: "2"       # Version to activate by default
    max_loaded_versions: null  # Max versions to keep loaded (null = unlimited)
    weights:                   # Canary traffic weights per version (versions not listed get weight 0)
      "1": 80
      "2": 20
```

### Load Policies

| Policy | Behavior |
|--------|----------|
| `explicit` | Only load versions listed in `versions_to_load` |
| `latest` | Load only the latest version (highest version number) |
| `all` | Load all available versions |

### Auto Mode (Reconcile)

With `control_mode: auto`, a background reconcile task keeps the registry in
sync with the model repository. Version directories appearing or
disappearing on disk trigger a reconcile in near-real-time (via the file
watcher, coalesced over a 2s window); every `poll_interval` seconds
(minimum 1, default 30) a full resync runs as a backstop in case watch
events are lost (e.g. on network filesystems):

- **Managed set**: the models listed in `load_models`. New version
  directories appearing on disk are loaded automatically (per each model's
  `load_policy`); versions removed from disk are unloaded.
- **Declarative semantics**: the orchestration config is the source of truth
  for managed models. Manual `load`/`unload` calls via the Admin API on a
  managed model are reverted on the next reconcile. Models not in
  `load_models` are left untouched.
- **Single authority**: in auto mode the file watcher never loads or
  unloads versions directly — it only restarts workers of already-loaded
  versions (`hot_reload`) and forwards lifecycle events to the reconcile
  task. All policy decisions (`load_policy`, `max_loaded_versions`) happen
  in one place.
- **Static config**: orchestration lives in `server.yaml` and is read once
  at startup; changing it requires a restart.
- **Capacity**: versions beyond a model's `max_loaded_versions` are skipped
  with a warning (no evict/reload thrash).
- For large repositories (>1000 models) increase `poll_interval` to reduce
  resync overhead.

## Online Config View / Edit (HTTP API)

Admin endpoints (fail-closed to loopback unless `access_control.admin`
credentials are configured) expose configuration at runtime; the Web UI's
model version page and instance detail page are built on them.

### Model version config

`GET /v2/models/{model}/versions/{version}/config` returns the version's
`config.yaml` as a JSON tree of **file** values (keys not written in the file
do not appear; CLI/default overlays are a load-time concern). Secrets are
redacted (`policies.auth.keys`, any `*_key`/`*_secret` leaf). The response
carries an `etag` over the file content.

`PATCH /v2/models/{model}/versions/{version}/config` applies an RFC 7386
JSON merge-patch to the file:

```json
{ "patch": { "max_batch_size": 32 }, "if_match": "<etag>", "mode": "apply_reload" }
```

- `mode: apply_reload` (default): write → validate-then-reload; a failed
  reload **rolls the file back** to its previous content.
- `mode: write_only`: atomic write (temp file + rename, `.bak` backup) with
  no reload; the in-memory config changes on the next reload.
- `mode: dry_run`: parse + validate the merged result only; nothing is
  written.
- `if_match` implements optimistic concurrency: a stale etag returns `409`
  with `current_etag`; `force: true` bypasses the check (same convention as
  destructive deletes).

PATCH always targets the file, never the in-memory object — memory state is
produced by load/reload only, so the drift report (`/v2/repository/drift`)
stays unambiguous.

### Server (instance) config

`GET /v2/server/config` returns the **effective** server `Config` as a JSON
tree plus per-leaf source labels:

```json
{
  "config": { "server": { "http_port": 8000, "...": "..." }, "...": "..." },
  "sources": { "server.http_port": "cli", "metrics.timeline_max_points": "file", "...": "default" },
  "redacted": ["access_control.admin.http.value", "..."]
}
```

- `sources` maps every leaf dot-path to `cli` | `file` | `default`. The
  attribution is **approximate**: fields set by CLI flags are `cli`; of the
  rest, a leaf equal to the built-in default reads as `default`, anything
  else as `file`. A value explicitly written into the file that happens to
  equal the default is labeled `default`.
- Redaction covers the literal secret of every access-control/openai-compact
  `key` cell, `telemetry.otlp_headers`, and any `*_key`/`*_secret` scalar
  leaf; the `redacted` array lists the affected paths.
- There is no write endpoint for server config yet; changes require editing
  `server.yaml` and restarting.

## CLI Flags

All server config fields can be overridden via CLI flags:

```bash
lite-server serve [flags]
```

| Flag | Description | Overrides |
|------|-------------|-----------|
| `--config`, `-c` | Path to YAML config file | — |
| `--port` | HTTP port | `server.http_port` |
| `--host` | Bind address | `server.host` |
| `--model-repo` | Model repository path | `model_repository.path` |
| `--timeout` | Global request timeout | `server.timeout` |
| `--log-level` | Log level | `logging.level` |
| `--log-format` | Log output format (text/json) | `logging.format` |
| `--log-info-output` | Info log output file | `logging.info_output` |
| `--log-error-output` | Error log output file | `logging.error_output` |
| `--log-rotation` | Log rotation strategy (none/size/daily/hourly) | `logging.rotation` |
| `--no-metrics` | Disable the dedicated metrics listener (main-port `/metrics` stays mounted) | `metrics.enabled` |
| `--grpc-port` | gRPC port | `server.grpc_port` |
| `--no-grpc` | Disable gRPC | `grpc.enabled` |
| `--no-streaming-metrics` | Disable streaming metrics | `features.streaming_metrics` |
| `--max-queue-size` | Max queue size for all models | `model_defaults.max_queue_size` |
| `--max-requests` | Rolling recycle: restart each worker after it serves N requests | `model_defaults.max_requests` |
| `--max-requests-jitter` | Per-worker jitter for max_requests | `model_defaults.max_requests_jitter` |
| `--recycle-stream-drain-timeout-secs` | Seconds a rolling recycle waits for in-flight streams before the negotiated close | `model_defaults.recycle_stream_drain_timeout_secs` |
| `--recycle-stream-grace-ms` | Grace window (ms) for the negotiated stream close after the recycle drain times out (0 = evict immediately) | `model_defaults.recycle_stream_grace_ms` |
| `--request-timeout` | Per-request timeout | `model_defaults.request_timeout` |
| `--health-check-interval` | Health check interval | `model_defaults.health_check_interval` |
| `--threads` | Tokio worker threads | `server.threads` |
| `--metrics-port` | Metrics port | `server.metrics_port` |
| `--graceful-timeout` | Graceful shutdown timeout | `server.graceful_timeout` |
| `--shutdown-stream-grace-ms` | Stream wrap-up budget after shutdown cancel (ms) | `server.shutdown_stream_grace_ms` |
| `--keepalive-timeout` | HTTP keep-alive timeout | `server.keepalive_timeout` |
| `--ejection-error-threshold` | Errors to eject a worker (0=disable) | `model_defaults.ejection_error_threshold` |
| `--ejection-timeout` | Ejected worker base backoff (s) | `model_defaults.ejection_timeout` |
| `--ejection-max-timeout` | Circuit-breaker backoff cap (s) | `model_defaults.ejection_max_timeout` |
| `--ejection-max-percent` | Max % workers ejectable | `model_defaults.ejection_max_percent` |
| `--max-retries` | Total dispatch attempts for a failed batch (first attempt + retries on other workers; 0/1 = first attempt only) | `model_defaults.max_retries` |
| `--startup-timeout` | Worker ready-handshake timeout (s) | `model_defaults.startup_timeout` |
| `--health-check-timeout` | Health probe timeout (s) | `model_defaults.health_check_timeout` |
| `--health-check-kill-threshold` | Probe failures before kill + respawn (0=disable) | `model_defaults.health_check_kill_threshold` |
| `--worker-kill-timeout` | Graceful-stop/teardown budget before SIGKILL; also OS reap wait after kill (s) | `model_defaults.worker_kill_timeout` |
| `--respawn-max-retries` | Retries after a failed worker respawn before the slot is left out (0=disable) | `model_defaults.respawn_max_retries` |
| `--hook-http-timeout` | Lifecycle HTTP hook timeout (s) | `model_defaults.hook_http_timeout` |

## Precedence

Configuration values are resolved in this order (highest priority first):

1. CLI flags
2. Server YAML file (`--config`)
3. Built-in defaults

For model config, the precedence is:

1. CLI `--max-queue-size`, `--max-requests`, `--max-requests-jitter`, `--request-timeout`, `--health-check-interval` (via `model_defaults`)
2. Per-model `config.yaml`
3. Built-in defaults

## Minimal Config Examples

### Development (single model, no config file)

```bash
lite-server serve --model-repo ./my_models
```

### Production (multiple workers, custom ports)

```yaml
# server.yaml
server:
  http_port: 8080
  host: 0.0.0.0
  graceful_timeout: 60.0
  keepalive_timeout: 10.0

model_repository:
  path: /opt/models

features:
  alerts: true
  streaming: true

logging:
  level: info
  info_output: /var/log/lite-server/server.log
  rotation: size
  max_size: 100
  backup_count: 10
  hostname_in_log_name: false
```

### LLM Serving (streaming + continuous batching)

```yaml
# model_repo/my_model/1/config.yaml
stream: true
continuous_batching: true
max_batch_size: 1
batch_timeout: 0.05
workers_per_device: 1
request_timeout: 120.0
```

For continuous-batching models the server dispatches one request per worker
call; the worker schedules sequences internally, so `max_batch_size` does not
drive queue-level batching (keep it at `1`).

CB add bodies are JSON (the parsed request object, matching the native JSON
contract); raw/binary payloads are not a CB path. The CB worker's inbound and
outbound queues each hold at most 1024 entries. Inbound overflow backpressures
the receive loop instead of dropping a request the server still awaits;
outbound overflow drops the newest response frame rather than blocking the
step thread, and the server's own deadline bounds the client, so the drop
surfaces as the client's timeout rather than an indefinite wait.

### Rust backend (minimal)

```yaml
# model_repo/my_model/1/config.yaml
backend: rust                     # worker binary defaults to bin/my_model (bin/my_model.exe on Windows)
```

The content-addressed deploy flow from `lite-server init --template rust`
writes an explicit `backend_executable` instead, and pairs it with hot reload
so each deploy becomes a reload:

```yaml
# model_repo/my_model/1/config.yaml
backend: rust
backend_executable: bin/my_model  # each deploy.py run rewrites this line to bin/my_model-<hash12>
hot_reload: true                  # the watcher turns each deploy's config edit into a reload
hot_reload_patterns:
  - config.yaml
```

### Production with Health-Check Kill and Hooks

```yaml
# model_repo/my_model/1/config.yaml
# Each worker rolls over after ~500 served requests (±50 per-worker jitter);
# siblings keep serving during a slot's recycle
max_requests: 500
max_requests_jitter: 50

# Probe every 10s; a worker that fails 3 consecutive probes is killed and respawned
health_check_interval: 10.0
health_check_timeout: 5.0
health_check_kill_threshold: 3

hooks:
  on_ready: 'echo "Worker $WORKER_ID ready for $MODEL"'
  on_error: 'curl -s -X POST http://alerts.internal/worker-error -d "{\"model\":\"$MODEL\",\"worker\":$WORKER_ID,\"reason\":\"$REASON\"}"'
  on_exit_http:
    url: "http://notify.internal/worker-exit"
    method: POST
    body_template: '{"model":"$MODEL","version":"$VERSION","worker":$WORKER_ID}'
```

## Build-Time Performance Options

### CPU target (`target-cpu`)

Rust release builds default to the baseline instruction set (x86-64 / generic
aarch64). Tuning `target-cpu` lets the compiler emit newer instructions
(AVX2, …), but a binary built for a newer CPU **crashes with SIGILL on older
CPUs** — choose per deployment target, never by "fastest on my machine".

Three-tier strategy:

1. **Local development** — set `target-cpu=native` in a machine-local
   `.cargo/config.toml` (do **not** commit it) for maximum dev-machine
   performance.
2. **CI / release builds for a known fleet** — pick the oldest CPU generation
   in the fleet: `x86-64-v2` (SSE4.2/POPCNT, ~2009+) or `x86-64-v3` (AVX2,
   ~2013+), e.g. `RUSTFLAGS="-C target-cpu=x86-64-v3" cargo build --release`.
3. **Published artifacts (pip wheels)** — leave unset (baseline). Wheels are
   installed on unknown hardware; baseline is the only safe choice.

Apple Silicon / aarch64: `target-cpu` accepts e.g. `apple-m1` for known
targets; the same fleet rule applies.
