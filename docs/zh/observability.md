# 可观测性

[English](../observability.md)

Prometheus 端点：`GET /metrics`（当 `telemetry.metrics_enabled` 开启时可叠加
可选的 OpenTelemetry 指标层）。本文涵盖指标参考与 OpenTelemetry 集成。

- [指标参考](#指标参考)
- [OpenTelemetry](#opentelemetry)

## 指标参考

流式请求级指标于 0.8.3 加入。本节记录指标、标签语义、桶变更与语义说明——
标签白名单的权威评审记录。

### 指标命名

所有原生 Prometheus 指标族都以 `liteserver_` 前缀开头（`liteserver_requests_total`、
`liteserver_kv_cache_utilization` 等）。worker 自定义指标导出为
`liteserver_<name>`；counter 名为 `<name>` 时导出为 `liteserver_<name>_total`，
若声明名本身已以 `_total` 结尾则不会重复追加（`my_predictions_total` →
`liteserver_my_predictions_total`）。GIE/EPP 兼容命名空间 `{namespace}:...`
（默认命名空间 `liteserver`）是独立的兼容接口，不属于此前缀方案。日志目标
`lite_server::audit` 是 tracing target（crate 名保留下划线），不是指标前缀。

### 请求级指标

| 指标 | 标签 | 说明 |
|---|---|---|
| `liteserver_requests_total` | `model, version, status` | **不**受 `features.streaming_metrics` 门控。HTTP 流式（SSE/WS/h2-bidi）现在记录关闭点与提前拒绝。断开的流保留 `2xx`，并另计一个取消计数器。 |
| `liteserver_request_duration_seconds` | `model, version` | 桶扩展了 `30/60/120`——分钟级流持续时间不再落入 `+Inf`。**语义：** 计入流式后，该直方图混合了 unary 与 stream 的端到端持续时间；长流会主导尾部。`/metrics/timeline` 的 p99 与 Admin `GetModelStats.avg_duration_ms` 同理。 |
| `liteserver_request_outcome_duration_seconds` | `model, version, outcome` | 按终结结果拆分的端到端持续时间（`outcome` 是封闭枚举 `success` \| `fail`：2xx/3xx → success，4xx/5xx → fail）。在与 `liteserver_request_duration_seconds` 相同的记录点观测；桶与之一致。为 `/stats` 的 `success`/`fail` 块提供数据。 |
| `liteserver_last_inference_timestamp_millis` | `model, version` | Gauge：最近一次请求结束的 epoch 毫秒。为 `/stats` 的 `last_inference` 字段提供数据；版本卸载会清除该序列，因此重新加载后它会重置为「从未」。 |
| `liteserver_http_request_body_bytes` | `content_type, route` | HTTP 请求体大小直方图。`content_type` = `json` \| `raw` \| `triton_binary`——`triton_binary` 覆盖 Triton Binary Tensor Data Extension 请求（`Inference-Header-Content-Length` > 0）。`route` = 匹配到的路径模式。桶覆盖 1 KB–256 MB。 |
| `liteserver_http_connections` | `transport` | 打开的 HTTP 连接数（`transport`：`tcp`/`tls`/`uds`）。连接级资源信号——空闲 keep-alive 连接、TLS 握手与 slowloris 占用在这里可见，而不是在请求指标中。不受门控。 |
| `liteserver_callback_dispatch_dropped_total` | `reason` | 被并发上限丢弃（`reason="concurrency"`，64 个在途）或被 `callbacks.timeout_secs` 截断（`reason="timeout"`）的回调分发。回调是 fire-and-forget；该计数器让这种丢失可见。不受门控。 |

### 进程与构建信息

| 指标 | 标签 | 说明 |
|---|---|---|
| `liteserver_info` | `version` | 构建信息；值恒为 1。启动时设置。 |
| `liteserver_process_resident_memory_bytes` | — | 服务器进程的 RSS。 |
| `liteserver_process_virtual_memory_bytes` | — | 服务器进程的虚拟内存。 |
| `liteserver_process_cpu_seconds_total` | — | 累计 CPU 时间（秒，跨核心）——单调计数器。 |
| `liteserver_process_start_time_seconds` | — | 进程启动时间（Unix epoch 秒）；uptime = `time() - this`。 |
| `liteserver_process_threads` | — | 线程数（仅在 Linux/Android 上填充；其他平台为 0）。 |

所有进程指标都在 `/metrics` 抓取时刷新（无后台任务）。unary 的提前拒绝
（进入队列前的 404/503/401/429/400）计入 `liteserver_requests_total`，
ensemble unary 顶层请求也计入（一个请求 = 一次计数；子模型步骤不计）。

### Worker 内存

Worker 进程是独立的 Python 进程，拥有自己的 PID；它们与服务器进程在同一
抓取时刷新中采样（在 spawn/respawn 时注册，在 unload 时移除）。

| 指标 | 标签 | 说明 |
|---|---|---|
| `liteserver_worker_resident_memory_bytes` | `model, version, worker_id` | 单个 worker 进程的 RSS。 |
| `liteserver_worker_virtual_memory_bytes` | `model, version, worker_id` | 单个 worker 进程的虚拟内存。 |
| `liteserver_workers_resident_memory_bytes` | `model, version` | 该版本所有存活 worker 的 RSS 总和——无需 PromQL `sum` 即可按版本告警。 |

未卸载即死亡的 worker（崩溃、驱逐、强制 kill）会在下一次抓取时移除其序列，
而不是冻结在最后的值；PID 复用通过进程启动时间检测。聚合只汇总存活的 worker。

### Warmup 指标

于 0.9.0 加入。两个指标族都在每次终结的 warmup 运行中各记录一次——无论是
加载时运行还是每次 respawn 重新预热（`warmup.respawn`）——并在版本卸载时清除。

| 指标 | 标签 | 说明 |
|---|---|---|
| `liteserver_model_warmup_duration_seconds` | `model, version` | 整轮运行的墙钟时间（所有样本 × 迭代 × worker 份额），成功**和**失败都会观测——失败运行的墙钟时间同样具有诊断价值。 |
| `liteserver_model_warmup_total` | `model, version, status` | `status` ∈ `success` \| `failure` \| `timeout`（封闭枚举；`timeout` 同时覆盖单次迭代与 `total_timeout_secs` 预算）。 |

Warmup 流量是合成的：批收集器绝不会把 warmup 条目与实时请求混入同一批，
全 warmup 的批次不计入任何真实流量序列——`liteserver_inference_duration_seconds`、
`liteserver_batch_size`、`liteserver_worker_inference_total`、
`liteserver_queue_wait_seconds` 与 `liteserver_retries_total` 都保持为纯真实
流量信号。Warmup 推理也不消耗每 worker 的 `max_requests` 回收预算（worker 作用域
的 warmup 会把单位计数乘以 worker 数量；若计入，可能在每次加载后立刻回收一个
worker）。滚动回收表现为
`liteserver_worker_respawns_total{reason="rolling_recycle"}` 加上一次瞬时的
per-worker 驱逐。Respawn 重新预热失败还会额外计入
`liteserver_worker_respawn_failures_total{reason="warmup"}`。

### 模型统计端点（`/stats`）

`GET /v2/models/{name}/stats`（所有已加载版本）与
`GET /v2/models/{name}/versions/{v}/stats`（单个版本）渲染 Triton 统计信封；
gRPC `GetModelStats` 读取同一份进程内事实。返回的每个数字都来自已有的序列——
没有任何推导或估算：

| `/stats` 字段 | 来源 |
|---|---|
| `inference_count` | 该版本各状态族的 `liteserver_requests_total` 之和。 |
| `success.count` / `success.ns` | `liteserver_request_outcome_duration_seconds{outcome="success"}` 的样本计数 / 总和。 |
| `fail.count` / `fail.ns` | `liteserver_request_outcome_duration_seconds{outcome="fail"}` 的样本计数 / 总和。 |
| `queue.count` / `queue.ns` | `liteserver_queue_wait_seconds` 的样本计数 / 总和（提交 → 首次分发）。 |
| `compute_infer.count` / `compute_infer.ns` | `liteserver_inference_duration_seconds` 的样本计数 / 总和（队列分发 → worker 响应）。**按每次尝试：** 被重试的请求每次尝试贡献一个样本，因此这不是按请求延迟。 |
| `execution_count` | `liteserver_batch_size` 的样本计数（每个已执行批次一个样本）。 |
| `last_inference` | `liteserver_last_inference_timestamp_millis`（序列尚不存在时为 0）。 |

`compute_input`、`compute_output`、`cache_hit`、`cache_miss`、
`response_stats`、`batch_stats` 与 `memory_usage` **不由** lite-server 观测，
渲染为零值 / 空容器——这些零值是 Triton 信封形状的占位符，不是测量值。
纳秒总量是直方图 f64 秒总和的饱和转换（永不为负）。这些序列遵循标准标签纪律：
无法识别的模型名会折叠为有界的 `~unknown~` 标签，而不是按名称创建序列；版本
卸载会清除它们。

### 流式指标

下面详细的流生命周期指标受 `features.streaming_metrics` 门控（默认开启；
CLI `--no-streaming-metrics`），**唯一例外**是
`liteserver_stream_rejected_total`。`/metrics/timeline` 的
`active_streams` 字段派生自 `liteserver_streaming_connections`，因此门控
关闭时它会读到 0。

三条与流相邻的信号按设计保持**不受门控**——当你恰恰要关闭昂贵的逐 chunk
指标时，这些廉价的服务端级核算最需要精确：

| 指标 | 豁免原因 |
|---|---|
| `liteserver_requests_total` / `liteserver_request_duration_seconds` | 每个流仍在关闭点或打开前拒绝时计为一个请求；对它们门控会让请求级 SLO 失明。 |
| `liteserver_stream_rejected_total` | 拒绝核算与 `requests_total` 平行——关闭生命周期细节时，拒绝路径恰恰是最重要的。 |
| `liteserver_http_connections` | 连接级资源信号（空闲 keep-alive、TLS 握手、slowloris），与逐流细节正交。 |

流关闭**生命周期日志**（`stream closed`，携带关闭 `reason`——外加错误/取消
警告）同样不受门控：它是指标关闭后仍然保留的调试通道。相比之下，`stream
opened` 日志只在门控内触发。

| 指标 | 标签 | 说明 |
|---|---|---|
| `liteserver_streaming_connections` | `model, version, protocol` | 既有 gauge（`protocol`：`sse`/`websocket`/`http2`/`grpc`）。 |
| `liteserver_streaming_ttft_seconds` | `model, version, protocol` | 桶扩展了 `5/10/30/60`——冷启动 TTFT > 2.5 s 不再落入 `+Inf`。 |
| `liteserver_streaming_tbt_seconds` | `model, version, protocol` | 桶扩展了 `1/2.5/5`——缓慢的解码间隔不再落入 `+Inf`。 |
| `liteserver_streaming_chunks_total` | `model, version, protocol` | 既有计数器。 |
| `liteserver_stream_cancelled_total` | `model, version, protocol` | 客户端中断的流。断连仍保留 `requests_total{2xx}`；该计数器承载这一区分。 |
| `liteserver_stream_errors_total` | `model, version, stream_kind, kind` | 流错误。`kind` 是封闭枚举：`worker_error`/`deadline`/`idle`/`protocol`/`panic`（panic 仅能经由 WS writer 触发）。`cancel`/`done`/`worker_eof` 不计。 |
| `liteserver_stream_duration_seconds` | `model, version, stream_kind` | 流从打开到关闭的持续时间。桶为 `0.1/0.5/1/2.5/5/10/30/60/120/300`。 |
| `liteserver_stream_output_bytes_total` | `model, version, stream_kind` | 输出 chunk 字节数之和，按 chunk 累积，关闭时上报。 |
| `liteserver_stream_rejected_total` | `model, version, reason` | 打开前的流拒绝。`reason` 是封闭枚举：`concurrency_limit`（P10 DAG 上限——容量信号）/ `early_reject`（resolve/auth/rate-limit/not-ready/first-frame）。不受 `streaming_metrics` 门控。 |

#### `protocol` vs `stream_kind`

新的流式指标携带 `stream_kind` 标签——一个封闭的 6 值枚举：
`sse` / `ws` / `http2` / `grpc_stream` / `grpc_bidi` / `grpc_decoupled`。
既有的 `protocol` 标签值**保持不变**——既有查询保留其含义。`stream_kind` 与
`kind` 标签是封闭枚举，并与 `liteserver_worker_inference_total` 上的
`worker_id` 标签一同评审。关闭日志的 `reason` 字段是**日志字段，不是指标标签**。

### Ensemble 指标

Ensemble DAG 指标（0.9.0 ensemble 流式/增强批次）。入口指标
（`stream_open`/`stream_ttft`/`stream_tbt`/`stream_terminal` 与
`requests_total`）报告**ensemble 模型自身的名称**——即客户端视角，标签与
unary 请求完全一致。

| 指标 | 标签 | 说明 |
|---|---|---|
| `liteserver_ensemble_step_latency_seconds` | `ensemble, step, model, version, depth` | Ensemble DAG 中每步的延迟。`version` 仅在版本为**显式**指定时记录实际版本；`latest`/省略都归一化为 `"latest"`，因此活跃版本漂移不会扩大标签集（model × step × version）。`depth` = 嵌套深度（E1）。对流式步骤，延迟覆盖打开→关闭。桶扩展了 `10/30/60`——冷启动子模型 / 慢步骤 > 5 s 不再落入 `+Inf`。 |
| `liteserver_ensemble_streaming_active` | — | Gauge：并发流式 ensemble DAG 数（即 P10 信号量的使用量）。**全局，无标签**——与信号量同作用域；按模型的可见性来自上面的流式指标。 |
| `liteserver_ensemble_autoload_wait_seconds` | — | 直方图：ensemble DAG 步骤的子模型自动加载等待时长（P6 冷启动跟踪）。 |
| `liteserver_ensemble_pipeline_chain_depth` | — | 直方图：pipeline 链上的流式步骤数（§4.2）。 |
| `liteserver_ensemble_pipeline_channel_saturation_seconds` | — | 直方图：pipeline 链的 hop 间通道处于满状态（背压）的累计时间。 |
| `liteserver_ensemble_bidi_aggregate_bytes` | — | 直方图：为 bidi ensemble 请求聚合的字节数（D17 上游聚合）。 |
| `liteserver_ensemble_bidi_aggregate_seconds` | — | 直方图：聚合 bidi ensemble 请求所耗时间。 |

P10 拒绝语义：当 `server.max_concurrent_streaming_dags` 耗尽时，请求会被
**立即**拒绝（429——不排队）；该拒绝在 ensemble 分发处（所有传输）通过
`record_stream_rejected` 记录，并经由 `liteserver_requests_total`（状态
标签 `4xx`）、`liteserver_ensemble_streaming_active` gauge 与专用计数器
`liteserver_stream_rejected_total{model, version, reason}` 体现——
P10 上限对应 `reason="concurrency_limit"`（容量信号，可与客户端错误 4xx
区分），S1b 打开前拒绝（resolve/auth/rate-limit/not-ready/first-frame）
对应 `reason="early_reject"`。

### OTel 镜像

`liteserver.request.duration` 早已存在；现补充流式镜像：

| OTel 指标 | 属性 | 镜像自 |
|---|---|---|
| `liteserver.stream.ttft` | `protocol` | `streaming_ttft_seconds` |
| `liteserver.stream.tbt` | `protocol` | `streaming_tbt_seconds` |
| `liteserver.stream.duration` | `stream_kind` | `stream_duration_seconds` |
| `liteserver.stream.chunks` | `protocol` | `streaming_chunks_total` |

双重门控：只有 `features.streaming_metrics` **且** `telemetry.metrics_enabled`
同时开启时，才会发出 OTel 流式镜像（调用点位于 Prometheus 的
`record_stream_*` 函数内部，继承前者；后者关闭时 OTel meter 是 no-op）。

### OTel 导出健康（Prometheus）

遥测管道通过三个 Prometheus 计数器观测自身（始终注册；
`telemetry.enabled` 为 false 时保持为 0）：

| 指标 | 含义 |
|---|---|
| `liteserver_otel_spans_ended_total` | 进入导出管道的 span（处理器 `on_end`）。 |
| `liteserver_otel_spans_exported_total` | 成功导出到 collector 的 span（按批次）。 |
| `liteserver_otel_export_failures_total` | 失败的 OTLP 导出批次。 |

`ended − exported` 近似表示被丢弃的 span（BatchSpanProcessor 的满队列丢弃
无法直接观测）。启用遥测时，所有请求 span 还携带 `trace_id`/`span_id`
字段，因此 span 作用域内的纯文本日志会自动与追踪关联。

### 访问日志语义

`access_log_middleware` 测量到 handler 响应的时间——对 SSE/WS 流而言这是
**首字节时间**（响应头），而不是流持续时间。流持续时间可通过
`liteserver_stream_duration_seconds` 与结构化流生命周期日志查看
（`stream opened` / `stream closed`，其中 `reason` 来自 `StreamCloseReason`
枚举，外加每流的 `chunks`/`output_bytes`/`duration_secs`，以及
`stream ended with error`、`stream cancelled by client`）。流式请求的访问日志
延迟应按首字节时间来解读。

### 控制面审计（D27）

每个控制面**变更**都会发出结构化审计记录（HTTP admin handler 与 gRPC Admin
使用相同的记录形状）。只读端点（`ListModels`、`GetInfo`、健康检查）不审计。

| 字段 | 含义 |
|---|---|
| `action` | `load` / `unload` / `reload` / `delete` / `activate` / `set_routing` / `logging_update` |
| `model`, `version` | 目标模型（`set_routing` 的 version 为 `None`；`logging_update` 是服务器作用域，记录 `-`） |
| `request_id` | 关联的请求 id（gRPC Admin 侧回退为 UUID-v4） |
| `client_ip` | 对端地址（位于可信代理之后时按 XFF 清洗） |
| `principal` | 配置了 TLS 双向认证时的 mTLS 客户端 principal |
| `key_fingerprint` | 已配置 API key 的 SHA-256 十六进制前缀（12 字符）——可在日志中区分轮换前/后的 key，**而不会**写出密钥；公共 / 回环 / 未配置策略时为 `None` |
| `details` | 适用时的变更前后值，例如 `weights {"1": 70} -> {"2": 100}`、`previous_active=Some("1") -> 2`；失败同样审计（`activate` 未就绪） |

记录以 `info` 级别写入专用日志目标 `lite_server::audit`，且该目标在服务器
构建的每个过滤器中都被固定为 `info`——因此记录**无需额外配置**即可出现，
`logging.level: warn` 或限制性的 `RUST_LOG` 都无法将其静默。（注意日志 crate
名称使用**下划线**：`lite_server`，而不是 `lite-server`。）

若要围绕审计目标进行过滤，`RUST_LOG` 会完全取代配置的 `logging.level`，
因此它必须自带一个全局级别——只包含目标条目的指令列表会禁用其他所有目标，
从而静默掉所有普通服务器日志：

```sh
# correct: everything at warn, audit still at info
RUST_LOG=warn,lite_server::audit=info
# WRONG: no global level -> nothing but audit records is emitted
RUST_LOG=lite_server::audit=info
```

### 运行时日志级别控制（`/v2/logging`）

`GET/POST /v2/logging`（`logging` 扩展；Triton 字段形状——见
[docs/protocol.md](protocol.md)）可在不重启的情况下调整运行中服务器的
**Rust 内核**日志级别。作用域与限制：

- **仅 Rust 内核。** 该控制会同时移动内核的主过滤器与 info 文件过滤器；
  error 文件保持仅含 error，worker（Python）日志不受影响。
- **仅运行时。** 更改永不持久化——重启后回到配置的 `logging.level`。
- **`RUST_LOG` 锁定。** 当有效的 `RUST_LOG` 提供了生效过滤器时，GET 与 POST
  都返回 409：环境变量是运维方的权威，网络客户端不得静默改写它。无效的
  `RUST_LOG` 会回退到配置级别，此时端点仍可写。
- **审计不可静默。** 该控制安装的每个过滤器都会重新固定
  `lite_server::audit=info`，每次成功的 POST 都会写入一条 `logging_update`
  审计记录——包括把日志关到 `off` 的更新。
- 该端点归类为 Admin（默认 fail-closed 到回环），并受 admin CSRF 防护覆盖；
  若已由外部安装 tracing subscriber，则返回 503，而不是假装能控制他人的
  过滤器。

### Timeline 端点

`GET /metrics/timeline`（所有已加载版本）、`GET /metrics/timeline/{model}`
（活跃版本）与 `GET /metrics/timeline/{model}/versions/{version}` 返回内存
环形缓冲，按 `metrics.timeline_sample_interval_secs`（默认 10s）采样，每个
模型/版本最多 `metrics.timeline_max_points`（默认 30）个点。采样只读取既有
的 Prometheus registry——没有额外的记录点。

每个条目携带：

| 字段 | 来源 | 说明 |
|---|---|---|
| `timestamp` | 采样时间 | Unix 秒。 |
| `qps` | `liteserver_requests_total` 增量 | 所有状态族。 |
| `p99_ms` | 进程内延迟窗口 | 滑动窗口（`p99_window_*` 旋钮）。 |
| `queue_depth` | `liteserver_queue_depth` | |
| `active_workers` | `liteserver_active_workers` | |
| `active_streams` | `liteserver_streaming_connections` | 跨 `protocol` 求和；`features.streaming_metrics` 关闭时为 0。 |
| `in_flight` | `liteserver_in_flight_requests` | 排队中 + 处理中。 |
| `worker_saturation` | `liteserver_worker_saturation` | 最热 worker 的并发批次数。 |
| `ttft_p99_ms` | `liteserver_streaming_ttft_seconds` | 桶插值，跨 `protocol` 合并。进程生命周期直方图，**不是**滑动窗口；无流式流量时为 0。 |
| `tbt_p99_ms` | `liteserver_streaming_tbt_seconds` | 推导方式同 `ttft_p99_ms`。 |
| `stream_bytes_per_s` | `liteserver_stream_output_bytes_total` 增量 | 跨 `stream_kind` 求和，按采样窗口折算速率。 |
| `tokens_per_s` | `liteserver_tokens_generated_total` 增量 | 在模型经 worker 回调通道上报 token 之前为 `null`。 |
| `rss_mb` | `liteserver_workers_resident_memory_bytes` | 该版本存活 worker 的 RSS 总和，单位 MiB。 |
| `cpu_percent` | `liteserver_process_cpu_seconds_total` 增量 | 进程级，跨核心累计——可能超过 100。采样器自行刷新进程指标，因此不需要 scraper。 |
| `retries_per_s` | `liteserver_retries_total` 增量 | 按采样窗口折算速率。 |
| `ejections_per_s` | `liteserver_worker_ejections_total` 增量 | 按采样窗口折算速率。 |

早于该 schema 的实例会完全省略新字段；客户端必须把缺失字段视为「该实例
版本不支持」。

**降采样**：`?step=N`（整数 ≥ 1）保留每第 N 个点，并以最新样本为锚点，因此
最新的点总会被包含。`step=0` 返回 400。示例：24h 窗口（1440 个点）下，
`?step=5` 返回约 288 个点，覆盖整个窗口。

**响应头**：

| 头 | 含义 |
|---|---|
| `X-Timeline-Coverage` | 保留窗口（秒）（`timeline_max_points` × `timeline_sample_interval_secs`）——客户端能诚实展示的最长范围。 |
| `X-Timeline-Interval` | 点间距（秒）；客户端用它把期望的时间范围换算为 `step`。 |

**保留窗口**：默认值（30 × 10s = 5 分钟）适合实时调试。若需要 1 分钟
粒度的 24h 窗口：

```yaml
metrics:
  timeline_max_points: 1440        # 24h at 60s spacing
  timeline_sample_interval_secs: 60
```

内存开销受 `timeline_max_points` × 已加载版本数约束；环形缓冲按模型/版本
划分，并在卸载时回收。

### Token 计数：近似与精确

`liteserver_tokens_generated_total` 仍是**近似**的流式计数：每流输出 chunk
数。它作为参数传给 `collect_metrics`，**而不是**经由共享的 per-worker
`_metric_values` 通道，因此并发流不会相互污染。Unary 路径不填充它（没有
chunk 概念）。零 chunk 的流上报 0，Rust 侧 `> 0` 的守卫会让该序列不被暴露。

精确计数由模型通过同一 `Metrics` 帧的可选字段上报：

| 指标 | 标签 | 说明 |
|---|---|---|
| `liteserver_tokens_input_total` | `model, version` | 模型上报时的精确输入 token 数。 |
| `liteserver_tokens_output_total` | `model, version` | 精确输出 token 数。缺失或为零表示「未上报」；不会伪造数值。 |
| `liteserver_streaming_tpot_seconds` | `model, version, protocol` | 流关闭时按 `(duration - TTFT) / (output_tokens - 1)` 推导；仅在已知至少两个输出 token 和 TTFT 时记录。 |
| `liteserver_kv_cache_utilization` | `model, version` | 模型上报的最新 KV 利用率，范围 `[0,1]`。GIE/EPP 的无标签 `{namespace}:kv_cache_utilization` gauge 携带跨模型最大值，在模型上报前保持 NaN。 |

Python：`lit_api.report_token_usage(input_tokens=None, output_tokens=None)` 与
`lit_api.report_kv_cache_utilization(value)`；类型化 OpenAI unary/流式适配器
会自动镜像后端的 `usage`。Rust：`MetricsHandle::report_token_usage` 与
`report_kv_cache_utilization`。返回 `usage` 对象的模型不应再次上报相同的
token，否则计数器会重复计数。

`liteserver_prefill_ms` / `liteserver_decode_ms` 是模型上报的 gauge（仅在
为正值时记录）；能自行测量它们的模型可以上报，内核不会凭空生成数值。

### 加速器指标（厂商中立）

于 M4 admin 增强轮次加入。内核**不链接任何厂商 SDK**——模型代码读取自身
栈（pynvml、torch.mlu、torch.npu 等），并通过与 `tokens_generated` 相同的
worker `Metrics` 搭载通道，经 `lit_api.report_accelerator_metrics(device,
accel, ...)` 上报（所有值字段可选；省略的字段保持缺失）。读数是设备作用域、
每设备最新：worker 为每个 `(device, accel)` 对缓存一条读数，并附加到下一个
响应的 `Metrics.accelerator`，因此空闲模型在流量恢复前不会上报任何内容。

| 指标 | 标签 | 说明 |
|---|---|---|
| `liteserver_accelerator_utilization_percent` | `device, accel` | 计算利用率 0-100。 |
| `liteserver_accelerator_memory_used_bytes` | `device, accel` | 已用设备内存。 |
| `liteserver_accelerator_memory_total_bytes` | `device, accel` | 设备内存容量。 |
| `liteserver_accelerator_temperature_celsius` | `device, accel` | 设备温度。 |

标签白名单：`device`（槽位 id，例如 `"0"`/`"cuda:0"`）与 `accel`
（厂商标签：`cuda`/`mlu`/`npu`/…，实践中是有界的）仅对这几个指标族开放；
两个值都有长度上限（64 字符），且不同 `(device, accel)` 对的数量上限为
64——超出上限的对会被丢弃（一次性警告），绝不会创建为序列。由于这些指标族
不携带 `model`/`version` 标签，它们不参与版本卸载清除（一个设备可能被多个
版本共享）；对该对数量上限的约束才是边界机制。

`GET /metrics/accelerator`（特性开关 `features.accelerator_metrics`，默认
开启——固定指标族、标签有上限、没有后台采样器，不同于可选的、以 worker 命名
的 `custom_metrics`）以 JSON 数组返回每设备的最新读数：
`[{device, accel, utilization_percent, memory_used_bytes, memory_total_bytes, temperature_celsius, updated_at}]`。
未上报的字段为 `null`；`updated_at`（epoch 秒）暴露陈旧程度。没有任何上报时
数组为空（`[]`）——客户端应显示「模型尚未上报」的空状态，而不是错误。特性
关闭时该路由不挂载（404）。

`kv_cache_utilization` 被刻意保持不动：设备内存**不是** KV cache 的代理，
在模型显式上报 KV 利用率之前，GIE gauge 保持 NaN。

## OpenTelemetry

面向 lite-server Rust 内核的完整 OpenTelemetry tracing + metrics SDK，经
**OTLP/gRPC** 导出。W3C traceparent 跨 gateway→server→worker 边界传播，
tracing span 被桥接到 OTel，并提供 exemplar-ready 的指标叠加层。

### 仅限 Rust 的边界

Trace context 通过既有的 `RequestMeta.headers` map（`traceparent` /
`tracestate` / `baggage`）到达 Python worker。worker **读取**该 header 以
关联日志/trace_id，但**不创建 span**。因此分布式追踪止于 Rust 边界；深入
worker 的端到端追踪是后续事项（需要 Python 侧埋点）。无需修改 protobuf——
传播复用既有的 headers map。

### 两级 opt-in

1. **编译期**：cargo feature `telemetry` 门控 OTel SDK/exporter/bridge
   crate（`opentelemetry_sdk`、`opentelemetry-otlp`、
   `tracing-opentelemetry`）。默认构建**不**编译它们。
   ```sh
   cargo build --features telemetry
   cargo test  --features telemetry   # runs the telemetry tests
   ```
2. **运行时**：`telemetry.enabled: false`（默认）。为 `false` 时，subscriber
   上不附加任何 OTel layer，不设置全局 propagator，`extract`/`inject` 均为
   no-op——服务器行为与没有 OTel 时逐字节一致。设置 `telemetry.enabled: true`
   并把 `otlp_endpoint` 指向 collector 即可启用。

### 传播模型

- **HTTP**：最外层的 `observability_middleware` 一次性提取入站父上下文，
  缓存它（`OtelParentContext`），并创建一个链接到该父上下文的 `http.server`
  span（字段：`http.request.method`、`url.path`、`http.response.status_code`）。
  `context_middleware` 把缓存读入 `RequestContext.trace_cx`。没有其他层再次
  提取。
- **gRPC**：pre-call interceptor 把父上下文提取到 `RequestContext.trace_cx`；
  每个 handler 的 `inference` span 链接到它。
- **Rust→worker**：在每个 `RequestMeta` 构造点，当前活跃 span 的上下文被注入
  到 `headers`，因此 worker 的请求是 server/step span 的子节点（覆盖客户端
  提供的任何 `traceparent`）。
- **ensemble（防断裂）**：`execute_step` 构建一个链接到当前 trace 的子
  `ensemble.step` span，并注入到子步骤的 `headers`——否则每个 ensemble 步骤
  span 都会与父请求 trace 脱节。

### W3C 不变量

- 无效的 `traceparent`（全零 trace id / 非法十六进制）会被丢弃——请求重新
  开始自己的 trace（W3C 规则）。见 `extract_discards_invalid_traceparent`。
- `tracestate` 原样传递；`baggage` 按入站白名单指引
  （`telemetry.baggage_allowlist`）清洗。

### 采样与关闭

- 采样：`ParentBased(TraceIdRatioBased(sample_ratio))`——根 span 按
  `sample_ratio` 采样，子 span 遵循入站 sampled 标志。健康/admin 根使用独立
  的 `health_admin_sample_ratio`（默认 `0.0`），以免高频探测消耗 collector
  配额（见 configuration.md §Telemetry）。
- 关闭：优雅关闭时，traces 与 metrics 在阻塞线程上 `force_flush` 并关闭，
  上限 **5s**，因此缓慢/不可达的 collector 无法拖住 drain 窗口。0.30 的
  `BatchSpanProcessor`/`PeriodicReader` 运行在专用线程上，与 tokio runtime
  解耦（避免 opentelemetry-rust #2715 中的 `force_flush` 死锁）。

### Metrics SDK 与 exemplars

当 `telemetry.metrics_enabled: true` 时，一个 OTel metrics SDK
（MeterProvider + OTLP/gRPC MetricExporter + PeriodicReader）叠加在既有的
Prometheus `/metrics` 管道之上。每个请求结束时记录一个
`liteserver.request.duration` 直方图（带状态族属性）。

> **Exemplar 注意事项（2026-08-01）**：`opentelemetry_sdk 0.30.0` 把
> exemplar 水库实现为桩（`exemplars: vec![]`）——该版本**不会**发出真正
> 关联 trace 的 exemplar。span 内记录的管道是正确的且 exemplar-ready；发出
> exemplar 需要升级 OTel SDK（已跟踪的后续事项）。metrics→trace 的关联在
> collector 侧通过 Prometheus exemplar 存储 + Grafana 完成。`exemplars_enabled`
> 为那个未来的 SDK 预留。

### GenAI 语义约定

`gen_ai.*` span 属性名集中在一个文件 `src/telemetry/genai_attrs.rs` 中。截至
2026-07，OTel GenAI semconv 仍处于 **Development** 状态（2026-06 迁移到独立
仓库，无版本化发布，2025-08 发生过大规模重命名），因此我们**不**固定具体
字段——未来稳定发布只需改一个文件。6–12 个月后重新评估。

### 版本（经研究核实，2026-08-01）

| crate | 版本 | 说明 |
|---|---|---|
| `opentelemetry`（core） | 0.30 | `trace` + `metrics` features；常量依赖（无 SDK/exporter）。 |
| `opentelemetry_sdk` | 0.30 | `rt-tokio`/`trace`/`metrics`；受 feature 门控。 |
| `opentelemetry-otlp` | 0.30 | `grpc-tonic`；拉入 `tonic ^0.13`。 |
| `tracing-opentelemetry` | 0.31 | 面向 `opentelemetry 0.30`（0.30 发布时固定的是 0.29）。 |
| `tonic` 系列 | 0.13 | 从 0.12 升级到 0.13，以与 `opentelemetry-otlp` 统一为单一 tonic 版本。 |

### 快速开始

```sh
# 1. Run a collector + backend (e.g. otel-collector → Jaeger/Tempo) listening on :4317.

# 2. Build with the feature.
cargo build --release --features telemetry

# 3. Configure (server.yaml).
#    telemetry:
#      enabled: true
#      otlp_endpoint: "http://collector:4317"
#      metrics_enabled: true   # optional OTLP/metrics overlay

# 4. Send a request with a traceparent; observe the `http.server` → `inference`
#    span chain in Jaeger/Tempo, correlated by trace_id with server logs.
```
