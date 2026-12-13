# 迁移指南

[English](../migration.md)

本 major 版本**彻底 breaking**（D30）：不设 deprecated 兼容开关、不留跨版本迁移
窗口。本指南是逐条「旧配置 → 新配置」对照。服务启动时会运行**配置预检**，检测到
旧配置形态即打 `warn` 日志并点名下列 M 条目（`config-check` 子命令同样输出）。
回滚 = 回退到上一 tag（proto additive-only，wire 双向兼容）。

| 条目 | 阶段 | breaking |
|---|---|---|
| M1 | P-XFF | 默认不再信任客户端 `X-Forwarded-For` / `X-Real-IP` |
| M2 | P-CORS | per-model CORS ACAO 单值化；预检严格校验 |
| M3 | P5-2 | `x-lite-version` 头默认被忽略 |
| M4 | P7-1 | 未配置 access_control 时 admin 仅 loopback 可达 |
| M5 | P-TRACE | tonic 0.13 升级；OTel 需 `telemetry` cargo feature |
| M6 | P-TRACE | `telemetry.protocol: http` 启动 fail-fast；入站 baggage 默认丢弃 |
| M7 | P-WARM | `policies.warmup.dummy_input_ref`/`iterations` 已移除 → `samples` 列表（配置加载失败） |
| M8 | 0.8.0 | `features.*` 开关现已生效；移除 3 个预留字段；`custom_metrics` 改为显式开启 |
| M9 | 0.8.0 | Callback 生命周期钩子改名（`on_*` → 位置化 `before_*`/`after_*`）；鸭子类型 `pre_setup` 已删除 |
| M10 | 0.8.3 | WebSocket Binary 首帧改为原始字节（原为 lossy UTF-8 解码当 JSON）——JSON 请用 Text 帧发送 |
| M11 | 0.9.0 | ensemble 配置 schema 拒绝未知字段（0.9.0 新字段在旧版服务端加载即失败——0.9.0→0.8.5 回滚须同步回滚 config）；旧 config 收到 `$inputs` 保留键 → 400；流式 DAG 语义（见下文 M11） |
| M12 | 0.9.0 | `lite_server.helpers.openai` 已弃用；改用类型化 `ChatAPI` / `CompletionAPI` / `EmbeddingAPI`（见下文 M12） |
| M13 | 0.9.0 | `server.max_inflight` 默认改为 4096（原 0 = 不限）；已过期 deadline 在模型调度前返回 504；worker 握手 v1 仍接受但告警（0.10 起强制 v2） |
| M14 | 0.9.0 | Rust 公共 API：类型化 ID（`SequenceId` 字段私有化，改用 `new`/`as_u64`；`RequestId`、`ModelId`、`VersionId`、`StreamId`、`RouteId` 字段私有化并提供 `try_new`/`as_str`；`WorkerId` 私有 `u32` 字段，提供 `new`/`as_u32`；request context、execution context 与 resolved request 字段变为类型化）；不提供 `From<String>`，不暴露公开元组字段；HTTP/gRPC wire 不变 |
| M15 | 0.9.0 | Rust 公共 API：`CanonicalError` 字段私有化（用 `new` + builder 构造，用访问器读取）；`ApiProtocol`、`ErrorKind`、`WorkerStatus` 标记 `#[non_exhaustive]`，其 `match` 需要 `_` 分支；HTTP/gRPC wire 不变 |
| M16 | 0.9.0 | Rust 公共 API：引擎内部端口（`WorkerTransport`、`MetricsSink`、`ModelRepository`、`WorkerStreamPort`/`WorkerStreamSession`/`WorkerStreamHandle`）已密封——只有引擎 crate 能实现它们；`HealthReporter` 保持开放（其实现位于 transport-grpc）；`Backend`/`ChatBackend` 对模型作者保持开放；HTTP/gRPC wire 不变 |
| M17 | 0.9.0 | Rust 公共 API（增量）：新增 `ServerConfig::builder()`/`ServerConfigBuilder`，`build()` 带校验；crate 内部的 `WorkerLaunchSpec` 与请求部件结构（`ResolvedRequestParts`、`ExecutionContextParts`）新增受检 builder；公共字段与 `Default` 照常可用；`ServerConfig`/`CorsPolicy` 新增 `PartialEq`；HTTP/gRPC wire 不变 |
| M18 | 0.9.0 | Rust 公共 API：`AppError::VersionNotFound`/`VersionAlreadyLoaded` 改为携带 `{ model: ModelId, version: VersionId }` 类型化字段的结构体变体；`AppError`、`QueueError`、`PickError`、`LpmError`、`ConfigPatchError`、`CanaryWeightsError`、`CodecError`、`HandshakeParseError`、`ArgsError` 标记 `#[non_exhaustive]`，其 `match` 需要 `_` 分支；HTTP/gRPC wire 不变 |
| M19 | 0.9.0 | Rust 公共 API：`run_server` 返回 `Result<(), AppError>`，不再返回装箱的 `dyn Error`；`anyhow` 仅保留在 CLI/二进制边界，不再是 engine 库依赖；HTTP/gRPC wire 不变 |
| M20 | 0.9.0 | Rust 公共 API：`RetryClass` 移至无依赖的 `ids` crate，并在原路径 `client_protocol::RetryClass` 原样再导出；`BackendError` 新增 `retry_class()`，`retryable()` 保留为兼容 shim；ensemble 步骤重试策略命名为 `ensemble_step_retry_class`；重试行为与 HTTP/gRPC wire 均不变 |
| M21 | 0.9.0 | Rust 公共 API：访问器更名去掉 `get_` 前缀（`InferenceQueue::get_outlier_state` → `outlier_state`，`ModelRegistry::get_active_version` → `active_version`，`ModelRegistry::get_strategy` → `strategy`；`WorkerManager::get_outlier_state` 同步更名为 `outlier_state`）；常用类型在 `engine` crate 根部再导出，`AppError` 在 `lite_server` 根部再导出；`Headers::get`/`get_all` 为对齐 `http::HeaderMap` 保留原名；HTTP/gRPC wire 不变 |
| M22 | 0.9.0 | Rust API 文档：所有公开可失败项均有 `# Errors`，公开 panic 路径均有 `# Panics`；工作区全面拒绝 `clippy::missing_errors_doc`/`missing_panics_doc`，仅生成的 tonic stub 豁免 lint；运行时行为与 wire 不变 |
| M23 | 0.9.0 | Rust worker 作者 API：`WorkerConfig` 新增 `settings: ModelConfig`，`RequestContext` 新增 `mode: RequestMode`（需更新结构体字面量）；新增 Response/tensor helpers、`BatchOps` 与可选 `json-schema`/`ndarray` feature；HTTP/gRPC/worker wire 均不变 |
| M24 | 0.9.0 | Rust worker 作者 API：`Backend::step` 移除 batch 级 `_ctx: &RequestContext` 参数（对齐 Python：`step` 不接收 ctx）；`ActiveSequence` 新增逐序列 `ctx`、`meta()`/`state()` 访问器与 `generated` token 历史；HTTP/gRPC/worker wire 均不变 |
| M25 | 0.9.0 | Rust worker 作者 API 对齐 Python：`stream`→`stream_predict`、`bidi`→`bidi_stream`/`BidiStreamHandler`、`DecoupledSender`→`ResponseSender`、`ActiveSequence`→`CBSequence`、`RouteSpec`→`RouteDef`、`WorkerResponse.data`→`content`、`Headers::get_all`→`getlist`、`register`/`report`/`report_accelerator`→`*_metric(s)`；删除 `map_error`（`on_error` 返回 `Option<WorkerResponse>`）；`ctx.config` 为解析后的 YAML；模块迁至 Python 形状路径；protobuf/HTTP/gRPC schema 不变，但 Rust 404/503/501 的 wire 错误类型变化 |
| M26 | 0.9.1 | Rust worker 作者 API：`decode_request`/`predict` 返回 `Result<StageOutcome<T>, BackendError>`（`Ok(x)` → `Ok(x.into())`）；`Early(WorkerResponse)` 跳过剩余阶段/钩子；`after_encode_response` 接收 `&mut RequestContext`，并在合并 ctx 响应头之前运行；protobuf/HTTP/gRPC schema 不变 |
| M27 | 0.9.3 | Prometheus 指标前缀统一为 `liteserver_`（见下文 M27） |
| M30 | 0.9.3 | Rust typed OpenAI 容器新增 flatten 的 `extra` 映射；`ChatUsage` 不再实现 `Copy`/`Eq`，`ChatUsage::new` 不再是 `const`（见下文 M30） |

无 breaking 的阶段（无需动作）：P-MW、P-ENSEMBLE-GRPC、P-FLOW、P-DEADLINE、
P-WARM（纯新增，默认值保持旧行为）。P-OAI 延后至 0.9（不在本版本范围内）。

> **语义说明（P-DEADLINE）**：请求预算耗尽返回 **HTTP `504`（而非 `408`）** /
> gRPC `DEADLINE_EXCEEDED`。`408` 意为"客户端发送太慢"，与实况不符——请求
> 已完整到达，是服务端预算（客户端经 `x-lite-timeout` / `grpc-timeout` 指定，
> 或 `server.timeout` 兜底）在等待 worker 时耗尽。既有 `InferenceTimeout → 504`
> 映射有意保留，避免静默打破已在 504 上告警的客户端。邻近区分：排队超时
> REJECT → `503` / `Unavailable`；限流 → `429` / `RESOURCE_EXHAUSTED`。
> 详见 architecture.md「Deadline 传播与超时状态码」。

## M1 — 不再信任 XFF/X-Real-IP（P-XFF）

**变化**：`client_ip` 改为取直连 peer 地址；仅当 peer 属于
`server.trusted_proxies` 时才采信 `X-Forwarded-For` / `X-Real-IP`。影响 ip 维度
限流、访问日志及一切按客户端 IP 的风控。

**迁移**：

```yaml
# 旧（隐式信任客户端/网关 XFF）
server:
  trusted_proxies: []        # 默认 / 缺省

# 新（前置网关/LB 部署必须声明）
server:
  trusted_proxies: ["10.0.0.0/8", "192.168.0.0/16"]   # 代理的 CIDR 或裸 IP
```

坏条目启动 fail-fast。当某模型配置 `rate_limit: { key: ip }` 且
`trusted_proxies` 为空时，预检告警（M1）——这正是「依赖 XFF」的旧形态特征。

## M2 — CORS ACAO 单值化 + 预检严格校验（P-CORS）

**变化**：

1. 多 `allow_origins` 旧版被 join 成单个（非法的）`Access-Control-Allow-Origin`
   值；新版按请求 `Origin` 精确匹配（或 `*.host` 子域通配）并回写命中的单个
   origin。
2. 预检（`OPTIONS` + `Access-Control-Request-Method`）仅当 Origin 命中**且**
   请求的 method/headers 全在 `allow_methods` / `allow_headers` 清单内才附
   CORS 头；否则裸 `204`。
3. 策略生效的所有响应始终附 `Vary: Origin`（含无 `Origin` 头的请求）。
4. 配置了 CORS 时 WebSocket 握手校验 `Origin`（防 CSWSH）；未配置 CORS 的 WS
   仍由 `access_control` 把守。
5. 新增全局 `server.cors`；模型路由上 per-model `policies.cors` 优先。
   `allow_credentials: true` + 通配 `*` 被拒绝。

**迁移**：

```yaml
# 旧（多 origin 被 join 成一个坏 ACAO 值）
policies:
  cors:
    allow_origins: ["https://a.example", "https://b.example"]

# 新——YAML 形态不变、语义修正：逐请求 Origin 精确匹配清单。配置本身无需改，
# 但请确认浏览器客户端发出的 Origin 与清单条目逐字符一致（scheme + host + 端口）。
```

预检对任意多 origin CORS 配置告警（M2），提示运维重新确认意图。旧版靠非法
join「侥幸可用」的浏览器端，新版会被正确地拒绝——请把每个合法 origin 显式列出。

## M3 — `x-lite-version` 默认被忽略（P5-2）

**变化**：`x-lite-version` 请求头（canary pin 覆盖）默认不再生效。

**迁移**：

```yaml
# 仅灰度/调试环境——恢复该头的效果
features:
  canary_override: true
```

生产环境应保持 `false`（客户端无法再自行 pin 到 canary 版本）。

## M4 — 未配置 access_control 时 admin 仅 loopback（P7-1）

**变化**：未配置 `access_control` 时，admin 端点（HTTP `/admin/*`、gRPC Admin
服务）**仅 loopback 可达**（UDS 视为 loopback）。旧版绑定非 loopback 地址即
隐式开放 admin（「绑定即开放」）。

**迁移（三选一）**：

```yaml
# a) 给 admin 配 key 访问控制（双协议或单协议）
access_control:
  admin:
    http: { mode: key, key: x-admin-key, value_env: ADMIN_KEY }
    grpc: { mode: key, key: x-admin-key, value_env: ADMIN_KEY }

# b) admin 保持本机专用，单独绑定（UDS = 仅本机）
grpc:
  admin_bind: unix:/var/run/lite-admin.sock
```

Prometheus 抓取改用独立 `metrics_port`（不受 admin 控制影响）。绑定非
loopback 且 admin 未配置时，预检告警（M4）。

## M5 — tonic 0.13 / telemetry cargo feature（P-TRACE）

**变化**：gRPC 全家桶升级到 tonic 0.13（wire 兼容——既有客户端含 Python
`liteserver_pb2` 无需改动）。OpenTelemetry 导出现在需要**编译期 cargo
feature** 叠加运行时开关：

```bash
cargo build --features telemetry        # 二进制须带 feature 编译
```

```yaml
telemetry:
  enabled: true                          # 运行时开关（默认 false，零开销）
  otlp_endpoint: http://collector:4317
```

未带 feature 编译的二进制按设计忽略 `telemetry.*`。

## M6 — telemetry protocol / 入站 baggage（P-TRACE 加固）

**变化**：

1. `telemetry.protocol: http` 为**预留**（本期仅 OTLP/gRPC）。现在启动校验
   fail-fast，取代旧版「warn 一条后 telemetry 整体静默关闭」。
2. 入站 W3C `baggage` **不受信**，默认丢弃——不再流入 worker 请求头。只透传
   你明确信任的键：

```yaml
telemetry:
  baggage_allowlist: ["tenant", "experiment"]   # 默认 [] = 入站 baggage 全丢弃
  baggage_max_entries: 16                        # 保留条目数上限
  baggage_max_entry_bytes: 128                   # 单条目 key+value 字节上限
```

3. `health_admin_sample_ratio` 现已生效：health/admin 端点 span 按此独立比率
   采样（默认 `0.0`），探活不再刷 collector 配额；其余端点用 `sample_ratio`。

## M7 — warmup 单样本字段移除（P-WARM）

**变化：** `policies.warmup.dummy_input_ref` 与 `policies.warmup.iterations`
已移除，由 `samples` 列表取代（多形状预热，Triton ModelWarmup 范式）。使用旧
键的 config.yaml **加载直接失败**并点名本条目——绝不静默跳过预热（静默跳过
= 悄悄放回首请求尖峰）。

**迁移：**

```yaml
# 旧
policies:
  warmup:
    enabled: true
    iterations: 2
    dummy_input_ref: warmup/input.json

# 新——每样本一个文件，覆盖一种输入形状/batch，按序消费
policies:
  warmup:
    enabled: true
    samples:
      - input_ref: warmup/input.json
        iterations: 2
      - input_ref: warmup/batch8.json   # iterations 缺省 1
```

## M8 — feature 开关生效；移除预留字段（0.8.0）

**变更内容：** `features.*` 开关此前只是声明但不生效（"预留"）。现在它们真实门控行为：

- `system_overview`、`benchmarks`、`playground` 已从 schema **移除**。它们从未生效；旧的 `server.yaml` 里保留这些键无害（未知键被忽略），但生成配置不再包含。
- `timeline` / `alerts` / `version_compare` 现在门控各自的 HTTP 路由：关闭时路由卸载（404），timeline 后台采样任务也变 no-op。
- `streaming` 是 SSE + WebSocket 路由总开关；`sse` 与 `websocket_streaming` 各自门控自己的传输。关闭 `streaming` 会真正卸载路由（此前始终挂载）。
- `grpc_streaming` 门控三个流式 RPC（`stream_infer`、`decoupled_infer`、`bidi_stream`）；关闭时在 admission 之前返回 `UNIMPLEMENTED`。`batch_infer`（unary）不受影响。
- `custom_metrics` 现为**显式开启**（默认 `false`）：仅当为 `true` 时才注册 worker 声明的自定义指标。此前总是注册；若你的 worker 声明了指标，请设置 `custom_metrics: true`。

**迁移：** 除非你依赖自定义指标（设 `features.custom_metrics: true`），或依赖某个流式路由在开关为 `false` 时仍被挂载（把对应开关设为 `true`），否则无需动作。

## M9 — Callback 生命周期钩子改名；`pre_setup` 已删除（0.8.0）

**变更内容：** 三个 Callback 生命周期钩子改为位置化 `before_*`/`after_*` 命名，并新增第四个：

| 旧（0.7） | 新（0.8） | 触发位置 |
|---|---|---|
| `on_before_setup(config, device)` | `before_setup(config, device)` | `LitAPI.setup()` 之前 |
| `on_after_setup(lit_api)` | `after_setup(lit_api)` | `setup()` 成功之后 |
| `on_teardown(lit_api)` | `before_teardown(lit_api)` | `LitAPI.teardown()` 之前 |
| — | `after_teardown(lit_api)` | `teardown()` 成功之后（新增；teardown 抛异常时不触发） |

命名规则就此统一：阶段包装器用 `before_X`/`after_X`，事件处理器保留 `on_*`
（`on_error`、`on_stream_close`）。仍定义旧名的回调会在**加载时报
`RuntimeError`**，错误信息给出确切的新名字——不会静默失效。

两项相关变更：

- `LitAPI` 上未文档化的鸭子类型 `pre_setup()` 调用被**静默删除**（无加载时报错）：
  定义了 `pre_setup` 的模型升级后它根本不会被调用（其位置与受支持的
  `before_setup` 重叠）。请把 `pre_setup` 逻辑迁入 `setup()` 或 `before_setup` 回调。
- `LitAPI.teardown()` 与 `before_teardown`/`after_teardown` 回调现在在生产中
  **真正执行**（此前 worker 一律被 SIGKILL,Python 侧从无机会运行）：卸载/重载/
  驱逐/优雅关闭时 worker 会收到 stop 消息，并有 `worker_kill_timeout` 时长完成
  teardown，超时才回退 SIGKILL。完整触发矩阵见 model-authoring.md 的
  `teardown()` 章节。

**迁移：** 按上表改名三个钩子；把 `pre_setup` 逻辑迁入 `setup()` 或
`before_setup` 回调。

## M10 — WebSocket Binary 首帧改为原始字节（0.8.3）

**变更内容：** 在 WS 流式端点（`/stream`、`/decoupled-stream` 及其版本化
变体）上，首帧的解释方式改为由帧*类型*单独决定。0.8.2 中 Binary 首帧会
被 lossy UTF-8 解码并要求内容是 JSON 文本；现在按不透明字节处理、原样
转发给 worker,worker 看到的 Content-Type 在升级请求缺失或携带 JSON 值
时归一化为 `application/octet-stream`（非 JSON 值如 `image/png` 保留为
payload 元数据）。

**迁移：** 如果客户端把 JSON payload 放在 **Binary** WS 帧里发送，请改用
Text 帧（浏览器用 `ws.send(JSON.stringify(payload))`,tungstenite 用
`Message::Text(...)`)。使用 Text 帧的客户端不受影响。

0.8.3 的相关新增（非破坏）:h2 bidi 在边界校验 `open.initial_data` 的
JSON（400 取代 worker 侧报错——原始字节类 content type 跳过校验）;
ensemble 模型接受原始字节根输入（见[原始字节 / Tensor 请求](protocol.md)
的 *Ensemble 模型* 一节）。

## M11 — Ensemble 流式 + 功能增强（0.9.0）

0.9.0 的 ensemble 版本新增流式 DAG（末步流式、管道流式、bidi 聚合）、
增强 E1-E9（嵌套、输出选择、params、version 弹性、step 超时、容错、
多 sink 输出、命名 DAG 集合、when 条件、Python 声明面）与 MIMO 命名
多输入/多输出。旧 config 与旧客户端字节级不变；新面全部经 config 字段
显式开启。

**变化与须知：**

- **回滚约定（D24）：** ensemble schema 拒绝未知字段。使用 0.9.0 字段
  （`stream`、`params`、`timeout_secs`、`on_error`、`retries`、`when`、
  `outputs`、`dags`、`dag_selector`、`inputs`、`step.outputs`）的 config
  在 0.8.x 服务端 **加载即失败**（快失败——静默吞掉 `stream:` 会让流式
  静默失效）。因此 0.9.0 → 0.8.5 回滚须同步回滚使用这些字段的
  ensemble config；反向升级无需改 config。
- **`$inputs` 保留键（D14）：** 旧 config（无 `inputs` 声明）收到顶层含
  `$inputs` 键的请求体现在返回 **400**（原为按不透明 JSON 字段透传）。
  声明多输入的 config 改用 KServe 信封 wire。
- **流式 DAG 与端点（D1）：** 含流式 step 的 DAG 在 unary 端点被 **400**
  拒绝（提示改用流式端点）——只有调用方走流式端点时才声明 `stream`。
- **bidi 聚合契约（D17）：** ensemble 模型在 WS/h2/gRPC bidi 端点将全部
  客户端帧聚合为单个根输入——Binary 帧字节拼接（Content-Type 取首帧）、
  text/JSON 帧聚合为 JSON 数组（单帧保持原值）、混合帧 400。声明 inputs
  的模型只接受单个信封帧（收到即执行，无需结束信号）；旧模型需 WS
  `{"type":"close"}` 帧（或 h2/gRPC 半关闭）触发执行。会话式多轮被拒绝。
- **流式 step 绕过队列：** unary step 走队列（受 `max_queue_size` 限制）；
  流式 step 走直连流式路径（与其它流式端点语义一致）。并发流式 DAG 数
  由全局旋钮 `server.max_concurrent_streaming_dags` 限制（默认 128，
  超限立即 429，不排队）。
- **流中 deadline 到期（D35）：** 在**所有**流式端点（普通模型或
  ensemble,SSE / WS / h2 / gRPC）上，整体 deadline 在 chunk 流动期间
  到期时，流现在以 **Error 帧**终止并干净关闭（终端 reason=deadline)
  ——此前流只是直接关闭、无终端错误帧。ensemble 流式 step 自身的
  `timeout_secs` 墙钟预算同样按此处理。

用 `lite-server analyze --model <ensemble-model>` 交叉检查 config 与可选的
`dag.py` 声明（漂移 → LS112）。

## M12 — OpenAI 类型化 API 取代 helper（0.9.0）

`lite_server.helpers.openai` 已弃用。启用 OpenAI 表面的模型应实现
`lite_server` 导出的类型化 mixin：

- `ChatAPI.chat` / `ChatAPI.chat_stream`：`/v1/chat/completions`；
- `CompletionAPI.completion` / `CompletionAPI.completion_stream`：
  `/v1/completions`；
- `EmbeddingAPI.embeddings`：`/v1/embeddings`。

请求校验、SSE 帧、`[DONE]`、usage 统计、finish reason、错误信封与能力
声明都由服务端负责。模型通过 `CHAT_CAPABILITIES`（`tools`、
`structured_outputs`、`logprobs` 等）声明额外行为，握手不会夸大支持范围。

尚未迁移的模型仍可继续使用 helper；helper 会在 import 时发出
`DeprecationWarning`，且不再接收新字段。未实现类型化方法的模型保持旧
路径：只有模型真正覆盖了某个方法，服务端才宣告 `openai.chat`。

最小示例见 `examples/28_openai_typed`。

## M13 — 在途上限默认值、调度前 deadline、worker 握手 v1 弃用（0.9.0）

0.9.0 同时包含三项行为变化：

**(a) `server.max_inflight` 默认改为 4096（原 0 = 不限）。**

全局在途准入上限（P-FLOW）原默认 `0`（不限），现默认 `4096`：未显式配置的
服务器在超过 4096 个并发推理请求时返回 `503` / gRPC `Unavailable` +
`Retry-After`；健康检查与管理端点不受影响。

**影响范围：** 依赖无上限并发且经常超过 4096 个在途推理请求的部署。多数部署
无需处理。

**恢复旧行为：**

```yaml
server:
  max_inflight: 0        # 0 = 不限，0.9.0 之前的默认值
```

**(b) Unary 与 batch 在模型调度前强制检查 worker deadline。**

请求到达调度点时若已解析的 deadline（`x-lite-timeout` / `grpc-timeout` /
`server.timeout` 兜底）已过期，服务器在调用模型**之前**返回
`504 Gateway Timeout` / gRPC `DEADLINE_EXCEEDED`。此前已过期的请求仍可能
运行模型、之后再失败。Rust worker runtime 将同一情况报告为类型化
`deadline_exceeded` 后端错误（"request deadline elapsed before
dispatch"），由内核映射为相同的 504 / `DEADLINE_EXCEEDED`。

**影响范围：** 发送紧 deadline 并依赖模型仍运行（例如为了副作用）的客户端。
这不是契约；按上文 P-DEADLINE 语义将 504 视为"预算耗尽"。没有配置可以恢复
旧行为。

**(c) Worker 协议 v1 握手已弃用。**

内核在本版本仍接受旧版 v1 握手（无 `protocol_version` / capabilities 声明），
但在 worker 启动时记录 `warn`：

```
worker uses the legacy v1 handshake without capabilities; upgrade the worker
to protocol v2 (v1 support is removed in 0.10)
```

**影响范围：** 早于 v2 握手的自定义或固定版本的 worker 二进制/镜像。随附的
Python worker 与 Rust worker runtime 已使用 v2，标准部署不受影响。

**迁移：** 使用 0.9.0 SDK（Rust 用 `lite-server-worker`，Python 用
`miraserver`）重新构建/固定自定义 worker，使握手声明
`protocol_version: 2` 与 capabilities。**0.10 将在启动时拒绝 v1 worker**，
请在升级前完成迁移。

## M14 — 类型化 Rust ID：字段私有化与校验构造（0.9.0）

**变更内容：** `worker_sdk::SequenceId`（也可经 `worker_sdk::sender::SequenceId`
访问）现为 `ids::SequenceId`，`u64` 字段私有。使用 `SequenceId::new(value)`
构造，`as_u64()`（或 `From<u64>` / `From<SequenceId> for u64` 转换）读取。
元组构造 `SequenceId(n)` 与公开 `.0` 字段访问不再编译。

`RequestId` 现为 `ids::RequestId`，可经
`lite_server::request_context::RequestId` 访问。`String` 字段私有；使用
`RequestId::try_new(value)` 构造，返回 `Result<_, ids::IdError>`，规则保持
不变（非空、至多 512 字节、仅 ASCII）。读取使用 `as_str()`、`Display`、
`AsRef<str>` 或 `Deref<Target = str>`。不提供 `From<String>` /
`From<&str>`，也不提供 `DerefMut`。`RequestContext.request_id` 与 resolved
request 的对应字段均为类型化 `RequestId`；HTTP 与 gRPC 入口会校验客户端值，
非法或缺省时替换为新生成的 UUID v4。

`ModelId` 与 `VersionId` 遵循同一形态，可经
`lite_server::ids::ModelId` / `lite_server::ids::VersionId` 访问。`String`
字段私有；使用 `try_new(value)` 构造（返回 `Result<_, ids::IdError>`），读取
使用 `as_str()`、`Display`、`AsRef<str>` 或 `Deref<Target = str>`。模型名
仅允许 ASCII 字母数字、`_` 与 `-`（1-64 字节）。版本在同样字符集上额外允许
`.`，但拒绝 `..` 以及开头或结尾的 `.`（1-64 字节）。engine 的 resolved
request 字段与 registry 条目在边界处携带这些类型化值。

`WorkerId`、`StreamId` 与 `RouteId` 在 0.9.0 中遵循同一规则：
不提供 `From<String>`，不暴露公开元组字段。`WorkerId`
（`lite_server::ids::WorkerId`）私有 `u32` 字段，提供 `const new(value: u32)` /
`as_u32()` 以及 `From<u32>` / `From<WorkerId> for u32` 转换。`StreamId` 与
`RouteId` 私有 `String` 字段；使用 `try_new(value)` 构造，沿用非空、仅 ASCII、
不含控制字符的规则，并额外限制长度：`StreamId` 至多 128 字节，`RouteId`
至多 512 字节。route 可以 `/` 开头也可以不以 `/` 开头，不强制前导斜杠。
读取使用 `as_str()`、`Display`、`AsRef<str>` 或 `Deref<Target = str>`，
拥有值可用 `From<StreamId> for String` / `From<RouteId> for String` 转换。

这些类型出现在公共 engine 表面：`ExecutionContext` 的 `worker_id` /
`stream_id`、`RequestHints.direct_worker_id`、`ResolvedRequest.route`、
`WorkerInfo.worker_id`，以及 `WorkerTransport::send_stream` 与 stream port
的身份字段。`x-lite-worker-id` 仍按原始 `u32` 解析；非法或越界的 pin 保持
缺省。服务端生成的 stream ID 维持原有 `<prefix>-<uuid>` 形态。

wire 不变：入口的 HTTP/gRPC 字段、protobuf 消息（worker id 仍为 `u32`，
stream/route id 仍为 `String`）、codec IR、内部 registry/queue map key、
文件系统路径、核心握手模型以及内部 worker-process/IPC 比较均保持原始形态。
通过校验的入参在入口处或生成处解析为类型化形式并在内部传递。

**影响范围：** 构造过 `SequenceId(...)` / `RequestId(...)` 或读取 `.0` 的
Rust worker 作者与嵌入方，以及把原始 `u32` / `String` 赋给上述类型化
engine 字段的代码。

**迁移：** 将 `SequenceId(n)` 替换为 `SequenceId::new(n)`，`id.0` 替换为
`id.as_u64()`；将 `RequestId(s)` 替换为 `RequestId::try_new(s)?`，`id.0`
或字符串比较替换为 `id.as_str()` 或 `Display`。原先传原始 worker 下标处
使用 `WorkerId::new(n)` / `as_u32()`；原先给类型化字段赋校验字符串处使用
`StreamId::try_new(s)?` / `RouteId::try_new(s)?`，读取用 `as_str()`。

核心侧解析后的握手（`engine::worker::protocol::WorkerHandshake`）的
`status` 现为 `WorkerHandshakeStatus`，不再是原始 `String`，包含 `Ready`、
`Error` 与永不视为就绪的 `Other(String)` 兜底。`legacy: bool` 字段已移除，
请改用 `is_legacy()`（由 `protocol_version` 推导）。worker wire JSON 不变：
`status` 仍是相同的 `"ready"` / `"error"` 字符串，v2 schema 逐字节不变。

**Wire 影响：** 无——HTTP/gRPC 协议不变，protobuf 字段仍为 `String` / `u32`。

## M15 — `CanonicalError` 字段私有化；`ApiProtocol`、`ErrorKind`、`WorkerStatus` 非穷尽（0.9.0）

**变更内容：** `CanonicalError`（`lite_server::protocol::CanonicalError`）
字段私有化，结构体标记 `#[non_exhaustive]`。使用
`CanonicalError::new(status, error_type, message)` 构造，再链式调用
`with_code` / `with_param` / `with_extra` / `with_headers` / `with_from_model` /
`with_log_detail`；使用 `status()` / `error_type()` / `code()` / `message()` /
`param()` / `extra()` / `headers()` / `from_model()` / `log_detail()` 读取。
结构体字面量与直接字段访问不再编译。

`ApiProtocol` 标记 `#[non_exhaustive]`：对其 `match` 需要通配 `_` 分支。
未来未知变体按 Legacy 渲染回退。

`ErrorKind`（`worker_sdk::ErrorKind`，由 `lite-server-worker` 重导出）与
`WorkerStatus`（`lite_server::registry::types::WorkerStatus`）同样标记
`#[non_exhaustive]`：对其 `match` 需要通配 `_` 分支。对 `WorkerStatus`，
未知未来状态应视为不可路由（非 `Ready` 本就不可路由）；对 `ErrorKind`，
未知未来类别的 wire 渲染由运行时自身的映射决定，调用方不要为其硬编码
状态码。

**影响范围：** 使用结构体字面量构造 `CanonicalError`、直接读取其字段，或对
`ApiProtocol`、`ErrorKind`、`WorkerStatus` 做穷尽匹配的 Rust 代码。

**迁移：**

```rust
// 旧
let error = CanonicalError {
    status: ErrorStatus::BAD_REQUEST,
    error_type: "invalid_request_error".into(),
    code: Some("invalid_request".into()),
    message: "bad request".into(),
    param: Some("messages".into()),
    extra: None,
    headers: None,
    from_model: false,
    log_detail: "bad request".into(),
};

// 新
let error = CanonicalError::new(
    ErrorStatus::BAD_REQUEST,
    "invalid_request_error",
    "bad request",
)
.with_code("invalid_request")
.with_param("messages")
.with_log_detail("bad request");
```

对 `ApiProtocol`、`ErrorKind`、`WorkerStatus` 的任何 `match` 补上 `_ => ...`。

**Wire 影响：** 无——HTTP/gRPC 错误体、状态码与 code 逐字节不变。

## M16 — 引擎内部端口密封（0.9.0）

**变更内容：** 引擎的内部出站端口通过私有 supertrait 密封，只有引擎
crate 能实现它们：`WorkerTransport`（`lite_server::transport`）、
`MetricsSink`（`lite_server::application::ports`）、`ModelRepository`
（`lite_server::application::model_repository`）以及
`WorkerStreamPort`/`WorkerStreamSession`/`WorkerStreamHandle`
（`lite_server::application::stream_port`）。下游对这些 trait 的 `impl`
不再编译；trait 本身保持公开，调用方仍可命名它们并持有
`Arc<dyn ...>` 值。

三个例外按设计保持开放：

- **`HealthReporter`**（`lite_server::worker`）不密封：其实现位于
  transport-grpc，密封会迫使引擎依赖 tonic——这是分层倒置。
- **`Backend` / `ChatBackend`**（worker-backend，由 `lite-server-worker`
  重导出）保持开放，因为由模型作者实现。它们的新增方法必须带默认实现
  或以声明的能力做门控，保证既有 backend 持续编译。

**影响范围：** 在引擎 crate 之外实现了上述密封 trait 的 Rust 代码。
树内适配器（ZMQ client、Prometheus metrics sink、文件系统 model
repository、直连 stream 适配器）不受影响。

**迁移：** 移除下游实现并改用引擎自带的适配器；或者把这些端口的值包装
进你自己的类型，而不是实现引擎的 trait。

**Wire 影响：** 无——这只是 Rust API 可见性变更；HTTP/gRPC wire 与
worker 协议均不变。


## M17 — `ServerConfigBuilder` 与启动/请求部件的受检构造（0.9.0）

**变更内容：** 增量的 builder 与受检构造函数，没有任何字段被私有化：

- `lite_server::config::ServerConfig` 保留公共字段与 `Default`，新增
  `ServerConfig::builder()` 与 `ServerConfigBuilder::from_config`。
  setter 覆盖全部公共字段；`build()` 执行与 `Config::validate` 相同的
  server 侧结构校验——TLS cert/key 成对、mTLS 前置条件、TLS 与
  `unix:` host 互斥、`tls_min_version` 取值、trusted-proxy CIDR 解析——
  但不读取 TLS 文件。
- 引擎内部的 `WorkerLaunchSpec` 新增 crate 私有 builder，受检的
  `build()` 以结构化的 `LaunchSpecError` 拒绝空 program 或空 argv，
  而不是留到 spawn 时才失败。
- `ResolvedRequestParts` 与 `ExecutionContextParts`
  （`lite_server::application`）新增 builder：必填的身份与载荷字段是
  构造参数，调度字段（`ensemble`、`capabilities`、`hints`、deadline、
  attempt、worker、stream）有默认值；由于类型化 ID 本身已带校验，
  `build()` 不会失败。
- `ServerConfig` 与 `CorsPolicy` 新增 `PartialEq` 实现。

**影响范围：** 无——本次变更为纯增量。既有结构体字面量与
`ServerConfig::default()` 照常工作。

**迁移：** 无需操作。新代码可选用
`ServerConfig::builder()...build()`，在构造时即对非法的 TLS/CIDR
组合快速失败。

**Wire 影响：** 无——HTTP/gRPC wire 与 worker 协议均不变。

## M18 — `VersionNotFound`/`VersionAlreadyLoaded` 结构化；公开错误枚举非穷尽（0.9.0）

**变更内容：** 引擎错误类型的两项相关 Rust API 变更。

`AppError::VersionNotFound` 与 `AppError::VersionAlreadyLoaded`
（`lite_server::error::AppError`）由元组变体（`(String, String)`）改为携带
类型化字段 `{ model: ModelId, version: VersionId }` 的结构体变体。
`Display` 文本（`model version not found: m/1`、
`model version already loaded: m/1`）、HTTP 状态码/错误码与 gRPC 映射均不变。
原先以裸字符串构造这两个变体的代码可改用新的辅助函数
`AppError::version_not_found(model, version)` 与
`AppError::version_already_loaded(model, version)`（在实践中不会失败）。

公开错误枚举 `AppError`（`lite_server::error`）、`QueueError`
（`lite_server::inference_queue`）、`PickError`（`lite_server::worker`）、
`LpmError`（`lite_server::streaming::lpm`）、`ConfigPatchError`
（`lite_server::application::admin`）、`CanaryWeightsError`
（`lite_server::application::admin`）、`CodecError`（client-protocol）、
`HandshakeParseError`（`lite_server::worker::protocol`）与 `ArgsError`
（worker-runtime）现已标记 `#[non_exhaustive]`：在定义 crate 之外对其中
任何一个 `match` 都需要通配 `_` 分支。九个枚举都是具体的 `thiserror`
错误并实现 `std::error::Error`；`LpmError::Decode` 通过
`std::error::Error::source` 暴露底层的 `prost::DecodeError`，
`ConfigPatchError::App` 暴露被包装的 `AppError`；
`QueueError::InvalidWorker`/`NoLiveWorkers` 与 `PickError` 各变体携带命名
字段 `detail: String`，取代原位置字段。`CodecError::Serialization` 与
`HandshakeParseError::Json` 暴露 `serde_json::Error` 原因，`ArgsError`
使用命名的 `message` / `flag` 字段。

记录在案的例外：`AppError::ModelNotFound`、`ModelNotReady`、
`WorkerRecycling` 及其他携带消息的变体保留其不透明、已消毒的 `String`
载荷。其内容是任意的人类可读上下文（"m/1"、"m has no active version"、
"upload session not found"），并非标识符，因此刻意不收窄为
`ModelId`/`VersionId`——只有载荷恰为一对经校验的 model/version 的变体才
携带类型化 ID。`CodecError::Invalid(String)` 同样保留元组形式，承载不透明
客户端消息，因为引擎的 `From<CodecError>` 桥按位置解构它。`BackendError`
（worker-sdk）保留手写 `Display`：它是带私有字段、无底层 source 的
`Clone`/`PartialEq`/`Eq` 值类型。

**受影响方：** 以位置方式构造或匹配
`AppError::VersionNotFound`/`VersionAlreadyLoaded` 的 Rust 代码，或在定义
crate 之外穷尽匹配上述九个枚举的代码。

**迁移：**

```rust
// 旧
AppError::VersionNotFound("m".to_string(), "1".to_string())
match err { AppError::VersionNotFound(m, v) => ... }

// 新
AppError::version_not_found("m", "1")
match err {
    AppError::VersionNotFound { model, version } => ...,
    _ => ...,
}
```

为下游 crate 中任何对 `AppError`、`QueueError`、`PickError`、`LpmError`、
`ConfigPatchError`、`CanaryWeightsError`、`CodecError`、`HandshakeParseError`
或 `ArgsError` 的 `match` 添加 `_ => ...` 分支。

**Wire 影响：** 无——所有 `Display` 字符串、HTTP 状态码/错误码、重试分类
与 gRPC 状态映射逐字节不变；本变更仅涉及 Rust API 形态。

## M19 — `run_server` 返回具体的 `AppError`；`anyhow` 仅限 CLI（0.9.0）

**变更内容：** `lite_server::run_server` 的返回类型由
`Result<(), Box<dyn std::error::Error + Send + Sync>>` 改为
`Result<(), lite_server::error::AppError>`。配置加载与服务运行失败使用
`AppError::Startup`，其 Display 不附加前缀（`Server error: ...`
逐字节不变）；协议映射仍走 internal-error 行。engine 中泛化的
`From<anyhow::Error> for AppError` 与
`From<Box<dyn std::error::Error + Send + Sync>> for AppError` 桥接已删除，
engine crate 不再依赖 `anyhow`：库边界使用具体错误类型，`anyhow`（或装箱
错误）仍是 CLI/二进制进程边界的选择，该边界行为不变。

**影响人群：** 调用了 `lite_server::run_server` 并对装箱错误做模式匹配或
转换的 Rust 嵌入方。仅打印或记录错误（`Display`）的调用方无需改动。

**迁移方式：**

```rust
// old
let result: Result<(), Box<dyn std::error::Error + Send + Sync>> =
    lite_server::run_server(opts, shutdown_rx);

// new
let result: Result<(), lite_server::error::AppError> =
    lite_server::run_server(opts, shutdown_rx);
```

在仍需要装箱或 `anyhow` 错误的进程边界，请显式转换
（`Box::from(err)` / `anyhow::Error::from(err)`）——`AppError` 实现了
`std::error::Error`。

**Wire 影响：** 无——本变更仅涉及 Rust API 形态；HTTP/gRPC 响应、状态码
与错误文本均不变。

## M20 — 统一重试词汇：`RetryClass` 归入 `ids`（0.9.0）

**变更内容：** `RetryClass`（`NotRetryable` / `Retryable` /
`RetryAfter(secs)`）由 `client-protocol` 移至无依赖的 `ids` 叶子 crate，
client 轴与 worker 轴自此共享同一套重试词汇。该类型在原路径
（`client_protocol::RetryClass` 与 `client_protocol::error::RetryClass`）
原样再导出，既有 import 无需改动即可继续编译。`BackendError`
（worker-sdk）新增 `retry_class() -> RetryClass`：可重试且携带可解析
`Retry-After` 头的错误归类为 `RetryAfter(seconds)`，其余可重试错误归类为
`Retryable`，不可重试错误归类为 `NotRetryable`；
`BackendError::retryable()` 保留为兼容 shim，以
`retry_class().is_retryable()` 实现；`RetryClass` 同时从 `worker_sdk` 与
`lite_server_worker` 再导出。ensemble 的步骤重试策略现命名为
`ensemble_step_retry_class`，并刻意保持比 engine 通用
`AppError::retry_class` wire 映射表更窄（仅推理超时与 5xx 模型错误重试）；
engine 映射表仍是 wire 权威。

**影响人群：** 按路径引用该枚举的 Rust 使用方——原路径仍可解析，绝大多数
代码无需改动。此前读取布尔 `retryable()` 的 worker 作者可改用
`BackendError::retry_class()` 获取含退避提示的完整分类。

**迁移方式：** 无需修改代码；`use client_protocol::RetryClass` 照常可用，
后续请优先使用规范路径 `ids::RetryClass`。

**Wire 影响：** 无——重试行为、退避提示与所有 HTTP/gRPC 响应逐字节不变。

## M21 — 访问器更名、crate 根部再导出与 doctest 风格（0.9.0）

**变更内容：** 按 Rust API 规范，三个 engine 公开访问器去掉 `get_` 前缀
（`get_` 仅保留给对齐 std 约定的廉价内部查找）：

- `InferenceQueue::get_outlier_state` → `InferenceQueue::outlier_state`
- `ModelRegistry::get_active_version` → `ModelRegistry::active_version`
- `ModelRegistry::get_strategy` → `ModelRegistry::strategy`

流式选择使用的异步变体 `WorkerManager::get_outlier_state` 同步更名为
`outlier_state`。`worker_sdk::Headers::get` / `get_all` 刻意保留原名：
它们对齐 `http::HeaderMap`，是唯一获准的例外。不提供废弃别名——旧名称
直接移除。

`engine` crate 根部新增常用类型再导出——`RequestId`、`ModelId`、
`VersionId`、`WorkerId`、`StreamId`、`RouteId`、`SequenceId`、
`RetryClass`（均来自 `ids` 叶子 crate）、`AppError` 以及
`ServerConfig`/`ServerConfigBuilder`；`lite_server` facade 在其根部再导出
`AppError`。所有模块路径保持规范地位，根部路径为新增别名。`worker-sdk`
根部此前已导出 `SequenceId`、`BackendError`、`ErrorKind`、`RetryClass`。

`worker-runtime` 与 `lite-server-worker` 的 crate 级 doctest 现在示范
推荐写法：`Backend` 方法携带简短有效的 echo 实现（不再是
`unimplemented!()`），`main` 返回 `Result<(), WorkerError>` 并用 `?`
传播错误（不再是 `.expect("worker")`）。示例保持 `no_run`，不会真正启动
worker。

**影响人群：** 调用上述三个更名访问器的 Rust 使用方——重命名调用点即可
（行为不变）。PyO3 测试支撑方法 `PyModelRegistry.get_active_version`
保留其 Python 侧名称，Python 调用方不受影响。

**迁移方式：**

```rust
// old
let version = registry.get_active_version("m");
let strategy = registry.get_strategy("m");
let outlier = queue.get_outlier_state("m", "1");

// new
let version = registry.active_version("m");
let strategy = registry.strategy("m");
let outlier = queue.outlier_state("m", "1");
```

**Wire 影响：** 无——仅方法名与再导出路径变化；运行时行为、worker 协议
与所有 HTTP/gRPC 响应均不变。

## M22 — Rustdoc 错误与 panic 契约强制执行（0.9.0）

**变更内容：** 所有公开可失败项均以 `# Errors` 记录具体错误变体/条件，
公开 panic 路径以 `# Panics` 记录确切不变量。engine 中 4 处可避免的
panic 已改为全函数操作或 poison 恢复；有意的 panic（信号处理器安装、断言
辅助、不可失败的序列化）保留并记录。`[workspace.lints.clippy]` 拒绝
`clippy::missing_errors_doc` 与 `clippy::missing_panics_doc`，CI 会阻止
回退。唯一 lint 豁免是生成的 tonic stub 模块，其方法沿用 tonic 的
`Status` 契约。

**影响人群：** Rust 使用方现在可在 rustdoc 中看到具体的错误与 panic
契约。API 签名与运行时行为均未变化。

**迁移方式：** 无需改动。新增公开 API 必须记录错误与 panic 条件才能通过
clippy。

**Wire 影响：** 无——仅文档与 lint 策略变化。

## M23 — Rust worker 作者能力对齐（0.9.0）

**变更内容：** worker runtime 现在会在 setup 前解析模型 `config.yaml`，
并通过 `WorkerConfig.settings: ModelConfig` 暴露。`RequestContext` 新增
类型化的 `mode: RequestMode`，callback 可据此区分 unary、batch、自定义
路由与流式载荷。Response/tensor helpers 与 `BatchOps` 减少模型样板代码；
内置 JSON Schema validator 与 ndarray 批处理分别通过可选 `json-schema`
和 `ndarray` Cargo feature 提供。

**影响人群：** 使用穷举结构体字面量构造 `WorkerConfig` 或
`RequestContext` 的 Rust worker 作者会遇到缺字段编译错误；使用
`Default` 或 runtime 提供上下文的用户不受影响。两个可选 feature 均不会
进入 facade 的默认依赖树。

**迁移方式：** 在既有结构体字面量末尾添加 `..Default::default()`，或显式
设置 `settings: ModelConfig::default()` 与 `mode: RequestMode::Unary`。
新增 helper API 见 `docs/rust-worker.md`。模型协议与配置无需迁移。

**Wire 影响：** 无——仅 SDK/runtime 作者面变化；HTTP、gRPC 与 worker
protobuf 契约均不变。

## M24 — Rust worker 连续批处理逐序列上下文（0.9.0）

**变更内容：** `Backend::step` 不再接收 batch 级
`_ctx: &RequestContext` 参数。此前运行时传入的值取自第一条活动序列，
会把该序列的元数据与状态静默归属到整个 batch。Python 侧规则相同：
`LitAPI.step(active_sequences)` 不接收 ctx，加载器会拒绝声明 `ctx`
参数的实现。取而代之，`ActiveSequence` 现在携带逐序列视图：
`ctx: RequestContext`、`meta()`/`state()` 便捷访问器（对应 Python
`CBSequence.meta` / `CBSequence.state`），以及 `generated: Vec<Bytes>`
——已生成的 token 列表（对应 Python `CBSequence.output`）。运行时每一步
把生成历史移入活动视图，而不是克隆。

**影响人群：** 实现 `Backend::step` 的 Rust worker 作者必须删除
`_ctx` 参数（编译错误会指向该签名）；以结构体字面量构造
`ActiveSequence` 的作者需改用 `ActiveSequence::new(id, input, ctx)`
或补齐新字段。不使用逐序列上下文的后端除签名外无需改动；
`has_finished` 与 `encode_sequence` 签名与行为不变。

**迁移方式：** 删除 `step` 的 `_ctx: &RequestContext` 参数，改从序列
对象本身读取逐序列数据：

```rust
// old
async fn step(&mut self, active: &mut [ActiveSequence<Input>], _ctx: &RequestContext)
    -> Result<Vec<Bytes>, BackendError>
// new
async fn step(&mut self, active: &mut [ActiveSequence<Input>])
    -> Result<Vec<Bytes>, BackendError>
```

**Wire 影响：** 无——worker protobuf 契约与客户端侧 HTTP/gRPC 接口均
不变；仅 Rust `Backend` trait 签名与 `ActiveSequence` 结构体变化。

## M25 — Rust worker 作者 API 对齐 Python（0.9.0）

**变更内容：** Python 是两个 worker 共享概念的规范命名来源，因此 Rust
作者面现在使用 Python 标识符和 Python 形状的模块路径；错误词汇也修正为
共享的 `tests/parity/error-mapping.json` 表。该变更并入 0.9.0 线（仍为
-rc0）：Rust 作者面尚无采用者，因此不提供弃用窗口。

| 旧 | 新 |
|---|---|
| `Backend::stream` | `Backend::stream_predict` |
| `Backend::bidi` → `BidiSession` | `Backend::bidi_stream` → `BidiStreamHandler` |
| `DecoupledSender` | `ResponseSender`（`closed()`/`is_cancelled()`/`cancel()`） |
| `ActiveSequence`、`.id`、`.generated` | `CBSequence`、`.uid`、`.output` |
| `RouteSpec` | `RouteDef` |
| `WorkerResponse.data` | `WorkerResponse.content` |
| `Headers::get_all` | `Headers::getlist` |
| `MetricsHandle::register` / `report` / `report_accelerator` | `register_metric` / `report_metric` / `report_accelerator_metrics` |
| `ChatBackend::capabilities` | `ChatBackend::chat_capabilities` |
| `on_file_changed(changed)` | `on_file_changed(changed_files)` |
| `step(active)` / `has_finished(..., generated)` | `step(active_sequences)` / `has_finished(..., generated_sequence)` |
| `RequestMode` 无字符串形式 | `RequestMode::as_str()`（`"unary"`…`"cb"`，路由为 `None`） |
| `StreamCloseReason` 无字符串形式 | `StreamCloseReason::as_str()`（`"done"`/`"cancel"`/`"error"`） |
| `Callback::on_error()` + `Callback::map_error()` | `on_error(ctx, error) -> Result<Option<WorkerResponse>, BackendError>`；删除 `map_error` |
| `before_setup(config: &WorkerConfig)` | `before_setup(config: &ModelConfig, device: &str)` |
| `ctx.config.settings` / `ctx.config.device` | `ctx.config`（解析后的 YAML）/ `ctx.device`；启动元数据移到 `ctx.worker` |
| `ChangeContext.changed` | `ChangeContext.changed_files` |
| `ErrorKind::InvalidRequest` / `Unsupported` | `ErrorKind::BadRequest` / `NotImplemented`（新增 `Unauthorized`、`Forbidden`、`DeadlineExceeded`） |
| `invalid_request` / `unsupported` 构造器 | `bad_request` / `not_implemented`（新增 `unauthorized`、`forbidden`、`deadline_exceeded`） |
| `BackendError::message()` | `BackendError::detail()`（wire JSON 键仍是 `"message"`） |
| `kind().wire_type()` | `error_type()`（字符串；`kind()` 仍为类型化访问器）与 `with_error_type()` |

模块与代理迁移：

- `lite_server_worker::routes` → `route`（路由声明）加 `server_proxy`
  （loopback 客户端），对齐 Python 的 `route.py` / `server_proxy.py`。
- `lite_server_worker::callback` → `callbacks`。
- 新增 Python 命名的 facade 模块：`api`、`callbacks`、`context`、
  `exceptions`、`response`、`route`、`server_proxy`、`chat`；Rust 专属的
  `metrics`、`sender`、`wire`、`scrape`、`batch` 保留。精选的 `prelude`
  是一行式作者导入（`use lite_server_worker::prelude::*;`）。
- 扁平 `ServerProxy` 方法（`list_models`、`get_model`、`query_metric`、
  `scrape_metrics`、`infer`）替换为按关注点分组的视图：
  `registry().list_loaded()` / `.get(name)`、
  `metrics().query(name, labels)` / `.scrape()`，以及
  `inference().infer(model, version, body)`。
- Python 顶层现在导出 `ResponseSender` 与异常类（`HTTPException`、
  `BadRequestError`、`UnauthorizedError`、`ForbiddenError`、
  `NotFoundError`、`InternalServerError`、`ServiceUnavailableError`）；
  模块路径仍然可用。

**影响人群：** Rust worker 作者需要按新名称重新编译；每个更名的方法、
类型、字段和模块都是编译错误，编译器会逐处指出。对 `ErrorKind` 做
`match` 的作者必须为新变体补分支（`ErrorKind` 是 `#[non_exhaustive]`，
本来就需要通配分支）。Python 作者不受影响，只是多了顶层导入。

**迁移方式：** 按上表替换，导入改用 prelude 或 Python 命名模块，把配置读取
从 `ctx.config.settings` 移到 `ctx.config`（启动元数据移到 `ctx.worker`，
设备移到 `ctx.device`），并用返回 `Some(WorkerResponse)` 的 `on_error`
覆写替换 `map_error`。

**Wire 影响：** 无 protobuf、HTTP 或 gRPC schema 变化。Rust worker 可观察到
的错误类型因对齐 Python/内核表而变化：404 变为 `not_found_error`（原
`invalid_request_error`）、503 变为 `service_unavailable`（原
`server_error`）、501 变为 `not_implemented`（原 `not_implemented_error`）；
对应的流式 gRPC code 随之变化（`NOT_FOUND`、`UNAVAILABLE`、
`FAILED_PRECONDITION`）。

## M26 — Rust worker 阶段提前返回与终点钩子上下文（0.9.1）

**变更内容：** Python 管线允许 `decode_request` 与 `predict` 返回
`Response`（或调用 `ctx.respond()`）以短路请求——缓存命中是典型场景。
Rust worker 现在有同类型的信号：两个阶段都返回
`Result<StageOutcome<T>, BackendError>`，其中 `StageOutcome::Value(T)`
继续管线，`StageOutcome::Early(WorkerResponse)` 以该响应作为结果。
提前返回是成功而非错误：不触发 `on_error`，之前上报的指标仍会进入响应。

终点钩子现在在合并上下文响应头之前观察响应：
`Callback::after_encode_response` 接收 `&mut WorkerResponse` 与
`&mut RequestContext`，并在 `ctx.response_headers` 合并之前运行，显式响应头
优先。这与 Python 的 `Pipeline.finalize` 一致。

| 旧 | 新 |
|---|---|
| `decode_request(...) -> Result<Self::Input, BackendError>` | `Result<StageOutcome<Self::Input>, BackendError>` |
| `predict(...) -> Result<Self::Output, BackendError>` | `Result<StageOutcome<Self::Output>, BackendError>` |
| `after_encode_response(&mut WorkerResponse, &RequestContext)` | `after_encode_response(&mut WorkerResponse, &mut RequestContext)` |

**迁移方式：** 从不短路的阶段只需改签名并包装返回值。`StageOutcome`
实现了 `From<T>`，因此 `Ok(value)` 改为 `Ok(value.into())`
（或 `Ok(StageOutcome::Value(value))`）：

```rust
// 0.9.0
async fn decode_request(&self, request: InboundRequest, _ctx: &RequestContext)
    -> Result<Self::Input, BackendError>
{
    let input = parse(request.payload)?;
    Ok(input)
}

// 0.9.1
async fn decode_request(&self, request: InboundRequest, ctx: &RequestContext)
    -> Result<StageOutcome<Self::Input>, BackendError>
{
    let input = parse(request.payload)?;
    if let Some(cached) = self.cache.get(&input) {
        return Ok(StageOutcome::Early(cached));
    }
    Ok(input.into())
}
```

声明的 `predict_batch` 无法表达提前响应，必须显式拒绝
`StageOutcome::Early`，不能静默丢弃。

**语义：**

- `decode_request` 提前会跳过剩余的 decode 钩子、`predict`、
  `encode_response` 与 `after_encode_response`；ctx 响应头仍会合并。
- `predict` 提前会跳过 `after_predict`、`encode_response` 与
  `after_encode_response`；ctx 响应头仍会合并。
- 在 batch 中，提前项是最终结果并跳过 postprocess。batch 项始终只携带
  显式响应头，不合并 `ctx.response_headers`（与 Python `_handle_batch`
  一致）。
- 在 uni-stream 中，decode 阶段提前只发送一个 chunk，并以 `Done` 结束
  （生成 token 数为 0）；decoupled 开流提前会把该响应计为唯一 chunk。
- Python 的 `encode_response` 可返回 `Response` 从而跳过终点链；Rust 的
  `encode_response` 始终返回 `WorkerResponse`，因此终点链总会运行。这是
  已记录的 `early_return_encode_response` parity 例外（Rust 保证晚到的
  校验/审计钩子生效）。

**影响人群：** Rust worker 作者；每个 `decode_request`/`predict` 实现以及
任何会修改上下文的 `after_encode_response` 回调都需要更新（编译错误会
逐处指出）。Python 作者不受影响。

**Wire 影响：** 无——worker protobuf 契约、HTTP 与 gRPC 接口均不变。

## M27 — Prometheus 指标前缀统一为 `liteserver_`（0.9.3）

**变更内容：** 所有原生 Prometheus 指标族现在都以 `liteserver_` 前缀开头。
旧的 `lite_server_` 拼写已移除，且不会发出别名序列。

| 旧 | 新 |
|---|---|
| `lite_server_http_request_body_bytes` | `liteserver_http_request_body_bytes` |
| `lite_server_prefill_ms` | `liteserver_prefill_ms` |
| `lite_server_decode_ms` | `liteserver_decode_ms` |
| `lite_server_tokens_generated_total` | `liteserver_tokens_generated_total` |
| `lite_server_tokens_input_total` | `liteserver_tokens_input_total` |
| `lite_server_tokens_output_total` | `liteserver_tokens_output_total` |
| `lite_server_kv_cache_utilization` | `liteserver_kv_cache_utilization` |
| `lite_server_accelerator_utilization_percent` | `liteserver_accelerator_utilization_percent` |
| `lite_server_accelerator_memory_used_bytes` | `liteserver_accelerator_memory_used_bytes` |
| `lite_server_accelerator_memory_total_bytes` | `liteserver_accelerator_memory_total_bytes` |
| `lite_server_accelerator_temperature_celsius` | `liteserver_accelerator_temperature_celsius` |
| `ensemble_streaming_active` | `liteserver_ensemble_streaming_active` |
| `ensemble_autoload_wait_seconds` | `liteserver_ensemble_autoload_wait_seconds` |
| `ensemble_pipeline_chain_depth` | `liteserver_ensemble_pipeline_chain_depth` |
| `ensemble_pipeline_channel_saturation_seconds` | `liteserver_ensemble_pipeline_channel_saturation_seconds` |
| `ensemble_bidi_aggregate_bytes` | `liteserver_ensemble_bidi_aggregate_bytes` |
| `ensemble_bidi_aggregate_seconds` | `liteserver_ensemble_bidi_aggregate_seconds` |

Python 与 Rust SDK 两条路径上的 worker 自定义指标采用同一方案：声明为
`<name>` 的指标导出为 `liteserver_<name>`，counter 导出为
`liteserver_<name>_total`。`_total` 后缀现在是幂等的，声明名本身已以
`_total` 结尾时不会重复追加——`demo_predictions_total` 导出为
`liteserver_demo_predictions_total`（此前为
`lite_server_demo_predictions_total_total`）。

**迁移方式：** 将所有引用 `lite_server_` 前缀序列的仪表盘、Prometheus 记录
规则、告警规则与 KEDA/扩缩容查询更新为新的 `liteserver_` 名称。GIE/EPP
兼容命名空间 `{namespace}:...`（默认命名空间 `liteserver`）不变，不属于本次
更名范围。不会发出别名序列，因此升级后旧查询将返回无数据。

**影响人群：** 基于这些序列构建仪表盘、记录规则或告警的运维方，以及声明
自定义指标的模型作者。

**Wire 影响：** 无——HTTP、gRPC 与 protobuf 契约均不变，仅 Prometheus 序列名
变化。

## M30 — Typed OpenAI 扩展字段透传（0.9.3）

typed OpenAI 容器不再丢弃厂商扩展字段。`ChatDelta`、`ChatUsage`、
`ChatChunkChoice` 与 `ChatChunk` 新增 flatten 的 `extra: Map<String, Value>`
（serde `#[serde(flatten)]`）；delta 的 `reasoning_content`、`refusal` 等字段
与 usage 的 `prompt_tokens_details`、`completion_tokens_details` 现在能穿过
typed 流式与非流式响应。Python 侧的 `ChatDelta`/`ChatUsage`/chunk dataclass
也镜像该映射，默认空。

由于 `ChatUsage` 内含 `Value` 映射，不再实现 `Copy`/`Eq`，且
`ChatUsage::new` 不再是 `const`。Rust backend 作者需要：

- 使用 `ChatUsage::new(...)` 或
  `ChatUsage { .., ..Default::default() }` 构造；
- 将依赖 `Copy` 的用法改为 `Clone`，依赖 `Eq` 的比较改为 `PartialEq` 或
  逐字段比较。

**影响人群：** 构造或复制这些 typed 容器的 Rust backend 作者；依赖扩展字段被
丢弃的 typed OpenAI 客户端（现在会收到这些字段）。

**Wire 影响：** 无——相关 JSON 键本就合法，本次只是停止在 typed 层丢弃它们。
HTTP、gRPC 与 protobuf 契约均不变。
