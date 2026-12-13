# Rust Worker 后端

[English](../rust-worker.md)

lite-server 为每个模型版本运行一个进程。该进程使用与 Python worker 相同的
protobuf/ZMQ 线路协议，因此内核不关心推理由哪种语言实现。Rust 后端实现
`Backend` trait，由运行时（runtime）启动——Rust worker 替换的是 `model.py`，
而不是服务器本身：HTTP/gRPC、模型注册表、推理队列、指标和 worker 监管仍由
Rust 内核负责。

## 何时选择 Rust 后端

两种编写面向的是同一套 worker 协议，能力逐项对照见
[worker-parity.md](worker-parity.md)——每项能力都有对应的 Python 钩子和
Rust 方法，线路语义一致。

选择 Rust 的场景：

- **依赖图敏感。** Rust worker 是一个自包含的可执行文件——每个 worker
  一个二进制，没有解释器、没有
  `requirements.txt`、没有每 worker 的 Python 环境。部署就是"把一个可执行
  文件复制进版本目录"。
- **冷启动与单请求开销敏感。** Python 热路径已有优化（PyO3 原生扩展做
  零拷贝 protobuf 读取），但 Rust 后端完全绕开解释器——无 GIL 的并发、
  没有 sync/async 适配层、没有序列化胶水。
- **模型本身就是 Rust**——例如 ONNX Runtime、Candle、`llama.cpp` 绑定，
  或带 Rust API 的自研引擎。

选择 Python（`LitAPI`，见 [model-authoring.md](model-authoring.md)）的场景：

- 模型在 PyTorch/TensorFlow/JAX 生态里，需要 tokenizer、transforms、CUDA
  集成等生态能力，不想写 FFI。
- 需要 Python 专属工具：无论用哪种后端，analyzer、`.lma` artifact 打包器、
  benchmark 工具、WebUI 都留在 Python 侧。
- 想用配置声明的回调（`config.yaml` 里的 `callbacks:` 类路径）——Rust
  回调是在代码里静态注册的。

两种后端共有的约束：worker 是受监管子进程。崩溃会把 slot 标记为 dead 并
绕过它，不会自动 respawn；`health_check_kill_threshold > 0` 启用
kill+respawn 自愈，`max_requests` 提供滚动回收。推理留在 worker 内——任何
后端都不得在 worker 里自行增加推理 HTTP 层。

## 架构与进程模型

```
HTTP / gRPC 客户端
        │
        ▼
lite-server 内核（Rust）                worker 进程（你的二进制）
┌──────────────────────────┐           ┌──────────────────────────┐
│ 注册表 + 推理队列          │── spawn ─►│ 解析 --endpoint 等 argv   │
│ ZMQ PAIR socket（bind）   │           │ ZMQ PAIR socket（connect）│
└──────────────────────────┘           │ setup() → v2 握手         │
        ▲                              │ 接收循环：protobuf        │
        └── protobuf 响应 ─────────────│ decode → predict → encode │
                                       └──────────────────────────┘
```

- 内核绑定一个 ZMQ `PAIR` 端点（Unix 用 `ipc://` UDS，Windows 用
  `tcp://`），spawn worker 二进制，并等待 worker **stdout** 上的握手行。
  未知 flag 或缺值会让启动直接失败（见 [启动参数](#启动参数)）。
- 握手是一个带版本的 JSON 行（`WorkerHandshakeV2`，`protocol_version: 2`）：
  状态、能力、模型输入/输出元数据、自定义指标规格和自定义路由声明。setup
  失败同样以 `status: "error"` 加可操作消息上报，内核据此给出原因而不是
  笼统的崩溃。`setup()` 期间运行时会将 worker 的 stdout 重定向到
  stderr，原生库的初始化日志不会污染第一行输出。
- 握手之后数据面是同一条 socket 上的 protobuf。运行时在多线程 tokio
  runtime 上并发派发请求；一个专用线程持有阻塞式 libzmq socket，有界的
  出站队列（容量 1024）施加背压而不是丢帧。
- 父进程死亡监视点在内核消失时退出 worker——Unix 以 1 Hz 轮询父 pid 的
  重托管，Windows 等待父进程句柄——覆盖 SIGKILL 与强制终止。
- 收到 `Stop` 帧（模型卸载、滚动重启、优雅关闭）时，运行时会短暂收尾在途
  工作、运行 `teardown()` 后退出；整个过程受内核 kill 超时约束（见
  [取消、超时与关闭](#取消超时与关闭)）。

由于线路协议共享，内核侧能力集——批处理队列、adaptive batching、序列亲和、
优先级提示、限流、鉴权、加权路由、可观测性——对 Rust 和 Python worker 完全
一致。Rust 特有的限制见
[与 Python worker 的刻意差异](#与-python-worker-的刻意差异)。

## 创建项目

```bash
lite-server init --template rust my_project
cd my_project
make build
lite-server serve --config server.yaml
```

当前 0.9 RC 尚未发布，执行 `make build` 前请先把生成的版本约束替换为
[Crate 与特性](#crate-与特性) 一节的源码 checkout `path` 依赖；已发布版本
可直接使用生成的 manifest。

`make build` 编译 worker 并把二进制复制到
`model_repo/<model>/1/bin/`。可执行文件必须位于版本目录内：
内核拒绝绝对路径和 `..` 片段，防止过期的模型配置执行任意路径。

最简版本配置只需一行：

```yaml
backend: rust
```

`backend_executable` 是可选的：缺省为 `bin/<model_name>` 并带宿主平台的
可执行后缀（macOS/Linux 为 `bin/my_model`，Windows 为
`bin/my_model.exe`）。只有二进制放在其他位置时才需要显式设置——例如下文
的 content-addressed 部署流程。`backend_manifest` 同样可选：设置时它指向
版本目录内的元数据文件（通常是 `worker.toml`），内核会把它作为
`--manifest` 传给 worker；缺省则不发出 manifest 参数。

`lite-server init --template rust` 生成的配置会显式写出
`backend_executable`，因为其 `deploy.py` 流程是 content-addressed 的——
每次构建产出 `bin/<name>-<hash12>` 并把 `backend_executable` 改写为指向
新文件，因此该路径永远不会匹配 `bin/<model_name>` 缺省值：

```yaml
backend: rust
backend_executable: bin/my_model
accelerator: cpu
devices: 1
workers_per_device: 1
max_batch_size: 1
batch_timeout: 0.0
stream: false
hot_reload: true
hot_reload_patterns:
  - config.yaml
```

## 手工搭建最小项目

不用模板也可以；Rust worker 就是一个普通的二进制 crate。生成的
`Cargo.toml`（来自
`python/lite_server/init/templates/rust/Cargo.toml.tmpl`）为：

```toml
[package]
name = "my_model"
version = "0.1.0"
edition = "2021"

[dependencies]
lite-server-worker = "<当前版本>"
serde_json = "1"
```

模板会把生成时对应的 lite-server 版本精确钉住（Cargo 使用 semver，因此
PEP 440 预发布标记会被规范化，如 `0.9.0rc1` → `0.9.0-rc1`）。
`"0.9"` 这样的 caret 约束要等对应 release 线发布到 crates.io 之后才可用；
在 release-candidate 期间，请按 [Crate 与特性](#crate-与特性)一节对源码
checkout 使用 `path` 形式。

`src/main.rs` 就是一个普通的 `Backend` 实现加一个运行它的 `main`（完整
源码：`python/lite_server/init/templates/rust/main.rs.tmpl`）：

```rust
use lite_server_worker::prelude::*;

#[derive(Default)]
struct Model;

impl Backend for Model {
    type Input = serde_json::Value;
    type Output = serde_json::Value;
    type BatchedInput = ();
    type BatchedOutput = ();

    const CAPABILITIES: CapabilitySet = CapabilitySet {
        unary: true,
        protocols: ProtocolCapabilities {
            native: true,
            kserve: true,
            openai: false,
        },
        ..CapabilitySet::none()
    };

    async fn decode_request(
        &self,
        request: InboundRequest,
        _ctx: &RequestContext,
    ) -> Result<StageOutcome<Self::Input>, BackendError> {
        match request.payload {
            InboundPayload::Json(value) => Ok(value.into()),
            InboundPayload::Raw { bytes, .. } => serde_json::from_slice(&bytes)
                .map(StageOutcome::Value)
                .map_err(|e| BackendError::bad_request(format!("payload must be JSON: {e}"))),
            InboundPayload::TritonBinary { head, .. } => Ok(head.into()),
        }
    }

    async fn predict(
        &self,
        input: Self::Input,
        _ctx: &RequestContext,
    ) -> Result<StageOutcome<Self::Output>, BackendError> {
        Ok(input.into())
    }

    async fn encode_response(
        &self,
        output: Self::Output,
        _ctx: &RequestContext,
    ) -> Result<WorkerResponse, BackendError> {
        WorkerResponse::json(&serde_json::json!({ "output": output }))
            .map_err(|e| BackendError::internal(format!("serialize response: {e}")))
    }
}

fn main() -> Result<(), WorkerError> {
    WorkerBuilder::new(Model).run()
}
```

用 `cargo build --release` 构建，并让 `backend_executable` 指向
`model_repo/<model>/<version>/bin/` 内的二进制。

## Crate 与特性

worker 作者依赖公开的 facade crate `lite-server-worker`；它把内部
workspace crate（`worker-protocol`、`worker-sdk`、`worker-backend`、
`worker-runtime`）以稳定的 `lite_server_worker::...` 路径重新导出。内部
crate 均为 `publish = false`——不要直接依赖它们。facade 版本与服务器
release 保持一致，`Cargo.toml` 与 `pyproject.toml` 版本同步。MSRV 为
workspace 的 `rust-version`。

已发布的版本用匹配的 version 从 crates.io 解析：

```toml
[dependencies]
lite-server-worker = "0.9"
```

在 release-candidate 期间（如当前的 0.9 RC）facade 尚未发布到
crates.io；基于源码 checkout 构建时改用 path 依赖，仓库内置示例
[examples/29_rust_worker](../../examples/29_rust_worker) 即采用此方式：

```toml
[dependencies]
# 项目目录位于仓库根目录时：
lite-server-worker = { path = "../facades/lite-server-worker" }
serde_json = "1"
```

高级签名会用到 companion crate 中的类型；使用时请添加直接依赖：

- 流式与连续批处理签名中的 `bytes::Bytes` 和
  `futures::stream::BoxStream`（分别为 `bytes = "1"`、`futures = "0.3"`）。
- `OpenAiCapabilities`、`WorkerMetadata` 和 `TensorMetadata` 来自配套的
  公共 `lite-server-worker-protocol` facade。使用与 `lite-server-worker`
  相同的 release；在上述源码目录布局中则用
  `../facades/lite-server-worker-protocol`。

两个可选 Cargo feature（默认均关闭）：

| Feature | 引入内容 |
|---|---|
| `ndarray` | `ndarray::ArrayD<T>` 的 `BatchOps` 实现（对应 Python `numpy.stack` / `list(output)`），外加锁定版本的 `ndarray` 重导出 |
| `json-schema` | 内置 `JsonSchemaValidator` 回调（对应 Python `lite_server.callbacks.JsonSchemaValidator`）；引入 `jsonschema` crate |

```toml
[dependencies]
# 已发布版本可把 path 替换为 `version = "0.9"`。
lite-server-worker = { path = "../facades/lite-server-worker", features = ["ndarray", "json-schema"] }
```

crate 分为 Python 形状的模块（`api`、`callbacks`、`context`、
`exceptions`、`response`、`route`、`server_proxy`、`chat`）和 Rust 专属
模块（`backend`、`batch`、`pb`、`runtime`、`kserve`、`metrics`、`scrape`、
`sender`、`wire`）。常用的作者名字也会从 crate 根部导出，`prelude`
模块则把它们收敛为一行 `use`（含 `tracing`）：

```rust
use lite_server_worker::prelude::*;
```

| Python 导入 | Rust 导入 |
|---|---|
| `from lite_server import LitAPI, BidiStreamHandler, ResponseSender` | `use lite_server_worker::api::{Backend, BidiStreamHandler, ResponseSender};` |
| `from lite_server import Callback` / `lite_server.callbacks` | `use lite_server_worker::callbacks::{Callback, CallbackFlow, StreamCloseReason};` |
| `from lite_server import RequestContext, CBSequence, Headers` | `use lite_server_worker::context::{RequestContext, CBSequence, Headers};` |
| `from lite_server.exceptions import BadRequestError` | `use lite_server_worker::exceptions::{BackendError, ErrorKind};` |
| `from lite_server.response import Response, encode_tensor` | `use lite_server_worker::response::{WorkerResponse, encode_tensor};` |
| `from lite_server.route import route, RouteRequest` | `use lite_server_worker::route::{RouteDef, RouteRequest};` |
| `from lite_server.server_proxy import ServerProxy` | `use lite_server_worker::server_proxy::ServerProxy;` |
| `from lite_server.chat import ChatAPI, ChatRequest` | `use lite_server_worker::chat::{ChatBackend, ChatRequest};` |
| `from lite_server import *` | `use lite_server_worker::prelude::*;` |

## Backend trait

`Backend` 即请求管线（`crates/worker-backend/src/backend.rs`）。该 trait
是泛型的（非 object-safe），带四个关联类型：`Input`/`Output`（unary
管线的值类型）和 `BatchedInput`/`BatchedOutput`（不支持批处理时为 `()`）。
`const CAPABILITIES: CapabilitySet` 是权威的能力声明，加载时对照配置校验
并在握手中宣告；`fn metadata() -> WorkerMetadata` 可选地声明 KServe 风格的
输入/输出张量元数据。`decode_request` 与 `predict` 返回
`Result<StageOutcome<_>, BackendError>`（一个值或一个提前响应）；
`encode_response`、各 batch 方法、`predict_decoupled`、`prefill`、`step`、
`encode_sequence`、`handle_route`、`setup`、`teardown` 与 `on_file_changed`
都是返回 `Result<_, BackendError>` 的 `async fn`。`stream_predict` 则返回装有
结果的 `BoxStream`，`bidi_stream` 同步返回 handler；`metadata`、`routes` 与
`has_finished` 也是同步方法。

单个 unary 请求的管线顺序：

```
before_decode_request 回调
  → decode_request(request: InboundRequest, ctx) -> Input
after_decode_request 回调
  → predict(input: Input, ctx) -> Output
after_predict 回调
  → encode_response(output: Output, ctx) -> WorkerResponse
after_encode_response 回调
  （最后合并 ctx.response_headers；显式响应头优先）
```

### 提前返回（Early return）

`decode_request` 与 `predict` 返回 `StageOutcome<T>`：`Value(T)` 继续管线，
`Early(WorkerResponse)` 立即以该响应结束请求。`StageOutcome` 实现了
`From<T>`，所以普通阶段写 `Ok(value.into())` 即可，
`Ok(StageOutcome::Value(value))` 等价。提前返回是成功而非错误——不会触发
`on_error`，之前上报的指标仍会进入响应。

跳过哪些内容取决于阶段，与 Python 的 `Response` 返回值及 `ctx.respond()`
一致：

- 从 `decode_request` 返回：跳过剩余的 decode 钩子、`predict`、
  `encode_response` 与 `after_encode_response`；`ctx.response_headers`
  仍会合并进提前响应。
- 从 `predict` 返回：跳过 `after_predict`、`encode_response` 与
  `after_encode_response`；ctx 响应头仍会合并。
- 在 batch 中，decode 阶段提前只短路该项；per-item fallback 的提前
  `predict` 同样产出该项的最终响应并跳过 postprocess。batch 项始终只携带
  显式响应头，不合并 `ctx.response_headers`（与 Python `_handle_batch` 一致）。
- 在 uni-stream 中，decode 阶段提前只发送一个 chunk，并以 `Done` 结束
  （生成 token 数为 0）；decoupled 开流提前会把该响应计为唯一 chunk，
  与 Python 各调用点一致。

缓存命中是典型场景：

```rust
async fn decode_request(
    &self,
    request: InboundRequest,
    _ctx: &RequestContext,
) -> Result<StageOutcome<Self::Input>, BackendError> {
    let input = match request.payload {
        InboundPayload::Json(value) => value,
        InboundPayload::Raw { bytes, .. } => serde_json::from_slice(&bytes)
            .map_err(|e| BackendError::bad_request(format!("payload must be JSON: {e}")))?,
        InboundPayload::TritonBinary { head, .. } => head,
    };
    if let Some(cached) = self.cache.get(&input) {
        return Ok(StageOutcome::Early(cached));
    }
    Ok(input.into())
}
```

阶段级提前返回没有独立的能力开关；每个能服务该请求的后端都可使用。

该 trait 还为 batch（`batch`/`predict_batch`/`unbatch`）、流式
（`stream_predict`）、解耦流式（`predict_decoupled` 配 `ResponseSender`）、
双向流（`bidi_stream` 返回 `BidiStreamHandler`）、连续批处理
（`prefill`/`step`/`has_finished`/`encode_sequence`）、自定义路由
（`routes` 返回 `RouteDef`、`handle_route`）和生命周期
（`setup`/`teardown`/`on_file_changed`）提供了带默认实现的方法。
各方法的默认值并不相同：多数能力门控的执行方法在实现之前返回
`BackendError::not_implemented`，而 `has_finished` 默认为 `true`。
`setup` 与 `teardown` 默认是空操作 `Ok(())`；`routes` 默认为空列表；
`on_file_changed` 默认为 `ChangeOutcome::RestartRequired`。

只实现 unary 的后端同样可以服务 batch 和流式请求：运行时会为 batch
回退到逐项 `predict`，为流式回退到 predict-once（单个 final chunk），
与 Python worker 行为一致。运行时只代为实现这两个开关的宣告；其余
`Backend` 能力必须显式声明并实现。`ChatBackend` 单独声明 OpenAI 子能力
（见 [Typed OpenAI](#typed-openaichatbackend)）。

### Capabilities

`CAPABILITIES` 是内核在加载时校验、并在 `/v2` 和 `/v1/models` 上宣告的
唯一事实来源。只声明后端真正提供的能力：请求未宣告的能力会被显式拒绝
（501/400），而不是在运行时才以 500 失败。

```rust
const CAPABILITIES: CapabilitySet = CapabilitySet {
    unary: true,
    batch: true,
    stream: true,
    protocols: ProtocolCapabilities {
        native: true,
        kserve: true,
        openai: false,
    },
    ..CapabilitySet::none()
};
```

`ProtocolCapabilities` 声明后端接受哪些客户端协议；
`CapabilitySet::none()` 保持其余开关全部关闭（`batch`、`bidi`、
`decoupled`、`continuous_batching`、`custom_routes`、`callbacks`、
`custom_metrics`、`accelerator_metrics`、`file_changed`、`openai`）。
先窄后宽：随着方法逐步实现再逐项打开。声明必须是 `const`：宣告了却未实现
的能力是运行时必须暴露的缺陷，绝不触发回退。

## 请求与响应类型

`decode_request` 收到一个 `InboundRequest`
（`crates/worker-sdk/src/wire.rs`）：

```rust
pub struct InboundRequest {
    pub payload: InboundPayload,
    pub meta: RequestMeta,
}

pub enum InboundPayload {
    Json(serde_json::Value),
    Raw { bytes: Bytes, content_type: Option<String> },
    TritonBinary { head: serde_json::Value, inputs: BTreeMap<String, Bytes> },
}
```

- `Json`——解析后的 JSON body（native `/v2` 与 OpenAI 面）。
- `Raw`——原始字节加客户端 content type（非 JSON 的
  `application/octet-stream` 等）；dtype/shape 从 `meta.headers` 读取，
  与 Python 文档中的做法相同。
- `TritonBinary`——KServe V2 二进制扩展：JSON 头加具名原始张量块；用
  `kserve` 模块的辅助函数而不是手工解码（见[张量与设备](#张量与设备)）。

`RequestMeta` 携带 `request_id`、`model`、`version`、`route`、`headers`
（保序、保留重复的 `Headers`，提供 `get`/`getlist`）、`client_ip`、
`timestamp_ns`、`method`、`query`、`path_params`、`deadline_unix_ns`、
`sequence_id`、`sequence_start` / `sequence_end`（来自 KServe unary
`parameters` 的 Triton 生命周期标记——`Option<bool>`，缺省表示非边界；
以 `sequence_id` 键控的转移必须幂等，因为投递可能被重试且 affinity
只是尽力提示）和 `operation`（typed OpenAI 选择器：`chat` /
`completions` / `embeddings`）。

编码侧的响应是 `WorkerResponse`：

```rust
pub struct WorkerResponse {
    pub content: Bytes,
    pub status_code: u16,
    pub headers: Headers,
    pub media_type: Option<String>,
}
```

快捷构造：`WorkerResponse::json(&value)`（200，`application/json`）、
`text(...)`（`text/plain`）、`html(...)`（`text/html`）、
`redirect(url)`（302 + `location`），都可叠加
`.with_status(...)` / `.with_media_type(...)` / `.with_header(...)`。
任何非 JSON 媒体类型都会让内核切换为二进制透传：body 原样转发，
状态码与自定义响应头在 HTTP 与 gRPC 上都送达客户端。

## 张量与设备

目前**没有** DLPack 集成。张量数据以不透明字节穿越 worker 线路；SDK
刻意不引入任何数组依赖，也不检查 payload。三种约定覆盖张量面：

1. **unary 二进制透传**，用 `encode_tensor`
   （`crates/worker-sdk/src/wire.rs`）：以 `application/octet-stream`
   发送连续的原始字节，并携带 `x-tensor-dtype`（numpy dtype 字符串，如
   `"<f4"`）与 `x-tensor-shape`（逗号分隔维度）响应头——与 Python 的
   `encode_tensor` 逐字节一致。空 shape 会被拒绝（头部无法表达 0 维；
   请先 reshape 为 `[1]`）。
2. **KServe V2 张量信封**，通过 `kserve` 模块
   （`crates/worker-sdk/src/kserve/mod.rs`，对应 Python 的
   `lite_server.kserve`）：
   - 请求侧：`parse_inputs(&head, &inputs) ->
     Result<BTreeMap<String, TensorView>, BackendError>` 把 `TritonBinary`
     的头和字节块转成类型化、零拷贝的视图——定宽类型是基于 `Bytes` 的原始块，
     `BYTES` 是解码后的 `Bytes` 元素。`TensorView::elements::<T>()` 产出
     `TensorIter`；`bytes_elements()` 处理 `BYTES`。畸形的头与字节块返回
     结构化的 400（code `invalid_triton_binary_head`），绝不 panic。
   - 响应侧：`TensorOutput::new(name, datatype, shape, data)` 提供完整控制，
     `typed(...)` / `fp16(...)` / `bf16(...)` / `bytes(...)` 构造类型化输出，
     然后 `build_response(&outputs, request_id)` 组装
     `{id?, outputs: [...]}` 信封。`BF16` 视图暴露原始 `u16` 位模式，而
     `TensorOutput::bf16` 接收 `f32` 值，由内核收窄为 BF16；`FP16` 视图加宽为
     `f32`，`TensorOutput::fp16` 同样接收待收窄的 `f32` 值。
   - `parse_payload(...)` 是 `InboundPayload` 上的单一入口分派函数。
3. **KServe 模型元数据**，通过 `Backend::metadata()` 在握手中宣告
   （带 `TensorMetadata` 输入输出的 `WorkerMetadata`），由内核的
   `/v2` 模型元数据端点呈现。

设备：`setup` 收到 `ctx.device: &str`（例如 `"cpu:0"`、`"cuda:1"`）——
由版本配置里 `accelerator` / `devices` / `workers_per_device` 组合出的
不透明标签。框架不做硬件自动探测；由你的 `setup()` 解释该标签并把运行时
钉到对应设备上。目前没有可插拔的设备内存 API：模型在设备内存里产出的
张量，必须在 `encode_response` 之前拷贝到主机字节。

## 流式

后端的异步方法运行在多线程 tokio runtime 上；没有单独的同步基类。
阻塞工作应放到 `tokio::task::spawn_blocking`（或真正做到非阻塞），避免单个
请求卡死 socket 循环。

三种流形态，各自由对应的能力开关门控：

- **模型流式（uni-stream）**——实现
  `stream_predict(&self, input, ctx) -> BoxStream<'_, Result<Output, BackendError>>`。
  运行时将每个产出值经 `encode_response` 编码，数据回调逐 chunk 触发。
  当后端宣告的 `stream: true`（在版本所有 worker 上取交集折叠）被内核
  接受时即提供流式。宣告该标志有两个来源：你自己的声明，以及运行时的
  unary 回退——只声明 `unary: true` 的后端在握手中同样会带上 `stream`，
  但这类请求走的是 predict-once 回退（`predict` 一次、单个 final
  chunk），而不是 `stream_predict`。要提供模型流式输出，请声明
  `stream: true` 并实现 `stream_predict`。版本配置里设置
  `stream: true` 会在加载时额外校验后端确实宣告了流式——配置与后端不匹配
  会以明确的错误导致加载失败。取消在 chunk 之间强制执行；
  `ctx.is_cancelled()` / `ctx.deadline_remaining_ms()` 让你协作式停止
  （一个从不 yield 的 chunk 无法被中断）。
- **解耦 1:N**——实现
  `predict_decoupled(&self, input, ctx, sender: ResponseSender<Output)`。
  方法可以立即返回；`sender.send(chunk).await` 提供背压，
  `sender.close().await` 结束流，`sender.error(err).await` 使流失败，
  `sender.closed()` 上报取消（客户端断开、空闲回收、关闭），推动循环据此退出。
  `ResponseSender` 可克隆，供后台任务使用。注意：Python 的优雅 `closing`
  标志在 Rust 侧还没有对应物——`closed()` 只报告调用过 `close()` 或流已取消。
- **双向会话**——实现
  `bidi_stream(&self, ctx) -> Result<Box<dyn BidiStreamHandler<Output>>, BackendError>`，
  返回带 `on_open(BidiOpen, &BidiSender)` /
  `on_chunk(BidiChunk, &BidiSender)` / `on_close(&BidiSender)` 的 handler。
  `BidiChunk.data` 是线路原始字节；`BidiChunk.payload` 是会话 content type
  下的结构化视图。每个连接一个 handler 实例。

参考后端 `crates/worker-runtime/src/bin/echo-worker.rs` 实现了全部三种，
同时充当 parity 测试套件的标准件。

## 批处理

声明 `batch: true` 的后端走原生链路：运行时先解码每个 item，调用一次
`batch(inputs)`，对堆叠后的值执行 `predict_batch`，再用 `unbatch` 把结果
拆回每个输入一个输出（`unbatch` 长度不符会被运行时以 batch 级错误拒绝，
对应 Python 的 arity 校验）。`BatchOps` trait 对齐 Python `LitAPI` 的默认
实现，让 `batch`/`unbatch` 保持一行调用：

- `Vec<T>`：保序直通——对应 Python 非 tensor 的 list fallback（`batch`
  原样返回列表，`unbatch` 即 `list(output)`）。
- `ndarray::ArrayD<T>`（可选 `ndarray` Cargo feature）：沿首轴堆叠/拆分，
  即 `numpy.stack(inputs)` / `list(output)`。

```rust
use lite_server_worker::{Backend, BackendError, BatchOps, BatchContext};

async fn batch(
    &self,
    inputs: Vec<Self::Input>,
    _ctx: &BatchContext<'_>,
) -> Result<Self::BatchedInput, BackendError> {
    Vec::stack(inputs)
}

async fn unbatch(
    &self,
    output: Self::BatchedOutput,
    _ctx: &BatchContext<'_>,
) -> Result<Vec<Self::Output>, BackendError> {
    output.unbatch()
}
```

启用 `ndarray` feature 时，`batch` 方法体改为如下形式（`BatchedInput` 和
`BatchedOutput` 为 `ArrayD<T>`，通过 facade 的 `ndarray` 重导出锁定版本）：

```rust
async fn batch(
    &self,
    inputs: Vec<Self::Input>,
    _ctx: &BatchContext<'_>,
) -> Result<Self::BatchedInput, BackendError> {
    lite_server_worker::ndarray::ArrayD::stack(inputs)
}
```

`BatchContext` 按输入顺序暴露每 item 的 `requests: &[RequestContext]`——
不要在 `batch` 内重排输入，否则结果会被写回错误的请求。携带序列标识或
生命周期标记的 item 会在自己的 `RequestContext` 上携带自己的 meta
（`sequence_id` / `sequence_start` / `sequence_end`，与 Python
`_handle_batch` 对齐），且 item `uid` 即每 item 的请求 id。

对 `ArrayD` 而言，shape 不一致、空 item 列表、对 0-d 数组 unbatch 都返回
结构化 `BackendError`——绝不 panic——并沿用 Python `numpy.stack` /
`list(output)` 失败时的 batch 级 500 映射。`Vec<T>` 是不会失败的直通实现，
空列表也会原样通过。`predict_batch` 本身仍由模型实现：在堆叠后的值上跑模型
并返回堆叠输出。

未声明 `batch` 的后端保持既有 fallback：批量请求由逐条 `predict` 完成，
只声明 unary 的后端行为完全不变。这些辅助只消除声明了 `BATCH` 的后端的
样板代码，绝不会把 unary-only 后端升级为堆叠式 predict。

## 连续批处理

声明 `continuous_batching: true` 的后端实现
`prefill`/`step`/`has_finished`/`encode_sequence`；在版本配置里启用
`continuous_batching: true`（与 Python 相同），内核会在启动时传入
`--continuous-batching`。step 循环为每条在途序列向 `step` 传入一个
`CBSequence`，对应 Python 的 `active_sequences`：

```rust
async fn step(
    &mut self,
    active_sequences: &mut [CBSequence<Self::Input>],
) -> Result<Vec<Bytes>, BackendError> {
    // 每条序列一个 token，顺序一一对应。
    Ok(active_sequences.iter().map(|seq| next_token(seq)).collect())
}
```

每个 `CBSequence` 携带 step 循环关于 *该序列* 的全部信息：

- `uid: SequenceId` 与 `input`（decode 后的请求，由运行时持有），
- `ctx: RequestContext`——该序列自己的请求上下文，
- `meta()` / `state()`——`ctx.meta` 与 `ctx.state` 的访问器
  （对应 Python `CBSequence.meta` / `CBSequence.state`）。state 与
  `prefill`/`has_finished`/`encode_sequence` 收到的上下文共享同一存储，
  因此在 `prefill` 或 `step` 中写入的状态在 encode 时可见，
- `output: Vec<Bytes>`——目前已生成的 token 历史（对应 Python
  `CBSequence.output`）。它 **不是** `Backend::Output`：保存的是该序列的
  原始 token，而不是后端类型化的模型输出。运行时每一步把历史移入活动
  视图、步后再移回，读取它不产生任何拷贝。

`step` 不接收 batch 级上下文——Python 侧同样校验 `step` 不得声明 `ctx`
参数，原因相同：batch 级上下文会把某一条序列的元数据与状态静默归属到
整个 batch。逐序列数据请从序列对象本身读取。

`has_finished(seq, token, generated_sequence, ctx)` 在每条序列追加 token 后
运行；`encode_sequence(tokens, ctx)` 在序列完成时收到完整的生成列表（对应
Python 在累计输出上调用 `encode_response`；这是有文档记录的例外：Rust
需要单独的方法，因为其输入是 token 列表、上下文是已完成的序列）。

## 模型配置

运行时会在 setup 之前把版本目录的 `config.yaml`（内核传入的 `--config`
路径）解析一次，并把解析结果以只读的 `ModelConfig` 视图通过 `ctx.config`
暴露——与 Python 的 `self.config` 完全对应。启动元数据（模型名、版本、
配置路径以及兼容保留的原始 settings 视图）留在
`ctx.worker: &WorkerConfig`，setup 设备则是 `ctx.device: &str`。自定义键会
原样保留，模型无需改代码即可调整行为：

```yaml
# model_repo/my_model/1/config.yaml
backend: rust

# 自定义参数
custom:
  threshold: 7
  enabled: true
  tags: [alpha, beta]
```

```rust
async fn setup(&mut self, ctx: &mut SetupContext<'_>) -> Result<(), BackendError> {
    let custom = ctx.config.get("custom").cloned().unwrap_or_default();
    self.threshold = custom["threshold"].as_i64().unwrap_or(0);
    self.enabled = custom["enabled"].as_bool().unwrap_or(false);
    self.device = ctx.device.to_string();
    let model = &ctx.worker.model;
    Ok(())
}
```

视图还提供 `as_value()`（完整文档）和顶层键的 `get`/`len`/`is_empty`；
`WorkerConfig` 上仍保留 `config_path`，`WorkerConfig::settings` 也仍以启动
元数据的形式携带同一份解析视图。未传 `--config` 时视图为空映射。与
Python 在文件缺失时回退为 `{}` 不同，Rust 对指定但缺失的文件会直接启动失败：
内核总会为 Rust 后端传入配置路径，静默使用空配置会掩盖损坏的启动。YAML
非法或顶层不是映射时也走相同的结构化错误握手和非零退出，错误信息会指明路径。
空文档与 `null` 文档规范化为空映射，与 Python 的
`yaml.safe_load(...) or {}` 一致。

## Response 快捷构造与裸张量

`encode_response`（以及自定义路由处理器）直接返回 `WorkerResponse`，因此
状态码、媒体类型和响应头都由模型控制。快捷构造函数与 Python 的响应类一一
对应（见 [model-authoring.md](model-authoring.md)）：

```rust
use lite_server_worker::{encode_tensor, WorkerResponse};

// Python: PlainTextResponse("hello") / HTMLResponse("<h1>hi</h1>")
let text = WorkerResponse::text("hello"); // 200, text/plain
let html = WorkerResponse::html("<h1>hi</h1>"); // 200, text/html

// Python: RedirectResponse("/login") —— 302 + location 头 + 空 body；
// 用 with_status 覆盖状态码（301/307/308）。
let redirect = WorkerResponse::redirect("/login").with_status(307);

// Python: encode_tensor(arr) —— 原始字节 + dtype/shape 头。
let tensor = encode_tensor(bytes, "<f4", &[2, 3])?;
```

`encode_tensor` 把（连续的）张量原始字节以 `application/octet-stream`
发出，并携带 `x-tensor-dtype`（numpy dtype 字符串，如 `"<f4"`）和
`x-tensor-shape`（逗号分隔的维度）两个响应头，与 Python 的
`encode_tensor` 逐字节一致。SDK 不解析字节内容，也不引入任何数组依赖。
空 shape 会被拒绝——逗号分隔的头部无法表达 0 维张量，请先 reshape 为
`[1]`。这是 unary 二进制透传约定，不是 KServe 的 `TensorOutput` 信封；
KServe 原生后端继续使用 `kserve` 模块的辅助函数。

任何 unary 响应只要媒体类型不是 JSON，内核就切换为二进制透传：body 原样
转发（不做 JSON 解析/重编码），`status_code` 和自定义响应头在 HTTP 与
gRPC 上都会送达客户端。

## 回调（Callbacks）

回调是实现 `Callback<B>` 并在 builder 上静态注册的类型——Rust 没有
`config.yaml` 类路径加载（[JSON Schema 校验](#json-schema-校验)就是
内置例子）。回调按注册顺序运行在管线阶段前后：

```
before_setup / after_setup                          （生命周期）
before_decode_request → decode_request → after_decode_request
  → after_predict → encode_response → after_encode_response
after_batch → predict_batch → after_unbatch         （声明式 batch）
on_error / on_stream_close                          （失败与流结束）
before_teardown / after_teardown                    （生命周期）
```

- `before_decode_request`、`after_decode_request` 与 `after_predict` 收到阶段值的
  `&mut` 引用加 `&mut RequestContext`，返回 `CallbackFlow::Continue` 或
  `CallbackFlow::Respond(WorkerResponse)` 实现提前返回（终点
  `after_encode_response` 链仍会运行，与 Python 一致）。
  `after_encode_response` 则接收 `&mut WorkerResponse` 和
  `&mut RequestContext`，返回 `Result<(), BackendError>`。它在
  `ctx.response_headers` 合并进响应**之前**运行（显式响应头优先），
  与 Python 的 `Pipeline.finalize` 一致。
- `after_batch` / `after_unbatch` 看到整个 batch
  （`&mut [RequestContext]`，与输入按位置对齐）。
- `on_stream_close(ctx, reason)` 每个流运行一次，`reason` 为
  `StreamCloseReason`（`Done`/`Cancel`/`Deadline`/`Idle`/`Error`/
  `WorkerEof`；`as_str()` 投影为 Python 的 `"done"`/`"cancel"`/`"error"`）。
- 生命周期钩子（`before_setup` / `after_setup` / `before_teardown` /
  `after_teardown`）返回 `()`，没有错误通道；运行时按注册顺序等待它们。
  运行时唯一记录而不传播的错误是 `Backend::teardown` 返回的
  `Err`（warn 级，`backend teardown failed`）——关闭流程无论如何都会继续。

`Callback::on_error(ctx, error) -> Result<Option<WorkerResponse>, BackendError>`
观察失败并可选地替换响应：每个已注册钩子都会看到原始错误，
`Some(WorkerResponse)` 可替换 unary、路由与流式错误（最后一个 `Some`
生效），batch 响应只观察而丢弃替换，返回的 `Err` 会被记录且绝不掩盖原始
错误。这与 Python 的 `on_error(ctx, exc) -> Response | None` 一致。

## JSON Schema 校验

内置的 `JsonSchemaValidator` 回调与 Python 的
`lite_server.callbacks.JsonSchemaValidator` 一一对应。它通过 facade 的
`json-schema` Cargo feature 选择性启用（默认构建不引入 `jsonschema`
依赖）：

```toml
[dependencies]
# 与 [Crate 与特性](#crate-与特性) 一节相同的 released/path 写法说明。
lite-server-worker = { path = "../facades/lite-server-worker", features = ["json-schema"] }
```

```rust
use std::sync::Arc;

let input_schema = serde_json::json!({
    "type": "object",
    "required": ["prompt"],
    "properties": {"prompt": {"type": "string", "minLength": 1}},
});
let output_schema = serde_json::json!({
    "type": "object",
    "required": ["text"],
});
let validator =
    lite_server_worker::JsonSchemaValidator::new(Some(&input_schema), Some(&output_schema))?;
WorkerBuilder::new(backend).callbacks(vec![Arc::new(validator)]);
```

两个 schema 描述的都是线路 payload。input schema 在
`before_decode_request` 校验解析后的请求体（Triton 二进制请求校验其
JSON 头），非法请求在 `decode_request` 运行前就被结构化的 400
（`invalid_request_error`）拒绝；output schema 在编码之后校验
unary/batch/自定义路由的响应。校验失败时 `param` 是失败位置的 JSON
Pointer 加上 `body/` 前缀（例如 `body/items/1`），`message` 是校验器
的错误文本。

语义与 Python 回调一致：

- schema 在 `new` 中只编译一次；畸形 schema（或未知的 `$schema`）在
  构造时即失败，坏掉的校验器不会悄悄上线。draft 由 `$schema` 识别，
  缺省为 Draft 7。空对象 schema 表示"不校验"，与 Python 的真值判断
  一致。
- 流式 chunk（stream/bidi/decoupled/continuous batching）是部分 JSON，
  永不校验——回调读取 `ctx.mode`，即 Python 暴露的同一个派发标记。
- 非 JSON 透传 body（文本或原始字节）遇到 object/array 输出 schema 时
  跳过；string 类型的 schema 会把 UTF-8 文本 body 当作字符串校验。

与 Python 不同的是，不支持从 `config.yaml` 按类路径动态加载
`callbacks:`：注册是静态的、编译期的。需要配置驱动 schema 的模型可以
在启动时读取自己的文件，把解析出的值传给 `JsonSchemaValidator::new`。

## Typed OpenAI：ChatBackend

提供 OpenAI chat 的模型可以实现 `ChatBackend`，而不必手工拼装线路上
的字典：

```rust
use lite_server_worker::{
    ChatBackend, ChatChoice, ChatMessage, ChatRequest, ChatResponse, ChatUsage,
    OpenAiFuture, RequestContext,
};
use lite_server_worker_protocol::OpenAiCapabilities;

impl ChatBackend for MyModel {
    fn chat_capabilities(&self) -> OpenAiCapabilities {
        OpenAiCapabilities {
            chat: true,
            usage_reporting: true,
            ..OpenAiCapabilities::none()
        }
    }

    fn chat(
        &self,
        request: ChatRequest,
        _ctx: &RequestContext,
    ) -> OpenAiFuture<'_, ChatResponse> {
        Box::pin(async move {
            let message = ChatMessage {
                role: "assistant".to_string(),
                content: serde_json::json!("hello"),
                name: None,
                tool_calls: None,
                tool_call_id: None,
                extra: Default::default(),
            };
            Ok(ChatResponse {
                id: "chatcmpl-1".to_string(),
                object: "chat.completion".to_string(),
                created: 0, // 真实适配器应使用当前 UNIX 时间戳。
                model: request.model.unwrap_or_else(|| "my-model".to_string()),
                choices: vec![ChatChoice {
                    index: 0,
                    message,
                    finish_reason: Some("stop".to_string()),
                    logprobs: None,
                }],
                usage: Some(ChatUsage::new(0, 1)),
                extra: Default::default(),
            })
        })
    }
}
```

`ChatBackend` 通过 `chat_capabilities()` 声明自己的能力（`chat`、
`completions`、`embeddings`、`stream`、`tools`、
`structured_outputs`、`logprobs`、`usage_reporting`；`chat` 蕴含
`usage_reporting`）。运行时把该声明合并进握手，因此不能解析 tools 的
适配器无法对外宣告 tools。用
`WorkerBuilder::new(backend).openai(Arc::new(adapter))` 注册。该 trait 是
object-safe 的，`chat_stream` / `completion` / `completion_stream` /
`embeddings` 方法带默认实现，未实现时返回 `not_implemented`。

`ChatRequest` 把校验过的顶层字段类型化：`max_tokens` 是规范的 token
上限（线路上接受 `max_completion_tokens` 作为别名，但不会重复序列化），
`stop` 类型化为单条序列或序列列表；其余字段原样保留在 `extra` 中。
完整的参考适配器（chat、流式、tools、结构化输出、logprobs、completions、
embeddings）是 `crates/worker-runtime/src/bin/echo-worker.rs` 中的
`EchoOpenAi`。

Python 侧的等价物是 `lite_server.ChatAPI`；能力对照矩阵见
[worker-parity.md](worker-parity.md)。

## 请求上下文与辅助工具

`RequestContext` 对应 Python 的 `ctx`：`mode` 标明派发场景
（`Unary`/`Batch`/`Stream`/`Bidi`/`Decoupled`/`ContinuousBatching`/
`Route`），`mode.as_str()` 返回 Python `ctx.mode` 字符串
（`"unary"`/`"batch"`/`"stream"`/`"bidi"`/`"decoupled"`/`"cb"`，自定义路由
为 `None`）。`is_cancelled()` 与 `deadline_remaining_ms()` 用于在 chunk
之间协作式取消，`elapsed_ms()` 给出请求耗时，`state` 是克隆间共享的
类型化请求级存储（`RequestState`）。回调通过 `ctx.response_headers`
累积响应头。`StreamCloseReason` 同样提供 `as_str()`（`"done"`/`"cancel"`/
`"error"`），在保留 Rust 更丰富变体的同时对齐 Python 的关闭原因词汇。

`stage` 标记当前驱动请求的流水线阶段
（`PipelineStage::DecodeRequest`/`Predict`/`BatchPredict`/`EncodeResponse`，
在阶段运行前设置——即 Python 的 `ctx.stage`），因此 `on_error` 能看到是
哪个阶段抛出的错误；自定义路由上保持 `None`。`stream_stats` 是单发流
（uni-stream）的 chunk/字节统计（`StreamStats`，Python 的
`ctx.stream_stats`）：运行时在模型流开始消费时安装，所有
`on_stream_close` 路径都能读到。只有真正发出的 chunk 才计数——提前响应帧
和被 `on_error` 替换的响应都不计入——非单发流的场景保持 `None`。

`ctx.metrics` 是 `MetricsHandle`：用 `register_metric` 注册自定义指标，
用 `report_metric` 上报数值，用 `report_tokens` 统计生成的 token，用
`report_accelerator_metrics` 上报按设备的加速器读数（每台设备保留最新
一条，随响应指标一起上报）。

## 自定义路由与 ServerProxy

用 `routes() -> Vec<RouteDef>`（method + path）声明额外的 HTTP 端点，并在
`handle_route(request: RouteRequest, ctx: &RouteContext)` 中处理。路由 tail
位于 `/v2/models/<model>/` 之下，经与推理相同的通道派发给 worker。
`RouteRequest` 携带 `path_params`（来自 `{name}` 段）、`query`、
`headers`、原始 `body` 和 `meta`；`RouteContext` 额外提供
`server: ServerProxy`、`metrics`、`cancellation` 和共享的请求级 `state`。

返回 `RouteResponse::Unary(WorkerResponse)` 或
`RouteResponse::Stream(BoxStream<Result<WorkerResponse, BackendError>>)`——
流式路由响应成为 chunked HTTP 响应（媒体类型为 `text/event-stream` 时按
SSE 帧组织，否则原样透传字节），与 Python 的 `StreamingResponse` 一致。

需要知道的限制：

- **保留 tail**——`compare`、`versions`、`ready`、`health`、`reload`、
  `infer`、`events`、`stream` 是系统路由
  （`crates/engine/src/worker/protocol.rs`）；声明的路由首段冲突时会被
  跳过并告警，与 Python `@route` 完全一致。
- **禁止自推理**——`ctx.server.inference().infer(model, version, body)`
  经内核公开 HTTP 面调用另一个模型，但对 handler 自己的 model+version
  会在请求发出前以 400 拒绝：路由 handler 占用自己的 worker，自推理会让
  单 worker 版本死锁。own-model 逻辑请直接调用后端方法。
- **代理需要 `--server-http`。** 内核启动 worker 时会传入自己的 loopback
  HTTP base；没有它的 worker（或手工构造的
  `ServerProxy::unavailable()`）会让每个代理操作快速失败并返回
  `unavailable`，而不是去 dial 一个空 base。

分组视图与 Python 的 `ctx.server` 一一对应：

```rust
let loaded = ctx.server.registry().list_loaded().await?;   // Vec<ModelInfo>
let one = ctx.server.registry().get("embedder").await?;    // ModelInfo
let value = ctx.server
    .metrics()
    .query("liteserver_requests_total", &[("model", "echo")])
    .await?;                                               // Option<f64>
let samples = ctx.server.metrics().scrape().await?;        // 类型化样本
let reply = ctx.server
    .inference()
    .infer("embedder", Some("1"), payload_bytes.into())
    .await?;                                               // WorkerResponse
```

loopback 客户端是基于 `tokio` + `hyper` 的纯 HTTP/1.1——每次调用一条新
连接。registry/metrics 视图抓取实时数据（无缓存）；`metrics().query`
适用于 counter 和 gauge，histogram 则以独立的 `<name>_bucket` / `_sum` /
`_count` 样本出现。

## 自定义指标

自定义指标经响应的搭车通道进入内核的 Prometheus 输出（`/metrics`），由
`model` 标签与内置指标区分——Rust 侧的表面是 `MetricsHandle`
（`crates/worker-sdk/src/metrics.rs`），即 Python `register_metric` /
`report_metric` 的同一套句柄：

```rust
async fn setup(&mut self, ctx: &mut SetupContext<'_>) -> Result<(), BackendError> {
    self.device = ctx.device.to_string();
    self.hits = Some(ctx.metrics.register_metric("my_hits", MetricKind::Counter));
    self.latency = Some(ctx.metrics.register_metric("my_latency_ms", MetricKind::Histogram));
    Ok(())
}

async fn predict(&self, input: Self::Input, ctx: &RequestContext) -> Result<StageOutcome<Self::Output>, BackendError> {
    let start = std::time::Instant::now();
    let output = self.run_model(input).await?;
    if let Some(id) = self.hits {
        ctx.metrics.report_metric(id, 1.0);
    }
    if let Some(id) = self.latency {
        ctx.metrics.report_metric(id, start.elapsed().as_secs_f64() * 1000.0);
    }
    ctx.metrics.report_accelerator_metrics(AcceleratorReading {
        device: self.device.clone(),
        accel: "cuda".to_string(),
        utilization_percent: Some(72.0),
        memory_used_bytes: Some(6.4e9),
        memory_total_bytes: Some(8.0e9),
        temperature_celsius: None,
    });
    Ok(output.into())
}
```

类型：`MetricKind::Counter` / `Gauge` / `Histogram`。Counter 不得以
`_total` 结尾（Prometheus 会自动追加）；`report_tokens(n)` 计入共享的
`tokens_generated` 计数器；`report_accelerator_metrics` 为每个
`(device, accel)` 对保留最新一条读数，上限 64 对。在 `setup()` 中注册
（规格随握手发出），在热路径上按 `MetricId` 上报——每个上下文
（`setup`、request、batch、route、change、teardown）都带一个 `metrics`
句柄。

## 日志与调试

通过 `tracing` 记录日志（从 prelude 重导出，crate 无需自带 subscriber）：

```rust
tracing::info!(model = %ctx.worker.model, "loaded weights");
tracing::warn!(request_id = %ctx.meta.request_id, "slow request");
```

- 运行时会安装一个 stderr `tracing_subscriber`，其日志行带 `[LEVEL]`
  前缀，供内核的 worker-stderr 转发器分类。`--log-level` 启动 flag 设置
  基础指令；`RUST_LOG` 可以覆盖（过滤器是 `EnvFilter`，缺省为 `warn`
  加上启动级别）。
- 保持 stdout 干净：握手行是内核从 stdout 读取的唯一内容，运行时在
  `setup()` 期间把 stdout 重定向到 stderr，原生库的初始化打印不会污染它。
  guard drop 之后，写到 stdout 的内容不会被读取。想看到的输出请用
  `tracing` 而不是 `println!`。
- 每个响应都携带 `x-request-id`（回显客户端的 `x-client-request-id` 或
  新生成的 UUID）；用 `ctx.meta.request_id` 关联 worker 日志。
- 线路级调试可以用 `WorkerBuilder::run_with_args(WorkerArgs)` 让内嵌测试
  以显式 argv 驱动运行时；`worker-runtime` 的契约测试展示了如何让 worker
  对着脚本草稿的 core socket 启动（见[测试](#测试你的后端)）。
- 重建纪律：服务器本身的 editable 构建过期后，内核会在核心代码变更后
  静默提供旧 Rust 代码——测试前先 `uv sync`（或
  `uv run --with maturin maturin develop`）；worker 二进制的过期问题由
  content-addressed 的 `deploy.py` 流程规避（见[部署](#部署版本与性能)）。

## 取消、超时与关闭

- **取消**是上下文上共享的 `Cancellation` token：`is_cancelled()` 轮询，
  `cancelled()` 等待。客户端断开与关闭时内核翻转它；流 sender 观察到后
  快速失败。
- **截止时间**以绝对时间 `meta.deadline_unix_ns` 到达；逐 chunk 检查
  `ctx.deadline_remaining_ms()`（过期后为负）并协作式停止流式输出。
  超出预算的 unary 请求以 504 / `DEADLINE_EXCEEDED` 失败——自行返回
  `BackendError::deadline_exceeded` 可保持相同的状态码与线路形态。
- **关闭**——收到 `Stop` 帧后，运行时排空出站队列，给在途请求任务一个
  短暂的宽限窗口，中止连续批处理的 step 循环，运行 `teardown()`
  （外加 `before_teardown`/`after_teardown` 回调）后退出。teardown 必须
  在内核的 `worker_kill_timeout`（默认 10s）内完成，否则 worker 会被
  SIGKILL 打断 teardown；父进程死亡监视点覆盖内核先死的场景。与 Python
  一样，kill（崩溃/OOM、健康检查 SIGKILL）不会运行 `teardown()`——
  不要把不可丢失的持久化逻辑放在里面。
- **panic** 在请求边界被拦截：客户端收到明确的 internal 错误，worker
  继续服务。进程级崩溃不由 supervisor 自动 respawn；恢复需显式启用
  `health_check_kill_threshold > 0`，或通过 `max_requests` 滚动回收。
  panic 不是控制流机制——请返回 `BackendError`。

## 运行时保证

- 所有流式适配器都在 chunk 之间强制执行取消与截止时间；
  `StreamCancel.grace_ms` 让符合条件的流在 Python 相同的宽限窗口内完成。
- 出站背压是有界的，但绝不静默丢弃终止流帧。
- 数据回调对每一个流式 chunk 都会运行；自定义路由与推理走同一套回调与
  错误管线，包括错误响应上的回调响应头。
- setup 期间 stdout 被重定向到 stderr，原生推理库不会污染 ready 握手；
  setup 失败会以结构化握手错误上报。
- 父进程死亡监视点在内核进程消失时退出 worker，覆盖 SIGKILL 和强制终止。
  Unix 在 setup 前记录父进程 pid 并检测重托管；Windows 打开父进程句柄，
  等待内核发出进程退出信号。

## 与 Python worker 的刻意差异

Rust 后端在编译期注册：不支持动态加载 Python 回调或路由处理器，不兼容
`model.py`，也没有任意 Python 对象的适配层。analyzer、artifact、
benchmark、web 工具留在 Python 侧，不属于 worker 能力。

更小的、刻意保留的差异：

- 没有配置驱动的回调加载（`callbacks:` 类路径是 Python 专属配置键）；
  回调注册在代码侧。
- `ResponseSender` 没有优雅 `closing` 标志（目前是 Python 专属）；
  `closed()` 覆盖调用过 `close()` 与取消两种情况。
- 模型配置文件缺失/不可读时直接让启动失败，而不是回退为 `{}`。
- `step` 与 `encode_sequence` 是独立方法（Python 复用
  `encode_response`），因为连续批处理的输入是 token 列表而不是类型化的
  `Output`。
- Python 的 `encode_response` 可返回 `Response` 以跳过终点
  `after_encode_response` 链；Rust 的 `encode_response` 返回
  `WorkerResponse`，因此终点链总会运行。这保证校验/审计钩子始终生效，
  即 `early_return_encode_response` parity 例外。

其余一切——能力语义、错误映射、流式帧、批处理 arity、指标命名——都经过
parity 测试；见 [worker-parity.md](worker-parity.md)。

## 错误

返回 `BackendError`；运行时把它映射为 protobuf 响应状态。使用类型化构造器
而不是自由文本消息，这样内核才能把错误类别映射到 HTTP/gRPC。
`ErrorKind` 是 `#[non_exhaustive]` 的；构造器包括 `bad_request`、
`unauthorized`、`forbidden`、`not_found`、`internal`、`server_error`、
`unavailable`、`not_implemented(capability)`、`deadline_exceeded`、
`cancelled` 与 `model_error(status, detail)`。状态/wire type 表与 Python
worker 共享，唯一事实来源是 `tests/parity/error-mapping.json`：

| 构造器 | 状态码 | wire `error_type` |
|---|---|---|
| `bad_request` | 400 | `invalid_request_error` |
| `unauthorized` | 401 | `authentication_error` |
| `forbidden` | 403 | `permission_denied_error` |
| `not_found` | 404 | `not_found_error` |
| `internal` | 500 | `server_error`（意外失败，detail 会被脱敏） |
| `server_error` | 500 | `server_error`（作者声明，detail 原样返回调用方） |
| `unavailable` | 503 | `service_unavailable` |
| `not_implemented` | 501 | `not_implemented` |
| `deadline_exceeded` | 504 | `server_error` + code `deadline_exceeded` |
| `cancelled` | 504 | `server_error` + code `cancelled` |
| `model_error` | 调用方指定 | `model_error` |

用 `detail()`（wire JSON 键仍是 `"message"`）、`error_type()`、`kind()`、
`status_code()`、`code()`、`param()`、`headers()` 读取字段。结构化字段会
完整传递：`with_code`/`with_param`/`with_headers` 附加 OpenAI 风格的错误
码、参数与响应头，`with_error_type` 覆盖 wire type——对应 Python 的
`HTTPException(error_type=...)`。`unavailable` 是可重试类；可解析的
`Retry-After` 头会把它升级为 `RetryClass::RetryAfter(secs)`。

`error_origin()` 报告失败来源，使内核的重试与离群评分策略与 Python worker
一致：`deadline_exceeded`（以及 `cancelled`）为 `"cancel"`，`internal` 为
`"internal"`，其余构造器均为 `"model"`。运行时会把它写入错误帧；作者声明的
5xx 仅在 429/502/503/504 时重试，internal 失败既不重试也不计分。

## 启动参数

内核 spawn Rust worker 时传入（`crates/engine/src/worker/launch.rs`）：

```
--model-name NAME --version VERSION --config PATH [--manifest PATH]
--device DEVICE --worker-id N --endpoint ENDPOINT --log-level LEVEL
[--continuous-batching] [--server-http BASE]
```

worker 侧解析器（`crates/worker-runtime/src/runtime/args.rs`）同时接受
`--flag value` 与 `--flag=value`；未知 flag、非 UTF-8 参数以及缺少必需的
flag（`--model-name`、`--worker-id`、`--endpoint`）会带 usage 信息直接让
启动失败。`--endpoint` 是要连接的 ZMQ PAIR 端点，`--server-http` 是
`ServerProxy` 使用的 loopback base，`--manifest` 落入
`WorkerConfig::manifest_path` 供 worker 自行加载配置。

## 测试你的后端

三层测试，本仓库中都有：

1. **单元测试**——后端逻辑就是普通 Rust：直接构造类型化的管线阶段并对
   `WorkerResponse` 断言。SDK 自身的测试（`crates/worker-sdk/src/context.rs`、
   `wire.rs`、`kserve/tests.rs`）展示了该模式；`ModelConfig`、
   `RequestState` 和 `Headers` 都是不需要运行时的普通值。
2. **契约测试**——`crates/worker-runtime/tests/` 让真实运行时对着脚本草稿
   的 core 启动（握手捕获、启动失败、线路契约断言）。dev-only 的
   `crates/testkit` crate 提供工具：`ScriptedHandshake` 构建 v2 握手 JSON，
   `unary_json` / `unary_error` / `stream_start` / `stream_chunk` /
   `stream_done` / `stream_error` 构建 worker 会发出的 protobuf 帧，
   `ScriptedOpenAiBackend` 按 fixture 回放 OpenAI 响应，
   `run_codec_contract` 驱动 codec fixture。这些 crate 均为
   `publish = false`；下游作者通常只依赖 facade 并复制其中的模式。
3. **parity 测试**——`echo-worker` 二进制
   （`crates/worker-runtime/src/bin/echo-worker.rs`）是参考后端：每项能力
   （unary、batch、stream、decoupled、bidi、continuous batching、路由、
   回调、指标、OpenAI、错误词汇表）都由 `tests/parity/` 下的共享 JSON
   fixture（`error-mapping.json`、`worker-parity.toml`、能力 fixture）驱动，
   Rust 与 Python worker 逐断言对照。`docs/worker-parity.md` 由同一批
   来源生成。

不写测试也能做端到端冒烟：让服务器对着 model repo 运行，
`backend_executable` 指向你的二进制，向
`/v2/models/<model>/infer` 发 POST——worker 日志（stderr，带 `[LEVEL]`
前缀）和内核的结构化错误响应能覆盖大部分接线错误。

## 部署、版本与性能

- **部署流程。** `make build` → `cargo build --release` → `deploy.py`
  把二进制复制为 `bin/<name>-<hash12>`（content-addressed，从不覆盖），
  并原子地重写 `config.yaml` 中唯一的 `backend_executable:` 行。文件
  watcher（配合 `hot_reload_patterns: [config.yaml]`）把这次编辑变成
  滚动重载。`deploy.py` 从不覆盖或删除已有二进制，因此在所有平台上重建都
  是安全的——Unix 不会 ETXTBSY，Windows 不会文件锁；正在运行旧版本 worker
  也不会受影响。模型完成重载后，请手工清理 `bin/` 中的旧文件（保留
  `backend_executable` 当前指向的那一个）。生产发布优先使用新的版本目录
  加 Admin API 或 `control_mode: auto`。
- **版本兼容。** worker 使用 worker 协议 **v2**（带版本的
  `WorkerHandshakeV2` 行）；内核接受 v1–v2。握手 schema 是封闭的
  （`deny_unknown_fields`），因此协议漂移意味着版本升级而不是静默破坏。
  `Backend` trait 只做增量演进：新方法带默认实现或藏在能力开关之后，
  因此用旧 SDK 编译的后端可以继续编译；facade crate 承担 semver 契约，
  内部 crate 保持不发布。
- **性能建议。**
  - 任何测量都用 `--release` 构建；debug worker 会主导计时。
  - 保持 `decode_request` / `encode_response` 轻量；它们每请求（或每
    chunk）都运行。
  - 优先使用 `Bytes` 形态的 payload 与零拷贝视图（`TensorView`、
    `encode_tensor`），避免 `Vec<u8>` 往返。
  - 批处理的收益来自对堆叠值执行的 `predict_batch`——声明 `batch: true`
    却在内部逐条循环，相对 fallback 没有任何增益。
  - 指标只在 `setup` 注册一次，让规格进入握手，然后在热路径上按 `MetricId`
    上报；之后再注册不会更新已经发出的握手。
  - 不要通过 `uv run` 跑基准（它会把 release wheel 换成 editable debug
    构建）——按项目 README 使用 `.venv/bin/python`。

## 常见故障

| 症状 | 可能原因 |
|---|---|
| 版本卡在 `loading`，worker 非零退出 | 启动 argv 契约违规（未知 flag、缺少 `--endpoint`）、`config.yaml` 不可读/非映射，或 `setup()` 返回错误——内核会报告结构化握手消息；用相同 argv 手动运行该二进制即可复现。 |
| `backend executable ... outside the version directory` | `backend_executable` 是绝对路径或含 `..`——必须位于版本目录内。 |
| worker 始终不 "ready"；setup 日志不可见 | 启动期间有东西写了 stdout。运行时在 `setup()` 期间会把 stdout 重定向到 stderr，但自己接管 fd 1 的二进制（daemon 化、关闭 fd）会破坏握手——让进程保持挂接在 stdout 上。 |
| 自定义路由 404 | tail 与保留叶（`infer`、`stream`、`ready` 等）冲突，或没声明 `custom_routes` 能力开关——未宣告的能力在入口处就被拒绝。 |
| `server_proxy.infer: a route handler must not infer its own model version` | 自推理死锁保护；请直接调用后端方法。 |
| `server_proxy.* requires the core's loopback address` | worker 启动时没有 `--server-http`（绕过了内核的启动器）——代理操作不可用。 |
| 流式只出一个 chunk 然后 504 | 生成器产出慢于 chunk 空闲超时（`server.decoupled_idle_timeout_secs`，默认 300s）或客户端截止时间——逐 chunk 检查 `ctx.deadline_remaining_ms()`。 |
| 整个 batch 以一个 500 失败 | `unbatch` 返回的长度与 batch 不符，或 `BatchOps::stack` 遇到 shape 不一致——该错误按设计就是 batch 级的。 |
| 二进制/配置的修改未被采纳 | release 构建过期（再跑一次 `cargo build --release`），或 `hot_reload_patterns` 不匹配 `config.yaml`；只改源码不会改变已部署的可执行文件——请重新构建并部署二进制（在生成的项目里跑 `make build`），让 `backend_executable` 指向新文件。 |
| 服务器升级后行为仍旧 | editable `.so`/`target` 产物过期——`uv sync` / `maturin develop` 并重建 worker。 |

## 完整示例

一个完整、可构建的 echo 风格后端，含自定义配置、指标、自定义路由和
batch 支持——提炼自生成的模板与参考 `echo-worker`
（`crates/worker-runtime/src/bin/echo-worker.rs`）：

`Cargo.toml`——本例面向源码 checkout 编写（当前的 0.9 RC 尚未发布到
crates.io），项目在仓库根目录下创建为 `adder/`，使相对的 `path`
可以解析；对应的 release 发布之后，可以用
`lite-server-worker = { version = "0.9", features = [...] }` 替换 path
依赖：

```toml
# 独立 workspace，与 examples/29_rust_worker 一致：项目不是 lite-server
# workspace 的成员。
[workspace]

[package]
name = "adder"
version = "0.1.0"
edition = "2021"

[dependencies]
lite-server-worker = { path = "../facades/lite-server-worker" }
serde_json = "1"
```

`src/main.rs`：

```rust
use lite_server_worker::prelude::*;
use lite_server_worker::Method;

#[derive(Default)]
struct Adder {
    offset: i64,
    requests: Option<MetricId>,
}

impl Backend for Adder {
    type Input = serde_json::Value;
    type Output = serde_json::Value;
    type BatchedInput = Vec<serde_json::Value>;
    type BatchedOutput = Vec<serde_json::Value>;

    const CAPABILITIES: CapabilitySet = CapabilitySet {
        unary: true,
        batch: true,
        custom_routes: true,
        custom_metrics: true,
        protocols: ProtocolCapabilities {
            native: true,
            kserve: false,
            openai: false,
        },
        ..CapabilitySet::none()
    };

    async fn setup(&mut self, ctx: &mut SetupContext<'_>) -> Result<(), BackendError> {
        self.offset = ctx.config.get("offset").and_then(|v| v.as_i64()).unwrap_or(0);
        self.requests = Some(ctx.metrics.register_metric("adder_requests", MetricKind::Counter));
        tracing::info!(offset = self.offset, device = %ctx.device, "adder ready");
        Ok(())
    }

    async fn decode_request(
        &self,
        request: InboundRequest,
        _ctx: &RequestContext,
    ) -> Result<StageOutcome<Self::Input>, BackendError> {
        match request.payload {
            InboundPayload::Json(value) => Ok(value.into()),
            InboundPayload::Raw { bytes, .. } => serde_json::from_slice(&bytes)
                .map(StageOutcome::Value)
                .map_err(|e| BackendError::bad_request(format!("payload must be JSON: {e}"))),
            InboundPayload::TritonBinary { head, .. } => Ok(head.into()),
        }
    }

    async fn predict(&self, input: Self::Input, ctx: &RequestContext) -> Result<StageOutcome<Self::Output>, BackendError> {
        if let Some(id) = self.requests {
            ctx.metrics.report_metric(id, 1.0);
        }
        let value = input["value"].as_i64().unwrap_or(0);
        Ok(StageOutcome::Value(serde_json::json!({ "result": value + self.offset })))
    }

    async fn encode_response(&self, output: Self::Output, _ctx: &RequestContext) -> Result<WorkerResponse, BackendError> {
        WorkerResponse::json(&output).map_err(|e| BackendError::internal(e.to_string()))
    }

    async fn batch(&self, inputs: Vec<Self::Input>, _ctx: &BatchContext<'_>) -> Result<Self::BatchedInput, BackendError> {
        Vec::stack(inputs)
    }

    async fn predict_batch(&self, input: Self::BatchedInput, ctx: &BatchContext<'_>) -> Result<Self::BatchedOutput, BackendError> {
        let mut outputs = Vec::with_capacity(input.len());
        for (index, item) in input.into_iter().enumerate() {
            let item_ctx = ctx.requests.get(index).or_else(|| ctx.requests.first())
                .ok_or_else(|| BackendError::internal("batch context is empty"))?;
            // 声明的 predict_batch 无法表达提前响应；显式报错而不是静默丢弃。
            match self.predict(item, item_ctx).await? {
                StageOutcome::Value(output) => outputs.push(output),
                StageOutcome::Early(_) => {
                    return Err(BackendError::internal("early return is not supported by predict_batch"));
                }
            }
        }
        Ok(outputs)
    }

    async fn unbatch(&self, output: Self::BatchedOutput, _ctx: &BatchContext<'_>) -> Result<Vec<Self::Output>, BackendError> {
        output.unbatch()
    }

    fn routes(&self) -> Vec<RouteDef> {
        vec![RouteDef { method: Method::Get, path: "/adder/info" }]
    }

    async fn handle_route(&self, request: RouteRequest, _ctx: &RouteContext) -> Result<RouteResponse, BackendError> {
        match (request.method, request.path.as_str()) {
            (Method::Get, "/adder/info") => {
                let body = serde_json::json!({ "offset": self.offset });
                let response = WorkerResponse::json(&body).map_err(|e| BackendError::internal(e.to_string()))?;
                Ok(RouteResponse::Unary(response))
            }
            _ => Err(BackendError::not_found(format!("no such route: {}", request.path))),
        }
    }
}

fn main() -> Result<(), WorkerError> {
    WorkerBuilder::new(Adder::default()).run()
}
```

`model_repo/adder/1/config.yaml`：

```yaml
backend: rust
backend_executable: bin/adder
max_batch_size: 4
batch_timeout: 0.01
offset: 100
```

`server.yaml`（与
[examples/29_rust_worker/server.yaml](../../examples/29_rust_worker/server.yaml)
相同的最小结构）：

```yaml
server:
  http_port: 8000

model_repository:
  path: ./model_repo

orchestration:
  control_mode: explicit
  load_models:
    - adder
```

构建并运行（在 `adder/` 项目目录下执行，并确保 lite-server CLI 可用）：

```bash
cargo build --release
mkdir -p model_repo/adder/1/bin
cp target/release/adder model_repo/adder/1/bin/
lite-server serve --config server.yaml
# {"result": 121}
curl -s -X POST http://localhost:8000/v2/models/adder/infer \
  -H 'Content-Type: application/json' -d '{"value": 21}'
# {"offset": 100}
curl -s http://localhost:8000/v2/models/adder/adder/info
```

## 另请参阅

- [模型 authoring（Python）](./model-authoring.md) — Python `LitAPI` 的对应文档。
- [Worker 能力对照矩阵](./worker-parity.md) — 每项能力及其测试层级。
- [协议](protocol.md) — KServe/Triton 线路接口。
- [配置](./configuration.md) — `backend:` / `backend_executable` /
  `backend_manifest` 及完整版本配置参考。
