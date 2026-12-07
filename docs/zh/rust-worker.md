# Rust Worker 后端

[English](../rust-worker.md)

lite-server 为每个模型版本运行一个进程。该进程使用与 Python worker 相同的
protobuf/ZMQ 线路协议，因此内核不关心推理由哪种语言实现。Rust 后端实现
`Backend` trait，由运行时（runtime）启动。

## 创建项目

```bash
lite-server init --template rust my_project
cd my_project
make build
lite-server serve --config server.yaml
```

`make build` 编译 worker 并把二进制复制到
`model_repo/<model>/1/bin/`。可执行文件必须位于版本目录内：
内核拒绝绝对路径和 `..` 片段，防止过期的模型配置执行任意路径。

最简版本配置只需一行：

```yaml
backend: rust
```

`backend_executable` 是可选的：缺省为 `bin/<model_name>` 并带宿主平台的
可执行后缀（macOS/Linux 为 `bin/my_model`，Windows 为 `bin/my_model.exe`）。
只有二进制放在其他位置时才需要显式设置——例如下文的 content-addressed
部署流程。`backend_manifest` 同样可选：设置时它指向版本目录内的元数据文件
（通常是 `worker.toml`），内核会把它作为 `--manifest` 传给 worker；
缺省则不发出 manifest 参数。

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
```

## Backend trait

`Backend` 是请求管线。每个方法都是 async 并返回 `BackendError`。
一行式作者导入是精心挑选的 prelude，对应 Python 的
`from lite_server import ...`：

```rust
use lite_server_worker::prelude::*;
```

prelude 收录常用作者集合——trait、上下文、sender、错误、指标、chat 类型、
路由/ServerProxy 类型、响应辅助、能力类型、`WorkerBuilder` 与 `tracing`。
需要更紧命名空间的模型可以改用 Python 形状的模块导入；两者指向同一批类型：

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

`metrics`、`sender`、`wire`、`scrape`、`batch` 仍是 Rust 专属模块：Python
没有对应模块。所有名字也都从 crate 根部导出，便于使用显式的
`lite_server_worker::{...}` 形式。

```rust
use lite_server_worker::prelude::*;

impl Backend for MyModel {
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
    ) -> Result<Self::Input, BackendError> {
        match request.payload {
            InboundPayload::Json(value) => Ok(value),
            InboundPayload::Raw { bytes, .. } => serde_json::from_slice(&bytes)
                .map_err(|e| BackendError::bad_request(e.to_string())),
            InboundPayload::TritonBinary { head, .. } => Ok(head),
        }
    }

    async fn predict(
        &self,
        input: Self::Input,
        _ctx: &RequestContext,
    ) -> Result<Self::Output, BackendError> {
        Ok(input)
    }

    async fn encode_response(
        &self,
        output: Self::Output,
        _ctx: &RequestContext,
    ) -> Result<WorkerResponse, BackendError> {
        WorkerResponse::json(&output)
            .map_err(|e| BackendError::internal(e.to_string()))
    }
}
```

该 trait 还为 batch（`batch`/`predict_batch`/`unbatch`）、流式
（`stream_predict`）、解耦流式（`predict_decoupled` 配 `ResponseSender`）、
双向流（`bidi_stream` 返回 `BidiStreamHandler`）、连续批处理
（`prefill`/`step`/`has_finished`/`encode_sequence`）、自定义路由
（`routes` 返回 `RouteDef`、`handle_route`）和生命周期
（`setup`/`teardown`/`on_file_changed`）提供了带默认实现的方法。
默认实现在你覆写之前返回 `BackendError::not_implemented`。

只实现 unary 的后端同样可以服务 batch 和流式请求：运行时会为 batch
回退到逐项 `predict`，为流式回退到 predict-once（单个 final chunk），
与 Python worker 行为一致。运行时只代为实现这两个开关的宣告；其余能力
必须显式声明并实现。

### Capabilities

`CAPABILITIES` 是内核在加载时校验、并在 `/v2` 和 `/v1/models` 上宣告的
唯一事实来源。只声明后端真正提供的能力：请求未宣告的能力会被显式拒绝
（501/400），而不是在运行时才以 500 失败。

`ProtocolCapabilities` 声明后端接受哪些客户端协议；
`CapabilitySet::none()` 保持其余开关全部关闭。先窄后宽：随着方法逐步实现
再逐项打开。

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

```toml
[dependencies]
lite-server-worker = { version = "0.9", features = ["ndarray"] }
```

```rust
use lite_server_worker::{Backend, BackendError, BatchOps, BatchContext};

// Vec：Python 默认的 list fallback。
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

堆叠/拆分失败（shape 不一致、空 item 列表、对 0-d 数组 unbatch）返回结构化
`BackendError`——绝不 panic——并沿用 Python `numpy.stack` 抛 `ValueError`
时的 batch 级 500 映射。`predict_batch` 本身仍由模型实现：在堆叠后的值上
跑模型并返回堆叠输出。

未声明 `batch` 的后端保持既有 fallback：批量请求由逐条 `predict` 完成，
只声明 unary 的后端行为完全不变。这些辅助只消除声明了 `BATCH` 的后端的
样板代码，绝不会把 unary-only 后端升级为堆叠式 predict。

## 连续批处理

声明 `continuous_batching: true` 的后端实现
`prefill`/`step`/`has_finished`/`encode_sequence`。step 循环为每条在途
序列向 `step` 传入一个 `CBSequence`，对应 Python 的 `active_sequences`：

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

## JSON Schema 校验

内置的 `JsonSchemaValidator` 回调与 Python 的
`lite_server.callbacks.JsonSchemaValidator` 一一对应。它通过 facade 的
`json-schema` Cargo feature 选择性启用（默认构建不引入 `jsonschema`
依赖）：

```toml
[dependencies]
lite-server-worker = { version = "0.9", features = ["json-schema"] }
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
在启动时读取自己的文件，把解析出的值传给
`JsonSchemaValidator::new`。

## Typed OpenAI：ChatBackend

提供 OpenAI chat 的模型可以实现 `ChatBackend`，而不必手工拼装线路上
的字典：

```rust
use lite_server_worker::{ChatBackend, ChatRequest, ChatResponse, OpenAiFuture};

impl ChatBackend for MyModel {
    fn chat(
        &self,
        request: ChatRequest,
        _ctx: Option<&RequestContext>,
    ) -> OpenAiFuture<'_, ChatResponse> {
        Box::pin(async move {
            // request.messages / request.model are typed; return typed values.
            Ok(ChatResponse::default())
        })
    }
}
```

`ChatBackend` 通过 `chat_capabilities()` 声明自己的能力（`stream`、`tools`、
`structured_outputs`、`logprobs` 等）。运行时把该声明合并进握手，因此不能
解析 tools 的适配器无法对外宣告 tools。用
`WorkerBuilder::new(backend).openai(Arc::new(adapter))` 注册。

`ChatRequest` 把校验过的顶层字段类型化：`max_tokens` 是规范的 token
上限（线路上接受 `max_completion_tokens` 作为别名，但不会重复序列化），
`stop` 类型化为单条序列或序列列表；其余字段原样保留在 `extra` 中。

Python 侧的等价物是 `lite_server.ChatAPI`；能力对照矩阵见
[worker-parity.md](./worker-parity.md)。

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

自定义路由处理器会拿到分组的 `ServerProxy`，经 loopback 调用内核，对应
Python 的 `ctx.server` 视图：`ctx.server.registry().list_loaded()` /
`.get(name)`、`ctx.server.metrics().query(name, &[("model", "m")])` /
`.scrape()`，以及 `ctx.server.inference().infer(model, version, body)`。
`kserve` 模块提供张量辅助（请求侧 `parse_inputs`/`TensorView`，响应侧
`TensorOutput`/`build_response`），KServe 原生后端不必手工解码二进制
张量数据。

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

## 错误

返回 `BackendError`；运行时把它映射为 protobuf 响应状态。使用类型化构造器
而不是自由文本消息，这样内核才能把错误类别映射到 HTTP/gRPC。
`ErrorKind` 是 `#[non_exhaustive]` 的；构造器包括 `bad_request`、
`unauthorized`、`forbidden`、`not_found`、`internal`、`unavailable`、
`not_implemented(capability)`、`deadline_exceeded` 与
`model_error(status, detail)`。状态/wire type 表与 Python worker 共享，
唯一事实来源是 `tests/parity/error-mapping.json`：

| 构造器 | 状态码 | wire `error_type` |
|---|---|---|
| `bad_request` | 400 | `invalid_request_error` |
| `unauthorized` | 401 | `authentication_error` |
| `forbidden` | 403 | `permission_denied_error` |
| `not_found` | 404 | `not_found_error` |
| `internal` | 500 | `server_error` |
| `unavailable` | 503 | `service_unavailable` |
| `not_implemented` | 501 | `not_implemented` |
| `deadline_exceeded` | 504 | `server_error` + code `deadline_exceeded` |
| `model_error` | 调用方指定 | `model_error` |

用 `detail()`（wire JSON 键仍是 `"message"`）、`error_type()`、`kind()`、
`status_code()`、`code()`、`param()`、`headers()` 读取字段。结构化字段会
完整传递：`with_code`/`with_param`/`with_headers` 附加 OpenAI 风格的错误
码、参数与响应头，`with_error_type` 覆盖 wire type——对应 Python 的
`HTTPException(error_type=...)`。

`Callback::on_error(ctx, error) -> Result<Option<WorkerResponse>, BackendError>`
观察失败并可选地替换响应：每个已注册钩子都会看到原始错误，
`Some(WorkerResponse)` 可替换 unary、路由与流式错误（最后一个 `Some`
生效），batch 响应只观察而丢弃替换，返回的 `Err` 会被记录且绝不掩盖原始
错误。这与 Python 的 `on_error(ctx, exc) -> Response | None` 一致。panic
会在请求边界被拦截并表现为 internal 错误，但 panic 不是控制流机制。

## 另请参阅

- [模型 authoring（Python）](./model-authoring.md) — Python `LitAPI` 的对应文档。
- [Worker 能力对照矩阵](./worker-parity.md) — 每项能力及其测试层级。
- [协议](../protocol.md) — KServe/Triton 线路接口。
