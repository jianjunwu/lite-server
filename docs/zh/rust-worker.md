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
`model_repo/<model>/1/bin/`。`backend_executable` 必须位于版本目录内：
内核拒绝绝对路径和 `..` 片段，防止过期的模型配置执行任意路径。

生成的版本配置：

```yaml
backend: rust
backend_manifest: worker.toml
backend_executable: bin/my_model
accelerator: cpu
devices: 1
workers_per_device: 1
max_batch_size: 1
batch_timeout: 0.0
stream: false
```

`backend_manifest` 指向版本目录内的元数据文件（通常是 `worker.toml`）；
`backend_executable` 是 supervisor 启动并负责重启的二进制。

## Backend trait

`Backend` 是请求管线。每个方法都是 async 并返回 `BackendError`：

```rust
use lite_server_worker::{
    Backend, BackendError, CapabilitySet, InboundPayload, InboundRequest,
    ProtocolCapabilities, RequestContext, WorkerResponse,
};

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
                .map_err(|e| BackendError::invalid_request(e.to_string())),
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

该 trait 还为 batch（`batch`/`predict_batch`/`unbatch`）、流式（`stream`）、
解耦流式（`predict_decoupled`）、双向流（`bidi`）、连续批处理
（`prefill`/`step`/`has_finished`）、自定义路由（`routes`/`route`）、
回调、指标和生命周期（`setup`/`teardown`/`on_file_changed`）提供了带默认
实现的方法。默认实现在你覆写之前返回 `BackendError::unsupported`。

### Capabilities

`CAPABILITIES` 是内核在加载时校验、并在 `/v2` 和 `/v1/models` 上宣告的
唯一事实来源。只声明后端真正提供的能力：请求未宣告的能力会被显式拒绝
（501/400），而不是在运行时才以 500 失败。

`ProtocolCapabilities` 声明后端接受哪些客户端协议；
`CapabilitySet::none()` 保持其余开关全部关闭。先窄后宽：随着方法逐步实现
再逐项打开。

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

`ChatBackend` 通过 `capabilities()` 声明自己的能力（`stream`、`tools`、
`structured_outputs`、`logprobs` 等）。运行时把该声明合并进握手，因此不能
解析 tools 的适配器无法对外宣告 tools。用
`WorkerBuilder::new(backend).openai(Arc::new(adapter))` 注册。

Python 侧的等价物是 `lite_server.ChatAPI`；能力对照矩阵见
[worker-parity.md](./worker-parity.md)。

## 错误

返回 `BackendError`；运行时把它映射为 protobuf 响应状态。使用构造器
（`invalid_request`、`not_found`、`unavailable`、`internal`、
`unsupported`、`model_error`）而不是自由文本消息，这样内核才能把错误类别
映射到 HTTP/gRPC。panic 会在请求边界被拦截并表现为 internal 错误，但
panic 不是控制流机制。

## 另请参阅

- [模型 authoring（Python）](./model-authoring.md) — Python `LitAPI` 的对应文档。
- [Worker 能力对照矩阵](./worker-parity.md) — 每项能力及其测试层级。
- [协议](../protocol.md) — KServe/Triton 线路接口。
