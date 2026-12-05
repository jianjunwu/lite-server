# 协议接入指南

[English](../protocol-authoring.md)

本指南面向为 lite-server 新增客户端协议（新的 wire 协议族）的开发者。
协议层与传输层解耦：codec 把字节解码为边界 IR，把 IR 编码回中立的响应，
再由 HTTP、WebSocket、h2 或 gRPC 适配器渲染结果。契约类型见
`crates/client-protocol/src/ir.rs`；内核的 `engine::application::ir`
为既有路径 re-export 这些类型。

## 1. 选择归属边界

服务端拥有协议的线路语义：请求校验、状态与错误响应体、分帧以及终止标记。
后端拥有模型语义：模板、分词、引导解码（guided decoding）和生成。

如果新协议只是一个透传层，把它保留为 worker 侧 helper。如果应由服务端
校验并对外宣告该接口面，则添加类型化的 IR payload 和 codec。

## 2. 添加 IR payload

在 `crates/client-protocol/src/ir.rs` 中为 `EnvelopePayload` 和
`OutputPayload` 添加变体。服务端拥有形状时使用类型化值；body 不透明且
需要零拷贝时保留 `Bytes`。

内核与后端 SDK 共用的契约放在 `crates/worker-protocol`，由
`client-protocol` 和 `application::ir` re-export。

## 3. 实现 `ProtocolCodec`

新建 `crates/codec-<name>` crate（内置的是 `codec-native`、
`codec-kserve` 和 `codec-openai`），并实现：

- `protocol()` — `ClientProtocol` 值。
- `detect(path, headers, body)` — 只在有强信号时返回 `Some`。注册顺序即
  检测优先级；native codec 是最后的兜底。永远不要根据另一个 codec 也能
  接受的 body 形状来推断协议。
- `decode(body, meta)` — 校验并返回 `InferEnvelope`。接收 `Bytes` 而不是
  `&[u8]`，使不透明 payload 保持零拷贝。每个拒绝都是带稳定 `type`、
  `code`（以及适用时的 `param`）的 `CanonicalError`。
- `encode(output)` — 返回中立的 `ProtocolResponse`，不要在这里写 HTTP。
- `encode_error(error)` — 该协议的错误信封。
- `stream_frames()` — 处理 start/chunk/end/error 帧的 `StreamCodec`。
- `capabilities()` — 协议自身的开关，而不是后端的能力。
- `routes()` — 仅当由注册表挂载路径时返回；否则在 `create_routes` 中挂载
  传输层 handler 并返回空列表。

在 `transport_common::codec_registry()`（定义于
`crates/transport-common/src/state.rs`，并以 `protocol::codec_registry()`
re-export）中按优先级顺序注册 codec。

## 4. 接线传输适配器

handler 通过显式的能力或端点选择类型化路径，绝不根据请求形状猜测。
不支持的组合必须在分发前返回显式的 `501`/`400`。

错误响应统一走 `protocol::render`，由它选择 codec 的 `encode_error`。
不要在 handler 里拼装错误信封。

流式传输通过 `http/protocol_adapter.rs` 渲染 `ProtocolFrame`；SSE/WS/h2/gRPC
的差异在那里处理，而不是在 codec 里。

## 5. 测试

每个 codec 变更都必须携带：

- 成功与错误响应体的 `insta` 快照（见
  `crates/client-protocol/tests/error_bodies.rs`）；
- 每个被校验参数的 decode 拒绝测试；
- 经由 `CodecRegistry` 的检测优先级测试；
- 截断/篡改 body 的测试：断言解析器返回错误且绝不 panic；
- 协议有流式形状时的 golden 流式帧；
- 协议跨越 worker 边界时在 `tests/parity/` 下添加一致性 fixture。

冻结的状态码/错误码/响应体映射是发布契约：只有附带迁移说明并更新快照
时才能变更。
