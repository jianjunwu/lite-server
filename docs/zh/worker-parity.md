# Worker 能力对照矩阵

[English](../worker-parity.md)

> 本文件是 [docs/worker-parity.md](../worker-parity.md) 的人工维护中文
> 翻译。英文原版由 `python tools/check_worker_parity.py --write` 从
> `tests/parity/worker-parity.toml` 生成；矩阵内容以 TOML 为唯一事实来源，
> 错误类别以 `tests/parity/error-mapping.json` 为唯一事实来源。

| 能力 | Python | Rust | 开关（Flag） | 测试层级 | 例外 |
|---|---|---|---|---|---|
| `accelerator_metrics` | LitAPI.report_accelerator_metrics | MetricsHandle::report_accelerator_metrics | `ACCELERATOR_METRICS` | C0, C1, C4 | - |
| `batch` | LitAPI.batch / predict / unbatch | Backend::batch / predict_batch / unbatch | `BATCH` | C0, C1, C2, C3, C4 | - |
| `bidi` | BidiStreamHandler.on_open / on_chunk / on_close | Backend::bidi_stream | `BIDI` | C1, C2, C3, C4 | - |
| `callbacks` | LitAPI 数据/生命周期回调 | 通过 Callback 的 Backend 回调 | `CALLBACKS` | C0, C1, C2, C3, C4 | - |
| `cb_sequence_context` | CBSequence ctx / meta / state / output | CBSequence ctx / meta() / state() / output | `NONE` | C0, C4 | - |
| `context_stage_stats` | ctx.stage / ctx.stream_stats | RequestContext::stage / stream_stats | `NONE` | C0, C1, C4 | - |
| `continuous_batching` | LitAPI.prefill / step / has_finished | Backend::prefill / step / has_finished | `CONTINUOUS_BATCHING` | C1, C2, C3, C4 | - |
| `custom_config` | LitAPI.config / ctx.config（解析后的 config.yaml） | SetupContext::config (ModelConfig) / ctx.config | `NONE` | C0, C2, C4 | - |
| `custom_metrics` | LitAPI.metrics / 自定义指标声明 | MetricsHandle 自定义指标 | `CUSTOM_METRICS` | C0, C1, C3, C4 | - |
| `custom_routes` | @route 处理器 + ctx.server | Backend::routes / handle_route + ServerProxy registry() / metrics() / inference() 视图 | `CUSTOM_ROUTES` | C1, C2, C3, C4 | - |
| `decoupled` | LitAPI.predict_decoupled + ResponseSender | Backend::predict_decoupled + ResponseSender | `DECOUPLED` | C1, C2, C3, C4 | - |
| `early_return` | 回调钩子与 decode_request/predict 返回 ctx.respond() / Response | 回调钩子返回 CallbackFlow::Respond；decode_request/predict 返回 StageOutcome::Early | `CALLBACKS` | C0, C1, C2, C3, C4 | early_return_encode_response |
| `error_status` | HTTPException status/code/headers 映射 | BackendError status/code/headers 映射 | `NONE` | C0, C1, C2, C3, C4 | - |
| `file_changed` | LitAPI.on_file_changed | Backend::on_file_changed | `FILE_CHANGED` | C0, C1, C3, C4 | file_changed_source_reload |
| `json_schema_validation` | lite_server.callbacks.JsonSchemaValidator | worker_backend::JsonSchemaValidator（json-schema feature） | `NONE` | C0, C4 | - |
| `lifecycle` | LitAPI.setup / teardown | Backend::setup / teardown | `NONE` | C0, C1, C3, C4 | - |
| `openai_chat` | ChatAPI.chat | ChatBackend::chat | `OPENAI.CHAT` | C0, C1, C2, C3, C4 | - |
| `openai_completions` | CompletionAPI.completion / completion_stream | ChatBackend::completion / completion_stream | `OPENAI.COMPLETIONS` | C0, C1, C2, C3, C4 | - |
| `openai_embeddings` | EmbeddingAPI.embeddings | ChatBackend::embeddings | `OPENAI.EMBEDDINGS` | C0, C1, C2, C3, C4 | - |
| `openai_logprobs` | ChatAPI logprobs 透传 | ChatBackend logprobs 透传 | `OPENAI.LOGPROBS` | C0, C1, C3, C4 | - |
| `openai_stream` | ChatAPI.chat_stream | ChatBackend::chat_stream | `OPENAI.STREAM` | C0, C1, C2, C3, C4 | - |
| `openai_structured_outputs` | ChatAPI response_format 强制校验 | ChatBackend response_format 强制校验 | `OPENAI.STRUCTURED_OUTPUTS` | C0, C1, C3, C4 | - |
| `openai_tools` | ChatAPI tool_call 解析 | ChatBackend tool_call 解析 | `OPENAI.TOOLS` | C0, C1, C3, C4 | - |
| `protocol_kserve` | KServe V2 数据面 | 内核 KServe codec | `PROTOCOLS.KSERVE` | C0, C3 | - |
| `protocol_native` | 原生 /v2 HTTP 接口 | 内核 native codec | `PROTOCOLS.NATIVE` | C0, C3 | - |
| `protocol_openai` | /v1 OpenAI 接口 | 内核 OpenAI codec | `PROTOCOLS.OPENAI` | C0, C3 | - |
| `response_helpers` | PlainTextResponse / HTMLResponse / RedirectResponse | WorkerResponse::text / html / redirect | `NONE` | C0, C4 | - |
| `sequence_tracing` | ctx.meta sequence_id / traceparent | RequestMeta sequence_id / traceparent | `NONE` | C0, C1, C3, C4 | - |
| `stream` | LitAPI.stream_predict | Backend::stream_predict | `STREAM` | C0, C1, C2, C3, C4 | - |
| `tensor_raw` | encode_tensor | worker_sdk::encode_tensor | `NONE` | C0, C4 | - |
| `unary` | LitAPI.decode_request / predict / encode_response | Backend::decode_request / predict / encode_response | `UNARY` | C0, C1, C2, C3, C4 | - |

> 注：两侧的 worker SDK 都没有 warmup 生命周期钩子；`policies.warmup`
> 是引擎层、与后端无关的加载策略，由引擎测试和 Rust worker e2e
> 覆盖，不属于本 parity 矩阵的 fixture 范围。

## 错误类别

`tests/parity/error-mapping.json` 是 Python 异常类与 Rust 构造器的唯一事实来源；
两侧测试读取同一份表。

| ID | Python 类 | Rust 构造器 | 状态码 | Wire 类型 | Code | gRPC code |
|---|---|---|---|---|---|---|
| `bad_request` | BadRequestError | `bad_request` | 400 | `invalid_request_error` | - | `invalid_argument` |
| `unauthorized` | UnauthorizedError | `unauthorized` | 401 | `authentication_error` | - | `unauthenticated` |
| `forbidden` | ForbiddenError | `forbidden` | 403 | `permission_denied_error` | - | `permission_denied` |
| `not_found` | NotFoundError | `not_found` | 404 | `not_found_error` | - | `not_found` |
| `internal` | InternalServerError | `internal` | 500 | `server_error` | - | `internal` |
| `unavailable` | ServiceUnavailableError | `unavailable` | 503 | `service_unavailable` | - | `unavailable` |
| `not_implemented` | - | `not_implemented` | 501 | `not_implemented` | - | `failed_precondition` |
| `deadline_exceeded` | - | `deadline_exceeded` | 504 | `server_error` | deadline_exceeded | `internal` |
| `model_error` | HTTPException | `model_error` | - | `model_error` | - | `invalid_argument` |
