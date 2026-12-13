# Worker Parity Matrix

Generated from `tests/parity/worker-parity.toml` by
`python tools/check_worker_parity.py --write`. Do not edit by hand.

| Capability | Python | Rust | Flag | Levels | Exceptions |
|---|---|---|---|---|---|
| `accelerator_metrics` | LitAPI.report_accelerator_metrics | MetricsHandle::report_accelerator_metrics | `ACCELERATOR_METRICS` | C0, C1, C4 | - |
| `batch` | LitAPI.batch / predict / unbatch | Backend::batch / predict_batch / unbatch | `BATCH` | C0, C1, C2, C3, C4 | - |
| `bidi` | BidiStreamHandler.on_open / on_chunk / on_close | Backend::bidi_stream | `BIDI` | C1, C2, C3, C4 | - |
| `callbacks` | LitAPI data/lifecycle callbacks | Backend callbacks through Callback | `CALLBACKS` | C0, C1, C2, C3, C4 | - |
| `cb_sequence_context` | CBSequence ctx / meta / state / output | CBSequence ctx / meta() / state() / output | `NONE` | C0, C4 | - |
| `context_stage_stats` | ctx.stage / ctx.stream_stats | RequestContext::stage / stream_stats | `NONE` | C0, C1, C4 | - |
| `continuous_batching` | LitAPI.prefill / step / has_finished | Backend::prefill / step / has_finished | `CONTINUOUS_BATCHING` | C1, C2, C3, C4 | - |
| `custom_config` | LitAPI.config / ctx.config (parsed config.yaml) | SetupContext::config (ModelConfig) / ctx.config | `NONE` | C0, C2, C4 | - |
| `custom_metrics` | LitAPI.metrics / custom metric specs | MetricsHandle custom metrics | `CUSTOM_METRICS` | C0, C1, C3, C4 | - |
| `custom_routes` | @route handlers + ctx.server | Backend::routes / handle_route + ServerProxy registry() / metrics() / inference() views | `CUSTOM_ROUTES` | C1, C2, C3, C4 | - |
| `decoupled` | LitAPI.predict_decoupled + ResponseSender | Backend::predict_decoupled + ResponseSender | `DECOUPLED` | C1, C2, C3, C4 | - |
| `early_return` | Callback hooks and decode_request/predict return ctx.respond() / Response | Callback hooks return CallbackFlow::Respond; decode_request/predict return StageOutcome::Early | `CALLBACKS` | C0, C1, C2, C3, C4 | early_return_encode_response |
| `error_status` | HTTPException status/code/headers mapping | BackendError status/code/headers mapping | `NONE` | C0, C1, C2, C3, C4 | - |
| `file_changed` | LitAPI.on_file_changed | Backend::on_file_changed | `FILE_CHANGED` | C0, C1, C3, C4 | file_changed_source_reload |
| `json_schema_validation` | lite_server.callbacks.JsonSchemaValidator | worker_backend::JsonSchemaValidator (json-schema feature) | `NONE` | C0, C4 | - |
| `lifecycle` | LitAPI.setup / teardown | Backend::setup / teardown | `NONE` | C0, C1, C3, C4 | - |
| `openai_chat` | ChatAPI.chat | ChatBackend::chat | `OPENAI.CHAT` | C0, C1, C2, C3, C4 | - |
| `openai_completions` | CompletionAPI.completion / completion_stream | ChatBackend::completion / completion_stream | `OPENAI.COMPLETIONS` | C0, C1, C2, C3, C4 | - |
| `openai_embeddings` | EmbeddingAPI.embeddings | ChatBackend::embeddings | `OPENAI.EMBEDDINGS` | C0, C1, C2, C3, C4 | - |
| `openai_logprobs` | ChatAPI logprobs pass-through | ChatBackend logprobs pass-through | `OPENAI.LOGPROBS` | C0, C1, C3, C4 | - |
| `openai_stream` | ChatAPI.chat_stream | ChatBackend::chat_stream | `OPENAI.STREAM` | C0, C1, C2, C3, C4 | - |
| `openai_structured_outputs` | ChatAPI response_format enforcement | ChatBackend response_format enforcement | `OPENAI.STRUCTURED_OUTPUTS` | C0, C1, C3, C4 | - |
| `openai_tools` | ChatAPI tool_call parsing | ChatBackend tool_call parsing | `OPENAI.TOOLS` | C0, C1, C3, C4 | - |
| `protocol_kserve` | KServe V2 dataplane | core KServe codec | `PROTOCOLS.KSERVE` | C0, C3 | - |
| `protocol_native` | native /v2 HTTP surface | core native codec | `PROTOCOLS.NATIVE` | C0, C3 | - |
| `protocol_openai` | /v1 OpenAI surface | core OpenAI codec | `PROTOCOLS.OPENAI` | C0, C3 | - |
| `response_helpers` | PlainTextResponse / HTMLResponse / RedirectResponse | WorkerResponse::text / html / redirect | `NONE` | C0, C4 | - |
| `sequence_lifecycle` | ctx.meta sequence_id / sequence_start / sequence_end | RequestMeta sequence_id / sequence_start / sequence_end | `NONE` | C0, C3, C4 | - |
| `sequence_tracing` | ctx.meta sequence_id / traceparent | RequestMeta sequence_id / traceparent | `NONE` | C0, C1, C3, C4 | - |
| `stream` | LitAPI.stream_predict | Backend::stream_predict | `STREAM` | C0, C1, C2, C3, C4 | - |
| `tensor_raw` | encode_tensor | worker_sdk::encode_tensor | `NONE` | C0, C4 | - |
| `unary` | LitAPI.decode_request / predict / encode_response | Backend::decode_request / predict / encode_response | `UNARY` | C0, C1, C2, C3, C4 | - |

## Error Classes

Generated from `tests/parity/error-mapping.json`; Python classes and Rust constructors both read this table.

| ID | Python class | Rust constructor | Status | Wire type | Code | gRPC code |
|---|---|---|---|---|---|---|
| `bad_request` | BadRequestError | `bad_request` | 400 | `invalid_request_error` | - | `invalid_argument` |
| `unauthorized` | UnauthorizedError | `unauthorized` | 401 | `authentication_error` | - | `unauthenticated` |
| `forbidden` | ForbiddenError | `forbidden` | 403 | `permission_denied_error` | - | `permission_denied` |
| `not_found` | NotFoundError | `not_found` | 404 | `not_found_error` | - | `not_found` |
| `internal` | InternalServerError | `server_error` | 500 | `server_error` | - | `internal` |
| `unexpected_exception` | - | `internal` | 500 | `server_error` | - | `internal` |
| `unavailable` | ServiceUnavailableError | `unavailable` | 503 | `service_unavailable` | - | `unavailable` |
| `not_implemented` | - | `not_implemented` | 501 | `not_implemented` | - | `failed_precondition` |
| `deadline_exceeded` | - | `deadline_exceeded` | 504 | `server_error` | deadline_exceeded | `internal` |
| `cancelled` | RequestCancelled | `cancelled` | 504 | `server_error` | cancelled | `internal` |
| `model_error` | HTTPException | `model_error` | - | `model_error` | - | `invalid_argument` |
