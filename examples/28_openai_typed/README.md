# 28 openai-typed

Demonstrates the first-class OpenAI surface: a model implements `ChatAPI`
directly instead of translating requests with `lite_server.helpers.openai`.
The server owns validation, SSE framing, `[DONE]`, usage, finish reasons, and
error envelopes; the model returns typed `ChatResponse` / `ChatChunk` values.

## Run

```bash
cd examples/28_openai_typed
python -m lite_server serve --config server.yaml
```

## Test

```bash
curl -X POST http://localhost:8000/v1/chat/completions \
  -H 'Content-Type: application/json' \
  -d '{"model": "typed_chat", "messages": [{"role": "user", "content": "hello typed world"}]}'

curl -N -X POST http://localhost:8000/v1/chat/completions \
  -H 'Content-Type: application/json' \
  -d '{"model": "typed_chat", "stream": true, "messages": [{"role": "user", "content": "hello typed world"}]}'
```

The stream ends with `data: [DONE]`, and `stream_options.include_usage`
appends a final usage-only chunk. See `docs/migration.md` M12 for the migration
from the helper.
