// Fixture sources for worker_parity_e2e.rs, moved out of the test file to
// keep it under the size ratchet. Compiled via include! — not a test target.

/// Custom config keys both echo models read in setup and echo back on
/// `include_config`; written to each version's config.yaml so the Python
/// (`self.config`) and Rust (`WorkerConfig::settings`) views must agree.
const CUSTOM_CONFIG_YAML: &str = "custom:\n  label: parity\n  nested:\n    threshold: 7\n    enabled: true\n  tags: [alpha, beta]\n";

/// Both runtimes must echo the same nested string/number/bool/list values
/// parsed from their version config.yaml.
async fn assert_custom_config_parity(client: &reqwest::Client, base: &str) {
    let fixture: Value = serde_json::from_str(include_str!("fixtures/custom_config.json"))
        .expect("custom_config fixture is valid JSON");
    let request = fixture["request"]["body"].clone();
    for model in ["py_echo", "rust_echo"] {
        let body = unary(
            client,
            base,
            &format!("/v2/models/{model}/infer"),
            request.clone(),
        )
        .await;
        assert_eq!(
            body, fixture["expect"],
            "{model} custom config diverged"
        );
    }
}

/// Write the main echo model pair (Python + Rust), including the shared
/// custom-config block each runtime parses from its version config.yaml.
fn write_echo_models(repo: &std::path::Path) {
    let python_version = repo.join("py_echo").join("1");
    std::fs::create_dir_all(&python_version).unwrap();
    std::fs::write(python_version.join("model.py"), MODEL_PY).unwrap();
    std::fs::write(python_version.join("config.yaml"), CUSTOM_CONFIG_YAML).unwrap();
    write_rust_model(
        repo,
        "rust_echo",
        &format!("max_batch_size: 1\nbatch_timeout: 0.0\nstream: true\n{CUSTOM_CONFIG_YAML}"),
    );
}

const MODEL_BIDI_PY: &str = r#"
from lite_server import BidiStreamHandler, LitAPI


class Handler(BidiStreamHandler):
    def on_open(self, initial, ctx=None):
        return {"open": initial}

    def on_chunk(self, chunk, ctx=None):
        if isinstance(chunk, dict):
            return {"chunk": chunk.get("text")}
        return {"chunk": chunk}

    def on_close(self, ctx=None):
        return {"closed": True}


class Model(LitAPI):
    def predict(self, x):
        return {"output": x}

    def bidi_stream(self, ctx=None):
        return Handler()
"#;

const MODEL_CB_PY: &str = r#"
from lite_server import LitAPI


class Model(LitAPI):
    def setup(self, device):
        self.limits = {}

    def decode_request(self, request, ctx=None):
        return request

    def predict(self, x):
        return {"output": x}

    def prefill(self, uid, decoded_input):
        self.limits[uid] = decoded_input.get("max_tokens", 3)

    def step(self, active_sequences):
        return ["tok" for _ in active_sequences]

    def has_finished(self, uid, token, generated):
        return len(generated) >= self.limits.get(uid, 3)

    async def encode_response(self, output, ctx=None):
        return {"count": len(output), "text": " ".join(output), "tokens": output}
"#;

const MODEL_ROUTE_PY: &str = r#"
from lite_server import Callback, LitAPI, route


class Audit(Callback):
    stream_closes = 0

    def on_stream_close(self, ctx, reason):
        # Match the Rust echo-worker's lifecycle counter without relying on
        # per-request state (which is intentionally scoped to one request).
        type(self).stream_closes += 1


class Model(LitAPI):
    callbacks = (Audit(),)

    def setup(self, device):
        self.ready = True
        self.generation = 0

    def on_file_changed(self, changed):
        self.generation += 1
        return "handled"

    def predict(self, x):
        return {"output": x}

    @route.get("/echo/status")
    def status(self, ctx):
        return {"status": "ok"}

    @route.get("/echo/lifecycle")
    def lifecycle(self, ctx):
        return {
            "ready": self.ready,
            "generation": self.generation,
            "stream_closes": Audit.stream_closes,
        }
"#;
