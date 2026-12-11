//! Model fixtures for `tests/integration_test.rs`, shared through
//! `tests/common/` so each test can populate its own UUID repository.

// Each integration test target compiles this module separately and uses only
// the subset of fixtures it needs.
#![allow(dead_code)]

use std::path::Path;

const DEFAULT_CFG: &str = "max_batch_size: 1\nbatch_timeout: 0.0\nstream: false\naccelerator: cpu\ndevices: 1\nworkers_per_device: 1\n";

pub fn write_model(repo: &Path, name: &str, version: &str, py: &str, cfg: &str) {
    let dir = repo.join(name).join(version);
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join("model.py"), py).unwrap();
    std::fs::write(dir.join("config.yaml"), cfg).unwrap();
}

fn write_cfg_only(repo: &Path, name: &str, version: &str, cfg: &str) {
    let dir = repo.join(name).join(version);
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join("config.yaml"), cfg).unwrap();
}

pub fn write_core_models(repo: &Path) {
    let tmp = repo;
    let model_dir = tmp.join("test_model/1");
    std::fs::create_dir_all(&model_dir).unwrap();

    std::fs::write(
        model_dir.join("model.py"),
        r#"from lite_server import LitAPI

from lite_server.exceptions import BadRequestError


class TestAPI(LitAPI):
    def setup(self, device):
        pass

    def decode_request(self, request):
        value = request.get("input", 0)
        if value is None:
            raise BadRequestError(
                "input must not be null", code="invalid_input", param="input")
        return value

    def predict(self, x):
        return {"output": x * 2}

    def encode_response(self, output):
        return output
"#,
    )
    .unwrap();

    std::fs::write(
        model_dir.join("config.yaml"),
        "max_batch_size: 1\nbatch_timeout: 0.0\nstream: false\naccelerator: cpu\ndevices: 1\nworkers_per_device: 1\n",
    )
    .unwrap();

    // bin_model: unary binary passthrough — encode_response declares a
    // non-JSON media_type and returns raw bytes; the server must forward them
    // verbatim instead of JSON-parsing (which collapses non-JSON to `{}`).
    let bin_dir = tmp.join("bin_model/1");
    std::fs::create_dir_all(&bin_dir).unwrap();
    std::fs::write(
        bin_dir.join("model.py"),
        r#"from lite_server import LitAPI
from lite_server.response import Response


class BinAPI(LitAPI):
    def setup(self, device):
        pass

    def decode_request(self, request):
        return request

    def predict(self, x):
        return bytes(range(256))

    def encode_response(self, output):
        return Response(content=output, media_type="application/octet-stream")
"#,
    )
    .unwrap();
    std::fs::write(
        bin_dir.join("config.yaml"),
        "max_batch_size: 1\nbatch_timeout: 0.0\nstream: false\naccelerator: cpu\ndevices: 1\nworkers_per_device: 1\n",
    )
    .unwrap();

    // ord_model: multi-key JSON response. The unary JSON path re-encodes via
    // serde_json (BTreeMap → sorted keys); byte-identity of that output is
    // pinned by test_unary_json_response_byte_identical so the passthrough
    // change cannot silently alter the JSON path.
    let ord_dir = tmp.join("ord_model/1");
    std::fs::create_dir_all(&ord_dir).unwrap();
    std::fs::write(
        ord_dir.join("model.py"),
        r#"from lite_server import LitAPI


class OrdAPI(LitAPI):
    def setup(self, device):
        pass

    def decode_request(self, request):
        return request

    def predict(self, x):
        return {"z": 1, "a": 2}

    def encode_response(self, output):
        return output
"#,
    )
    .unwrap();
    std::fs::write(
        ord_dir.join("config.yaml"),
        "max_batch_size: 1\nbatch_timeout: 0.0\nstream: false\naccelerator: cpu\ndevices: 1\nworkers_per_device: 1\n",
    )
    .unwrap();

    // raw_echo_model: accepts raw bytes requests (application/octet-stream)
    // and echoes the byte length back as JSON — end-to-end proof that the
    // Content-Type dispatch reaches the worker with raw bytes intact.
    let raw_echo_dir = tmp.join("raw_echo_model/1");
    std::fs::create_dir_all(&raw_echo_dir).unwrap();
    std::fs::write(
        raw_echo_dir.join("model.py"),
        r#"from lite_server import LitAPI


class RawEchoAPI(LitAPI):
    def setup(self, device):
        pass

    def decode_request(self, request):
        if isinstance(request, bytes):
            return {"raw_len": len(request)}
        return request  # JSON path

    def predict(self, x):
        return x

    def encode_response(self, output):
        return output
"#,
    )
    .unwrap();
    std::fs::write(
        raw_echo_dir.join("config.yaml"),
        "max_batch_size: 1\nbatch_timeout: 0.0\nstream: false\naccelerator: cpu\ndevices: 1\nworkers_per_device: 1\n",
    )
    .unwrap();

    // batch_model: max_batch_size=2 so concurrent requests aggregate into
    // one BatchRequest. predict() records the aggregated batch size in each
    // item's body; encode_response() gives the "bad" item its own 400 status
    // and X-Item header.
    let batch_dir = tmp.join("batch_model/1");
    std::fs::create_dir_all(&batch_dir).unwrap();
    std::fs::write(
        batch_dir.join("model.py"),
        r#"from lite_server import LitAPI
from lite_server.response import Response


class BatchAPI(LitAPI):
    def setup(self, device):
        pass

    def batch(self, inputs):
        return inputs

    def predict(self, batched):
        n = len(batched)
        return [dict(item, batch_size=n) for item in batched]

    def unbatch(self, output):
        return output

    def encode_response(self, output):
        if output.get("kind") == "bad":
            return Response(
                content={"error": "bad item"},
                status_code=400,
                headers={"X-Item": "bad"},
            )
        return output
"#,
    )
    .unwrap();
    std::fs::write(
        batch_dir.join("config.yaml"),
        "max_batch_size: 2\nbatch_timeout: 0.1\nstream: false\naccelerator: cpu\ndevices: 1\nworkers_per_device: 1\n",
    )
    .unwrap();

    // policy_model: declares rate_limit + cors policies in config.yaml;
    // the Rust HTTP layer enforces them per model version.
    let policy_dir = tmp.join("policy_model/1");
    std::fs::create_dir_all(&policy_dir).unwrap();
    std::fs::write(
        policy_dir.join("model.py"),
        r#"from lite_server import LitAPI


class PolicyAPI(LitAPI):
    def setup(self, device):
        pass

    def decode_request(self, request):
        return request.get("input", 0)

    def predict(self, x):
        return {"output": x * 2}

    def encode_response(self, output):
        return output
"#,
    )
    .unwrap();
    std::fs::write(
        policy_dir.join("config.yaml"),
        "max_batch_size: 1\nbatch_timeout: 0.0\nstream: false\naccelerator: cpu\ndevices: 1\nworkers_per_device: 1\npolicies:\n  rate_limit: { requests_per_minute: 3, burst: 3 }\n  cors:\n    allow_origins: [\"https://app.example.com\"]\n    allow_methods: [\"POST\"]\n    allow_headers: [\"content-type\"]\n",
    )
    .unwrap();

    // route_model: declares @route custom routes. /status, /pets/{id}
    // (path params), /echo (POST body). The shadow @route.post("/infer") hits a
    // reserved leaf and must be skipped at ingest so it never shadows inference.
    let route_dir = tmp.join("route_model/1");
    std::fs::create_dir_all(&route_dir).unwrap();
    std::fs::write(
        route_dir.join("model.py"),
        r#"from lite_server import LitAPI, route


class RouteAPI(LitAPI):
    def setup(self, device):
        self.loaded = True

    def decode_request(self, request):
        return request.get("input", 0)

    def predict(self, x):
        return {"output": x * 2}

    def encode_response(self, output):
        return output

    @route.get("/status")
    def status(self, ctx):
        return {"model_loaded": self.loaded, "method": ctx.meta.method, "version": "v1"}

    @route.get("/pets/{pet_id}")
    def get_pet(self, ctx):
        return {"pet_id": ctx.state["path_params"]["pet_id"]}

    @route.post("/echo")
    def echo(self, ctx):
        return {"echo": ctx.request, "method": ctx.meta.method}

    @route.post("/infer")  # reserved leaf → skipped at ingest (warn)
    def shadow(self, ctx):
        return {"shadowed": True}

    @route.get("/livez")  # root probe lives at /livez — no model-namespace collision
    def livez(self, ctx):
        return {"alive": True}

    @route.get("/models")
    def models(self, ctx):
        # ctx.server: live registry of the hosting server
        return {"loaded": ctx.server.registry.list_loaded()}

    @route.post("/call_test_model")
    async def call_test_model(self, ctx):
        # cross-model inference through ctx.server
        out = await ctx.server.inference.infer("test_model", {"input": 7})
        return {"test_model_out": out}

    @route.post("/call_self")
    async def call_self(self, ctx):
        # self-inference must raise ValueError (deadlock guard)
        out = await ctx.server.inference.infer("route_model", {"input": 7})
        return {"self_out": out}

    @route.get("/ticks")
    def ticks(self, ctx):
        # StreamingResponse: SSE framing by default media type
        from lite_server.response import StreamingResponse

        async def gen():
            for n in (1, 2, 3):
                yield {"n": n}

        return StreamingResponse(content=gen(), headers={"X-Route": "ticks"})

    @route.get("/download")
    def download(self, ctx):
        # non-SSE media type: chunk bytes pass through verbatim
        from lite_server.response import StreamingResponse

        return StreamingResponse(
            content=iter([b"chunk1-", b"chunk2"]),
            media_type="application/octet-stream",
        )
"#,
    )
    .unwrap();
    std::fs::write(
        route_dir.join("config.yaml"),
        "max_batch_size: 1\nbatch_timeout: 0.0\nstream: false\naccelerator: cpu\ndevices: 1\nworkers_per_device: 1\n",
    )
    .unwrap();

    // route_model v2: same route paths, different handler behavior — used to
    // verify versioned /v2/models/:m/versions/:v/<tail> dispatch isolation.
    let route_v2_dir = tmp.join("route_model/2");
    std::fs::create_dir_all(&route_v2_dir).unwrap();
    std::fs::write(
        route_v2_dir.join("model.py"),
        r#"from lite_server import LitAPI, route


class RouteAPI(LitAPI):
    def setup(self, device):
        self.loaded = True

    def decode_request(self, request):
        return request.get("input", 0)

    def predict(self, x):
        return {"output": x * 2}

    def encode_response(self, output):
        return output

    @route.get("/status")
    def status(self, ctx):
        return {"model_loaded": self.loaded, "method": ctx.meta.method, "version": "v2"}
"#,
    )
    .unwrap();
    std::fs::write(
        route_v2_dir.join("config.yaml"),
        "max_batch_size: 1\nbatch_timeout: 0.0\nstream: false\naccelerator: cpu\ndevices: 1\nworkers_per_device: 1\n",
    )
    .unwrap();

    // decoupled_model: implements predict_decoupled — pushes N chunks
    // (N = input) then closes. Used by the gRPC DecoupledInfer integration test.
    let decoupled_dir = tmp.join("decoupled_model/1");
    std::fs::create_dir_all(&decoupled_dir).unwrap();
    std::fs::write(
        decoupled_dir.join("model.py"),
        r#"from lite_server import LitAPI


class DecoupledAPI(LitAPI):
    def setup(self, device):
        pass

    def decode_request(self, request):
        return request.get("input", 0)

    async def predict_decoupled(self, data, sender):
        # Push N chunks (N = decoded input) then close. The channel may stay
        # open past this method's return; here we close inline.
        for i in range(data):
            await sender.send({"index": i})
        await sender.close()

    def encode_response(self, output):
        return output
"#,
    )
    .unwrap();
    std::fs::write(
        decoupled_dir.join("config.yaml"),
        "max_batch_size: 1\nbatch_timeout: 0.0\nstream: false\naccelerator: cpu\ndevices: 1\nworkers_per_device: 1\n",
    )
    .unwrap();

    // warmup_model: same logic as test_model (doubles input) but with
    // warmup enabled — multi-sample: sample1 ×2 + sample2 ×1 = 3 dummy inferences
    // must complete before the version becomes Ready. Proves warmup runs the
    // real predict path (multi-sample loop) and still serves traffic afterward.
    let warmup_dir = tmp.join("warmup_model/1");
    std::fs::create_dir_all(warmup_dir.join("warmup")).unwrap();
    std::fs::write(
        warmup_dir.join("model.py"),
        r#"from lite_server import LitAPI


class WarmupAPI(LitAPI):
    def setup(self, device):
        pass

    def decode_request(self, request):
        return request.get("input", 0)

    def predict(self, x):
        return {"output": x * 2}

    def encode_response(self, output):
        return output
"#,
    )
    .unwrap();
    std::fs::write(
        warmup_dir.join("warmup").join("input.json"),
        "{\"input\": 5}\n",
    )
    .unwrap();
    // Multi-sample: the second sample file (different input shape), iterations defaults to 1.
    std::fs::write(
        warmup_dir.join("warmup").join("input_batch.json"),
        "{\"input\": [5, 6, 7]}\n",
    )
    .unwrap();
    std::fs::write(
        warmup_dir.join("config.yaml"),
        "max_batch_size: 1\nbatch_timeout: 0.0\nstream: false\naccelerator: cpu\ndevices: 1\nworkers_per_device: 1\npolicies:\n  warmup:\n    enabled: true\n    samples:\n      - input_ref: warmup/input.json\n        iterations: 2\n      - input_ref: warmup/input_batch.json\n",
    )
    .unwrap();

    // warmup_fail_model: warmup enabled but dummy_input_ref
    // points to a missing file → run_warmup fails reading it → the version is
    // marked Failed with last_failure, never serving.
    let warmup_fail_dir = tmp.join("warmup_fail_model/1");
    std::fs::create_dir_all(&warmup_fail_dir).unwrap();
    std::fs::write(
        warmup_fail_dir.join("model.py"),
        r#"from lite_server import LitAPI


class WarmupFailAPI(LitAPI):
    def setup(self, device):
        pass

    def decode_request(self, request):
        return request.get("input", 0)

    def predict(self, x):
        return {"output": x * 2}

    def encode_response(self, output):
        return output
"#,
    )
    .unwrap();
    std::fs::write(
        warmup_fail_dir.join("config.yaml"),
        "max_batch_size: 1\nbatch_timeout: 0.0\nstream: false\naccelerator: cpu\ndevices: 1\nworkers_per_device: 1\npolicies:\n  warmup:\n    enabled: true\n    samples:\n      - input_ref: does_not_exist.json\n",
    )
    .unwrap();

    // ws_probe_model: reports how the worker dispatched the first WS
    // frame — raw bytes vs parsed JSON — plus the content-type it saw in
    // meta.headers, so tests can pin the dispatch and CT normalization.
    let ws_probe_dir = tmp.join("ws_probe_model/1");
    std::fs::create_dir_all(&ws_probe_dir).unwrap();
    std::fs::write(
        ws_probe_dir.join("model.py"),
        r#"from lite_server import LitAPI


def _report(data, ctx):
    ct = ctx.meta.headers.get("content-type", "") if ctx is not None else ""
    if isinstance(data, bytes):
        return {"kind": "bytes", "len": len(data), "ct": ct}
    return {"kind": "json", "ct": ct}


class ProbeHandler:
    def on_open(self, initial_data, ctx=None):
        return _report(initial_data, ctx)

    def on_chunk(self, chunk):
        return None

    def on_close(self):
        pass


class WsProbeAPI(LitAPI):
    def setup(self, device):
        pass

    def decode_request(self, request):
        return request

    def predict(self, x):
        return {"output": x}

    def encode_response(self, output):
        return output

    def bidi_stream(self):
        return ProbeHandler()

    async def predict_decoupled(self, data, sender, ctx=None):
        await sender.send(_report(data, ctx))
        await sender.close()
"#,
    )
    .unwrap();
    std::fs::write(
        ws_probe_dir.join("config.yaml"),
        "max_batch_size: 1\nbatch_timeout: 0.0\nstream: false\naccelerator: cpu\ndevices: 1\nworkers_per_device: 1\n",
    )
    .unwrap();
}

const G_EOF_PY: &str = r#"import time
from lite_server import LitAPI


class EofAPI(LitAPI):
    def setup(self, device):
        pass

    def decode_request(self, request):
        return request.get("input", 1)

    def predict(self, x):
        return {"output": x}

    def stream_predict(self, request):
        for i in range(30):
            yield {"index": i}
            time.sleep(0.2)

    def encode_response(self, output):
        return output
"#;

const G_SLOW_PY: &str = r#"import time
from lite_server import LitAPI


class SlowStreamAPI(LitAPI):
    def setup(self, device):
        pass

    def decode_request(self, request):
        return request.get("input", 1)

    def predict(self, x):
        return {"output": x}

    def stream_predict(self, request):
        for i in range(6):
            yield {"index": i}
            time.sleep(0.5)

    def encode_response(self, output):
        return output
"#;

const G_PRE_PY: &str = r#"from lite_server import LitAPI


class PreAPI(LitAPI):
    def setup(self, device):
        pass

    def decode_request(self, request):
        return request.get("text", "")

    def predict(self, x):
        return {"pre": x}

    def encode_response(self, output):
        return output
"#;

const G_TAIL_PY: &str = r#"from lite_server import LitAPI


class TailAPI(LitAPI):
    def setup(self, device):
        pass

    def decode_request(self, request):
        return request.get("pre", "")

    def predict(self, x):
        return {"tokens": x}

    def stream_predict(self, request):
        for w in request.split():
            yield {"token": w}

    def encode_response(self, output):
        return output
"#;

const G_ENS_YAML: &str = r#"ensemble:
  steps:
    - name: pre
      model: ens_pre
      version: "1"
      inputs:
        text: "$request.text"
    - name: tail
      model: ens_tail
      version: "1"
      stream: true
      inputs:
        pre: "$pre.pre"
"#;

const G_GRACE_PY: &str = r#"import asyncio
from lite_server import LitAPI


class GraceAPI(LitAPI):
    def setup(self, device):
        pass

    def decode_request(self, request):
        return request

    def predict(self, x):
        return x

    async def predict_decoupled(self, data, sender):
        async def _push():
            for i in range(600):
                if sender.closing:
                    await sender.send({"final": True})
                    await sender.close()
                    return
                await sender.send({"index": i})
                await asyncio.sleep(0.5)
        asyncio.create_task(_push())

    def encode_response(self, output):
        return output
"#;

pub fn write_stream_models(repo: &Path) {
    let write_model = |name: &str, py: &str, cfg: &str| {
        write_model(repo, name, "1", py, cfg);
    };
    write_model("eof_model", G_EOF_PY, STREAM_CFG);
    write_model("stream_counted", QUICK_STREAM_PY, STREAM_2_WORKER_CAP_CFG);
    write_model("stream_legacy", QUICK_STREAM_PY, STREAM_LEGACY_CFG);
    write_model("ens_pre", G_PRE_PY, DEFAULT_CFG);
    write_model("ens_tail", G_TAIL_PY, STREAM_2_WORKER_CAP_CFG);
    write_model("cap_model", G_SLOW_PY, STREAM_CAP_CFG);
    write_model("grace_model", G_GRACE_PY, GRACE_STREAM_CFG);
    write_cfg_only(repo, "ens_budget_model", "1", G_ENS_YAML);
}

const STREAM_CFG: &str = "max_batch_size: 1\nbatch_timeout: 0.0\nstream: true\naccelerator: cpu\ndevices: 1\nworkers_per_device: 1\n";
const STREAM_2_WORKER_CAP_CFG: &str = "max_batch_size: 1\nbatch_timeout: 0.0\nstream: true\naccelerator: cpu\ndevices: 1\nworkers_per_device: 2\nmax_requests: 2\n";
const STREAM_LEGACY_CFG: &str = "max_batch_size: 1\nbatch_timeout: 0.0\nstream: true\naccelerator: cpu\ndevices: 1\nworkers_per_device: 2\nmax_requests: 2\ncount_streams_toward_max_requests: false\n";
const STREAM_CAP_CFG: &str = "max_batch_size: 1\nbatch_timeout: 0.0\nstream: true\naccelerator: cpu\ndevices: 1\nworkers_per_device: 2\nmax_concurrent_streams: 2\n";
const GRACE_STREAM_CFG: &str = "max_batch_size: 1\nbatch_timeout: 0.0\nstream: true\naccelerator: cpu\ndevices: 1\nworkers_per_device: 1\nmax_requests: 1\nrecycle_stream_drain_timeout_secs: 1\nrecycle_stream_grace_ms: 3000\n";

const QUICK_STREAM_PY: &str = r#"from lite_server import LitAPI


class QuickStreamAPI(LitAPI):
    def setup(self, device):
        pass

    def decode_request(self, request):
        return request.get("input", 1)

    def predict(self, x):
        return {"output": x}

    def stream_predict(self, request):
        yield {"chunk": 1}
        yield {"chunk": 2}

    def encode_response(self, output):
        return output
"#;
/// A decoupled model that never checks `sender.closing` — the grace cancel
/// expires unanswered and the server must evict the stream with a terminal
/// error frame.
pub const SHUTDOWN_SLOW_PY: &str = r#"import asyncio
from lite_server import LitAPI


class ShutdownSlowAPI(LitAPI):
    def setup(self, device):
        pass

    def decode_request(self, request):
        return request

    def predict(self, x):
        return x

    async def predict_decoupled(self, data, sender):
        async def _push():
            for i in range(600):
                await sender.send({"index": i})
                await asyncio.sleep(0.5)
        asyncio.create_task(_push())

    def encode_response(self, output):
        return output
"#;

pub fn write_slow_decoupled_model(repo: &Path) {
    let dir = repo.join("slow_decoupled/1");
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(
        dir.join("model.py"),
        r#"from lite_server import LitAPI
import asyncio


class SlowDecoupledAPI(LitAPI):
    def setup(self, device):
        pass

    def decode_request(self, request):
        return request.get("input", 50)

    async def predict_decoupled(self, data, sender):
        for i in range(data):
            await asyncio.sleep(0.1)
            await sender.send({"index": i})
        await sender.close()

    def encode_response(self, output):
        return output
"#,
    )
    .unwrap();
    std::fs::write(
        dir.join("config.yaml"),
        "max_batch_size: 1\nbatch_timeout: 0.0\nstream: false\naccelerator: cpu\ndevices: 1\nworkers_per_device: 1\n",
    )
    .unwrap();
}

pub fn write_slow_submodel(repo: &Path, name: &str) {
    let dir = repo.join(format!("{}/1", name));
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(
        dir.join("model.py"),
        r#"import time
from lite_server import LitAPI


class SlowAPI(LitAPI):
    def setup(self, device):
        pass

    def decode_request(self, request):
        return request

    def predict(self, x):
        time.sleep(1.5)
        return {"out": x.get("x", 0) if isinstance(x, dict) else x}

    def encode_response(self, output):
        return output
"#,
    )
    .unwrap();
    std::fs::write(
        dir.join("config.yaml"),
        "max_batch_size: 1\nbatch_timeout: 0.0\nstream: false\naccelerator: cpu\ndevices: 1\nworkers_per_device: 1\n",
    )
    .unwrap();
}

pub fn write_submodel(repo: &Path, name: &str, predict_body: &str) {
    let dir = repo.join(format!("{}/1", name));
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(
        dir.join("model.py"),
        format!(
            r#"from lite_server import LitAPI


class SubAPI(LitAPI):
    def setup(self, device):
        pass

    def decode_request(self, request):
        return request

    def predict(self, x):
{body}

    def encode_response(self, output):
        return output
"#,
            body = predict_body,
        ),
    )
    .unwrap();
    std::fs::write(
        dir.join("config.yaml"),
        "max_batch_size: 1\nbatch_timeout: 0.0\nstream: false\naccelerator: cpu\ndevices: 1\nworkers_per_device: 1\n",
    )
    .unwrap();
}

pub fn write_binary_submodel(repo: &Path, name: &str) {
    let dir = repo.join(format!("{}/1", name));
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(
        dir.join("model.py"),
        r#"from lite_server import LitAPI
from lite_server.response import Response


class BinOutAPI(LitAPI):
    def setup(self, device):
        pass

    def decode_request(self, request):
        return request

    def predict(self, x):
        return bytes(range(256))

    def encode_response(self, output):
        return Response(content=output, media_type="application/octet-stream")
"#,
    )
    .unwrap();
    std::fs::write(
        dir.join("config.yaml"),
        "max_batch_size: 1\nbatch_timeout: 0.0\nstream: false\naccelerator: cpu\ndevices: 1\nworkers_per_device: 1\n",
    )
    .unwrap();
}

pub fn write_triton_binary_split_model(repo: &Path, name: &str) {
    let dir = repo.join(format!("{name}/1"));
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(
        dir.join("model.py"),
        r#"from lite_server import LitAPI


class TritonSplitAPI(LitAPI):
    def setup(self, device):
        pass

    def decode_request(self, request, ctx):
        return {"binary_data": {k: list(v) for k, v in (ctx.binary_data or {}).items()}}

    def predict(self, x):
        return x

    def encode_response(self, output):
        return output
"#,
    )
    .unwrap();
    std::fs::write(
        dir.join("config.yaml"),
        "max_batch_size: 1\nbatch_timeout: 0.0\nstream: false\naccelerator: cpu\ndevices: 1\nworkers_per_device: 1\n",
    )
    .unwrap();
}

pub fn write_triton_binary_echo_model(repo: &Path, name: &str) {
    let dir = repo.join(format!("{name}/1"));
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(
        dir.join("model.py"),
        r#"from lite_server import LitAPI
from lite_server.response import Response


class TritonEchoAPI(LitAPI):
    def setup(self, device):
        pass

    def decode_request(self, request, ctx):
        return ctx.binary_data  # {name: memoryview},dict 保序 = 声明顺序

    def predict(self, x):
        return b"".join(bytes(v) for v in x.values())

    def encode_response(self, output):
        return Response(content=output, media_type="application/octet-stream")
"#,
    )
    .unwrap();
    std::fs::write(
        dir.join("config.yaml"),
        "max_batch_size: 1\nbatch_timeout: 0.0\nstream: false\naccelerator: cpu\ndevices: 1\nworkers_per_device: 1\n",
    )
    .unwrap();
}

pub fn write_openai_compat_model(repo: &Path, name: &str, stream: bool) {
    let dir = repo.join(format!("{name}/1"));
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(
        dir.join("model.py"),
        r#"from lite_server import LitAPI


class OpenAICompatAPI(LitAPI):
    def setup(self, device):
        pass

    def decode_request(self, request):
        return request

    def predict(self, x):
        from lite_server.helpers.openai import (
            build_chat_response, build_completions_response,
            build_embeddings_response,
        )
        if "messages" in x:
            return build_chat_response(
                "echo:" + x["messages"][-1]["content"],
                model=x.get("model", "m"),
            )
        if "prompt" in x:
            return build_completions_response(
                "echo:" + str(x["prompt"]), model=x.get("model", "m"),
            )
        return build_embeddings_response([0.1, 0.2], model=x.get("model", "m"))

    async def stream_predict(self, x, ctx):
        from lite_server.helpers.openai import build_chat_chunk
        for tok in ["hel", "lo"]:
            yield build_chat_chunk(tok, model=x.get("model", "m"))
"#,
    )
    .unwrap();
    std::fs::write(
        dir.join("config.yaml"),
        format!(
            "max_batch_size: 1\nbatch_timeout: 0.0\nstream: {stream}\naccelerator: cpu\ndevices: 1\nworkers_per_device: 1\n"
        ),
    )
    .unwrap();
}

pub fn write_tp_echo_repo(repo: &Path) {
    let dir = repo.join("tp_echo/1");
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(
        dir.join("model.py"),
        r#"from lite_server import LitAPI


class TpEchoAPI(LitAPI):
    def setup(self, device):
        pass

    def predict(self, x, ctx=None):
        tp = ""
        if ctx is not None and getattr(ctx, "meta", None) is not None:
            tp = ctx.meta.headers.get("traceparent", "")
        return {"tp": tp}

    def encode_response(self, output):
        return output
"#,
    )
    .unwrap();
    std::fs::write(
        dir.join("config.yaml"),
        "max_batch_size: 1\nbatch_timeout: 0.0\nstream: false\naccelerator: cpu\ndevices: 1\nworkers_per_device: 1\n",
    )
    .unwrap();
}

/// Write `slow_model/1` whose `predict` sleeps `sleep_secs` before doubling
/// the input; `workers` slots keep concurrent timed-out requests independent.
#[cfg(unix)]
pub fn write_slow_model(repo: &Path, sleep_secs: u64, workers: u32) {
    write_model(
        repo,
        "slow_model",
        "1",
        &format!(
            r#"from lite_server import LitAPI
import time


class SlowAPI(LitAPI):
    def setup(self, device):
        pass

    def decode_request(self, request):
        return request.get("input", 0)

    def predict(self, x):
        time.sleep({sleep_secs})
        return {{"output": x * 2}}

    def encode_response(self, output):
        return output
"#
        ),
        &format!(
            "max_batch_size: 1\nbatch_timeout: 0.0\nstream: false\naccelerator: cpu\ndevices: 1\nworkers_per_device: {workers}\n"
        ),
    );
}

pub fn write_bidi_model(repo: &Path, marker: &Path) {
    write_model(
        repo,
        "bidi_model",
        "1",
        &format!(
            r#"from lite_server import LitAPI
import time


class BidiHandler:
    def on_open(self, initial_data):
        return {{"opened": True}}

    def on_chunk(self, chunk):
        time.sleep(5)
        return {{"echo": chunk}}

    def on_close(self):
        with open("{marker}", "w") as f:
            f.write("closed")


class BidiAPI(LitAPI):
    def setup(self, device):
        pass

    def decode_request(self, request):
        return request

    def predict(self, x):
        return {{"output": x}}

    def encode_response(self, output):
        return output

    def bidi_stream(self):
        return BidiHandler()
"#,
            marker = marker.to_string_lossy()
        ),
        DEFAULT_CFG,
    );
}

#[cfg(unix)]
pub fn write_h2_bidi_model(repo: &Path) {
    write_model(
        repo,
        "h2bidi",
        "1",
        r#"from lite_server import LitAPI


class BidiHandler:
    def on_open(self, initial_data):
        if isinstance(initial_data, bytes):
            return {"kind": "bytes", "len": len(initial_data)}
        return {"kind": "json", "value": initial_data}

    def on_chunk(self, chunk):
        return {"echo": chunk}

    def on_close(self):
        pass


class BidiAPI(LitAPI):
    def setup(self, device):
        pass

    def decode_request(self, request):
        return request

    def predict(self, x):
        return {"output": x}

    def encode_response(self, output):
        return output

    def bidi_stream(self):
        return BidiHandler()
"#,
        DEFAULT_CFG,
    );
}

/// Ported from the kserve-master `test_infer_type.py:262` wire fixture (the same constant as
/// crates/transport-http/src/http/handlers/triton_binary_tests.rs): a 546B JSON header +
/// 14B binary tail, Σ binary_data_size = 8 + 6 = 14.
pub const KSERVE_E2E_HEAD: &str = r#"{"id":"4be4e82f-5500-420a-a5c5-ac86841e271b","model_name":"test_model","inputs":[{"name":"input1","shape":[3],"datatype":"INT32","parameters":{"test-str":"dummy"},"data":[1,2,3]},{"name":"input2","shape":[1],"datatype":"BYTES","parameters":{"test-int":2,"binary_data_size":8}},{"name":"input3","shape":[3],"datatype":"FP16","parameters":{"binary_data_size":6}}],"outputs":[{"name":"output-0","parameters":{"test-str":"dummy","test-bool":true,"test-int":100}},{"name":"output-1","parameters":{"test-str":"dummy","test-bool":true,"test-int":100}}]}"#;
pub const KSERVE_E2E_TAIL: &[u8] = b"\x04\x00\x00\x00test\xcd<f@fB";

/// A model whose `setup()` sleeps 120s, keeping the server inside initial
/// model loading until a startup signal arrives.
#[cfg(unix)]
pub fn write_slow_setup_model(repo: &Path) {
    write_model(
        repo,
        "slow_m",
        "1",
        "import time\nfrom lite_server import LitAPI\nclass A(LitAPI):\n  def setup(self, d): time.sleep(120)\n  def decode_request(self, r): return r\n  def predict(self, x): return x\n  def encode_response(self, o): return o\n",
        DEFAULT_CFG,
    );
}

/// Write the cooperative (`shutdown_grace`) and uncooperative (`shutdown_slow`)
/// decoupled models used by the server-shutdown stream tests.
#[cfg(unix)]
pub fn write_shutdown_stream_models(repo: &Path) {
    let cfg = "max_batch_size: 1\nbatch_timeout: 0.0\nstream: true\naccelerator: cpu\ndevices: 1\nworkers_per_device: 1\n";
    write_model(repo, "shutdown_grace", "1", G_GRACE_PY, cfg);
    write_model(repo, "shutdown_slow", "1", SHUTDOWN_SLOW_PY, cfg);
}
