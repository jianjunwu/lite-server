#!/usr/bin/env python3
"""Compare Python and Rust workers on a CPU-bound regex-scan workload.

Both workers run behind the same lite-server-core HTTP/scheduling layer, so
the only variable is the worker process. The Python side uses the stdlib
``re`` engine; the Rust side uses the ``regex`` crate. That is the realistic
stack comparison (engine + runtime + concurrency), not an isolated worker
overhead measurement.

The harness:
  * builds the Rust benchmark worker and generates a deterministic ASCII corpus;
  * starts each worker variant behind the same release core binary;
  * verifies both variants return the same match count and offset checksum;
  * runs a wrk matrix and samples per-process-tree CPU and RSS;
  * writes a self-contained markdown report with reproduction commands.

Run with the project venv (not ``uv run``):

    .venv/bin/python benchmarks/scripts/compare_regex_backends.py \
        --pattern email --text-kb 32 --workers 1 2 --concurrency 1 8 32
"""

from __future__ import annotations

import argparse
import datetime
import json
import os
import platform
import random
import shutil
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path
from urllib import request

import psutil
import yaml

from compare import _managed_popen, run_wrk

SCRIPTS_DIR = Path(__file__).resolve().parent
PROJECT_ROOT = SCRIPTS_DIR.parent.parent
MODEL_TEMPLATES = SCRIPTS_DIR.parent / "models"
RUST_WORKER_DIR = SCRIPTS_DIR.parent / "workers" / "regex_worker"
RUST_WORKER_BIN = RUST_WORKER_DIR / "target" / "release" / "regex_worker"
RUST_FFI_DIR = SCRIPTS_DIR.parent / "workers" / "regex_ffi"
FFI_LIB_NAME = {
    "Darwin": "libregex_ffi.dylib",
    "Linux": "libregex_ffi.so",
    "Windows": "regex_ffi.dll",
}.get(platform.system(), "libregex_ffi.so")
RUST_FFI_LIB = RUST_FFI_DIR / "target" / "release" / FFI_LIB_NAME

PATTERNS = {
    "email": r"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}",
    "log_level": r"\b(?:ERROR|WARN|INFO|DEBUG)\b",
    "literal": r"ERROR",
    # Deliberate backtracking blow-up: linear in Rust regex, exponential in
    # Python re. Report separately from the realistic patterns.
    "pathological": r"(a+)+b",
}

# Localhost probes bypass system proxies (macOS proxy settings otherwise turn
# 127.0.0.1 calls into 502s/timeouts).
OPENER = request.build_opener(request.ProxyHandler({}))


def log(message: str) -> None:
    print(f"[regex-bench] {message}", flush=True)


def free_port() -> int:
    import socket

    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def git_sha() -> str:
    out = subprocess.run(
        ["git", "rev-parse", "--short", "HEAD"],
        capture_output=True,
        text=True,
        check=True,
        cwd=PROJECT_ROOT,
    )
    return out.stdout.strip()


def cpu_brand() -> str:
    if platform.system() == "Darwin":
        try:
            out = subprocess.run(
                ["sysctl", "-n", "machdep.cpu.brand_string"],
                capture_output=True,
                text=True,
                check=True,
            )
            return out.stdout.strip()
        except (subprocess.CalledProcessError, FileNotFoundError):
            pass
    return platform.processor() or platform.machine()


def machine_line() -> str:
    ram_gb = psutil.virtual_memory().total / (1024**3)
    physical = psutil.cpu_count(logical=False)
    logical = psutil.cpu_count(logical=True)
    return (
        f"{cpu_brand()}, {physical}P/{logical}L cores, {ram_gb:.0f}GB RAM, "
        f"{platform.system()} {platform.release()}"
    )


def build_corpus(size_bytes: int, pattern_name: str) -> str:
    """Deterministic ASCII text; every variant receives the same bytes."""
    if pattern_name == "pathological":
        run = 16  # ~2^16 backtracking steps for Python re; fast for Rust regex
        filler = "x" * max(0, size_bytes - run - 1)
        return filler + ("a" * run) + "c"

    rng = random.Random(20261207)
    words = ["alpha", "beta", "gamma", "delta", "request", "response", "queue"]
    lines: list[str] = []
    total = 0
    index = 0
    while total < size_bytes:
        level = rng.choice(["INFO", "WARN", "ERROR", "DEBUG"])
        email = f"user{rng.randrange(10000)}@example.com" if rng.random() < 0.6 else "-"
        path = "/" + "/".join(rng.choice(words) for _ in range(3))
        line = (
            f"2026-12-07T12:{index % 60:02d}:00Z {level} request={index} "
            f"user={email} path={path}/{index} status={rng.choice([200, 404, 500])}\n"
        )
        lines.append(line)
        total += len(line)
        index += 1
    text = "".join(lines)[:size_bytes]
    text.encode("ascii")
    return text


def write_payload(run_dir: Path, pattern_name: str, text: str) -> tuple[Path, Path]:
    body = json.dumps({"text": text}, separators=(",", ":")).encode("ascii")
    payload_path = run_dir / f"payload-{pattern_name}.json"
    payload_path.write_bytes(body)
    lua_path = run_dir / f"wrk-{pattern_name}.lua"
    lua_path.write_text(
        "wrk.method = \"POST\"\n"
        "wrk.headers[\"Content-Type\"] = \"application/json\"\n"
        f"wrk.body = [==[{body.decode('ascii')}]==]\n"
        "function request()\n"
        "  return wrk.format(nil, nil, nil, wrk.body)\n"
        "end\n"
        "function done(summary, latency, requests)\n"
        "  io.write(\"\\n---BENCH_SUMMARY---\\n\")\n"
        "  io.write(string.format(\"requests_total=%d\\n\", summary.requests))\n"
        "  io.write(string.format(\"errors_connect=%d\\n\", summary.errors.connect))\n"
        "  io.write(string.format(\"errors_read=%d\\n\", summary.errors.read))\n"
        "  io.write(string.format(\"errors_write=%d\\n\", summary.errors.write))\n"
        "  io.write(string.format(\"errors_status=%d\\n\", summary.errors.status))\n"
        "  io.write(string.format(\"errors_timeout=%d\\n\", summary.errors.timeout))\n"
        "  io.write(string.format(\"latency_p50_ms=%.3f\\n\", latency:percentile(50) / 1000))\n"
        "  io.write(string.format(\"latency_p90_ms=%.3f\\n\", latency:percentile(90) / 1000))\n"
        "  io.write(string.format(\"latency_p99_ms=%.3f\\n\", latency:percentile(99) / 1000))\n"
        "  io.write(string.format(\"latency_p99.9_ms=%.3f\\n\", latency:percentile(99.9) / 1000))\n"
        "  io.write(string.format(\"rps=%.2f\\n\", summary.requests / (summary.duration / 1000000)))\n"
        "  io.write(\"---END_SUMMARY---\\n\")\n"
        "end\n",
        encoding="ascii",
    )
    return payload_path, lua_path


def build_rust_worker() -> None:
    log("building Rust regex worker (release)")
    subprocess.run(
        ["cargo", "build", "--release"],
        cwd=RUST_WORKER_DIR,
        check=True,
        stdout=subprocess.DEVNULL,
    )
    if not RUST_WORKER_BIN.exists():
        raise SystemExit(f"missing Rust worker binary: {RUST_WORKER_BIN}")


def build_regex_ffi() -> None:
    log("building Rust regex FFI cdylib (release)")
    subprocess.run(
        ["cargo", "build", "--release"],
        cwd=RUST_FFI_DIR,
        check=True,
        stdout=subprocess.DEVNULL,
    )
    if not RUST_FFI_LIB.exists():
        raise SystemExit(f"missing FFI library: {RUST_FFI_LIB}")


def prepare_repo(
    run_dir: Path,
    variant: str,
    pattern: str,
    workers: int,
    port: int,
    repeat: int,
    loops: int = 1,
    ffi_lib: Path | None = None,
) -> tuple[Path, Path, str]:
    if variant == "python":
        model_name = "regex_python"
    elif variant == "python_ffi":
        model_name = "regex_python_ffi"
    else:
        model_name = "regex_rust"
    template = MODEL_TEMPLATES / model_name / "1"
    repo = run_dir / f"{variant}-w{workers}-r{repeat}" / "model_repo"
    version = repo / model_name / "1"
    shutil.copytree(template, version)

    cfg_path = version / "config.yaml"
    cfg = yaml.safe_load(cfg_path.read_text(encoding="utf-8")) or {}
    cfg["pattern"] = pattern
    cfg["loops"] = loops
    cfg["workers_per_device"] = workers
    if variant == "python_ffi":
        if ffi_lib is None or not ffi_lib.exists():
            raise SystemExit("python_ffi requested but the FFI library is missing")
        lib_dir = version / "lib"
        lib_dir.mkdir(parents=True, exist_ok=True)
        deployed = lib_dir / ffi_lib.name
        shutil.copy2(ffi_lib, deployed)
        cfg["ffi_lib"] = str(deployed.resolve())
    cfg_path.write_text(yaml.safe_dump(cfg, sort_keys=False), encoding="utf-8")

    if variant not in ("python", "python_ffi"):
        bin_dir = version / "bin"
        bin_dir.mkdir(parents=True, exist_ok=True)
        real_bin = bin_dir / "regex_rust_bin"
        shutil.copy2(RUST_WORKER_BIN, real_bin)
        real_bin.chmod(0o755)
        launcher = bin_dir / "regex_rust"
        if variant == "rust_single":
            launcher.write_text(
                "#!/bin/sh\n"
                "export TOKIO_WORKER_THREADS=1\n"
                'exec "$(dirname "$0")/regex_rust_bin" "$@"\n',
                encoding="ascii",
            )
        else:
            shutil.copy2(real_bin, launcher)
        launcher.chmod(0o755)

    server_cfg = {
        "server": {"http_port": port},
        "model_repository": {"path": str(repo)},
        "orchestration": {
            "control_mode": "explicit",
            "load_models": [model_name],
        },
    }
    server_yaml = repo / "server.yaml"
    server_yaml.write_text(yaml.safe_dump(server_cfg, sort_keys=False), encoding="utf-8")
    return repo, server_yaml, model_name


def wait_http(url: str, timeout: float) -> bool:
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            with OPENER.open(url, timeout=2) as response:
                if response.status == 200:
                    return True
        except Exception:
            pass
        time.sleep(0.2)
    return False


def wait_ready(url: str, timeout: float) -> bool:
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            with OPENER.open(url, timeout=2) as response:
                if response.status == 200:
                    body = json.loads(response.read().decode("utf-8"))
                    if body.get("ready"):
                        return True
        except Exception:
            pass
        time.sleep(0.2)
    return False


def post_json(url: str, payload: bytes, timeout: float = 120.0) -> dict:
    req = request.Request(
        url,
        method="POST",
        data=payload,
        headers={"Content-Type": "application/json"},
    )
    with OPENER.open(req, timeout=timeout) as response:
        return json.loads(response.read().decode("utf-8"))


def cpu_breakdown(pid: int) -> tuple[float, float]:
    """(core_seconds, child_seconds) for the server process tree."""
    try:
        root = psutil.Process(pid)
    except psutil.NoSuchProcess:
        return 0.0, 0.0
    times = root.cpu_times()
    core = times.user + times.system
    children = 0.0
    try:
        descendants = root.children(recursive=True)
    except psutil.NoSuchProcess:
        descendants = []
    for child in descendants:
        try:
            child_times = child.cpu_times()
            children += child_times.user + child_times.system
        except psutil.NoSuchProcess:
            pass
    return core, children


def rss_split_mb(pid: int) -> tuple[float, float]:
    """(core_mb, worker_children_mb) for the server process tree."""
    try:
        root = psutil.Process(pid)
        core = root.memory_info().rss
    except psutil.NoSuchProcess:
        return 0.0, 0.0
    workers = 0
    try:
        descendants = root.children(recursive=True)
    except psutil.NoSuchProcess:
        descendants = []
    for child in descendants:
        try:
            workers += child.memory_info().rss
        except psutil.NoSuchProcess:
            pass
    return core / (1024 * 1024), workers / (1024 * 1024)


def sample_rss(
    pid: int,
    stop: threading.Event,
    samples: list[tuple[float, float]],
    interval: float = 0.5,
) -> None:
    while not stop.is_set():
        samples.append(rss_split_mb(pid))
        stop.wait(interval)


def start_server(
    core: Path,
    python_bin: Path,
    server_yaml: Path,
    repo: Path,
    model_name: str,
    port: int,
    duration: float,
):
    cmd = [
        str(core),
        "serve",
        "--config",
        str(server_yaml),
        "--port",
        str(port),
        "--host",
        "127.0.0.1",
        "--model-repo",
        str(repo),
        "--no-metrics",
        "--log-level",
        "warning",
        "--timeout",
        str(duration + 60.0),
    ]
    env = os.environ.copy()
    env["LITESERVER_PYTHON"] = str(python_bin)
    return _managed_popen(
        cmd,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.PIPE,
        env=env,
    )


def wait_for_server(proc, port: int, model_name: str, timeout: float) -> float:
    started = time.monotonic()
    if not wait_http(f"http://127.0.0.1:{port}/health", timeout):
        raise RuntimeError("server health check timed out")
    if not wait_ready(f"http://127.0.0.1:{port}/v2/models/{model_name}/ready", timeout):
        raise RuntimeError("model did not become ready")
    return time.monotonic() - started


def run_cell(
    url: str,
    lua: Path,
    wrk: str,
    conc: int,
    duration: float,
    pid: int,
) -> dict:
    core_before, worker_before = cpu_breakdown(pid)
    stop = threading.Event()
    samples: list[tuple[float, float]] = []
    sampler = threading.Thread(
        target=sample_rss,
        args=(pid, stop, samples),
        daemon=True,
    )
    sampler.start()
    try:
        result = run_wrk(wrk, url, conc, duration, lua)
    finally:
        stop.set()
        sampler.join(timeout=2)
    core_after, worker_after = cpu_breakdown(pid)

    requests = int(result.get("requests_total", result.get("total", 0)) or 0)
    errors = sum(
        int(result.get(key, 0))
        for key in (
            "errors_connect",
            "errors_read",
            "errors_write",
            "errors_status",
            "errors_timeout",
        )
    )
    core_cpu_ms = max(0.0, core_after - core_before) * 1000.0
    worker_cpu_ms = max(0.0, worker_after - worker_before) * 1000.0
    result["requests_total"] = requests
    result["errors"] = errors
    result["core_cpu_ms_per_req"] = core_cpu_ms / requests if requests else 0.0
    result["worker_cpu_ms_per_req"] = worker_cpu_ms / requests if requests else 0.0
    result["core_rss_peak_mb"] = max((core for core, _ in samples), default=0.0)
    result["worker_rss_peak_mb"] = max((worker for _, worker in samples), default=0.0)
    result["rss_peak_mb"] = max(
        (core + worker for core, worker in samples), default=0.0
    )
    return result


def median(values: list[float]) -> float:
    ordered = sorted(values)
    mid = len(ordered) // 2
    if len(ordered) % 2:
        return ordered[mid]
    return (ordered[mid - 1] + ordered[mid]) / 2.0


MIN_VALID_REQUEST_FRACTION = 0.2


def classify_runs(reps: list[dict]) -> tuple[list[dict], list[dict]]:
    """Split a cell's runs into (valid, excluded).

    A run is excluded when it is clearly a measurement failure rather than a
    slow-but-valid sample: it completed fewer than 20% of the cell's maximum
    requests, or wrk reported any error. A real c=32 slowdown is still well
    above this floor, so it stays in the median.
    """
    max_requests = max((int(rep.get("requests_total", 0) or 0) for rep in reps), default=0)
    valid: list[dict] = []
    excluded: list[dict] = []
    for rep in reps:
        requests = int(rep.get("requests_total", 0) or 0)
        errors = int(rep.get("errors", 0) or 0)
        if max_requests and requests < MIN_VALID_REQUEST_FRACTION * max_requests:
            rep["exclude_reason"] = f"low requests ({requests} vs max {max_requests})"
            excluded.append(rep)
        elif errors:
            rep["exclude_reason"] = f"wrk errors ({errors})"
            excluded.append(rep)
        else:
            valid.append(rep)
    return (valid or reps), excluded


def aggregate(reps: list[dict]) -> dict:
    keys = [
        "rps",
        "latency_p50_ms",
        "latency_p90_ms",
        "latency_p99_ms",
        "latency_p99.9_ms",
        "worker_cpu_ms_per_req",
        "core_cpu_ms_per_req",
        "rss_peak_mb",
        "core_rss_peak_mb",
        "worker_rss_peak_mb",
        "startup_ms",
        "requests_total",
        "errors",
    ]
    out: dict = {}
    for key in keys:
        values = [float(rep.get(key, 0.0) or 0.0) for rep in reps]
        out[key] = median(values)
    return out


def render_report(
    args: argparse.Namespace,
    rows: list[dict],
    meta: dict,
    anomalies: list[dict],
) -> str:
    stamp = datetime.datetime.now().strftime("%Y-%m-%d %H:%M %Z").strip()
    text_bytes = meta["text_bytes"]
    payload_bytes = meta["payload_bytes"]
    by_key = {
        (row["variant"], row["workers"], row["concurrency"]): row for row in rows
    }
    if "python" in args.variants:
        baseline = "python"
    elif "python_ffi" in args.variants:
        baseline = "python_ffi"
    else:
        baseline = None
    lines = [
        "# Regex worker backend comparison",
        "",
        f"> Generated: {stamp} | git: `{git_sha()}`",
        f"> Machine: {machine_line()}",
        f"> Python: {meta['python_version']} | pattern: `{args.pattern}` | loops={args.loops} | corpus: {text_bytes / 1024:.0f} KiB text, {payload_bytes / 1024:.1f} KiB JSON body",
        f"> workers={args.workers} | concurrency={args.concurrency} | duration={int(args.duration)}s x{args.repeats} | warmup={int(args.warmup)}s | cooldown={int(args.cooldown)}s",
        "> Python worker uses stdlib `re`; Rust worker uses the `regex` crate. This compares the realistic stacks, including engine and concurrency differences.",
        "> `python_ffi` is the same-engine control: the Python worker calls the Rust `regex` cdylib via ctypes.",
        "",
        "## Reproduce",
        "",
        "```bash",
        "cargo build --release",
        "cargo build --release --manifest-path benchmarks/workers/regex_worker/Cargo.toml",
        ".venv/bin/python benchmarks/scripts/compare_regex_backends.py"
        f" --pattern {args.pattern} --text-kb {args.text_kb} --loops {args.loops}"
        f" --workers {' '.join(str(w) for w in args.workers)}"
        f" --concurrency {' '.join(str(c) for c in args.concurrency)}"
        f" --variants {' '.join(args.variants)}"
        f" --duration {int(args.duration)} --repeats {args.repeats}",
        "```",
        "",
        "## Throughput and latency",
        "",
        "`rps_vs_py` is the throughput ratio against the Python worker at the same (workers, concurrency).",
        "`runs` is valid runs / total runs; flagged measurement failures are excluded (see below).",
        "",
        "| variant | workers | conc | rps | p50 (ms) | p99 (ms) | MB/s | rps_vs_py | runs | requests | errors |",
        "|---|---|---|---|---|---|---|---|---|---|---|",
    ]
    for row in rows:
        python_row = (
            by_key.get((baseline, row["workers"], row["concurrency"]))
            if baseline
            else None
        )
        if row["variant"] == baseline or not python_row or not python_row.get("rps"):
            ratio = 1.0 if row["variant"] == baseline else 0.0
        else:
            ratio = row["rps"] / python_row["rps"]
        mb_per_s = row["rps"] * text_bytes / (1024 * 1024)
        lines.append(
            f"| {row['variant']} | {row['workers']} | {row['concurrency']}"
            f" | {row['rps']:.1f} | {row.get('latency_p50_ms', 0):.2f}"
            f" | {row.get('latency_p99_ms', 0):.2f} | {mb_per_s:.1f}"
            f" | {ratio:.2f}x | {int(row.get('valid_runs', 0))}/{int(row.get('total_runs', 0))}"
            f" | {int(row.get('requests_total', 0))} | {int(row.get('errors', 0))} |"
        )
    lines += [
        "",
        "## Resource use",
        "",
        "`w_cpu/req` is worker-process-tree CPU per request; `c_cpu/req` is the core process.",
        "`core_share` is core CPU as a fraction of core+worker CPU; above ~60% the core is the bottleneck.",
        "`worker_rss` excludes the core process; `core_rss` is the core alone.",
        "",
        "| variant | workers | conc | w_cpu/req | c_cpu/req | core_share | worker_rss (MiB) | core_rss (MiB) | startup (ms) |",
        "|---|---|---|---|---|---|---|---|---|",
    ]
    for row in rows:
        worker_cpu = row.get("worker_cpu_ms_per_req", 0.0) or 0.0
        core_cpu = row.get("core_cpu_ms_per_req", 0.0) or 0.0
        total_cpu = worker_cpu + core_cpu
        core_share = core_cpu / total_cpu if total_cpu else 0.0
        lines.append(
            f"| {row['variant']} | {row['workers']} | {row['concurrency']}"
            f" | {worker_cpu:.3f} | {core_cpu:.3f} | {core_share * 100:.0f}%"
            f" | {row.get('worker_rss_peak_mb', 0):.1f}"
            f" | {row.get('core_rss_peak_mb', 0):.1f}"
            f" | {row.get('startup_ms', 0):.0f} |"
        )
    lines += [
        "",
        "## Excluded runs",
        "",
    ]
    if anomalies:
        lines += [
            "| variant | workers | conc | repeat | rps | requests | errors | reason |",
            "|---|---|---|---|---|---|---|---|",
        ]
        for anomaly in anomalies:
            lines.append(
                f"| {anomaly['variant']} | {anomaly['workers']} | {anomaly['concurrency']}"
                f" | {anomaly['repeat']} | {anomaly['rps']:.1f}"
                f" | {int(anomaly['requests_total'])} | {int(anomaly['errors'])}"
                f" | {anomaly['exclude_reason']} |"
            )
    else:
        lines.append("None.")
    lines.append("")
    return "\n".join(lines)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--wrk", default="wrk")
    parser.add_argument("--core", default=str(PROJECT_ROOT / "target" / "release" / "lite-server-core"))
    parser.add_argument("--python", default=str(PROJECT_ROOT / ".venv" / "bin" / "python"))
    parser.add_argument("--pattern", choices=sorted(PATTERNS), default="email")
    parser.add_argument("--text-kb", type=int, default=32)
    parser.add_argument(
        "--loops",
        type=int,
        default=1,
        help="Full-text scans per request; larger values move the bottleneck into the worker.",
    )
    parser.add_argument("--workers", nargs="+", type=int, default=[1, 2])
    parser.add_argument("--concurrency", nargs="+", type=int, default=[1, 8, 32])
    parser.add_argument(
        "--variants",
        nargs="+",
        choices=["python", "python_ffi", "rust_single", "rust_default"],
        default=["python", "rust_single", "rust_default"],
    )
    parser.add_argument("--duration", type=float, default=15.0)
    parser.add_argument("--warmup", type=float, default=2.0)
    parser.add_argument("--cooldown", type=float, default=2.0)
    parser.add_argument(
        "--repeats",
        type=int,
        default=1,
        help="Repeat the whole matrix; with --rotate the variant order flips each pass.",
    )
    parser.add_argument(
        "--no-rotate",
        dest="rotate",
        action="store_false",
        help="Do not reverse variant order on odd repeat passes.",
    )
    parser.set_defaults(rotate=True)
    parser.add_argument(
        "--output",
        default=str(SCRIPTS_DIR.parent / "results" / "regex-backends.md"),
    )
    parser.add_argument("--skip-build", action="store_true")
    args = parser.parse_args()

    core = Path(args.core)
    python_bin = Path(args.python)
    if not core.exists():
        print(f"ERROR: core binary not found: {core}\nRun `cargo build --release` first.", file=sys.stderr)
        return 1
    if not python_bin.exists():
        print(f"ERROR: Python interpreter not found: {python_bin}", file=sys.stderr)
        return 1
    if shutil.which(args.wrk) is None:
        print(f"ERROR: wrk not found: {args.wrk}", file=sys.stderr)
        return 1

    if not args.skip_build:
        build_rust_worker()
        if "python_ffi" in args.variants:
            build_regex_ffi()
    elif "python_ffi" in args.variants and not RUST_FFI_LIB.exists():
        print(
            f"ERROR: FFI library not found: {RUST_FFI_LIB}\n"
            "Run `cargo build --release` in benchmarks/workers/regex_ffi first.",
            file=sys.stderr,
        )
        return 1

    text = build_corpus(args.text_kb * 1024, args.pattern)
    pattern = PATTERNS[args.pattern]

    run_dir = Path(tempfile.mkdtemp(prefix="regex-bench-"))
    payload_path, lua_path = write_payload(run_dir, args.pattern, text)
    payload = payload_path.read_bytes()
    meta = {
        "text_bytes": len(text.encode("ascii")),
        "payload_bytes": len(payload),
        "python_version": sys.version.split()[0],
    }
    log(f"corpus: {meta['text_bytes']} bytes, JSON payload: {meta['payload_bytes']} bytes")
    log(f"pattern ({args.pattern}): {pattern}")

    records: dict[tuple[str, int, int], list[dict]] = {}
    expected: dict | None = None
    try:
        for repeat in range(args.repeats):
            order = list(args.variants)
            concurrency_order = list(args.concurrency)
            if args.rotate and repeat % 2 == 1:
                order.reverse()
                concurrency_order.reverse()
            log(
                f"repeat {repeat + 1}/{args.repeats}: variants={order} "
                f"concurrency={concurrency_order}"
            )
            for workers in args.workers:
                for variant in order:
                    port = free_port()
                    repo, server_yaml, model_name = prepare_repo(
                        run_dir,
                        variant,
                        pattern,
                        workers,
                        port,
                        repeat,
                        args.loops,
                        RUST_FFI_LIB if variant == "python_ffi" else None,
                    )
                    log(f"starting {variant} workers={workers} port={port}")
                    with start_server(
                        core,
                        python_bin,
                        server_yaml,
                        repo,
                        model_name,
                        port,
                        args.duration,
                    ) as proc:
                        try:
                            startup = wait_for_server(proc, port, model_name, 180.0)
                            log(f"  ready in {startup * 1000:.0f} ms")
                            url = f"http://127.0.0.1:{port}/v2/models/{model_name}/infer"
                            preflight = post_json(url, payload)
                            if expected is None:
                                expected = preflight
                                log(f"  preflight: {preflight}")
                            elif preflight != expected:
                                raise RuntimeError(
                                    f"preflight mismatch for {variant}: {preflight} != {expected}"
                                )

                            log(f"  warmup ({int(args.warmup)}s)")
                            run_wrk(
                                args.wrk,
                                url,
                                max(args.concurrency),
                                args.warmup,
                                lua_path,
                            )

                            for conc in concurrency_order:
                                log(
                                    f"  {variant} w={workers} c={conc} "
                                    f"(repeat {repeat + 1}/{args.repeats})"
                                )
                                row = run_cell(
                                    url,
                                    lua_path,
                                    args.wrk,
                                    conc,
                                    args.duration,
                                    proc.pid,
                                )
                                row.update(
                                    {
                                        "variant": variant,
                                        "workers": workers,
                                        "concurrency": conc,
                                        "repeat": repeat + 1,
                                        "startup_ms": startup * 1000.0,
                                    }
                                )
                                records.setdefault((variant, workers, conc), []).append(row)
                                log(
                                    f"    rps={row['rps']:.1f} p99={row.get('latency_p99_ms', 0):.1f}ms "
                                    f"w_cpu/req={row['worker_cpu_ms_per_req']:.3f}ms "
                                    f"core_cpu/req={row['core_cpu_ms_per_req']:.3f}ms"
                                )
                                time.sleep(args.cooldown)
                        except Exception:
                            # Drain stderr only after stopping the child: reading
                            # a still-open pipe would block until the server exits.
                            try:
                                proc.terminate()
                                proc.wait(timeout=5)
                            except Exception:
                                pass
                            if proc.stderr is not None:
                                stderr = proc.stderr.read().decode("utf-8", "replace")
                                if stderr:
                                    print(stderr, file=sys.stderr)
                            raise
            if repeat + 1 < args.repeats:
                time.sleep(args.cooldown * 2)
    finally:
        shutil.rmtree(run_dir, ignore_errors=True)

    rows: list[dict] = []
    anomalies: list[dict] = []
    for (variant, workers, conc), reps in records.items():
        valid, excluded = classify_runs(reps)
        for rep in excluded:
            anomalies.append(
                {
                    "variant": variant,
                    "workers": workers,
                    "concurrency": conc,
                    "repeat": int(rep.get("repeat", 0)),
                    "rps": float(rep.get("rps", 0.0) or 0.0),
                    "requests_total": int(rep.get("requests_total", 0) or 0),
                    "errors": int(rep.get("errors", 0) or 0),
                    "exclude_reason": rep.get("exclude_reason", "unknown"),
                }
            )
            log(
                f"excluded run {variant} w={workers} c={conc} "
                f"repeat={rep.get('repeat')}: {rep.get('exclude_reason')}"
            )
        row = aggregate(valid)
        row.update(
            {
                "variant": variant,
                "workers": workers,
                "concurrency": conc,
                "valid_runs": len(valid),
                "total_runs": len(reps),
            }
        )
        rows.append(row)
    rows.sort(
        key=lambda row: (
            args.variants.index(row["variant"]),
            row["workers"],
            row["concurrency"],
        )
    )

    report = render_report(args, rows, meta, anomalies)
    output = Path(args.output)
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(report, encoding="utf-8")

    raw_runs: list[dict] = []
    raw_keys = [
        "rps",
        "latency_p50_ms",
        "latency_p90_ms",
        "latency_p99_ms",
        "latency_p99.9_ms",
        "worker_cpu_ms_per_req",
        "core_cpu_ms_per_req",
        "rss_peak_mb",
        "core_rss_peak_mb",
        "worker_rss_peak_mb",
        "startup_ms",
        "requests_total",
        "errors",
        "exclude_reason",
    ]
    for (variant, workers, conc), reps in records.items():
        for rep in reps:
            raw_runs.append(
                {
                    "variant": variant,
                    "workers": workers,
                    "concurrency": conc,
                    "repeat": rep.get("repeat"),
                    **{key: rep.get(key) for key in raw_keys},
                }
            )
    raw_path = output.parent / (output.stem + ".raw.json")
    raw_path.write_text(
        json.dumps(
            {
                "meta": meta,
                "args": vars(args),
                "runs": raw_runs,
                "anomalies": anomalies,
            },
            indent=2,
        ),
        encoding="utf-8",
    )

    print()
    print(report)
    log(f"report written to {output}")
    log(f"raw runs written to {raw_path}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
