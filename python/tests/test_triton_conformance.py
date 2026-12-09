"""KServe V2 conformance through the official ``tritonclient.http`` client.

Boots a real server in-process with the example 25 model repository and drives
the KServe V2 dataplane with Triton's client: server/model readiness, model
metadata, the Triton Binary Tensor Data Extension (JSON head + binary tail),
and the raw octet-stream request path.

The client is an optional dependency (``pip install -e '.[conformance]'``);
the test skips when it is not installed.
"""

from __future__ import annotations

import json
import os
import socket
import sys
import threading
import time
import urllib.request
from pathlib import Path

import numpy as np
import pytest

pytest.importorskip("tritonclient.http")
import tritonclient.http as httpclient  # noqa: E402

from lite_server import serve, stop_server  # noqa: E402

MODEL_REPO = (
    Path(__file__).resolve().parents[2]
    / "examples"
    / "25_kserve_v2"
    / "model_repo"
)


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def _wait_until(predicate, timeout: float = 60.0) -> bool:
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            if predicate():
                return True
        except Exception:
            pass
        time.sleep(0.25)
    return False


@pytest.fixture(scope="module")
def server(tmp_path_factory, request):
    # The core spawns workers with the configured interpreter. Pin it to this
    # test process so the model's numpy import resolves even when the venv is
    # not activated on PATH.
    previous_python = os.environ.get("LITESERVER_PYTHON")
    os.environ["LITESERVER_PYTHON"] = sys.executable

    def restore_python():
        if previous_python is None:
            os.environ.pop("LITESERVER_PYTHON", None)
        else:
            os.environ["LITESERVER_PYTHON"] = previous_python

    request.addfinalizer(restore_python)
    port = _free_port()
    directory = tmp_path_factory.mktemp("triton-conformance")
    config = directory / "server.yaml"
    config.write_text(
        "\n".join(
            [
                "server:",
                f"  http_port: {port}",
                "model_repository:",
                f"  path: {MODEL_REPO}",
                "orchestration:",
                "  control_mode: explicit",
                "  load_models:",
                "    - binary_sum",
                "    - raw_tensor",
                "",
            ]
        ),
        encoding="utf-8",
    )
    thread = threading.Thread(
        target=serve,
        kwargs=dict(
            config=str(config),
            port=port,
            host="127.0.0.1",
            no_metrics=True,
            no_grpc=True,
            graceful_timeout=2.0,
            shutdown_stream_grace_ms=0,
            log_level="warn",
        ),
        daemon=True,
    )
    thread.start()
    client = httpclient.InferenceServerClient(url=f"127.0.0.1:{port}")
    ready = _wait_until(
        lambda: client.is_server_live()
        and client.is_server_ready()
        and client.is_model_ready("binary_sum")
        and client.is_model_ready("raw_tensor")
    )
    if not ready:
        stop_server()
        thread.join(timeout=10)
        pytest.fail("server did not become ready with both models loaded")
    try:
        yield client, port
    finally:
        stop_server()
        thread.join(timeout=15)


def test_server_and_models_are_ready(server):
    client, _port = server
    assert client.is_server_live()
    assert client.is_server_ready()
    assert client.is_model_ready("binary_sum")
    assert client.is_model_ready("raw_tensor")


def test_model_metadata_is_the_kserve_shape(server):
    client, _port = server
    metadata = client.get_model_metadata("binary_sum")
    assert metadata["name"] == "binary_sum"
    assert metadata["versions"] == ["1"]
    assert "inputs" in metadata and "outputs" in metadata


def test_triton_binary_tensor_extension(server):
    client, _port = server
    a = np.array([[1.0, 2.0], [3.0, 4.0]], dtype=np.float32)
    b = np.array([[10.0, 20.0], [30.0, 40.0]], dtype=np.float32)
    input_a = httpclient.InferInput("a", [2, 2], "FP32")
    input_a.set_data_from_numpy(a)
    input_b = httpclient.InferInput("b", [2, 2], "FP32")
    input_b.set_data_from_numpy(b)
    output = httpclient.InferRequestedOutput("output0", binary_data=True)
    response = client.infer("binary_sum", [input_a, input_b], outputs=[output])
    np.testing.assert_array_equal(
        response.as_numpy("output0"),
        np.array([[11.0, 22.0], [33.0, 44.0]], dtype=np.float32),
    )


def test_model_statistics(server):
    client, _port = server
    a = np.array([[1.0]], dtype=np.float32)
    b = np.array([[2.0]], dtype=np.float32)
    input_a = httpclient.InferInput("a", [1, 1], "FP32")
    input_a.set_data_from_numpy(a)
    input_b = httpclient.InferInput("b", [1, 1], "FP32")
    input_b.set_data_from_numpy(b)
    output = httpclient.InferRequestedOutput("output0", binary_data=True)
    client.infer("binary_sum", [input_a, input_b], outputs=[output])

    statistics = client.get_inference_statistics("binary_sum")
    row = next(
        item
        for item in statistics["model_stats"]
        if item["name"] == "binary_sum" and item["version"] == "1"
    )
    assert row["inference_count"] >= 1
    assert row["execution_count"] >= 1
    assert row["last_inference"] > 0
    assert row["inference_stats"]["success"]["count"] >= 1


def test_raw_octet_stream_tensor(server):
    _client, port = server
    body = np.array([1.0, 2.0, 3.0, 4.0], dtype=np.float32).tobytes()
    request = urllib.request.Request(
        f"http://127.0.0.1:{port}/v2/models/raw_tensor/infer",
        data=body,
        method="POST",
        headers={
            "Content-Type": "application/octet-stream",
            "x-tensor-dtype": np.dtype("<f4").str,
            "x-tensor-shape": "4",
        },
    )
    with urllib.request.urlopen(request, timeout=10) as response:
        value = json.loads(response.read().decode())
    assert value["sum"] == 10.0
    assert value["shape"] == [4]
