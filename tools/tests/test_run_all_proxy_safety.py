"""Self-tests for examples/run_all.py loopback/proxy handling.

The example runner must never send its local health checks through a system
proxy: macOS proxies can intercept loopback requests and turn a healthy server
into a false failure.

Run with:
    python -m unittest discover -s tools/tests -p 'test_*.py'
"""

from __future__ import annotations

import contextlib
import http.server
import importlib.util
import os
import threading
import unittest
from pathlib import Path

RUN_ALL = Path(__file__).resolve().parents[2] / "examples" / "run_all.py"

PROXY_ENV = (
    "http_proxy",
    "https_proxy",
    "all_proxy",
    "no_proxy",
    "HTTP_PROXY",
    "HTTPS_PROXY",
    "ALL_PROXY",
    "NO_PROXY",
)


def load_run_all():
    """Import the example runner without triggering its main() entry point."""
    spec = importlib.util.spec_from_file_location("run_all_example", RUN_ALL)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@contextlib.contextmanager
def proxy_environment(proxy: str):
    """Point every proxy variable at ``proxy`` for the duration of the block."""
    saved = {key: os.environ.get(key) for key in PROXY_ENV}
    try:
        for key in ("http_proxy", "https_proxy", "all_proxy",
                    "HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY"):
            os.environ[key] = proxy
        # An empty bypass list keeps loopback eligible for proxy routing, so a
        # regression to urllib.request.urlopen would try the dead proxy.
        os.environ["no_proxy"] = ""
        os.environ["NO_PROXY"] = ""
        yield
    finally:
        for key, value in saved.items():
            if value is None:
                os.environ.pop(key, None)
            else:
                os.environ[key] = value


class _HealthHandler(http.server.BaseHTTPRequestHandler):
    def do_GET(self):
        self.send_response(200)
        self.send_header("Content-Length", "2")
        self.end_headers()
        self.wfile.write(b"ok")

    def log_message(self, format, *args):  # noqa: A002 - stdlib signature
        pass


class RunAllProxySafetyTests(unittest.TestCase):
    def test_loopback_constants_use_ip_literal(self):
        module = load_run_all()
        self.assertEqual(module.HOST, "127.0.0.1")
        self.assertTrue(module.BASE.startswith("http://127.0.0.1:"))
        self.assertNotIn("localhost", module.BASE)

    def test_urlopen_ignores_proxy_environment(self):
        server = http.server.HTTPServer(("127.0.0.1", 0), _HealthHandler)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            with proxy_environment("http://127.0.0.1:9"):
                # Load under the proxy environment so the module-level opener
                # is built with it, just as it would be in a real run.
                module = load_run_all()
                url = f"http://127.0.0.1:{server.server_port}/health"
                with module._urlopen(url, timeout=2) as response:
                    self.assertEqual(response.read(), b"ok")
        finally:
            server.shutdown()
            server.server_close()
            thread.join(timeout=5)


if __name__ == "__main__":
    unittest.main()
