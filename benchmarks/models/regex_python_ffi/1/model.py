"""Regex-scan benchmark model (Python worker, Rust engine via ctypes).

This is the same-engine control for ``regex_python``: the scan runs in the
Rust ``regex`` cdylib compiled by ``benchmarks/workers/regex_ffi``, so the
comparison against the Rust worker isolates the worker runtime rather than
the Python-vs-Rust regex engine difference.
"""

import ctypes
from pathlib import Path

from lite_server import LitAPI


class RegexFfiAPI(LitAPI):
    def setup(self, device):
        self.device = device
        lib_path = Path(self.config["ffi_lib"])
        if not lib_path.exists():
            raise RuntimeError(f"regex FFI library not found: {lib_path}")
        self.lib = ctypes.CDLL(str(lib_path))
        self.lib.regex_compile.restype = ctypes.c_void_p
        self.lib.regex_compile.argtypes = [ctypes.c_char_p, ctypes.c_size_t]
        self.lib.regex_scan.restype = ctypes.c_int
        self.lib.regex_scan.argtypes = [
            ctypes.c_void_p,
            ctypes.c_char_p,
            ctypes.c_size_t,
            ctypes.POINTER(ctypes.c_uint64),
            ctypes.POINTER(ctypes.c_uint64),
        ]
        self.lib.regex_free.argtypes = [ctypes.c_void_p]

        pattern = self.config.get("pattern", "ERROR").encode("utf-8")
        self.handle = self.lib.regex_compile(pattern, len(pattern))
        if not self.handle:
            raise RuntimeError("regex FFI compile failed")
        self.loops = max(1, int(self.config.get("loops", 1)))

    def decode_request(self, request):
        text = request.get("text")
        if not isinstance(text, str):
            raise ValueError("`text` must be a string")
        return text

    def predict(self, text):
        data = text.encode("utf-8")
        total_count = 0
        total_checksum = 0
        for _ in range(self.loops):
            count = ctypes.c_uint64()
            checksum = ctypes.c_uint64()
            rc = self.lib.regex_scan(
                self.handle,
                data,
                len(data),
                ctypes.byref(count),
                ctypes.byref(checksum),
            )
            if rc != 0:
                raise RuntimeError(f"regex FFI scan failed with {rc}")
            total_count += count.value
            total_checksum = (total_checksum + checksum.value) & 0xFFFFFFFF
        return {"count": total_count, "checksum": total_checksum}

    def teardown(self):
        if getattr(self, "handle", None):
            self.lib.regex_free(self.handle)
            self.handle = None
