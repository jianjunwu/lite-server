"""Regex-scan benchmark model (Python worker).

The pattern is compiled once at setup from ``config.yaml``. Each request scans
an ASCII ``text`` field and returns the match count plus a checksum of match
start offsets — the same contract as ``benchmarks/workers/regex_worker``.
"""

import re

from lite_server import LitAPI


class RegexScanAPI(LitAPI):
    def setup(self, device):
        self.device = device
        self.regex = re.compile(self.config.get("pattern", "ERROR"))
        # Full-text scans per request; the core-side cost stays constant, so a
        # larger value moves the bottleneck into the worker.
        self.loops = max(1, int(self.config.get("loops", 1)))

    def decode_request(self, request):
        text = request.get("text")
        if not isinstance(text, str):
            raise ValueError("`text` must be a string")
        return text

    def predict(self, text):
        count = 0
        checksum = 0
        for _ in range(self.loops):
            for match in self.regex.finditer(text):
                count += 1
                checksum = (checksum + match.start()) & 0xFFFFFFFF
        return {"count": count, "checksum": checksum}

    def encode_response(self, output):
        return output
