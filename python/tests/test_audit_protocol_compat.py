"""Protocol-compat evidence tests.

Each test pins a defect that was present before the fix; turning green after
the fix makes it a regression lock.
Tests only, no implementation changes.
"""

import struct
from types import SimpleNamespace

import pytest

from lite_server.exceptions import HTTPException
from lite_server.kserve import parse_inputs
from lite_server.pipeline import _split_binary_inputs


def test_audit_parse_inputs_shape_mismatch_raises_400_not_500():
    """Data assumption: a client-controlled shape inconsistent with the binary
    length makes np.reshape's ValueError escape as a 500. shape comes from
    the client JSON header, and client input errors must be 400
    (HTTPException), consistent with _split_binary_inputs validation."""
    ctx = SimpleNamespace(
        binary_data={"x": memoryview(struct.pack("<2f", 1.0, 2.0))},
        request={
            "inputs": [
                {
                    "name": "x",
                    "shape": [3],  # 8 bytes = 2 FP32 values, cannot hold 3
                    "datatype": "FP32",
                    "parameters": {"binary_data_size": 8},
                }
            ]
        },
    )
    with pytest.raises(HTTPException):  # a ValueError must not escape as a 500
        parse_inputs(ctx)


def test_audit_parse_inputs_ragged_buffer_raises_400_not_500():
    """Same as above: tail length not divisible by itemsize -> np.frombuffer
    ValueError -> 500; must be 400."""
    ctx = SimpleNamespace(
        binary_data={"x": memoryview(b"\x00" * 7)},  # 7 is not a multiple of 4
        request={
            "inputs": [
                {
                    "name": "x",
                    "shape": [1],
                    "datatype": "FP32",
                    "parameters": {"binary_data_size": 7},
                }
            ]
        },
    )
    with pytest.raises(HTTPException):  # a ValueError must not escape as a 500
        parse_inputs(ctx)


def test_audit_parse_inputs_supports_bytes_datatype():
    """Missing feature: BYTES is a valid KServe datatype (the main channel for
    text tensors; each element is a 4B LE length prefix). The Rust response
    side supports BYTES in encode_value (kserve.rs), but the request-side
    helper returns 400 'unsupported datatype' — asymmetric, so text models
    cannot use parse_inputs."""
    tail = b"\x04\x00\x00\x00test"
    ctx = SimpleNamespace(
        binary_data={"prompt": memoryview(tail)},
        request={
            "inputs": [
                {
                    "name": "prompt",
                    "shape": [1],
                    "datatype": "BYTES",
                    "parameters": {"binary_data_size": 8},
                }
            ]
        },
    )
    out = parse_inputs(ctx)  # BYTES must be decoded, not rejected with 400
    assert list(out["prompt"]) == [b"test"]


def test_audit_split_binary_inputs_structural_garbage_raises_400():
    """Robustness (defensive intent): gRPC/custom paths can bring structural
    garbage — a non-dict JSON head or non-dict parameters (the HTTP edge is
    already rejected with 400 by Rust serde). request.get / params.get hit a
    list -> AttributeError -> 500."""
    with pytest.raises(HTTPException):  # an AttributeError must not escape as a 500
        _split_binary_inputs(["not-a-dict"], memoryview(b""))
    with pytest.raises(HTTPException):  # an AttributeError must not escape as a 500
        _split_binary_inputs(
            {"inputs": [{"name": "a", "datatype": "FP32", "parameters": [1]}]},
            memoryview(b""),
        )


def test_audit_cli_profile_flag_kept_as_deprecated_alias(tmp_path):
    """CLI compatibility: --profile shipped in 0.8.3;
    renaming it to --interop without keeping an alias breaks old scripts
    with argparse exit 2. During the transition --profile should keep
    parsing as a deprecated alias (exit code != 2 = accepted at the
    argument level)."""
    from lite_server.cli import main

    try:
        main(["analyze", "--model", "m", "--model-repo", str(tmp_path),
              "--profile", "kserve-v2"])
    except SystemExit as e:
        assert e.code != 2, (
            "--profile must remain a deprecated alias, not argparse exit 2 "
            "(shipped in 0.8.3, removed without deprecation window)"
        )
    except Exception:
        pass  # an analyze error on an empty repo is fine — argument parsing accepted --profile
