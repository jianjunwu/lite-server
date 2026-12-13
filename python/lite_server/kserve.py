"""KServe V2 envelope helper.

`parse_inputs`: turn the memoryview in `ctx.binary_data` into an
`np.ndarray` **view** according to the JSON header datatype/shape
(zero-copy; BYTES parses to `list[bytes]`) — a wrapper for the
`np.frombuffer` pattern everyone hand-writes; `build_response`:
envelope construction (JSON data array + id echo).
The reference implementation for the analyzer `kserve-v2` profile's LS401
codec-symmetry check.

Depends on numpy (dev/benchmark extra, not core) — importing this module
requires numpy.
"""

from __future__ import annotations

import struct

import numpy as np

from lite_server.exceptions import HTTPException

# KServe datatype -> numpy dtype. BF16 has no native dtype; it is exposed
# as a uint16 view (the content is the bfloat16 bit pattern; conversion is
# up to the user).
_NP_DTYPE: dict[str, type[np.generic]] = {
    "BOOL": np.bool_,
    "INT8": np.int8,
    "UINT8": np.uint8,
    "INT16": np.int16,
    "UINT16": np.uint16,
    "INT32": np.int32,
    "UINT32": np.uint32,
    "INT64": np.int64,
    "UINT64": np.uint64,
    "FP16": np.float16,
    "FP32": np.float32,
    "FP64": np.float64,
    "BF16": np.uint16,  # bfloat16 bit-pattern view
}

_NP_DTYPE_INV: dict[np.dtype, str] = {
    np.dtype("bool"): "BOOL",
    np.dtype("int8"): "INT8",
    np.dtype("uint8"): "UINT8",
    np.dtype("int16"): "INT16",
    np.dtype("uint16"): "UINT16",
    np.dtype("int32"): "INT32",
    np.dtype("uint32"): "UINT32",
    np.dtype("int64"): "INT64",
    np.dtype("uint64"): "UINT64",
    np.dtype("float16"): "FP16",
    np.dtype("float32"): "FP32",
    np.dtype("float64"): "FP64",
}


def _decode_bytes_elements(mv: memoryview, name: str) -> list[bytes]:
    """BYTES datatype: each element is a 4B LE length prefix plus content
    (symmetric with the BYTES arm of `encode_value` on the Rust response
    side). Truncation/out-of-bounds -> 400."""
    out: list[bytes] = []
    offset = 0
    total = len(mv)
    while offset < total:
        if offset + 4 > total:
            raise HTTPException(
                400, f"input {name}: truncated BYTES length prefix",
                error_type="invalid_request_error", code="invalid_triton_binary_head",
            )
        (n,) = struct.unpack_from("<I", mv, offset)
        offset += 4
        if offset + n > total:
            raise HTTPException(
                400, f"input {name}: BYTES element overruns the binary block",
                error_type="invalid_request_error", code="invalid_triton_binary_head",
            )
        out.append(bytes(mv[offset:offset + n]))
        offset += n
    return out


def _declared_shape(inp: dict, name: str) -> list[int] | None:
    """The head's `shape` for an input, validated as an array of ints.

    The Triton head parser only deserialises
    name/data/parameters.binary_data_size, so shape and datatype arrive here
    verbatim; a non-int dimension (e.g. ["2"]) made reshape raise TypeError
    and escape as a 500."""
    shape = inp.get("shape")
    if shape is not None and (
        not isinstance(shape, list)
        or not all(isinstance(d, int) and not isinstance(d, bool) for d in shape)
    ):
        raise HTTPException(
            400, f"input {name}: shape must be an array of integers, got {shape!r}",
            error_type="invalid_request_error", code="invalid_triton_binary_head",
        )
    return shape


def parse_inputs(ctx) -> dict[str, np.ndarray | list[bytes]]:
    """`ctx.binary_data` (memoryview view) -> `{name: np.ndarray}` view
    (BYTES -> `list[bytes]`, symmetric with the Rust response side).

    Maps and reshapes according to the JSON header
    `inputs[].datatype/shape` — zero-copy (np.frombuffer accepts a
    memoryview directly). Non-Triton requests (`binary_data` is None) ->
    `{}`. Shape inconsistent with the data length / tail length not
    divisible by itemsize -> 400 (client input errors must not escape as
    500).
    """
    if ctx.binary_data is None:
        return {}
    head = ctx.request if isinstance(ctx.request, dict) else {}
    inputs = head.get("inputs") or []
    meta = {i.get("name"): i for i in inputs if isinstance(i, dict)}
    result: dict[str, np.ndarray | list[bytes]] = {}
    for name, mv in ctx.binary_data.items():
        inp = meta.get(name, {})
        datatype = inp.get("datatype")
        if datatype is None:
            raise HTTPException(
                400, f"input {name} is missing datatype in the JSON head",
                error_type="invalid_request_error", code="invalid_triton_binary_head",
            )
        if datatype == "BYTES":
            shape = _declared_shape(inp, name)
            elements = _decode_bytes_elements(mv, name)
            # BYTES carries no numpy dtype to reshape; validate the declared
            # element count explicitly so a shape-vs-count mismatch (which
            # would mislead a backend reshaping by shape) is a 400.
            if shape is not None:
                product = 1
                for dim in shape:
                    product *= dim
                if product != len(elements):
                    raise HTTPException(
                        400,
                        f"input {name} data does not match declared datatype/shape: "
                        f"shape {shape!r} implies {product} elements, got {len(elements)}",
                        error_type="invalid_request_error",
                        code="invalid_triton_binary_head",
                    )
            result[name] = elements
            continue
        dtype = _NP_DTYPE.get(datatype)
        if dtype is None:
            raise HTTPException(
                400, f"unsupported datatype {datatype!r} for input {name}",
                error_type="invalid_request_error", code="invalid_triton_binary_head",
            )
        shape = _declared_shape(inp, name)
        try:
            arr = np.frombuffer(mv, dtype=dtype)  # zero-copy view
            if shape is not None:
                arr = arr.reshape(shape)  # view
        except (ValueError, TypeError) as e:
            raise HTTPException(
                400, f"input {name} data does not match declared datatype/shape: {e}",
                error_type="invalid_request_error", code="invalid_triton_binary_head",
            ) from e
        result[name] = arr
    return result


def build_response(outputs: dict[str, np.ndarray], request_id: str | None = None) -> dict:
    """Build a KServe envelope dict: `{id?, outputs: [{name, shape,
    datatype, data}]}`.

    `data` is a row-major **flat** array (KServe spec: JSON data is 1-D and
    `shape` describes the dimensions — multi-dimensional nesting is
    rejected by the Rust response conversion layer); clients needing binary
    add the `binary_data_output` flag on the request side, and the server
    response conversion layer binarizes it.
    """
    out = []
    for name, arr in outputs.items():
        if not isinstance(arr, np.ndarray):
            arr = np.asarray(arr)
        datatype = _NP_DTYPE_INV.get(arr.dtype)
        if datatype is None:
            raise HTTPException(
                400, f"unsupported numpy dtype {arr.dtype} for output {name}",
                error_type="invalid_request_error", code="invalid_envelope",
            )
        out.append({
            "name": name,
            "shape": list(arr.shape),
            "datatype": datatype,
            "data": arr.flatten().tolist(),  # 1-D row-major; nesting yields 400
        })
    resp: dict = {"outputs": out}
    if request_id:
        resp["id"] = request_id
    return resp
