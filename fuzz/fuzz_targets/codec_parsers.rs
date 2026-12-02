//! Feed untrusted request bytes to every client-protocol parser.
//!
//! The parsers must reject malformed input without panicking; a panic here is
//! a worker-visible crash on the request path.

#![no_main]

use client_protocol::ProtocolCodec;
use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    let headers = client_protocol::ProtocolHeaders::default();
    let _ = codec_openai::parse_chat_request(data);
    let _ = codec_openai::parse_completion_request(data);
    let _ = codec_openai::parse_embedding_request(data);
    let _ = codec_kserve::KSERVE_CODEC.detect_body(data);
    let _ = codec_kserve::triton_binary_tail_sum(data);
    let _ = codec_native::NATIVE_CODEC.detect(
        "/v2/models/echo/infer",
        &headers,
        data,
    );
});
