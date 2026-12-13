//! Protocol envelope construction for inbound inference requests.

use super::{client_protocol, RequestBody};
use axum::http::HeaderMap;

/// Build the protocol envelope from the transport-classified body.
///
/// Native and KServe payloads stay byte-resident (the IR is a view, not a
/// copy). OpenAI bodies are decoded into the typed chat shape; richer OpenAI
/// endpoints keep non-semantic fields in `extra`. The Triton sequence
/// lifecycle flags are populated ONLY for the KServe protocol — native and
/// OpenAI envelopes always carry `None` there.
// allow: the envelope builder is the single assembly site for the codec
// inputs; the sequence flags ride along only on this KServe ingress.
#[allow(clippy::too_many_arguments)]
// `CanonicalError` is large because it carries the full client-facing detail;
// this path is cold (only rejections reach the Err branch).
#[allow(clippy::result_large_err)]
pub(crate) fn build_infer_envelope(
    registry: &crate::application::ir::CodecRegistry,
    protocol: crate::protocol::ApiProtocol,
    body: &RequestBody,
    headers: &HeaderMap,
    path: &str,
    model: &str,
    version: &str,
    sequence_start: Option<bool>,
    sequence_end: Option<bool>,
) -> Result<crate::application::ir::InferEnvelope, crate::protocol::CanonicalError> {
    use crate::application::ir::{
        ChatRequest, ClientProtocol, EnvelopeMeta, EnvelopePayload, InferEnvelope, KserveEnvelope,
        NativeEnvelope, ProtocolHeaders,
    };
    let protocol = client_protocol(protocol);
    let (sequence_start, sequence_end) = match protocol {
        ClientProtocol::Kserve => (sequence_start, sequence_end),
        _ => (None, None),
    };
    let meta = EnvelopeMeta {
        path: path.to_string(),
        protocol,
        model: Some(model.to_string()),
        version: Some(version.to_string()),
        stream: false,
        deadline_unix_ns: None,
        headers: ProtocolHeaders::new(headers.iter().filter_map(|(name, value)| {
            value
                .to_str()
                .ok()
                .map(|v| (name.as_str().to_string(), v.to_string()))
        })),
        sequence_start,
        sequence_end,
    };
    // The registry owns decode for every registered protocol. A decode
    // rejection is a client error and must surface as one; the transport
    // fallback below exists only for an unregistered protocol (unit tests and
    // future codecs), never to paper over a registered codec's verdict.
    if let Some(codec) = registry.get(protocol) {
        return codec.decode(body.bytes(), meta);
    }
    let payload = match protocol {
        ClientProtocol::Native => EnvelopePayload::Native(NativeEnvelope {
            payload: body.bytes(),
            content_type: body.content_type(),
        }),
        ClientProtocol::Kserve => {
            let bytes = body.bytes();
            let tail = body.json_head_len().map(|head_len| bytes.slice(head_len..));
            EnvelopePayload::Kserve(KserveEnvelope {
                head: match body.json_head_len() {
                    Some(head_len) => bytes.slice(..head_len),
                    None => bytes,
                },
                tail,
            })
        }
        ClientProtocol::OpenAi => {
            let bytes = body.bytes();
            if meta.path.ends_with("chat/completions") {
                EnvelopePayload::OpenAiChat(
                    serde_json::from_slice::<ChatRequest>(&bytes).unwrap_or_default(),
                )
            } else if meta.path.ends_with("/completions") {
                EnvelopePayload::OpenAiCompletion(
                    serde_json::from_slice(&bytes).unwrap_or_default(),
                )
            } else if meta.path.ends_with("/embeddings") {
                EnvelopePayload::OpenAiEmbedding(serde_json::from_slice(&bytes).unwrap_or_default())
            } else {
                EnvelopePayload::OpenAiChat(ChatRequest::default())
            }
        }
    };
    Ok(InferEnvelope::new(meta, payload))
}
