//! Typed OpenAI chat contract shared by the core and backend SDKs.
//!
//! The server owns validation, SSE framing, `[DONE]`, usage formatting, and
//! error envelopes; a backend receives these values and returns a completion
//! or a stream of chunks. The core's boundary IR re-exports these types so the
//! wire contract is defined once.

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

/// One chat message.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ChatMessage {
    pub role: String,
    #[serde(default)]
    pub content: Value,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tool_calls: Option<Vec<Value>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tool_call_id: Option<String>,
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

/// `stream_options` as accepted on a chat request.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct StreamOptions {
    #[serde(default)]
    pub include_usage: bool,
}

/// `stop` as accepted on a chat request: one sequence or a list of them.
///
/// The untagged shape preserves the wire form, so a single string serializes
/// back as a string and a list as a list.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum StopSequences {
    Single(String),
    Multiple(Vec<String>),
}

/// A validated chat completion request.
///
/// The top-level fields the server validates are typed; everything else is
/// passed through in `extra` so a backend still receives non-semantic fields
/// (tools, response_format, logprobs, ...).
#[derive(Debug, Clone, Default, PartialEq, Serialize)]
pub struct ChatRequest {
    #[serde(default)]
    pub model: Option<String>,
    #[serde(default)]
    pub messages: Vec<ChatMessage>,
    #[serde(default)]
    pub stream: bool,
    #[serde(default)]
    pub stream_options: Option<StreamOptions>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub temperature: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub top_p: Option<f64>,
    /// The canonical token limit. `max_completion_tokens` is accepted as an
    /// alias on the wire (see the manual `Deserialize` impl) but is never
    /// serialized, so the two spellings cannot duplicate.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_tokens: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stop: Option<StopSequences>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub seed: Option<i64>,
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

/// Deserialization shadow for [`ChatRequest`].
///
/// `max_tokens` and `max_completion_tokens` are captured as raw values so the
/// merge below can follow the Python contract exactly: key presence, not the
/// value, decides which spelling wins, and the alias never reaches `extra`.
#[derive(Deserialize)]
struct ChatRequestWire {
    #[serde(default)]
    model: Option<String>,
    #[serde(default)]
    messages: Vec<ChatMessage>,
    #[serde(default)]
    stream: bool,
    #[serde(default)]
    stream_options: Option<StreamOptions>,
    #[serde(default)]
    temperature: Option<f64>,
    #[serde(default)]
    top_p: Option<f64>,
    // `Option<Value>` alone collapses JSON null into None, losing key
    // presence; the custom hook keeps a present null distinguishable from an
    // absent key so the merge below can mirror Python's dict.get semantics.
    #[serde(default, deserialize_with = "deserialize_present_value")]
    max_tokens: Option<Value>,
    #[serde(default, deserialize_with = "deserialize_present_value")]
    max_completion_tokens: Option<Value>,
    #[serde(default)]
    stop: Option<StopSequences>,
    #[serde(default)]
    seed: Option<i64>,
    #[serde(flatten)]
    extra: Map<String, Value>,
}

fn deserialize_present_value<'de, D>(deserializer: D) -> Result<Option<Value>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    Value::deserialize(deserializer).map(Some)
}

fn parse_token_limit<E: serde::de::Error>(field: &str, value: &Value) -> Result<Option<u32>, E> {
    match value {
        Value::Null => Ok(None),
        Value::Number(number) => number
            .as_u64()
            .and_then(|tokens| u32::try_from(tokens).ok())
            .map(Some)
            .ok_or_else(|| E::custom(format!("{field} must be a non-negative integer"))),
        _ => Err(E::custom(format!("{field} must be a non-negative integer"))),
    }
}

impl<'de> Deserialize<'de> for ChatRequest {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let wire = ChatRequestWire::deserialize(deserializer)?;
        // Mirrors `ChatRequest.from_wire` in python/lite_server/chat.py:
        // `value.get("max_tokens", value.get("max_completion_tokens"))`. A
        // present `max_tokens` key wins even when its value is null; the alias
        // only applies when the older key is absent.
        let max_tokens = match wire.max_tokens {
            Some(value) => parse_token_limit("max_tokens", &value)?,
            None => match wire.max_completion_tokens {
                Some(value) => parse_token_limit("max_completion_tokens", &value)?,
                None => None,
            },
        };
        Ok(ChatRequest {
            model: wire.model,
            messages: wire.messages,
            stream: wire.stream,
            stream_options: wire.stream_options,
            temperature: wire.temperature,
            top_p: wire.top_p,
            max_tokens,
            stop: wire.stop,
            seed: wire.seed,
            extra: wire.extra,
        })
    }
}

/// Token accounting reported by the backend; the server never fabricates it.
///
/// Providers extend usage with detail maps such as `prompt_tokens_details`
/// and `completion_tokens_details`; those ride [`Self::extra`] so the typed
/// stream does not drop them.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct ChatUsage {
    pub prompt_tokens: u32,
    pub completion_tokens: u32,
    pub total_tokens: u32,
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl ChatUsage {
    pub fn new(prompt_tokens: u32, completion_tokens: u32) -> Self {
        Self {
            prompt_tokens,
            completion_tokens,
            // The wire fields are u32; a backend reporting extreme counts must
            // not panic the typed usage chunk. Saturate instead.
            total_tokens: prompt_tokens.saturating_add(completion_tokens),
            extra: Map::new(),
        }
    }
}

/// One completed choice of a chat response.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ChatChoice {
    pub index: u32,
    pub message: ChatMessage,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub finish_reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub logprobs: Option<Value>,
}

/// A complete (non-streamed) chat completion.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ChatResponse {
    pub id: String,
    #[serde(default = "default_object")]
    pub object: String,
    pub created: u64,
    pub model: String,
    #[serde(default)]
    pub choices: Vec<ChatChoice>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub usage: Option<ChatUsage>,
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

fn default_object() -> String {
    "chat.completion".to_string()
}

/// Incremental content of one streamed chunk.
///
/// Providers add delta fields the base contract does not type (`reasoning_content`,
/// `refusal`, `audio`, ...); they ride [`Self::extra`] so a typed stream keeps
/// them instead of silently dropping them.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct ChatDelta {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub role: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub content: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tool_calls: Option<Vec<Value>>,
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

/// One streamed choice.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct ChatChunkChoice {
    pub index: u32,
    pub delta: ChatDelta,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub finish_reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub logprobs: Option<Value>,
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

/// One SSE chunk of a streamed completion.
///
/// `usage` is set on the usage-only chunk that follows the finish chunk when
/// the request asked for `stream_options.include_usage`. Top-level vendor
/// fields (`system_fingerprint`, ...) ride [`Self::extra`].
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ChatChunk {
    pub id: String,
    #[serde(default = "default_chunk_object")]
    pub object: String,
    pub created: u64,
    pub model: String,
    #[serde(default)]
    pub choices: Vec<ChatChunkChoice>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub usage: Option<ChatUsage>,
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

fn default_chunk_object() -> String {
    "chat.completion.chunk".to_string()
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn request_preserves_passthrough_fields() {
        let body = json!({
            "model": "echo",
            "stream": true,
            "messages": [{"role": "user", "content": "hi"}],
            "temperature": 0.2,
            "tools": [{"type": "function"}]
        });
        let request: ChatRequest = serde_json::from_value(body.clone()).unwrap();
        assert_eq!(request.model.as_deref(), Some("echo"));
        assert!(request.stream);
        assert_eq!(request.messages[0].role, "user");
        assert_eq!(request.temperature, Some(0.2));

        let roundtrip = serde_json::to_value(&request).unwrap();
        assert_eq!(roundtrip["tools"], body["tools"]);
        assert_eq!(roundtrip["messages"][0]["content"], "hi");
        assert_eq!(roundtrip["temperature"], 0.2);
    }

    #[test]
    fn request_accepts_stop_as_string_or_list() {
        let single: ChatRequest = serde_json::from_value(json!({
            "model": "echo",
            "messages": [],
            "stop": "\n"
        }))
        .unwrap();
        assert_eq!(single.stop, Some(StopSequences::Single("\n".to_string())));
        assert!(
            !single.extra.contains_key("stop"),
            "stop is typed, not passthrough"
        );
        assert_eq!(serde_json::to_value(&single).unwrap()["stop"], json!("\n"));

        let many: ChatRequest = serde_json::from_value(json!({
            "model": "echo",
            "messages": [],
            "stop": ["\n", "END"]
        }))
        .unwrap();
        assert_eq!(
            many.stop,
            Some(StopSequences::Multiple(vec![
                "\n".to_string(),
                "END".to_string()
            ]))
        );
        assert_eq!(
            serde_json::to_value(&many).unwrap()["stop"],
            json!(["\n", "END"])
        );
    }

    #[test]
    fn max_completion_tokens_is_an_alias_for_max_tokens() {
        let alias_only: ChatRequest = serde_json::from_value(json!({
            "model": "m",
            "max_completion_tokens": 16
        }))
        .unwrap();
        assert_eq!(alias_only.max_tokens, Some(16));

        // The Python contract resolves the pair with dict.get default
        // semantics: a present `max_tokens` key wins over the newer alias.
        let both: ChatRequest = serde_json::from_value(json!({
            "model": "m",
            "max_tokens": 4,
            "max_completion_tokens": 16
        }))
        .unwrap();
        assert_eq!(both.max_tokens, Some(4));

        // Key presence, not value, decides: an explicit null still wins.
        let null_wins: ChatRequest = serde_json::from_value(json!({
            "model": "m",
            "max_tokens": null,
            "max_completion_tokens": 16
        }))
        .unwrap();
        assert_eq!(null_wins.max_tokens, None);

        for request in [&alias_only, &both, &null_wins] {
            assert!(!request.extra.contains_key("max_tokens"));
            assert!(!request.extra.contains_key("max_completion_tokens"));
        }

        // Serialization canonicalizes to the older spelling exactly once.
        let wire = serde_json::to_value(&alias_only).unwrap();
        assert_eq!(wire["max_tokens"], 16);
        assert!(wire.get("max_completion_tokens").is_none());
    }

    #[test]
    fn absent_token_limits_stay_absent() {
        let request: ChatRequest =
            serde_json::from_value(json!({"model": "m", "messages": []})).unwrap();
        assert_eq!(request.max_tokens, None);
        let wire = serde_json::to_value(&request).unwrap();
        assert!(wire.get("max_tokens").is_none());
        assert!(wire.get("max_completion_tokens").is_none());
    }

    #[test]
    fn usage_total_is_derived() {
        assert_eq!(
            ChatUsage::new(3, 5),
            ChatUsage {
                prompt_tokens: 3,
                completion_tokens: 5,
                total_tokens: 8,
                extra: Map::new(),
            }
        );
        assert!(ChatUsage::new(1, 2).extra.is_empty());
    }

    #[test]
    fn usage_total_saturates_instead_of_panicking() {
        assert_eq!(ChatUsage::new(u32::MAX, 1).total_tokens, u32::MAX);
        assert_eq!(ChatUsage::new(1, u32::MAX).total_tokens, u32::MAX);
        assert_eq!(ChatUsage::new(u32::MAX, u32::MAX).total_tokens, u32::MAX);
        // Serializing the saturated chunk must not panic either.
        let value = serde_json::to_value(ChatUsage::new(u32::MAX, u32::MAX)).unwrap();
        assert_eq!(value["total_tokens"], u32::MAX);
    }

    #[test]
    fn delta_round_trip_preserves_vendor_extension_fields() {
        let wire = json!({
            "role": "assistant",
            "content": "hello",
            "reasoning_content": "because",
            "refusal": null,
            "audio": {"id": "a1"}
        });
        let delta: ChatDelta = serde_json::from_value(wire).unwrap();
        assert_eq!(delta.role.as_deref(), Some("assistant"));
        assert_eq!(delta.content.as_deref(), Some("hello"));
        assert_eq!(delta.extra["reasoning_content"], json!("because"));
        assert_eq!(delta.extra["refusal"], Value::Null);
        assert_eq!(delta.extra["audio"]["id"], json!("a1"));

        let roundtrip = serde_json::to_value(&delta).unwrap();
        assert_eq!(roundtrip["reasoning_content"], json!("because"));
        assert!(roundtrip["refusal"].is_null());
        assert_eq!(roundtrip["audio"]["id"], json!("a1"));
        // The typed fields still serialize alongside the passthrough map.
        assert_eq!(roundtrip["role"], json!("assistant"));
        assert_eq!(roundtrip["content"], json!("hello"));
    }

    #[test]
    fn usage_round_trip_preserves_token_detail_fields() {
        let wire = json!({
            "prompt_tokens": 3,
            "completion_tokens": 5,
            "total_tokens": 8,
            "prompt_tokens_details": {"cached_tokens": 2},
            "completion_tokens_details": {"reasoning_tokens": 4}
        });
        let usage: ChatUsage = serde_json::from_value(wire).unwrap();
        assert_eq!(usage.prompt_tokens, 3);
        assert_eq!(usage.completion_tokens, 5);
        assert_eq!(usage.total_tokens, 8);
        assert_eq!(
            usage.extra["prompt_tokens_details"]["cached_tokens"],
            json!(2)
        );

        let roundtrip = serde_json::to_value(&usage).unwrap();
        assert_eq!(
            roundtrip["prompt_tokens_details"]["cached_tokens"],
            json!(2)
        );
        assert_eq!(
            roundtrip["completion_tokens_details"]["reasoning_tokens"],
            json!(4)
        );
        assert_eq!(roundtrip["prompt_tokens"], json!(3));
        assert_eq!(roundtrip["total_tokens"], json!(8));
    }

    #[test]
    fn chunk_round_trip_preserves_unknown_fields_at_every_level() {
        let wire = json!({
            "id": "c1",
            "object": "chat.completion.chunk",
            "created": 1,
            "model": "m",
            "system_fingerprint": "fp_123",
            "choices": [{
                "index": 0,
                "delta": {"content": "hi", "reasoning_content": "why"},
                "finish_reason": "stop",
                "service_tier": "default"
            }],
            "usage": {
                "prompt_tokens": 1,
                "completion_tokens": 2,
                "total_tokens": 3,
                "prompt_tokens_details": {"cached_tokens": 1}
            }
        });
        let chunk: ChatChunk = serde_json::from_value(wire).unwrap();
        assert_eq!(chunk.extra["system_fingerprint"], json!("fp_123"));
        assert_eq!(chunk.choices[0].extra["service_tier"], json!("default"));
        assert_eq!(
            chunk.choices[0].delta.extra["reasoning_content"],
            json!("why")
        );
        assert_eq!(
            chunk.usage.as_ref().unwrap().extra["prompt_tokens_details"]["cached_tokens"],
            json!(1)
        );

        let roundtrip = serde_json::to_value(&chunk).unwrap();
        assert_eq!(roundtrip["system_fingerprint"], json!("fp_123"));
        assert_eq!(roundtrip["choices"][0]["service_tier"], json!("default"));
        assert_eq!(
            roundtrip["choices"][0]["delta"]["reasoning_content"],
            json!("why")
        );
        assert_eq!(
            roundtrip["usage"]["prompt_tokens_details"]["cached_tokens"],
            json!(1)
        );
    }

    #[test]
    fn chunk_defaults_the_object_name() {
        let chunk = ChatChunk {
            id: "c1".to_string(),
            object: default_chunk_object(),
            created: 1,
            model: "m".to_string(),
            choices: Vec::new(),
            usage: None,
            extra: Map::new(),
        };
        let value = serde_json::to_value(&chunk).unwrap();
        assert_eq!(value["object"], "chat.completion.chunk");
        assert!(value.get("usage").is_none());
    }
}
