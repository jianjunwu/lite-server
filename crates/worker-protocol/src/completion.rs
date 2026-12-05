//! Typed OpenAI text-completion contract shared by the core and backend SDKs.
//!
//! The server owns validation and the wire shapes (`text_completion` and its
//! SSE chunk); the backend receives a validated request and returns a
//! completion or a stream of chunks.

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use crate::chat::{ChatUsage, StreamOptions};

/// A validated `/v1/completions` request.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct CompletionRequest {
    #[serde(default)]
    pub model: Option<String>,
    /// String or array prompt; the backend owns prompt semantics.
    #[serde(default)]
    pub prompt: Value,
    #[serde(default)]
    pub stream: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stream_options: Option<StreamOptions>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_tokens: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub temperature: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub top_p: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stop: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub seed: Option<i64>,
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

/// One completed choice of a text completion.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CompletionChoice {
    pub index: u32,
    pub text: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub finish_reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub logprobs: Option<Value>,
}

/// A complete (non-streamed) text completion.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CompletionResponse {
    pub id: String,
    #[serde(default = "default_object")]
    pub object: String,
    pub created: u64,
    pub model: String,
    #[serde(default)]
    pub choices: Vec<CompletionChoice>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub usage: Option<ChatUsage>,
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

/// One SSE chunk of a streamed text completion.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CompletionChunk {
    pub id: String,
    #[serde(default = "default_object")]
    pub object: String,
    pub created: u64,
    pub model: String,
    #[serde(default)]
    pub choices: Vec<CompletionChoice>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub usage: Option<ChatUsage>,
}

fn default_object() -> String {
    "text_completion".to_string()
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn request_preserves_passthrough_fields() {
        let body = json!({
            "model": "echo",
            "prompt": "hello",
            "max_tokens": 8,
            "logprobs": 2,
            "suffix": "!"
        });
        let request: CompletionRequest = serde_json::from_value(body.clone()).unwrap();
        assert_eq!(request.prompt, json!("hello"));
        assert_eq!(request.max_tokens, Some(8));
        let roundtrip = serde_json::to_value(&request).unwrap();
        assert_eq!(roundtrip["logprobs"], 2);
        assert_eq!(roundtrip["suffix"], "!");
    }

    #[test]
    fn request_keeps_max_completion_tokens_in_extra() {
        // The completions contract has no alias: Python's CompletionRequest
        // only reads max_tokens, so the newer spelling rides extra untouched.
        let body = json!({"model": "m", "prompt": "hi", "max_completion_tokens": 4});
        let request: CompletionRequest = serde_json::from_value(body).unwrap();
        assert_eq!(request.max_tokens, None);
        assert_eq!(request.extra["max_completion_tokens"], 4);
        let wire = serde_json::to_value(&request).unwrap();
        assert_eq!(wire["max_completion_tokens"], 4);
        assert!(wire.get("max_tokens").is_none());
    }

    #[test]
    fn request_stop_passes_through_any_json() {
        // Python types the completions stop as Any, so the Rust field stays a
        // raw value rather than narrowing to the chat string-or-list shape.
        let body = json!({"model": "m", "prompt": "hi", "stop": ["a", "b"]});
        let request: CompletionRequest = serde_json::from_value(body).unwrap();
        assert_eq!(request.stop, Some(json!(["a", "b"])));
        assert!(!request.extra.contains_key("stop"));
        let wire = serde_json::to_value(&request).unwrap();
        assert_eq!(wire["stop"], json!(["a", "b"]));
    }

    #[test]
    fn response_and_chunk_use_the_text_completion_object() {
        let response = CompletionResponse {
            id: "cmpl-1".to_string(),
            object: default_object(),
            created: 1,
            model: "echo".to_string(),
            choices: vec![CompletionChoice {
                index: 0,
                text: "hi".to_string(),
                finish_reason: Some("stop".to_string()),
                logprobs: None,
            }],
            usage: Some(ChatUsage::new(1, 2)),
            extra: Map::new(),
        };
        let value = serde_json::to_value(&response).unwrap();
        assert_eq!(value["object"], "text_completion");
        assert_eq!(value["choices"][0]["text"], "hi");
        assert_eq!(value["usage"]["total_tokens"], 3);

        let chunk = CompletionChunk {
            id: "cmpl-1".to_string(),
            object: default_object(),
            created: 1,
            model: "echo".to_string(),
            choices: vec![CompletionChoice {
                index: 0,
                text: "h".to_string(),
                finish_reason: None,
                logprobs: None,
            }],
            usage: None,
        };
        assert_eq!(
            serde_json::to_value(&chunk).unwrap()["object"],
            "text_completion"
        );
    }
}
