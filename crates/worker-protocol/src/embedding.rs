//! Typed OpenAI embedding contract shared by the core and backend SDKs.
//!
//! The server owns validation and the list wire shape; the backend returns the
//! embedding vectors and its token accounting.

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

/// A validated `/v1/embeddings` request.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct EmbeddingRequest {
    #[serde(default)]
    pub model: Option<String>,
    /// String or array input; the backend owns tokenization.
    #[serde(default)]
    pub input: Value,
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

/// One embedding vector.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct EmbeddingObject {
    #[serde(default = "default_object")]
    pub object: String,
    pub index: u32,
    /// Float array or provider-encoded value (for example base64).
    pub embedding: Value,
}

/// A complete embedding response.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct EmbeddingResponse {
    #[serde(default = "default_list")]
    pub object: String,
    #[serde(default)]
    pub data: Vec<EmbeddingObject>,
    pub model: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub usage: Option<EmbeddingUsage>,
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

/// Token accounting reported by the backend (never fabricated).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct EmbeddingUsage {
    pub prompt_tokens: u32,
    pub total_tokens: u32,
}

fn default_object() -> String {
    "embedding".to_string()
}

fn default_list() -> String {
    "list".to_string()
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn request_preserves_passthrough_fields() {
        let body = json!({
            "model": "echo",
            "input": ["a", "b"],
            "encoding_format": "float"
        });
        let request: EmbeddingRequest = serde_json::from_value(body.clone()).unwrap();
        assert_eq!(request.input, json!(["a", "b"]));
        let roundtrip = serde_json::to_value(&request).unwrap();
        assert_eq!(roundtrip["encoding_format"], "float");
    }

    #[test]
    fn response_is_the_openai_list_shape() {
        let response = EmbeddingResponse {
            object: default_list(),
            data: vec![EmbeddingObject {
                object: default_object(),
                index: 0,
                embedding: json!([0.1, 0.2]),
            }],
            model: "echo".to_string(),
            usage: Some(EmbeddingUsage {
                prompt_tokens: 3,
                total_tokens: 3,
            }),
            extra: Map::new(),
        };
        let value = serde_json::to_value(&response).unwrap();
        assert_eq!(value["object"], "list");
        assert_eq!(value["data"][0]["object"], "embedding");
        assert_eq!(value["data"][0]["embedding"], json!([0.1, 0.2]));
        assert_eq!(value["usage"]["prompt_tokens"], 3);
    }
}
