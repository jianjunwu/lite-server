//! Scripted OpenAI backend driven by a parity fixture.

use futures::stream::BoxStream;
use futures::FutureExt;
use lite_server_worker::chat::{ChatBackend, OpenAiFuture};
use lite_server_worker::{BackendError, RequestContext};
use serde_json::Value;
use worker_protocol::{
    ChatChunk, ChatRequest, ChatResponse, CompletionChunk, CompletionRequest, CompletionResponse,
    EmbeddingRequest, EmbeddingResponse, OpenAiCapabilities,
};

use crate::fixture::Fixture;

/// A backend adapter that answers from one fixture's expected output.
pub struct ScriptedOpenAiBackend {
    fixture: Fixture,
}

impl ScriptedOpenAiBackend {
    pub fn new(fixture: Fixture) -> Self {
        Self { fixture }
    }

    pub fn fixture(&self) -> &Fixture {
        &self.fixture
    }

    /// The fixture's expected `chat.completion` response.
    ///
    /// # Errors
    /// Returns a `serde_json::Error` when the fixture's expected body does not
    /// deserialize into a [`ChatResponse`].
    pub fn expected_chat(&self) -> Result<ChatResponse, serde_json::Error> {
        let mut body = self.fixture.expect["body"].clone();
        body["id"] = Value::String("chatcmpl-fixture".to_string());
        body["created"] = Value::from(0);
        serde_json::from_value(body)
    }

    /// The fixture's expected `text_completion` response.
    ///
    /// # Errors
    /// Returns a `serde_json::Error` when the fixture's expected body does not
    /// deserialize into a [`CompletionResponse`].
    pub fn expected_completion(&self) -> Result<CompletionResponse, serde_json::Error> {
        let mut body = self.fixture.expect["body"].clone();
        body["id"] = Value::String("cmpl-fixture".to_string());
        body["created"] = Value::from(0);
        serde_json::from_value(body)
    }

    /// The fixture's expected embedding list.
    ///
    /// # Errors
    /// Returns a `serde_json::Error` when the fixture's expected body does not
    /// deserialize into an [`EmbeddingResponse`].
    pub fn expected_embeddings(&self) -> Result<EmbeddingResponse, serde_json::Error> {
        serde_json::from_value(self.fixture.expect["body"].clone())
    }

    /// The fixture's streamed chunks, in frame order.
    ///
    /// # Errors
    /// Returns a `serde_json::Error` when any expected frame does not
    /// deserialize into a [`ChatChunk`].
    pub fn expected_chunks(&self) -> Result<Vec<ChatChunk>, serde_json::Error> {
        let mut chunks = Vec::new();
        for frame in self.fixture.expect["frames"]
            .as_array()
            .cloned()
            .unwrap_or_default()
        {
            if frame.get("kind").is_some() {
                continue;
            }
            let mut frame = frame;
            frame["id"] = Value::String("chatcmpl-fixture".to_string());
            frame["object"] = Value::String("chat.completion.chunk".to_string());
            frame["created"] = Value::from(0);
            frame["model"] = self.fixture.request["body"]["model"].clone();
            chunks.push(serde_json::from_value(frame)?);
        }
        Ok(chunks)
    }
}

impl ChatBackend for ScriptedOpenAiBackend {
    fn chat_capabilities(&self) -> OpenAiCapabilities {
        let mut capabilities = OpenAiCapabilities::none();
        match self.fixture.capability.as_str() {
            "OPENAI.CHAT" => {
                capabilities.chat = true;
                capabilities.usage_reporting = true;
            }
            "OPENAI.STREAM" => {
                capabilities.stream = true;
                capabilities.usage_reporting = true;
            }
            "OPENAI.COMPLETIONS" => {
                capabilities.completions = true;
                capabilities.usage_reporting = true;
            }
            "OPENAI.EMBEDDINGS" => capabilities.embeddings = true,
            "OPENAI.TOOLS" => capabilities.tools = true,
            "OPENAI.STRUCTURED_OUTPUTS" => capabilities.structured_outputs = true,
            "OPENAI.LOGPROBS" => capabilities.logprobs = true,
            _ => {}
        }
        capabilities
    }

    fn chat<'a>(
        &'a self,
        _request: ChatRequest,
        _ctx: &'a RequestContext,
    ) -> OpenAiFuture<'a, ChatResponse> {
        let result = self
            .expected_chat()
            .map_err(|error| BackendError::internal(format!("fixture chat: {error}")));
        async move { result }.boxed()
    }

    fn chat_stream<'a>(
        &'a self,
        _request: ChatRequest,
        _ctx: &'a RequestContext,
    ) -> BoxStream<'a, Result<ChatChunk, BackendError>> {
        match self.expected_chunks() {
            Ok(chunks) => Box::pin(futures::stream::iter(chunks.into_iter().map(Ok))),
            Err(error) => Box::pin(futures::stream::once(async move {
                Err(BackendError::internal(format!(
                    "fixture chat stream: {error}"
                )))
            })),
        }
    }

    fn completion<'a>(
        &'a self,
        _request: CompletionRequest,
        _ctx: &'a RequestContext,
    ) -> OpenAiFuture<'a, CompletionResponse> {
        let result = self
            .expected_completion()
            .map_err(|error| BackendError::internal(format!("fixture completion: {error}")));
        async move { result }.boxed()
    }

    fn completion_stream<'a>(
        &'a self,
        _request: CompletionRequest,
        _ctx: &'a RequestContext,
    ) -> BoxStream<'a, Result<CompletionChunk, BackendError>> {
        Box::pin(futures::stream::once(async {
            Err(BackendError::not_implemented("fixture completion stream"))
        }))
    }

    fn embeddings<'a>(
        &'a self,
        _request: EmbeddingRequest,
        _ctx: &'a RequestContext,
    ) -> OpenAiFuture<'a, EmbeddingResponse> {
        let result = self
            .expected_embeddings()
            .map_err(|error| BackendError::internal(format!("fixture embedding: {error}")));
        async move { result }.boxed()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fixture(id: &str) -> Fixture {
        let directory = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("..")
            .join("..")
            .join("tests")
            .join("parity")
            .join("fixtures");
        crate::fixture::load_fixture(directory.join(format!("{id}.json"))).unwrap()
    }

    #[test]
    fn chat_fixture_projects_the_typed_response() {
        let backend = ScriptedOpenAiBackend::new(fixture("chat_completion"));
        let response = backend.expected_chat().unwrap();
        assert_eq!(response.object, "chat.completion");
        assert_eq!(response.choices[0].message.content, "hello");
        assert!(response.usage.is_some());
        assert!(backend.chat_capabilities().chat);
    }

    #[test]
    fn stream_fixture_projects_ordered_chunks() {
        let backend = ScriptedOpenAiBackend::new(fixture("chat_stream"));
        let chunks = backend.expected_chunks().unwrap();
        assert_eq!(chunks.len(), 3);
        assert_eq!(
            chunks[0].choices[0].delta.role.as_deref(),
            Some("assistant")
        );
        assert_eq!(chunks[2].choices[0].finish_reason.as_deref(), Some("stop"));
        assert!(backend.chat_capabilities().stream);
    }

    #[test]
    fn completion_and_embedding_fixtures_project() {
        let completion = ScriptedOpenAiBackend::new(fixture("completion_text"));
        assert_eq!(
            completion.expected_completion().unwrap().choices[0].text,
            " world"
        );
        let embedding = ScriptedOpenAiBackend::new(fixture("embedding_vector"));
        assert_eq!(embedding.expected_embeddings().unwrap().data.len(), 1);
    }
}
