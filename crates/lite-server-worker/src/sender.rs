//! Model-controlled streams: decoupled 1:N and bidi sessions.

use bytes::Bytes;
use tokio::sync::mpsc;

use crate::context::Cancellation;
use crate::error::BackendError;
use crate::wire::{InboundPayload, RequestMeta};

/// Stable sequence identity for continuous batching.
#[derive(Clone, Copy, Debug, Default, Eq, Hash, PartialEq)]
pub struct SequenceId(pub u64);

/// One in-flight sequence handed back to `Backend::step`.
#[derive(Debug)]
pub struct ActiveSequence<Input> {
    pub id: SequenceId,
    pub input: Input,
}

/// Sender handed to `Backend::predict_decoupled`.
///
/// The runtime owns the bounded channel; `send().await` provides backpressure
/// and a cancelled stream makes further sends fail.
#[derive(Debug)]
pub struct DecoupledSender<O> {
    tx: mpsc::Sender<O>,
    cancellation: Cancellation,
}

impl<O> DecoupledSender<O> {
    pub fn new(tx: mpsc::Sender<O>, cancellation: Cancellation) -> Self {
        Self { tx, cancellation }
    }

    pub async fn send(&self, output: O) -> Result<(), BackendError> {
        if self.cancellation.is_cancelled() {
            return Err(BackendError::invalid_request("stream cancelled"));
        }
        self.tx
            .send(output)
            .await
            .map_err(|_| BackendError::invalid_request("stream closed by runtime"))
    }

    /// Closing is the runtime's job: it drops the receiver when the handler
    /// returns. The SDK-level call is a no-op so the model does not need to
    /// distinguish "done" from "dropped".
    pub async fn close(&self) -> Result<(), BackendError> {
        Ok(())
    }

    pub fn cancel(&self) {
        self.cancellation.cancel();
    }

    pub fn is_cancelled(&self) -> bool {
        self.cancellation.is_cancelled()
    }
}

/// Opening frame of a bidi session.
#[derive(Clone, Debug, PartialEq)]
pub struct BidiOpen {
    pub meta: RequestMeta,
    pub payload: InboundPayload,
}

/// One client chunk in a bidi session.
#[derive(Clone, Debug, PartialEq)]
pub struct BidiChunk {
    pub data: Bytes,
}

/// Sender handed to a [`BidiSession`].
#[derive(Debug)]
pub struct BidiSender<O> {
    tx: mpsc::Sender<O>,
    cancellation: Cancellation,
}

impl<O> BidiSender<O> {
    pub fn new(tx: mpsc::Sender<O>, cancellation: Cancellation) -> Self {
        Self { tx, cancellation }
    }

    pub async fn send(&self, output: O) -> Result<(), BackendError> {
        if self.cancellation.is_cancelled() {
            return Err(BackendError::invalid_request("session cancelled"));
        }
        self.tx
            .send(output)
            .await
            .map_err(|_| BackendError::invalid_request("session closed by runtime"))
    }

    pub async fn close(&self) -> Result<(), BackendError> {
        Ok(())
    }

    pub async fn error(&self, error: BackendError) -> Result<(), BackendError> {
        Err(error)
    }
}

/// One session per bidi connection.
#[async_trait::async_trait]
pub trait BidiSession<O: Send + 'static>: Send {
    async fn on_open(
        &mut self,
        _initial: BidiOpen,
        _out: &BidiSender<O>,
    ) -> Result<(), BackendError> {
        Ok(())
    }

    async fn on_chunk(&mut self, chunk: BidiChunk, out: &BidiSender<O>)
        -> Result<(), BackendError>;

    async fn on_close(&mut self, _out: &BidiSender<O>) -> Result<(), BackendError> {
        Ok(())
    }
}
