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

/// One event from a decoupled model to the runtime.
///
/// `Close` and `Error` are protocol signals, not payloads: the runtime emits
/// the terminal Done/Error frame when it sees them.
#[doc(hidden)]
pub enum DecoupledEvent<O> {
    Item(O),
    Close,
    Error(BackendError),
}

/// Sender handed to `Backend::predict_decoupled`.
///
/// The runtime owns the bounded channel; `send().await` provides backpressure
/// and a cancelled stream makes further sends fail. The sender is cloneable so
/// a model can hand it to a background task and return (the channel stays open
/// until `close()` or the server's idle reclaim).
#[derive(Debug)]
pub struct DecoupledSender<O> {
    tx: mpsc::Sender<DecoupledEvent<O>>,
    cancellation: Cancellation,
}

impl<O> Clone for DecoupledSender<O> {
    fn clone(&self) -> Self {
        Self {
            tx: self.tx.clone(),
            cancellation: self.cancellation.clone(),
        }
    }
}

impl<O> DecoupledSender<O> {
    #[doc(hidden)]
    #[must_use]
    pub fn new(tx: mpsc::Sender<DecoupledEvent<O>>, cancellation: Cancellation) -> Self {
        Self { tx, cancellation }
    }

    pub async fn send(&self, output: O) -> Result<(), BackendError> {
        if self.cancellation.is_cancelled() {
            return Err(BackendError::invalid_request("stream cancelled"));
        }
        self.tx
            .send(DecoupledEvent::Item(output))
            .await
            .map_err(|_| BackendError::invalid_request("stream closed by runtime"))
    }

    /// End the stream: the runtime emits the terminal Done frame after the
    /// chunks already sent.
    pub async fn close(&self) -> Result<(), BackendError> {
        if self.cancellation.is_cancelled() {
            return Err(BackendError::invalid_request("stream cancelled"));
        }
        self.tx
            .send(DecoupledEvent::Close)
            .await
            .map_err(|_| BackendError::invalid_request("stream closed by runtime"))
    }

    /// Fail the stream: the runtime emits an error frame and closes it.
    pub async fn error(&self, error: BackendError) -> Result<(), BackendError> {
        let _ = self.tx.send(DecoupledEvent::Error(error)).await;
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

/// Commands the runtime delivers to an open bidi session.
#[doc(hidden)]
pub enum BidiCommand {
    Chunk(BidiChunk),
    Close,
}

/// Sender handed to a [`BidiSession`].
#[derive(Debug)]
pub struct BidiSender<O> {
    tx: mpsc::Sender<O>,
    cancellation: Cancellation,
}

impl<O> Clone for BidiSender<O> {
    fn clone(&self) -> Self {
        Self {
            tx: self.tx.clone(),
            cancellation: self.cancellation.clone(),
        }
    }
}

impl<O> BidiSender<O> {
    #[doc(hidden)]
    #[must_use]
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
