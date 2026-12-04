//! Model-controlled streams: decoupled 1:N and bidi sessions.

use bytes::Bytes;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use tokio::sync::mpsc;

use crate::context::Cancellation;
use crate::error::BackendError;
use crate::wire::{InboundPayload, RequestMeta};

pub use ids::SequenceId;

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
///
/// # Cancel Safety
///
/// After the stream is cancelled, `send`/`close` fail fast without enqueueing;
/// items already queued may still be dropped by the runtime. `error` is
/// best-effort and always reports success. Dropping every clone closes the
/// channel; the runtime's terminal decision (Done/Error/cancel) is unaffected
/// by clones a background task forgot to drop.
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

    /// Queue one output chunk for the stream.
    ///
    /// # Errors
    ///
    /// `invalid_request` when the stream was cancelled before the send, or
    /// when the runtime already closed the channel (the stream is over and
    /// the item is dropped).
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
    ///
    /// # Errors
    ///
    /// `invalid_request` when the stream was cancelled before the close, or
    /// when the runtime already closed the channel (the close signal is
    /// dropped; the stream is over either way).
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
    ///
    /// # Errors
    ///
    /// Never fails in practice: delivery is best-effort, so a closed channel
    /// is ignored and `Ok` is returned. The `Result` is kept for symmetry
    /// with `send`/`close`.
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
    /// Original wire bytes, preserved verbatim regardless of the session's
    /// content type.
    pub data: Bytes,
    /// Structured view of `data` under the content type locked at open:
    /// [`InboundPayload::Json`] for a JSON session, [`InboundPayload::Raw`]
    /// otherwise. The runtime resolves it before `on_chunk`; chunks are
    /// never [`InboundPayload::TritonBinary`].
    pub payload: InboundPayload,
}

impl BidiChunk {
    /// A chunk as read off the wire, before the session's content-type
    /// dispatch: raw bytes.
    #[must_use]
    pub fn raw(data: Bytes) -> Self {
        Self {
            payload: InboundPayload::Raw {
                bytes: data.clone(),
                content_type: None,
            },
            data,
        }
    }
}

/// Commands the runtime delivers to an open bidi session.
#[doc(hidden)]
pub enum BidiCommand {
    Chunk(BidiChunk),
    Close,
}

/// One event from a bidi session to the runtime.
///
/// `Close` and `Error` are protocol signals, not payloads: the runtime emits
/// the terminal Done/Error frame when it sees them.
#[doc(hidden)]
pub enum BidiEvent<O> {
    Item {
        output: O,
        /// Whether the chunk counts toward the Done frame's
        /// `tokens_generated`. Chunks pushed during `on_open` ship on the
        /// wire but are not counted (Python counts on_chunk/on_close
        /// outputs only).
        counted: bool,
    },
    Close,
    Error(BackendError),
}

/// Sender handed to a [`BidiSession`].
///
/// # Cancel Safety
///
/// After the session is cancelled, `send`/`close` fail fast without
/// enqueueing; items already queued may still be dropped by the runtime.
/// `error` is best-effort and always reports success. Clones kept by the
/// model do NOT keep the session alive: the runtime drops the session and
/// its own sender on close/cancel and stops waiting for the channel, so a
/// forgotten clone can no longer wedge the session teardown.
#[derive(Debug)]
pub struct BidiSender<O> {
    tx: mpsc::Sender<BidiEvent<O>>,
    cancellation: Cancellation,
    counted: Arc<AtomicBool>,
}

impl<O> Clone for BidiSender<O> {
    fn clone(&self) -> Self {
        Self {
            tx: self.tx.clone(),
            cancellation: self.cancellation.clone(),
            counted: Arc::clone(&self.counted),
        }
    }
}

impl<O> BidiSender<O> {
    #[doc(hidden)]
    #[must_use]
    pub fn new(tx: mpsc::Sender<BidiEvent<O>>, cancellation: Cancellation) -> Self {
        Self {
            tx,
            cancellation,
            counted: Arc::new(AtomicBool::new(true)),
        }
    }

    /// Mark this sender's chunks as not counted toward `tokens_generated`;
    /// the runtime hands an uncounted sender to `on_open` only. The flag is
    /// shared with clones so counting can resume when the open phase ends.
    #[doc(hidden)]
    #[must_use]
    pub fn uncounted(self) -> Self {
        self.counted.store(false, Ordering::Relaxed);
        self
    }

    /// Count later outputs from this sender and every clone.
    #[doc(hidden)]
    pub fn count_tokens(&self) {
        self.counted.store(true, Ordering::Relaxed);
    }

    /// Queue one output chunk for the session.
    ///
    /// # Errors
    ///
    /// `invalid_request` when the session was cancelled before the send, or
    /// when the runtime already closed the channel (the session is over and
    /// the item is dropped).
    pub async fn send(&self, output: O) -> Result<(), BackendError> {
        if self.cancellation.is_cancelled() {
            return Err(BackendError::invalid_request("session cancelled"));
        }
        self.tx
            .send(BidiEvent::Item {
                output,
                counted: self.counted.load(Ordering::Relaxed),
            })
            .await
            .map_err(|_| BackendError::invalid_request("session closed by runtime"))
    }

    /// End the session: the runtime runs `on_close` once more and then emits
    /// the terminal Done frame after the chunks already sent.
    ///
    /// # Errors
    ///
    /// `invalid_request` when the session was cancelled before the close, or
    /// when the runtime already closed the channel (the close signal is
    /// dropped; the session is over either way).
    pub async fn close(&self) -> Result<(), BackendError> {
        if self.cancellation.is_cancelled() {
            return Err(BackendError::invalid_request("session cancelled"));
        }
        self.tx
            .send(BidiEvent::Close)
            .await
            .map_err(|_| BackendError::invalid_request("session closed by runtime"))
    }

    /// Fail the session: the runtime emits an error frame and closes it.
    ///
    /// # Errors
    ///
    /// Never fails in practice: delivery is best-effort, so a closed channel
    /// is ignored and `Ok` is returned. The `Result` is kept for symmetry
    /// with `send`/`close`.
    pub async fn error(&self, error: BackendError) -> Result<(), BackendError> {
        let _ = self.tx.send(BidiEvent::Error(error)).await;
        Ok(())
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

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn bidi_send_wraps_items_and_close_sends_the_close_signal() {
        let (tx, mut rx) = mpsc::channel(4);
        let sender = BidiSender::new(tx, Cancellation::default());
        sender.send(7u8).await.unwrap();
        sender.close().await.unwrap();
        assert!(matches!(
            rx.recv().await,
            Some(BidiEvent::Item {
                output: 7,
                counted: true
            })
        ));
        assert!(matches!(rx.recv().await, Some(BidiEvent::Close)));
    }

    #[tokio::test]
    async fn bidi_uncounted_sender_marks_its_items() {
        let (tx, mut rx) = mpsc::channel(4);
        let sender = BidiSender::new(tx, Cancellation::default()).uncounted();
        sender.send(7u8).await.unwrap();
        assert!(matches!(
            rx.recv().await,
            Some(BidiEvent::Item {
                output: 7,
                counted: false
            })
        ));

        let retained = sender.clone();
        sender.count_tokens();
        retained.send(8u8).await.unwrap();
        assert!(matches!(
            rx.recv().await,
            Some(BidiEvent::Item {
                output: 8,
                counted: true
            })
        ));
    }

    #[tokio::test]
    async fn bidi_error_sends_the_error_signal_and_returns_ok() {
        let (tx, mut rx) = mpsc::channel(4);
        let sender = BidiSender::<u8>::new(tx, Cancellation::default());
        sender
            .error(BackendError::invalid_request("boom"))
            .await
            .expect("error() reports delivery, not the session failure");
        match rx.recv().await {
            Some(BidiEvent::Error(error)) => assert_eq!(error.message(), "boom"),
            _ => panic!("expected an error event"),
        }
    }

    #[tokio::test]
    async fn bidi_close_after_cancellation_fails_without_sending() {
        let (tx, mut rx) = mpsc::channel::<BidiEvent<u8>>(4);
        let sender = BidiSender::new(tx, Cancellation::default());
        sender.cancellation.cancel();
        assert!(sender.close().await.is_err());
        assert!(rx.try_recv().is_err(), "a cancelled close must not send");
    }
}
