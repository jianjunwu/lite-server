//! Worker-to-core outbound queue with real backpressure.
//!
//! Frames (chunks, terminal Done/Error, route replies) are queued here by
//! request handlers and drained by the dedicated ZMQ socket thread, which
//! owns the only socket allowed to talk to the core. The queue is bounded so
//! a slow or wedged core cannot grow worker memory without limit.
//!
//! # Design: std `sync_channel` with a blocking send
//!
//! Producers call [`Outbound::send`] from two kinds of contexts: plain OS
//! threads and tasks on the tokio runtime. The channel is a
//! [`std::sync::mpsc::sync_channel`], whose `send` blocks the calling thread
//! when the queue is full and fails once the receiver is dropped. That gives
//! exactly the required semantics:
//!
//! - bounded memory (the capacity is a hard limit),
//! - no frame is ever shed — a full queue parks the producer instead,
//! - FIFO order per producer (each frame is one atomic enqueue),
//! - blocked producers unblock with an error when the socket loop exits and
//!   drops the receiver.
//!
//! The alternatives were rejected:
//!
//! - `try_send` + drop on full (the previous behavior) silently loses any
//!   frame under saturation, including terminal Done/Error frames.
//! - An unbounded queue removes the loss but lets a wedged core exhaust
//!   worker memory.
//! - `tokio::sync::mpsc` offers no blocking send usable from async code:
//!   `blocking_send` panics inside a runtime context, and routing overflow
//!   through `spawn_blocking` reorders frames (a later `try_send` can win the
//!   freed slot before the parked overflow frame is re-enqueued).
//!
//! # Tradeoff
//!
//! Under saturation `send` blocks the calling thread, and for producers on
//! the tokio runtime that parks one runtime worker thread per blocked
//! producer. This cannot deadlock the worker: the socket thread drains the
//! queue without involving the runtime, and its ZMQ `sndtimeo` bounds how
//! long a wedged core can stall the drain before the socket loop fails,
//! drops the receiver, and releases every blocked producer with an error.
//! A parked producer also cannot observe cancellation until it enqueues;
//! that is accepted as the cost of guaranteed delivery. The socket thread
//! itself never calls `send`, so the drain side can never park on itself.

use std::sync::mpsc::{Receiver, SyncSender};
use std::sync::Arc;

/// Bounded, multi-producer handle to the socket thread's outbound queue.
#[derive(Clone)]
pub(crate) struct Outbound {
    tx: SyncSender<Vec<u8>>,
    wake: Arc<std::sync::Mutex<zmq::Socket>>,
}

/// Create an outbound queue; the receiver half belongs to the socket thread.
///
/// `wake` is the socket thread's wake-pair sender: every enqueued frame pokes
/// it so the poll loop flushes immediately instead of waiting for the
/// backstop tick.
pub(crate) fn channel(
    capacity: usize,
    wake: Arc<std::sync::Mutex<zmq::Socket>>,
) -> (Outbound, Receiver<Vec<u8>>) {
    let (tx, rx) = std::sync::mpsc::sync_channel(capacity);
    (Outbound { tx, wake }, rx)
}

/// Test-only constructor with an unconnected wake socket: the DONTWAIT poke
/// fails and is ignored, so tests drain the receiver directly. The returned
/// context must be kept alive for the wake socket's lifetime.
#[cfg(test)]
pub(crate) fn test_channel(capacity: usize) -> (Outbound, Receiver<Vec<u8>>, zmq::Context) {
    let context = zmq::Context::new();
    let wake = context.socket(zmq::PAIR).expect("wake socket");
    let (outbound, rx) = channel(capacity, Arc::new(std::sync::Mutex::new(wake)));
    (outbound, rx, context)
}

impl Outbound {
    /// Enqueue one frame, blocking while the queue is full (see module docs).
    ///
    /// Never panics and never sheds a frame silently: if the socket thread is
    /// gone the frame is dropped with a debug log, since no consumer exists.
    pub(crate) fn send(&self, bytes: Vec<u8>) {
        if self.tx.send(bytes).is_err() {
            tracing::debug!("worker outbound receiver gone; dropping frame at shutdown");
            return;
        }
        if let Ok(socket) = self.wake.lock() {
            let _ = socket.send(b"\0".as_ref(), zmq::DONTWAIT);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::mpsc as std_mpsc;
    use std::time::Duration;

    const WAIT: Duration = Duration::from_secs(5);

    fn drain(rx: &Receiver<Vec<u8>>, count: usize) -> Vec<Vec<u8>> {
        let mut received = Vec::with_capacity(count);
        for _ in 0..count {
            received.push(
                rx.recv_timeout(WAIT)
                    .expect("queued frame must arrive after draining resumes"),
            );
        }
        received
    }

    #[test]
    fn saturated_queue_keeps_terminal_frames() {
        let (outbound, rx, _zmq) = test_channel(4);
        let sender = std::thread::spawn(move || {
            for index in 0..4u8 {
                outbound.send(vec![b'c', index]);
            }
            // The queue is full from here on: both terminal frames must wait
            // for capacity instead of being shed.
            outbound.send(b"done".to_vec());
            outbound.send(b"error".to_vec());
        });

        let received = drain(&rx, 6);
        sender.join().expect("sender thread");
        let mut expected: Vec<Vec<u8>> = (0..4u8).map(|index| vec![b'c', index]).collect();
        expected.push(b"done".to_vec());
        expected.push(b"error".to_vec());
        assert_eq!(received, expected, "every frame must arrive in order");
    }

    #[test]
    fn full_queue_blocks_the_sender_until_drained() {
        let (outbound, rx, _zmq) = test_channel(2);
        outbound.send(vec![0]);
        outbound.send(vec![1]);

        let (sent_tx, sent_rx) = std_mpsc::channel();
        let sender = std::thread::spawn(move || {
            outbound.send(vec![2]);
            sent_tx.send(()).expect("report send completion");
        });

        std::thread::sleep(Duration::from_millis(100));
        assert!(
            sent_rx.try_recv().is_err(),
            "send must block while the queue is full"
        );

        assert_eq!(drain(&rx, 1), vec![vec![0]]);
        sent_rx
            .recv_timeout(WAIT)
            .expect("draining must release the blocked sender");
        sender.join().expect("sender thread");
        assert_eq!(drain(&rx, 2), vec![vec![1], vec![2]]);
    }

    #[test]
    fn blocked_sender_unblocks_when_receiver_drops() {
        let (outbound, rx, _zmq) = test_channel(1);
        outbound.send(vec![0]);

        let (sent_tx, sent_rx) = std_mpsc::channel();
        let sender = std::thread::spawn(move || {
            outbound.send(vec![1]);
            sent_tx.send(()).expect("report send completion");
        });

        std::thread::sleep(Duration::from_millis(100));
        assert!(
            sent_rx.try_recv().is_err(),
            "send must block while the queue is full"
        );

        drop(rx);
        sent_rx
            .recv_timeout(WAIT)
            .expect("receiver drop must release the blocked sender");
        sender.join().expect("sender thread");
    }

    #[test]
    fn send_after_receiver_drop_returns_without_blocking() {
        let (outbound, rx, _zmq) = test_channel(1);
        drop(rx);
        // No consumer exists; send must return (dropping the frame) rather
        // than block forever or panic.
        outbound.send(vec![0]);
    }

    #[test]
    fn per_producer_order_is_preserved_under_contention() {
        let (outbound, rx, _zmq) = test_channel(1);
        let mut senders = Vec::new();
        for tag in *b"ab" {
            let outbound = outbound.clone();
            senders.push(std::thread::spawn(move || {
                for seq in 0..8u8 {
                    outbound.send(vec![tag, seq]);
                }
            }));
        }

        let received = drain(&rx, 16);
        for sender in senders {
            sender.join().expect("sender thread");
        }
        for tag in *b"ab" {
            let seqs: Vec<u8> = received
                .iter()
                .filter(|frame| frame[0] == tag)
                .map(|frame| frame[1])
                .collect();
            assert_eq!(seqs, (0..8).collect::<Vec<_>>(), "producer {tag} reordered");
        }
    }

    #[test]
    fn send_wakes_the_socket_thread() {
        let context = zmq::Context::new();
        let endpoint = format!("inproc://outbound-wake-test-{}", std::process::id());
        let wake_rx = context.socket(zmq::PAIR).expect("wake receiver");
        wake_rx.bind(&endpoint).expect("bind wake receiver");
        let wake_tx = context.socket(zmq::PAIR).expect("wake sender");
        wake_tx.connect(&endpoint).expect("connect wake sender");

        let (outbound, rx) = channel(4, Arc::new(std::sync::Mutex::new(wake_tx)));
        outbound.send(vec![1]);

        let mut items = [wake_rx.as_poll_item(zmq::POLLIN)];
        zmq::poll(&mut items, 1000).expect("poll wake pair");
        assert!(items[0].is_readable(), "enqueue must poke the wake pair");
        assert_eq!(drain(&rx, 1), vec![vec![1]]);
    }

    #[tokio::test]
    async fn send_from_async_context_does_not_panic() {
        // Unlike tokio's `blocking_send`, `send` is callable directly from a
        // runtime context; with capacity available it returns immediately.
        let (outbound, rx, _zmq) = test_channel(2);
        outbound.send(vec![7]);
        assert_eq!(drain(&rx, 1), vec![vec![7]]);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn saturated_send_on_a_runtime_task_still_completes() {
        // A handler task parked on a full queue must not deadlock the
        // runtime: the receiver drains independently and the task finishes.
        let (outbound, rx, _zmq) = test_channel(1);
        let task = tokio::spawn(async move {
            for index in 0..4u8 {
                outbound.send(vec![index]);
            }
        });
        let received = tokio::task::spawn_blocking(move || drain(&rx, 4))
            .await
            .expect("drain task");
        task.await.expect("sender task");
        assert_eq!(received, vec![vec![0], vec![1], vec![2], vec![3]]);
    }
}
