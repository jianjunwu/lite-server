//! Structured task ownership helpers.
//!
//! Detached work must not disappear silently. `spawn_observed` contains a
//! panic at the task boundary and logs it with the task name; the returned
//! `JoinHandle` can still be stored by an owner that needs shutdown control.

use std::any::Any;
use std::future::Future;
use std::panic::AssertUnwindSafe;

use futures::FutureExt;

/// Spawn a detached task whose panic is contained and logged.
pub(crate) fn spawn_observed<F>(task: &'static str, future: F) -> tokio::task::JoinHandle<()>
where
    F: Future<Output = ()> + Send + 'static,
{
    tokio::spawn(async move {
        if let Err(payload) = AssertUnwindSafe(future).catch_unwind().await {
            tracing::error!(
                task,
                panic = panic_message(payload.as_ref()),
                "background task panicked"
            );
        }
    })
}

fn panic_message(payload: &(dyn Any + Send)) -> &str {
    if let Some(message) = payload.downcast_ref::<&str>() {
        message
    } else if let Some(message) = payload.downcast_ref::<String>() {
        message.as_str()
    } else {
        "non-string panic payload"
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn panics_are_contained() {
        let handle = spawn_observed("test-panic", async { panic!("boom") });
        assert!(
            handle.await.is_ok(),
            "the panicking task must not poison its JoinHandle"
        );
    }

    #[tokio::test]
    async fn normal_tasks_complete() {
        let handle = spawn_observed("test-ok", async {});
        assert!(handle.await.is_ok());
    }
}
