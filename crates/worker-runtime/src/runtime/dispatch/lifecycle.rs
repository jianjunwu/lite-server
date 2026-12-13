//! Callback and file-change lifecycle frames.

use super::*;

impl<B: Backend> RuntimeState<B> {
    /// Continuous-batching add: decode + prefill, then leave the sequence to
    /// the step loop. Only an early response or a decode/prefill failure emits
    /// a frame now; the completion frame arrives from the step loop.
    pub(super) async fn handle_cb_add(
        &self,
        uid: String,
        meta: Option<&pb::RequestMeta>,
        single: pb::SingleRequest,
    ) -> Outcome {
        let meta = request_meta(&self.config, meta);
        // An already-expired request is dropped without a frame: the server's
        // own deadline wait produces the client-facing timeout.
        if deadline_passed(&meta) {
            return Outcome::Consumed;
        }
        if meta.is_health_probe() {
            let response = worker_sdk::wire::WorkerResponse::json(&serde_json::json!({}))
                .unwrap_or_else(|_| {
                    worker_sdk::wire::WorkerResponse::new(Bytes::from_static(b"{}"), 200)
                });
            return Outcome::Reply(ok_response(uid, response, None));
        }
        // The ctx exists before the body parse so a malformed body can still
        // drive on_error with its own context (Python `_handle_add` parity).
        let mut ctx = self.request_context(meta.clone());
        ctx.mode = RequestMode::ContinuousBatching;
        let payload = match inbound_payload(single.data, &meta.headers) {
            Ok(payload) => payload,
            Err(error) => {
                // Python CB parity: the on_error hooks run for observation
                // only — `run_on_error`'s replacement is discarded and the
                // add fails with the original error, its ctx-accumulated
                // headers riding the frame.
                let backend = self.backend.read().await;
                let pipeline = Pipeline::new(&*backend, self.callbacks.as_slice(), &self.metrics);
                let _ = pipeline.notify_error(&ctx, &error).await;
                return Outcome::Reply(error_response_with_ctx(uid, &error, &ctx));
            }
        };
        let request = InboundRequest { payload, meta };

        let decoded = {
            let backend = self.backend.read().await;
            let pipeline = Pipeline::new(&*backend, self.callbacks.as_slice(), &self.metrics);
            pipeline.decode_stream_observe_only(request, &mut ctx).await
        };
        let input = match decoded {
            Ok(DecodedStream::Input(input)) => input,
            Ok(DecodedStream::Early(response) | DecodedStream::Recovered(response)) => {
                return Outcome::Reply(ok_response(uid, response, pb_metrics(&self.metrics)))
            }
            Err(error) => return Outcome::Reply(error_response_with_ctx(uid, &error, &ctx)),
        };

        let mut guard = self.cb.lock().await;
        let Some(cb) = guard.as_mut() else {
            return Outcome::Reply(error_response(
                uid,
                &BackendError::not_implemented("continuous batching"),
            ));
        };
        // A duplicate uid would overwrite the map entry and drop the prior
        // CbSequence, orphaning whatever the backend prefilled for it (there
        // is no per-sequence backend teardown). Reject the duplicate so the
        // live sequence and its backend state stay consistent.
        if cb.active.contains_key(&uid) {
            return Outcome::Reply(error_response(
                uid,
                &BackendError::bad_request(
                    "a continuous-batching sequence with this uid is already active",
                )
                .with_code("duplicate_sequence"),
            ));
        }
        let seq = SequenceId::new(cb.next_seq);
        cb.next_seq += 1;
        let mut sequence = CbSequence {
            seq,
            // The CBSequence gets its own clone of the context; the
            // Arc-backed state bag is shared, so state written during
            // prefill/step is visible at has_finished/encode time
            // (Python: CBSequence.ctx IS the request context).
            ctx: ctx.clone(),
            prefilled: false,
            active: Some(CBSequence::new(seq, input, ctx)),
        };

        // Prefill before registering: neither an error nor a panic may leave
        // an unprefilled entry that the step loop skips forever. The request
        // boundary catches a panic but cannot run local cleanup, so insertion
        // must happen only after success. The cb lock stays held across
        // prefill either way, so remove/step frames still block until the add
        // resolves.
        let prefill = {
            let Some(active) = sequence.active.as_ref() else {
                return Outcome::Reply(error_response(
                    uid,
                    &BackendError::not_implemented("sequence input"),
                ));
            };
            let input = &active.input;
            let mut backend = self.backend.write().await;
            backend.prefill(seq, input, &sequence.ctx).await
        };
        match prefill {
            Ok(()) => {
                sequence.prefilled = true;
                cb.active.insert(uid, sequence);
                Outcome::Consumed
            }
            Err(error) => Outcome::Reply(error_response(uid, &error)),
        }
    }

    pub(super) async fn handle_cb_remove(&self, uid: &str) {
        let mut guard = self.cb.lock().await;
        if let Some(cb) = guard.as_mut() {
            cb.active.remove(uid);
        }
    }

    /// Continuous-batching workers do not serve streams; answer the open with
    /// an explicit terminal error so the client does not wait for its deadline.
    pub(super) fn handle_cb_stream(&self, stream: pb::StreamRequest) -> Outcome {
        if matches!(stream.action, Some(pb::stream_request::Action::Open(_))) {
            // The socket thread queued frames and the in-flight mark for this
            // id before the rejection; nothing will drain them now.
            self.take_pending_commands(&stream.stream_id);
            self.remove_opening(&stream.stream_id);
            return Outcome::Reply(stream_error_response(
                stream.stream_id,
                &BackendError::not_implemented("streaming on a continuous-batching model"),
            ));
        }
        Outcome::Consumed
    }

    pub(super) async fn handle_file_changed(
        &self,
        uid: String,
        changed: pb::FileChangedRequest,
    ) -> pb::Response {
        // The backend owns weight/config hot-swap; source changes restart the
        // worker (the core falls back to a restart unless every worker replies
        // handled=true). A hook failure is `handled=false`, never an error
        // status: the restart fallback is the error handling.
        let paths: Vec<std::path::PathBuf> = changed.paths.into_iter().map(Into::into).collect();
        let cancellation = Cancellation::default();
        let ctx = ChangeContext {
            changed_files: &paths,
            metrics: &self.metrics,
            cancellation: &cancellation,
        };
        // A stream holds its read guard until the final chunk. Waiting for
        // the write lock here would exceed the core's notification timeout
        // and trigger the same restart only after a delay; report the hook as
        // unhandled immediately so the existing restart fallback can proceed.
        let reloaded = match self.backend.try_write() {
            Ok(mut backend) => matches!(
                backend.on_file_changed(&paths, &ctx).await,
                Ok(ChangeOutcome::Reloaded)
            ),
            Err(_) => false,
        };
        // Compiled code cannot be replaced in a running process: a source
        // change is restart-only even when the backend claims a reload.
        let source_changed = paths
            .iter()
            .any(|path| path.extension().and_then(|ext| ext.to_str()) == Some("py"));
        let handled = reloaded && !source_changed;
        let body = serde_json::json!({ "handled": handled });
        let response = worker_sdk::wire::WorkerResponse::json(&body)
            .unwrap_or_else(|_| worker_sdk::wire::WorkerResponse::new(Bytes::new(), 200));
        ok_response(uid, response, None)
    }
}

#[cfg(test)]
mod tests {
    use worker_backend::StageOutcome;

    include!("lifecycle_tests.rs");
}
