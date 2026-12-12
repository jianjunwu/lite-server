//! Batched inference dispatch.

use super::*;

impl<B: Backend> RuntimeState<B> {
    pub(super) async fn handle_batch(
        &self,
        uid: String,
        meta: Option<&pb::RequestMeta>,
        batch: pb::BatchRequest,
    ) -> pb::Response {
        let mut ctxs = Vec::with_capacity(batch.items.len());
        let mut requests = Vec::with_capacity(batch.items.len());
        let mut item_results: Vec<Option<Result<worker_sdk::wire::WorkerResponse, BackendError>>> =
            (0..batch.items.len()).map(|_| None).collect();
        let mut valid_indices = Vec::with_capacity(batch.items.len());
        let base = request_meta(&self.config, meta);
        // The server has already returned at the deadline; skip the whole
        // batch rather than run backends nobody is waiting for.
        if deadline_passed(&base) {
            return error_response(
                uid,
                &BackendError::deadline_exceeded("request deadline elapsed before dispatch"),
            );
        }

        let backend = self.backend.read().await;
        let pipeline = Pipeline::new(&*backend, self.callbacks.as_slice(), &self.metrics);
        // Keep every item's in-flight registration alive until the whole
        // batch response is assembled; the guards deregister on drop.
        let mut _registrations = Vec::with_capacity(batch.items.len());
        for (index, item) in batch.items.iter().enumerate() {
            // An item carrying its own wire meta (sequence identity/lifecycle
            // markers) builds its ctx from that meta; items without one inherit
            // the outer batch meta (Python `_handle_batch` parity). The item
            // uid always wins as the request id — meta from the core names the
            // logical request, the worker attributes per item.
            let meta = RequestMeta {
                request_id: item.uid.clone(),
                ..match item.meta.as_ref() {
                    Some(item_meta) => request_meta(&self.config, Some(item_meta)),
                    None => base.clone(),
                }
            };
            // The item ctx exists before the body parse so a malformed item
            // can still drive on_error with its own context (Python
            // `_handle_batch` parity).
            let mut ctx = self.request_context(meta.clone());
            ctx.mode = RequestMode::Batch;
            let cancellation = self.register_inflight(&item.uid);
            _registrations.push(InflightRegistration::new(self, &item.uid));
            ctx.cancellation = cancellation.clone();
            // A cancel can land while earlier items are still preprocessing;
            // answer this item 504 without disturbing its siblings.
            if cancellation.is_cancelled() {
                item_results[index] = Some(Err(BackendError::cancelled()));
                continue;
            }
            match inbound_payload(item.data.clone(), &meta.headers) {
                Ok(payload) => {
                    valid_indices.push(index);
                    requests.push(InboundRequest { payload, meta });
                    ctxs.push(ctx);
                }
                // A malformed item is a per-item error, not a batch-wide one.
                Err(error) => {
                    // Python batch responses ignore on_error replacements:
                    // hooks still run for observation, but the item stays an
                    // error.
                    let _ = pipeline.notify_error(&ctx, &error).await;
                    item_results[index] = Some(Err(error));
                }
            }
        }

        let results = pipeline.run_batch(requests, &mut ctxs).await;
        // item_uid → response headers to attach to a failed item (Python
        // `_merge_err_headers` parity: the item ctx's accumulated headers
        // ride its error frame).
        let mut err_headers_map: HashMap<usize, BTreeMap<String, String>> = HashMap::new();
        for ((index, result), ctx) in valid_indices.into_iter().zip(results).zip(ctxs.iter()) {
            // A cancel that landed during (or just after) predict cannot stop
            // the single backend batch call, but its item no longer ships a
            // result: answer 504 for that uid only.
            let result = if ctx.cancellation.is_cancelled() {
                Err(BackendError::cancelled())
            } else {
                result
            };
            if result.is_err() && !ctx.response_headers.is_empty() {
                err_headers_map.insert(index, ctx.response_headers.clone());
            }
            item_results[index] = Some(result);
        }

        let items = batch
            .items
            .iter()
            .zip(item_results)
            .enumerate()
            .map(|(index, (item, result))| match result {
                Some(Ok(response)) => batch_item_ok(item.uid.clone(), response),
                Some(Err(error)) => {
                    batch_item_error(item.uid.clone(), &error, err_headers_map.get(&index))
                }
                None => batch_item_error(
                    item.uid.clone(),
                    &BackendError::internal("batch item was not run"),
                    None,
                ),
            })
            .collect();
        pb::Response {
            uid,
            metrics: pb_metrics(&self.metrics),
            payload: Some(pb::response::Payload::Batch(pb::BatchResponse {
                items,
                headers: HashMap::new(),
            })),
        }
    }
}
