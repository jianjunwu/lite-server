//! Batch stack/unbatch helpers mirroring the Python `LitAPI` defaults.
//!
//! Python's default `LitAPI.batch` inspects the first item at runtime
//! (`torch.stack` for tensors, `numpy.stack` for ndarrays, the list itself
//! otherwise) and the default `unbatch` is `list(output)`. Rust has no duck
//! typing, so the same convenience is expressed as a trait bound chosen at
//! compile time: a backend reuses [`BatchOps`] in its `batch`/`unbatch`
//! methods instead of hand-writing the stacking loop per model.
//!
//! The `Vec<T>` implementation is the ordered passthrough — the counterpart
//! of Python's non-tensor list fallback. The `ndarray::ArrayD<T>`
//! implementation (opt-in `ndarray` feature) stacks/unstacks along `Axis(0)`,
//! the counterpart of `numpy.stack` / `list(array)`.
//!
//! Arity is *not* checked here: the runtime already rejects an `unbatch`
//! result whose length differs from the batch size with a batch-level
//! internal error, exactly like Python's `batch_predict` arity check.

use worker_sdk::error::BackendError;

/// A batched value that can be assembled from, and split back into, per-item
/// values.
///
/// Implemented by `Vec<T>` (ordered identity, Python's list fallback) and —
/// behind the opt-in `ndarray` feature — by `ndarray::ArrayD<T>`
/// (`numpy.stack` / `list(array)` along the leading axis).
pub trait BatchOps: Sized {
    /// The per-item type carried by this batch.
    type Item;

    /// Assemble per-item inputs into one batched value (Python `batch`).
    ///
    /// # Errors
    ///
    /// Implementations return a structured [`BackendError`] instead of
    /// panicking when the items cannot form a batch (for example mismatched
    /// array shapes). The kind matches Python's batch-level failure: a
    /// `ValueError` raised inside `LitAPI.batch` maps to a 500, so shape
    /// errors are `internal`.
    fn stack(items: Vec<Self::Item>) -> Result<Self, BackendError>;

    /// Split a batched output back into per-item outputs (Python `unbatch`),
    /// preserving the leading-axis order one-for-one.
    ///
    /// # Errors
    ///
    /// Implementations return a structured [`BackendError`] instead of
    /// panicking when the value cannot be split (for example a 0-d array,
    /// where Python's `list(output)` raises `TypeError`).
    fn unbatch(self) -> Result<Vec<Self::Item>, BackendError>;
}

/// Ordered passthrough — Python's non-tensor default: `batch` returns the
/// list unchanged and `unbatch` is `list(output)`.
impl<T> BatchOps for Vec<T> {
    type Item = T;

    fn stack(items: Vec<Self::Item>) -> Result<Self, BackendError> {
        Ok(items)
    }

    fn unbatch(self) -> Result<Vec<Self::Item>, BackendError> {
        Ok(self)
    }
}

/// `numpy.stack(items)` / `list(array)` parity along `Axis(0)`.
///
/// Failure mapping follows Python's default pipeline: `numpy.stack` raising
/// `ValueError` (empty item list, mismatched shapes) and `list()` raising
/// `TypeError` on a 0-d array are batch-level failures rendered as 500s, so
/// the errors here are `internal` with the crate's message preserved.
#[cfg(feature = "ndarray")]
impl<T: Clone> BatchOps for ndarray::ArrayD<T> {
    type Item = ndarray::ArrayD<T>;

    fn stack(items: Vec<Self::Item>) -> Result<Self, BackendError> {
        // The runtime never batches zero inputs, so an empty list here is a
        // backend bug; fail loudly like numpy.stack's ValueError.
        if items.is_empty() {
            return Err(BackendError::internal("cannot stack an empty batch"));
        }
        let views: Vec<ndarray::ArrayViewD<'_, T>> = items.iter().map(|item| item.view()).collect();
        ndarray::stack(ndarray::Axis(0), &views)
            .map_err(|error| BackendError::internal(format!("cannot stack batch items: {error}")))
    }

    fn unbatch(self) -> Result<Vec<Self::Item>, BackendError> {
        // Python `list(np.array(scalar))` raises TypeError; the comma-joined
        // leading axis simply does not exist for 0-d values.
        if self.ndim() == 0 {
            return Err(BackendError::internal(
                "cannot unbatch a 0-d array; reshape the output to a leading batch axis",
            ));
        }
        Ok(self.outer_iter().map(|item| item.to_owned()).collect())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn vec_stack_preserves_order() {
        let batched = Vec::<u32>::stack(vec![3, 1, 2]).expect("stack");
        assert_eq!(batched, vec![3, 1, 2]);
    }

    #[test]
    fn vec_stack_accepts_an_empty_batch() {
        // Python's list fallback passes `[]` through; the runtime never
        // batches zero inputs, but the passthrough must not invent an error.
        let batched = Vec::<u32>::stack(Vec::new()).expect("empty stack");
        assert!(batched.is_empty());
    }

    #[test]
    fn vec_unbatch_preserves_order() {
        let items = vec!["a".to_string(), "b".to_string()]
            .unbatch()
            .expect("unbatch");
        assert_eq!(items, vec!["a".to_string(), "b".to_string()]);
    }

    #[test]
    fn vec_round_trip_is_identity() {
        let items = vec![
            "first".to_string(),
            "second".to_string(),
            "third".to_string(),
        ];
        let batched = Vec::stack(items.clone()).expect("stack");
        assert_eq!(batched.unbatch().expect("unbatch"), items);
    }

    #[cfg(feature = "ndarray")]
    mod ndarray_impl {
        use ndarray::{ArrayD, IxDyn};

        use super::super::BatchOps;
        use worker_sdk::error::ErrorKind;

        fn owned(values: &[f32], shape: &[usize]) -> ArrayD<f32> {
            ArrayD::from_shape_vec(IxDyn(shape), values.to_vec()).expect("test array")
        }

        #[test]
        fn stack_adds_a_leading_axis_in_item_order() {
            let batched = ArrayD::stack(vec![owned(&[1.0, 2.0], &[2]), owned(&[3.0, 4.0], &[2])])
                .expect("stack");
            assert_eq!(batched, owned(&[1.0, 2.0, 3.0, 4.0], &[2, 2]));
        }

        #[test]
        fn stack_matches_numpy_stack_for_one_item() {
            // numpy.stack([a]) produces shape [1, ...a.shape].
            let batched = ArrayD::stack(vec![owned(&[7.0], &[1, 1])]).expect("stack");
            assert_eq!(batched.shape(), &[1, 1, 1]);
            assert_eq!(batched[IxDyn(&[0, 0, 0])], 7.0);
        }

        #[test]
        fn stack_rejects_an_empty_batch() {
            let error = ArrayD::<f32>::stack(Vec::new()).expect_err("empty batch");
            assert_eq!(error.kind(), ErrorKind::Internal);
            assert!(error.message().contains("empty batch"), "{error}");
        }

        #[test]
        fn stack_rejects_mismatched_shapes() {
            let error = ArrayD::stack(vec![owned(&[1.0, 2.0], &[2]), owned(&[3.0], &[1])])
                .expect_err("shape mismatch");
            assert_eq!(error.kind(), ErrorKind::Internal);
            assert!(
                error.message().contains("cannot stack batch items"),
                "{error}"
            );
        }

        #[test]
        fn unbatch_splits_along_the_leading_axis_in_order() {
            let batched = owned(&[1.0, 2.0, 3.0, 4.0], &[2, 2]);
            let items = batched.unbatch().expect("unbatch");
            assert_eq!(items.len(), 2);
            assert_eq!(items[0], owned(&[1.0, 2.0], &[2]));
            assert_eq!(items[1], owned(&[3.0, 4.0], &[2]));
        }

        #[test]
        fn unbatch_of_a_vector_yields_zero_d_items_like_list_output() {
            // Python `list(np.array([1, 2]))` yields two 0-d arrays.
            let items = owned(&[1.0, 2.0], &[2]).unbatch().expect("unbatch");
            assert_eq!(items.len(), 2);
            assert_eq!(items[0].ndim(), 0);
            assert_eq!(items[0][IxDyn(&[])], 1.0);
        }

        #[test]
        fn unbatch_of_a_zero_length_leading_axis_is_empty() {
            // Python `list(np.zeros((0, 2)))` is `[]`; the runtime's arity
            // check owns the mismatch against the batch size.
            let items = owned(&[], &[0, 2]).unbatch().expect("unbatch");
            assert!(items.is_empty());
        }

        #[test]
        fn unbatch_rejects_a_zero_d_array() {
            let error = owned(&[5.0], &[]).unbatch().expect_err("0-d unbatch");
            assert_eq!(error.kind(), ErrorKind::Internal);
            assert!(error.message().contains("0-d array"), "{error}");
        }

        #[test]
        fn stack_unbatch_round_trip_preserves_items() {
            let items = vec![owned(&[1.0, 2.0, 3.0], &[3]), owned(&[4.0, 5.0, 6.0], &[3])];
            let batched = ArrayD::stack(items.clone()).expect("stack");
            assert_eq!(batched.unbatch().expect("unbatch"), items);
        }

        #[test]
        fn stack_works_for_any_clone_item_type() {
            // The bound is `Clone`, not a numeric trait: string arrays stack
            // exactly like numpy's object-dtype arrays.
            let batched = ArrayD::stack(vec![
                ArrayD::from_elem(IxDyn(&[2]), "a".to_string()),
                ArrayD::from_elem(IxDyn(&[2]), "b".to_string()),
            ])
            .expect("stack");
            assert_eq!(batched.shape(), &[2, 2]);
            assert_eq!(batched[IxDyn(&[1, 0])], "b");
        }
    }
}
