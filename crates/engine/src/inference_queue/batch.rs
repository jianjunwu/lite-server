//! Protocol-level batch sizing for the dispatch queue.

use crate::config::ModelConfig;
use tracing::warn;

/// Protocol-level batch size the dispatch queue may assemble.
///
/// A continuous-batching worker runs its own scheduler and only understands
/// `Single` requests; a protocol `Batch` frame is silently dropped and the
/// caller hangs until timeout. Collapse the queue batch to one so every
/// dispatch is a single request and the worker's internal batching does the
/// grouping.
pub(super) fn effective_max_batch_size(config: &ModelConfig) -> usize {
    if config.continuous_batching {
        1
    } else {
        config.max_batch_size
    }
}

/// Warn once per model registration when a continuous-batching worker's
/// configured queue batch is ignored, and return the effective queue batch.
pub(super) fn max_batch_size_for(model_name: &str, version: &str, config: &ModelConfig) -> usize {
    if config.continuous_batching && config.max_batch_size > 1 {
        warn!(
            model = %model_name,
            version = %version,
            max_batch_size = config.max_batch_size,
            "continuous_batching is enabled: the queue dispatches one request per worker call \
             and the worker batches sequences internally, so max_batch_size is ignored"
        );
    }
    effective_max_batch_size(config)
}

#[cfg(test)]
mod tests {
    use super::effective_max_batch_size;
    use crate::config::ModelConfig;

    /// Continuous-batching workers add single requests to their own internal
    /// sequence scheduler; they cannot consume a protocol-level Batch. The
    /// effective queue batch size must therefore collapse to one.
    #[test]
    fn effective_max_batch_size_forces_single_under_continuous_batching() {
        let cb = ModelConfig {
            continuous_batching: true,
            max_batch_size: 4,
            ..Default::default()
        };
        assert_eq!(effective_max_batch_size(&cb), 1);

        let regular = ModelConfig {
            continuous_batching: false,
            max_batch_size: 4,
            ..Default::default()
        };
        assert_eq!(effective_max_batch_size(&regular), 4);

        let cb_single = ModelConfig {
            continuous_batching: true,
            max_batch_size: 1,
            ..Default::default()
        };
        assert_eq!(effective_max_batch_size(&cb_single), 1);
    }
}
