// MetricsSink is an internal engine port: only the engine crate may
// implement it. The private supertrait makes a downstream implementation
// fail to compile even though the trait itself is public.
struct MySink;

impl lite_server::application::ports::MetricsSink for MySink {
    fn record_request_end(&self, _model: &str, _version: &str, _status: &str, _secs: f64) {}

    fn record_worker_metrics(
        &self,
        _model: &str,
        _version: &str,
        _metrics: Option<&lite_server::proto::liteserver::Metrics>,
    ) {
    }
}

fn main() {}
