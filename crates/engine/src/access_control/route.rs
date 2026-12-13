//! Bounded route templates for per-route RED metrics and access logs.
//!
//! Raw paths carry model/version ids and custom-route tails, so they cannot be
//! metric labels (unbounded cardinality). This maps every server route to a
//! fixed template from a closed set; unknown paths collapse to `/other`.

/// Bounded route template for per-route RED metrics and access logs.
pub fn route_template(path: &str) -> &'static str {
    match path {
        "/health" => return "/health",
        "/livez" | "/v2/health/live" => return "/livez",
        "/readyz" | "/v2/health/ready" => return "/readyz",
        "/startupz" => return "/startupz",
        "/info" => return "/info",
        "/metrics" => return "/metrics",
        "/metrics/alerts" => return "/metrics/alerts",
        "/metrics/accelerator" => return "/metrics/accelerator",
        "/metrics/timeline" => return "/metrics/timeline",
        "/v2" => return "/v2",
        "/v2/models" => return "/v2/models",
        "/v2/logging" => return "/v2/logging",
        "/v2/server/config" => return "/v2/server/config",
        "/v2/repository/index" => return "/v2/repository/index",
        "/v2/repository/drift" => return "/v2/repository/drift",
        _ => {}
    }
    if path.starts_with("/v1/") {
        return match path {
            "/v1/chat/completions" => "/v1/chat/completions",
            "/v1/completions" => "/v1/completions",
            "/v1/embeddings" => "/v1/embeddings",
            "/v1/models" => "/v1/models",
            _ => "/v1/other",
        };
    }
    if let Some(rest) = path.strip_prefix("/metrics/timeline/") {
        return match rest.split('/').count() {
            1 => "/metrics/timeline/{model}",
            3 => "/metrics/timeline/{model}/versions/{version}",
            _ => "/metrics/timeline/other",
        };
    }
    if let Some(rest) = path.strip_prefix("/v2/models/") {
        let mut segs = rest.split('/');
        let model = segs.next().unwrap_or("");
        if model.is_empty() {
            return "/v2/models/{model}";
        }
        let tail: Vec<&str> = segs.collect();
        return match tail.as_slice() {
            [] => "/v2/models/{model}",
            ["infer" | "events" | "stream" | "bidi" | "decoupled" | "decoupled-stream"
            | "generate" | "generate_stream"] => "/v2/models/{model}/infer",
            ["ready"] => "/v2/models/{model}/ready",
            ["health"] => "/v2/models/{model}/health",
            ["stats"] => "/v2/models/{model}/stats",
            ["routing"] => "/v2/models/{model}/routing",
            ["activate"] => "/v2/models/{model}/activate",
            ["reload"] => "/v2/models/{model}/reload",
            ["compare"] => "/v2/models/{model}/compare",
            ["config"] => "/v2/models/{model}/config",
            ["versions"] => "/v2/models/{model}/versions",
            ["versions", _, "infer" | "events" | "stream" | "bidi" | "decoupled" | "decoupled-stream"
            | "generate" | "generate_stream"] => "/v2/models/{model}/versions/{version}/infer",
            ["versions", _, "ready"] => "/v2/models/{model}/versions/{version}/ready",
            ["versions", _, "health"] => "/v2/models/{model}/versions/{version}/health",
            ["versions", _, "stats"] => "/v2/models/{model}/versions/{version}/stats",
            ["versions", _, "config"] => "/v2/models/{model}/versions/{version}/config",
            ["versions", _, "logs"] => "/v2/models/{model}/versions/{version}/logs",
            ["versions", ..] => "/v2/models/{model}/versions/{version}/other",
            _ => "/v2/models/{model}/route",
        };
    }
    "/other"
}

#[cfg(test)]
mod tests {
    use super::route_template;

    #[test]
    fn maps_inference_and_admin_routes() {
        assert_eq!(
            route_template("/v2/models/m/infer"),
            "/v2/models/{model}/infer"
        );
        assert_eq!(
            route_template("/v2/models/m/versions/2/events"),
            "/v2/models/{model}/versions/{version}/infer"
        );
        assert_eq!(
            route_template("/v2/models/m/stats"),
            "/v2/models/{model}/stats"
        );
        assert_eq!(
            route_template("/v2/models/m/versions/2/config"),
            "/v2/models/{model}/versions/{version}/config"
        );
        assert_eq!(
            route_template("/v2/models/m/versions/2/logs"),
            "/v2/models/{model}/versions/{version}/logs"
        );
        assert_eq!(
            route_template("/v1/chat/completions"),
            "/v1/chat/completions"
        );
        assert_eq!(
            route_template("/metrics/timeline/m"),
            "/metrics/timeline/{model}"
        );
    }

    #[test]
    fn collapses_unknown_paths() {
        assert_eq!(
            route_template("/v2/models/m/custom/tail"),
            "/v2/models/{model}/route"
        );
        assert_eq!(route_template("/not-a-route"), "/other");
        assert_eq!(route_template("/v2/models/"), "/v2/models/{model}");
    }
}
