use crate::worker::protocol::RouteDecl;
use std::collections::HashMap;

/// Result of matching an incoming tail against a version's declared routes.
#[derive(Debug)]
pub(super) enum RouteMatch {
    /// Pattern + HTTP method both matched; carries the declared pattern
    /// (sent back as `meta.route`) and extracted path params.
    Hit {
        pattern: String,
        path_params: HashMap<String, String>,
    },
    /// A pattern matched but its methods do not include the request method.
    MethodNotAllowed,
    /// No pattern matched the tail.
    NotFound,
}

/// If `seg` is a path-param placeholder (`{name}` or `:name`), return `name`.
pub(super) fn param_name(seg: &str) -> Option<&str> {
    seg.strip_prefix('{')
        .and_then(|s| s.strip_suffix('}'))
        .or_else(|| seg.strip_prefix(':'))
        .filter(|name| !name.is_empty())
}

/// Match `tail` against `routes` (segment-wise, supporting `{p}`/`:p` params)
/// considering the HTTP `method`. First pattern+method hit wins; if a pattern
/// matches but the method does not, returns `MethodNotAllowed` (so the caller
/// can answer 405 rather than 404).
pub(super) fn match_route(routes: &[RouteDecl], tail: &str, method: &str) -> RouteMatch {
    let req: Vec<&str> = tail.split('/').filter(|s| !s.is_empty()).collect();
    let mut pattern_matched = false;
    for r in routes {
        let pat: Vec<&str> = r.route.split('/').filter(|s| !s.is_empty()).collect();
        if pat.len() != req.len() {
            continue;
        }
        let mut params: HashMap<String, String> = HashMap::new();
        let mut matched = true;
        for (p, q) in pat.iter().zip(req.iter()) {
            if let Some(name) = param_name(p) {
                params.insert(name.to_string(), (*q).to_string());
            } else if p != q {
                matched = false;
                break;
            }
        }
        if matched {
            pattern_matched = true;
            if r.methods.iter().any(|m| m.eq_ignore_ascii_case(method)) {
                return RouteMatch::Hit {
                    pattern: r.route.clone(),
                    path_params: params,
                };
            }
        }
    }
    if pattern_matched {
        RouteMatch::MethodNotAllowed
    } else {
        RouteMatch::NotFound
    }
}

/// Split the catch-all `tail` into an optional explicit version and the
/// remaining route tail: `versions/<v>/<rest...>` → `(Some(v), rest)`;
/// everything else → `(None, tail)`. Leading slashes are normalized away.
pub(super) fn parse_route_tail(tail: &str) -> (Option<String>, String) {
    let trimmed = tail.trim_start_matches('/');
    if let Some(rest) = trimmed.strip_prefix("versions/") {
        let (v, r) = match rest.find('/') {
            Some(i) => (&rest[..i], &rest[i + 1..]),
            None => (rest, ""),
        };
        return (Some(v.to_string()), r.trim_start_matches('/').to_string());
    }
    (None, trimmed.to_string())
}
