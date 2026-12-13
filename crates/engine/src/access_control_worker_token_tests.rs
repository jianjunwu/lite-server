    // ===== worker loopback allowlist =====

    #[test]
    fn worker_token_allows_exact_read_and_infer_paths() {
        for (method, path) in [
            ("GET", "/v2/models"),
            ("GET", "/v2/models/"),
            ("GET", "/metrics"),
            ("GET", "/metrics/"),
            ("POST", "/v2/models/echo/infer"),
            ("POST", "/v2/models/echo/infer/"),
            ("POST", "/v2/models/echo/versions/1/infer"),
            ("POST", "/v2/models/echo/versions/1/infer/"),
        ] {
            assert!(
                worker_token_allows(method, path),
                "{method} {path} must be within the worker allowlist"
            );
        }
    }

    #[test]
    fn worker_token_allows_rejects_everything_else() {
        for (method, path) in [
            // Admin mutations.
            ("POST", "/v2/models/echo/reload"),
            ("POST", "/v2/models/echo/versions/1/reload"),
            ("POST", "/v2/repository/models/echo/versions/1/load"),
            ("DELETE", "/v2/models/echo"),
            ("PUT", "/v2/models/echo/routing"),
            ("PATCH", "/v2/models/echo/versions/1/config"),
            // Wrong method for an allowlisted shape.
            ("POST", "/v2/models"),
            ("GET", "/v2/models/echo/infer"),
            ("POST", "/metrics"),
            // Other reads are not worker capability.
            ("GET", "/v2/models/echo"),
            ("GET", "/v2/models/echo/versions"),
            ("GET", "/v2/models/echo/versions/1"),
            ("GET", "/info"),
            // Malformed or broader shapes.
            ("POST", "/v2/models//infer"),
            ("POST", "/v2/models/echo/versions//infer"),
            ("POST", "/v2/models/echo/versions/1/extra/infer"),
            ("POST", "/v2/models/echo/infer/extra"),
            ("GET", "/v2/models/echo/infer/extra"),
            ("POST", "/v2/models/echo/versions/infer"),
            ("GET", "/v2/modelsX"),
            ("GET", "/metricsx"),
            ("GET", "/v2/models//"),
            ("GET", "/v2/models/echo//"),
        ] {
            assert!(
                !worker_token_allows(method, path),
                "{method} {path} must not be admitted by a worker token"
            );
        }
    }

