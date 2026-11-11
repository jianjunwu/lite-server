// Test moved out of the enclosing module to keep its file under the ratchet.
#[tokio::test]
    async fn test_scan_repository_ensemble_detection_false_positive_on_comment() {
        let repo = std::env::temp_dir().join(format!(
            "lite-server-scan-ensemble-fp-{}",
            std::process::id()
        ));
        let model_dir = repo.join("test_model").join("1");
        tokio::fs::create_dir_all(&model_dir).await.unwrap();

        // A model.py exists — this is a LitAPI model.
        tokio::fs::write(model_dir.join("model.py"), "# dummy model")
            .await
            .unwrap();

        // config.yaml where "ensemble:" appears only in a YAML comment.
        // A properly-structured check would classify this as LitAPI.
        tokio::fs::write(
            model_dir.join("config.yaml"),
            "# ensemble: this is only a comment, not a real ensemble\nmax_batch_size: 4\n",
        )
        .await
        .unwrap();

        let result = scan_repository(&repo).await;

        // The directory should be discovered (model.py exists).
        assert_eq!(result.len(), 1, "model with model.py must be discovered");

        let entry = &result[0];
        assert_eq!(entry["name"], "test_model");
        assert_eq!(entry["version"], "1");

        // Regression guard (fixed in e5e45f4): the string-contains check
        // would have matched the "ensemble:" comment and reported the type
        // as "ensemble"; structural detection reports "litapi".
        assert_eq!(
            entry["type"].as_str().unwrap(),
            "litapi",
            "model with model.py and 'ensemble:' only in a comment must be \
             classified as 'litapi', not '{}'.",
            entry["type"].as_str().unwrap_or("")
        );

        let _ = tokio::fs::remove_dir_all(&repo).await;
    }
