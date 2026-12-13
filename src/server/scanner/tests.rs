use super::*;

/// Orphaned unpack process: the .lma unpack timeout
/// drops the `.output()` future — and with it the Child — WITHOUT
/// killing it (no kill_on_drop, no child.kill(); contrast the upload
/// path's wait_child_bounded in http/handlers/files.rs, which kills and
/// reaps on timeout). The orphaned `python -m lite_server unpack`
/// keeps extracting into the staging dir while the timeout arm deletes
/// that dir underneath it, then runs on indefinitely. A timed-out
/// unpack must kill + reap its child, like the upload path does.
#[cfg(unix)]
#[tokio::test]
async fn unpack_timeout_must_not_orphan_the_child_process() {
    // Unique per run so parallel test binaries never share the artifact
    // or shim path.
    let repo = std::env::temp_dir().join(format!(
        "lite-server-unpack-orphan-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = std::fs::remove_dir_all(&repo);
    std::fs::create_dir_all(&repo).unwrap();
    std::fs::write(repo.join("ghost_v1.lma"), b"not-a-real-archive").unwrap();

    // Shim "python": hangs (a stuck unpack) ONLY for commands touching
    // this test's unique repo dir. It is passed explicitly to
    // `auto_unpack_lma_files_with`, so no other test observes it. The
    // unpack timeout below is 3s (not ~300ms) because a first exec of the
    // shim can take several hundred ms under macOS exec-authorization.
    let shim = repo.join("shim-python.sh");
    let pidfile = repo.join("shim.pid");
    std::fs::write(
            &shim,
            format!(
                "#!/bin/sh\ncase \" $* \" in\n  *\"{}\"*)\n    echo $$ > {}\n    exec sleep 300\n    ;;\nesac\nexec python3 \"$@\"\n",
                repo.display(),
                pidfile.display()
            ),
        )
        .unwrap();
    use std::os::unix::fs::PermissionsExt;
    std::fs::set_permissions(&shim, std::fs::Permissions::from_mode(0o755)).unwrap();

    let mut seen = HashSet::new();
    auto_unpack_lma_files_with(&repo, &mut seen, Duration::from_secs(3), shim.as_os_str()).await;
    assert_eq!(seen.len(), 1, "the artifact must have been processed");

    // Poll for the pidfile: the shim hangs until the timeout arm kills
    // it, but its exec+echo may land just after the arm returns.
    let mut pid_contents = None;
    for _ in 0..30 {
        if let Ok(s) = std::fs::read_to_string(&pidfile) {
            pid_contents = Some(s);
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let pid: i32 = pid_contents
        .expect("shim must have started and recorded its pid")
        .trim()
        .parse()
        .unwrap();
    let alive = unsafe { libc::kill(pid, 0) } == 0;
    if alive {
        // Cleanup the demonstrated orphan regardless of the verdict.
        unsafe { libc::kill(pid, libc::SIGKILL) };
    }
    let _ = std::fs::remove_dir_all(&repo);
    assert!(
        !alive,
        "unpack shim pid {pid} survived the timeout: the dropped Child is never killed \
             (an orphaned process racing the staging-dir delete)"
    );
}

/// A shim "python" that writes plausible model content into the staging
/// dir and THEN exits non-zero. The success guard on the unpack exit
/// status is load-bearing: content staged by a failed unpack must never
/// land in the model repository. Asserting on the repo tree (not on the
/// staging dir being empty) distinguishes correct failure handling from
/// a guard that treats a failed unpack as success — that mutant moves
/// the staged `leaked` tree into the repo root.
#[cfg(unix)]
#[tokio::test]
async fn failed_unpack_output_must_not_move_into_repo() {
    // Unique per run so parallel test binaries never share the artifact
    // or shim path.
    let repo = std::env::temp_dir().join(format!(
        "lite-server-unpack-failed-move-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = std::fs::remove_dir_all(&repo);
    std::fs::create_dir_all(&repo).unwrap();
    std::fs::write(repo.join("leaked_v1.lma"), b"not-a-real-archive").unwrap();

    // Shim "python": writes a fake model tree into the staging dir
    // (the last argument, after `--to`) and then fails, mimicking an
    // unpacker that extracted content before hitting a corrupt member.
    // Only commands touching this test's unique repo dir are affected;
    // the shim is passed explicitly to `auto_unpack_lma_files_with`.
    let shim = repo.join("shim-python.sh");
    std::fs::write(
            &shim,
            format!(
                "#!/bin/sh\ncase \" $* \" in\n  *\"{}\"*)\n    last=\"\"\n    for arg in \"$@\"; do last=\"$arg\"; done\n    mkdir -p \"$last/leaked/1\"\n    printf 'def predict(x): return x\\n' > \"$last/leaked/1/model.py\"\n    echo 'synthetic unpack failure' >&2\n    exit 1\n    ;;\nesac\nexec python3 \"$@\"\n",
                repo.display()
            ),
        )
        .unwrap();
    use std::os::unix::fs::PermissionsExt;
    std::fs::set_permissions(&shim, std::fs::Permissions::from_mode(0o755)).unwrap();

    let mut seen = HashSet::new();
    auto_unpack_lma_files_with(&repo, &mut seen, Duration::from_secs(30), shim.as_os_str()).await;
    assert_eq!(seen.len(), 1, "the artifact must have been processed");

    // The load-bearing assertion: staged content from a FAILED unpack
    // is not in the repo. A success-guard mutant moves `leaked/1` here.
    assert!(
        !repo.join("leaked").exists(),
        "staged content from a non-zero-exit unpack must not move into \
             the model repository — found {} in the repo root",
        repo.join("leaked").display()
    );

    // Staging residue is removed and the artifact itself survives.
    let mut entries = tokio::fs::read_dir(&repo).await.unwrap();
    while let Ok(Some(entry)) = entries.next_entry().await {
        let name = entry.file_name().to_string_lossy().to_string();
        assert!(
            !name.starts_with(".tmp-unpack"),
            "staging dir must be cleaned up, found {name}"
        );
        assert!(
            name == "leaked_v1.lma" || name == "shim-python.sh",
            "unexpected residue after failed unpack: {name}"
        );
    }

    let _ = std::fs::remove_dir_all(&repo);
}

#[test]
fn test_matches_patterns() {
    // Wildcard suffix
    assert!(matches_patterns("model.py", &["*.py".to_string()]));
    assert!(!matches_patterns("model.yaml", &["*.py".to_string()]));

    // Exact match
    assert!(matches_patterns(
        "config.yaml",
        &["config.yaml".to_string()]
    ));
    assert!(!matches_patterns(
        "other.yaml",
        &["config.yaml".to_string()]
    ));

    // Empty patterns = match all
    assert!(matches_patterns("anything.txt", &[]));

    // Multiple patterns
    let patterns = vec!["*.py".to_string(), "*.yaml".to_string()];
    assert!(matches_patterns("model.py", &patterns));
    assert!(matches_patterns("config.yaml", &patterns));
    assert!(!matches_patterns("data.json", &patterns));
}

/// BUG: `matches_patterns` is documented as supporting "simple `*`
/// wildcard (e.g., `*.py`, `model_*.yaml`)" and the scaffold template
/// (python/lite_server/init/generator.py) ships `model_*.yaml` as the
/// example value for `hot_reload_patterns`. But a wildcard that is
/// neither a `*.` prefix nor a `.*` suffix falls through to the literal
/// `filename == p` branch, so `model_*.yaml` (and a bare `*`) match
/// nothing: hot reload silently never fires for them.
#[test]
fn test_matches_patterns_mid_string_wildcard() {
    assert!(
        matches_patterns("model_v2.yaml", &["model_*.yaml".to_string()]),
        "`model_*.yaml` — the value advertised by the scaffold template — \
             must match `model_v2.yaml`, not fall through to literal equality"
    );
    assert!(
        matches_patterns("anything.txt", &["*".to_string()]),
        "a bare `*` must match every filename"
    );
}

/// Table-driven contract tests for the documented simple-`*` glob:
/// `*` matches any run of characters (including none), every other
/// character is literal, and multiple `*` segments must match in order
/// with each middle segment consuming a non-overlapping run.
#[test]
fn test_glob_match_table() {
    // (filename, pattern, expected)
    let cases: &[(&str, &str, bool)] = &[
        // Bare/repeated wildcards: empty head AND empty tail.
        ("", "*", true),
        ("anything.txt", "*", true),
        ("x", "**", true),
        ("model_v2.yaml", "**model*.yaml", true),
        // Documented contract values.
        ("model_v2.yaml", "model_*.yaml", true),
        // The literal head must still match literally: `*` cannot
        // consume the head's trailing underscore.
        ("model.yaml", "model_*.yaml", false),
        ("model_.yaml", "model_*.yaml", true), // `*` matches nothing
        ("model.py", "*.py", true),
        ("model.yaml", "*.py", false),
        // Prefix/suffix mismatch.
        ("xmodel_v2.yaml", "model_*.yaml", false),
        ("model_v2.yml", "model_*.yaml", false),
        // Too short to hold both literal runs.
        ("x.yaml", "model_*.yaml", false),
        // Head+tail exactly consume the name: the length check must
        // accept equality, not only strict inequality.
        ("abx", "ab*x", true),
        ("ab", "ab*x", false),
        // Ordered middle segments.
        ("m_v1_v2", "*_v*_v*", true),
        ("m_v_v", "*_v*_v*", true),
        // Second segment must be found AFTER the first one ends.
        ("m_v1x", "*_v*_v*", false),
        ("ab", "*b*b*", false),
        ("abb", "*b*b*", true),
        // Overlapping literal runs: one occurrence cannot serve twice.
        ("aaa", "*aa*aa*", false),
        ("aaaa", "*aa*aa*", true),
        // Segments out of order must not match.
        ("m_v1_v2", "*_v2*_v1", false),
        ("aXbXaXb", "a*X*b*X*b", true),
    ];
    for (filename, pattern, expected) in cases {
        assert_eq!(
            glob_match(filename, pattern),
            *expected,
            "glob_match({filename:?}, {pattern:?})"
        );
    }

    // matches_patterns keeps its any-of wrapper semantics over the table.
    assert!(matches_patterns(
        "m_v1_v2",
        &["*.py".to_string(), "*_v*_v*".to_string()]
    ));
    assert!(!matches_patterns(
        "m_v1_v2",
        &["*.py".to_string(), "*.yaml".to_string()]
    ));
}

/// `group_by_model` must preserve every name/version pair and group all
/// versions of a model under its name — an empty or arbitrary map
/// (the mutation-survivor shape) loses models or versions outright.
#[test]
fn test_group_by_model_groups_versions_under_name() {
    let models = vec![
        RepoModel {
            name: "alpha".to_string(),
            version: "1".to_string(),
        },
        RepoModel {
            name: "beta".to_string(),
            version: "1".to_string(),
        },
        RepoModel {
            name: "alpha".to_string(),
            version: "2".to_string(),
        },
        RepoModel {
            name: "beta".to_string(),
            version: "2".to_string(),
        },
        RepoModel {
            name: "alpha".to_string(),
            version: "3".to_string(),
        },
    ];

    let map = group_by_model(models);

    assert_eq!(map.len(), 2, "exactly the distinct model names");
    let mut alpha: Vec<String> = map
        .get("alpha")
        .expect("alpha must be grouped")
        .iter()
        .map(|m| m.version.clone())
        .collect();
    alpha.sort();
    assert_eq!(alpha, vec!["1", "2", "3"]);
    // Names are preserved on the entries, not just on the key.
    assert!(
        map["alpha"].iter().all(|m| m.name == "alpha"),
        "grouped entries must carry their own name"
    );

    let mut beta: Vec<String> = map
        .get("beta")
        .expect("beta must be grouped")
        .iter()
        .map(|m| m.version.clone())
        .collect();
    beta.sort();
    assert_eq!(beta, vec!["1", "2"]);
    assert!(
        map["beta"].iter().all(|m| m.name == "beta"),
        "grouped entries must carry their own name"
    );

    let total: usize = map.values().map(|v| v.len()).sum();
    assert_eq!(total, 5, "no model/version pair may be dropped");
}

// ===== Regression guard: ensemble detection in scan_repo_models =====

/// Regression guard (fixed in e5e45f4): `scan_repo_models` used to detect
/// ensemble models via `content.contains("ensemble:")`, which matched
/// comments, documentation strings, and other non-structural
/// occurrences, causing false positives. Detection is now structural
/// (`config_content_is_ensemble`).
#[tokio::test]
async fn test_scan_repo_models_ensemble_detection_false_positive_on_comment() {
    let tmp = std::env::temp_dir().join(format!("lite-server-ensemble-fp-{}", std::process::id()));
    let model_dir = tmp.join("test_model").join("1");
    tokio::fs::create_dir_all(&model_dir).await.unwrap();

    // A config.yaml where "ensemble:" only appears in a comment.
    // model.py also exists, so the directory must be discovered as a
    // standard model; the pre-e5e45f4 string-contains check would
    // additionally have misclassified it as ensemble.
    let config = r#"# This model is NOT an ensemble; the line below is a comment.
# ensemble: would be here if it were one
max_batch_size: 4
batch_timeout: 0.05
"#;
    tokio::fs::write(model_dir.join("config.yaml"), config)
        .await
        .unwrap();
    tokio::fs::write(model_dir.join("model.py"), "class MyAPI(LitAPI): pass")
        .await
        .unwrap();

    let result = scan_repo_models(&tmp).await;

    // The ensemble flag is not observable on RepoModel; what we can
    // assert here is that a model with model.py is discovered. The pure
    // false-positive case (comment-only "ensemble:", no model.py) is
    // covered by the next test.
    assert_eq!(result.len(), 1, "model with model.py must be discovered");
    assert_eq!(result[0].name, "test_model");
    assert_eq!(result[0].version, "1");

    let _ = tokio::fs::remove_dir_all(&tmp).await;
}

/// B1b regression guard: pure false positive — no model.py, only
/// config.yaml with "ensemble:" in a comment. The pre-e5e45f4
/// string-contains check incorrectly discovered this as an ensemble
/// model; structural detection must skip it.
#[tokio::test]
async fn test_scan_repo_models_ensemble_detection_pure_false_positive() {
    let tmp = std::env::temp_dir().join(format!("lite-server-ensemble-fp2-{}", std::process::id()));
    let model_dir = tmp.join("no_py_model").join("1");
    tokio::fs::create_dir_all(&model_dir).await.unwrap();

    // config.yaml where "ensemble:" only appears in a YAML comment.
    // No model.py — a genuine ensemble would have `ensemble:` as a YAML
    // key, but this has it as a comment/description string.
    let config = r#"description: "This is not an ensemble model"
# ensemble:
#   steps: ...
max_batch_size: 4
"#;
    tokio::fs::write(model_dir.join("config.yaml"), config)
        .await
        .unwrap();

    let result = scan_repo_models(&tmp).await;

    assert!(
        result.is_empty(),
        "directory with 'ensemble:' only in a comment must NOT be \
             discovered as a model. Got {} model(s).",
        result.len()
    );

    let _ = tokio::fs::remove_dir_all(&tmp).await;
}

// ===== backend-aware discovery =====

/// A Rust-backed version has no model.py; discovery must key off the
/// declared backend executable instead of the Python adapter detail.
#[tokio::test]
async fn test_scan_repo_models_discovers_rust_backend_without_model_py() {
    let tmp = std::env::temp_dir().join(format!("lite-server-scan-rust-{}", std::process::id()));
    let _ = tokio::fs::remove_dir_all(&tmp).await;
    let version_dir = tmp.join("rust_echo").join("1");
    tokio::fs::create_dir_all(version_dir.join("bin"))
        .await
        .unwrap();

    tokio::fs::write(
        version_dir.join("config.yaml"),
        "backend: rust\nbackend_manifest: worker.toml\nbackend_executable: bin/echo-worker\n",
    )
    .await
    .unwrap();
    tokio::fs::write(version_dir.join("bin/echo-worker"), "#!/bin/sh\n")
        .await
        .unwrap();

    let result = scan_repo_models(&tmp).await;
    assert_eq!(
        result.len(),
        1,
        "a Rust version with an executable is a model"
    );
    assert_eq!(result[0].name, "rust_echo");
    assert_eq!(result[0].version, "1");

    let _ = tokio::fs::remove_dir_all(&tmp).await;
}

/// Declaring a backend is not enough: the executable must exist, or the
/// directory is not a loadable model.
#[tokio::test]
async fn test_scan_repo_models_skips_rust_backend_without_executable() {
    let tmp = std::env::temp_dir().join(format!(
        "lite-server-scan-rust-missing-{}",
        std::process::id()
    ));
    let _ = tokio::fs::remove_dir_all(&tmp).await;
    let version_dir = tmp.join("broken_rust").join("1");
    tokio::fs::create_dir_all(&version_dir).await.unwrap();
    tokio::fs::write(
        version_dir.join("config.yaml"),
        "backend: rust\nbackend_manifest: worker.toml\nbackend_executable: bin/missing\n",
    )
    .await
    .unwrap();

    let result = scan_repo_models(&tmp).await;
    assert!(
        result.is_empty(),
        "a missing backend executable is not a model"
    );

    let _ = tokio::fs::remove_dir_all(&tmp).await;
}

/// With no `backend_executable` configured, discovery resolves the
/// conventional default `bin/<model_name>` (+ the platform executable
/// suffix) through the same engine resolver the spawn paths use.
#[tokio::test]
async fn test_scan_repo_models_discovers_rust_backend_via_default_executable() {
    let tmp = std::env::temp_dir().join(format!(
        "lite-server-scan-rust-default-{}",
        std::process::id()
    ));
    let _ = tokio::fs::remove_dir_all(&tmp).await;
    let version_dir = tmp.join("default_rust").join("1");
    tokio::fs::create_dir_all(version_dir.join("bin"))
        .await
        .unwrap();

    tokio::fs::write(version_dir.join("config.yaml"), "backend: rust\n")
        .await
        .unwrap();
    let default_bin = crate::config::default_backend_executable("default_rust");
    tokio::fs::write(version_dir.join(&default_bin), "#!/bin/sh\n")
        .await
        .unwrap();

    let result = scan_repo_models(&tmp).await;
    assert_eq!(
        result.len(),
        1,
        "a Rust version relying on the default executable must be discovered"
    );
    assert_eq!(result[0].name, "default_rust");
    assert_eq!(result[0].version, "1");

    let _ = tokio::fs::remove_dir_all(&tmp).await;
}

/// The default resolves to exactly one path — a binary named anything
/// else in `bin/` must NOT be picked up (no auto-scan of newest binaries).
#[tokio::test]
async fn test_scan_repo_models_skips_rust_backend_when_default_executable_missing() {
    let tmp = std::env::temp_dir().join(format!(
        "lite-server-scan-rust-default-missing-{}",
        std::process::id()
    ));
    let _ = tokio::fs::remove_dir_all(&tmp).await;
    let version_dir = tmp.join("ghost_rust").join("1");
    tokio::fs::create_dir_all(version_dir.join("bin"))
        .await
        .unwrap();

    tokio::fs::write(version_dir.join("config.yaml"), "backend: rust\n")
        .await
        .unwrap();
    // A differently-named binary sits in bin/: the default name is
    // `bin/ghost_rust`, so this version is not discoverable.
    tokio::fs::write(version_dir.join("bin/other-worker"), "#!/bin/sh\n")
        .await
        .unwrap();

    let result = scan_repo_models(&tmp).await;
    assert!(
        result.is_empty(),
        "only the exact default executable path counts; got {:?}",
        result
            .iter()
            .map(|m| format!("{}:{}", m.name, m.version))
            .collect::<Vec<_>>()
    );

    let _ = tokio::fs::remove_dir_all(&tmp).await;
}

// ===== dot-directory skip (staging / VCS / artifact dirs) =====

/// Dot-prefixed directories can never be models (legal model names
/// cannot start with a dot — IDENTIFIER_RE in validation.rs). Staging
/// dirs like `.tmp-upload-*` must not produce ghost model entries.
#[tokio::test]
async fn test_scan_repo_models_skips_dot_directories() {
    let tmp = std::env::temp_dir().join(format!("lite-server-scan-dotskip-{}", std::process::id()));
    let _ = tokio::fs::remove_dir_all(&tmp).await;

    // A staging dir shaped like a model: version dir with model.py.
    let staging = tmp.join(".tmp-upload-abc").join("1");
    tokio::fs::create_dir_all(&staging).await.unwrap();
    tokio::fs::write(staging.join("model.py"), "def predict(x): return x")
        .await
        .unwrap();

    // A real model must still be discovered.
    let real = tmp.join("real_model").join("1");
    tokio::fs::create_dir_all(&real).await.unwrap();
    tokio::fs::write(real.join("model.py"), "def predict(x): return x")
        .await
        .unwrap();

    let result = scan_repo_models(&tmp).await;

    assert_eq!(
        result.len(),
        1,
        "dot directories must be skipped, got {:?}",
        result
            .iter()
            .map(|m| format!("{}:{}", m.name, m.version))
            .collect::<Vec<_>>()
    );
    assert_eq!(result[0].name, "real_model");
    assert_eq!(result[0].version, "1");

    let _ = tokio::fs::remove_dir_all(&tmp).await;
}

// ===== Artifact naming + staging cleanup =====

#[test]
fn test_model_version_from_artifact_packer_convention() {
    assert_eq!(
        model_version_from_artifact(Some(std::ffi::OsStr::new("mymodel_v1.lma"))),
        Some(("mymodel".to_string(), "1".to_string()))
    );
    // "_v" inside the model name must not confuse the split (rfind).
    assert_eq!(
        model_version_from_artifact(Some(std::ffi::OsStr::new("my_vmodel_v2.lma"))),
        Some(("my_vmodel".to_string(), "2".to_string()))
    );
    // Non-conforming names → None (check skipped, still unpacked).
    assert_eq!(
        model_version_from_artifact(Some(std::ffi::OsStr::new("artifact.lma"))),
        None
    );
    assert_eq!(
        model_version_from_artifact(Some(std::ffi::OsStr::new("mymodel_v.lma"))),
        None
    );
    assert_eq!(model_version_from_artifact(None), None);
}

/// A corrupt artifact must leave no staging residue and no model
/// directories behind (the unpack fails inside the staging dir).
#[tokio::test]
async fn test_auto_unpack_corrupt_artifact_leaves_no_staging() {
    let tmp =
        std::env::temp_dir().join(format!("lite-server-unpack-corrupt-{}", std::process::id()));
    let _ = tokio::fs::remove_dir_all(&tmp).await;
    tokio::fs::create_dir_all(&tmp).await.unwrap();
    tokio::fs::write(tmp.join("mymodel_v1.lma"), b"not a zip at all")
        .await
        .unwrap();

    let mut seen = HashSet::new();
    auto_unpack_lma_files(&tmp, &mut seen, Duration::from_secs(30)).await;

    let mut entries = tokio::fs::read_dir(&tmp).await.unwrap();
    while let Ok(Some(entry)) = entries.next_entry().await {
        let name = entry.file_name().to_string_lossy().to_string();
        assert!(
            !name.starts_with(".tmp-unpack"),
            "staging dir must be cleaned up, found {name}"
        );
        assert_eq!(name, "mymodel_v1.lma", "no other residue allowed");
    }

    let _ = tokio::fs::remove_dir_all(&tmp).await;
}

/// The freshness check compares the artifact mtime against the MODEL dir
/// mtime — it never verifies that the artifact's VERSION dir exists. The
/// skip is only valid when the extracted version is already on disk. An
/// artifact for a version that is NOT on disk
/// is skipped whenever the model dir happens to be newer (e.g. another
/// version was uploaded after the artifact was placed), so the version
/// silently never materializes — on every boot, since the seen-set
/// marks it processed too.
#[tokio::test]
async fn test_auto_unpack_does_not_skip_artifact_for_missing_version() {
    let tmp = std::env::temp_dir().join(format!(
        "lite-server-h6-missing-ver-{}-{}",
        std::process::id(),
        uuid::Uuid::new_v4()
    ));
    let _ = tokio::fs::remove_dir_all(&tmp).await;

    // An unrelated on-disk version — the model dir's mtime is "now".
    let v2_dir = tmp.join("mymodel").join("2");
    tokio::fs::create_dir_all(&v2_dir).await.unwrap();
    tokio::fs::write(v2_dir.join("model.py"), "def predict(x): return x\n")
        .await
        .unwrap();

    // A valid artifact for version 1 (which is NOT on disk), packed from
    // a source tree and back-dated to BEFORE the model dir's mtime.
    let src_v1 = tmp.join("src").join("mymodel").join("1");
    tokio::fs::create_dir_all(&src_v1).await.unwrap();
    tokio::fs::write(src_v1.join("model.py"), "def predict(x): return x\n")
        .await
        .unwrap();
    let output =
        tokio::process::Command::new(crate::worker::interpreter::resolve_python_interpreter())
            .args([
                "-m",
                "lite_server.cli",
                "pack",
                tmp.join("src").join("mymodel").to_str().unwrap(),
                "--version",
                "1",
                "--output",
                tmp.to_str().unwrap(),
            ])
            .output()
            .await
            .expect("failed to run lite-server pack");
    assert!(
        output.status.success(),
        "pack failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let artifact = tmp.join("mymodel_v1.lma");
    let old = std::time::SystemTime::now() - std::time::Duration::from_secs(3600);
    std::fs::OpenOptions::new()
        .write(true)
        .open(&artifact)
        .unwrap()
        .set_modified(old)
        .unwrap();

    let mut seen = HashSet::new();
    auto_unpack_lma_files(&tmp, &mut seen, Duration::from_secs(60)).await;

    assert!(
        tmp.join("mymodel").join("1").join("model.py").exists(),
        "an artifact whose version is NOT on disk must be unpacked even \
             when the model dir is newer than the artifact (H6's skip \
             precondition is the VERSION dir being present)"
    );

    let _ = tokio::fs::remove_dir_all(&tmp).await;
}

/// The freshness skip is `version_dir_mtime >= artifact_mtime`: a
/// version dir that is NEWER than the artifact is already up to date
/// and must not be re-unpacked (extractall would clobber it, and the
/// swap-move would replace the whole tree). A sentinel file that the
/// artifact does not contain must survive the scan. This pins the `>=`
/// comparison: a `<` mutant treats a newer dir as stale and re-unpacks,
/// deleting the sentinel. Back-dating the artifact (as in the
/// missing-version test above) makes the ordering deterministic with
/// no mtime-equality assumptions.
#[tokio::test]
async fn test_auto_unpack_skips_fresh_version_dir() {
    let tmp = std::env::temp_dir().join(format!(
        "lite-server-unpack-fresh-{}-{}",
        std::process::id(),
        uuid::Uuid::new_v4()
    ));
    let _ = tokio::fs::remove_dir_all(&tmp).await;

    // Version dir already on disk, with a sentinel the artifact lacks.
    let v1_dir = tmp.join("mymodel").join("1");
    tokio::fs::create_dir_all(&v1_dir).await.unwrap();
    tokio::fs::write(v1_dir.join("model.py"), "def predict(x): return x\n")
        .await
        .unwrap();
    tokio::fs::write(v1_dir.join("sentinel.txt"), "do not clobber\n")
        .await
        .unwrap();

    // A valid artifact for the SAME version, back-dated so the version
    // dir is strictly newer — the freshness precondition.
    let src_v1 = tmp.join("src").join("mymodel").join("1");
    tokio::fs::create_dir_all(&src_v1).await.unwrap();
    tokio::fs::write(src_v1.join("model.py"), "def predict(x): return x\n")
        .await
        .unwrap();
    let output =
        tokio::process::Command::new(crate::worker::interpreter::resolve_python_interpreter())
            .args([
                "-m",
                "lite_server.cli",
                "pack",
                tmp.join("src").join("mymodel").to_str().unwrap(),
                "--version",
                "1",
                "--output",
                tmp.to_str().unwrap(),
            ])
            .output()
            .await
            .expect("failed to run lite-server pack");
    assert!(
        output.status.success(),
        "pack failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let artifact = tmp.join("mymodel_v1.lma");
    let old = std::time::SystemTime::now() - std::time::Duration::from_secs(3600);
    std::fs::OpenOptions::new()
        .write(true)
        .open(&artifact)
        .unwrap()
        .set_modified(old)
        .unwrap();

    let mut seen = HashSet::new();
    auto_unpack_lma_files(&tmp, &mut seen, Duration::from_secs(60)).await;

    assert!(
        tmp.join("mymodel").join("1").join("sentinel.txt").exists(),
        "a version dir newer than the artifact is fresh (mtime >=): the \
             tree must not be re-unpacked and replaced"
    );

    let _ = tokio::fs::remove_dir_all(&tmp).await;
}

/// Manifest.name traversal, unpacker side: the scanner's
/// auto-unpack runs `unpack --to <staging>` WITHOUT --flat, so the
/// unpacker prepends `manifest.name` as the top-level directory
/// (`target_dir / manifest.name`) — and nothing validates that name.
/// A crafted artifact with `name: "../escaped"` escapes the staging
/// dir and extracts into the repo root directly (bypassing the
/// staging + swap pipeline — non-atomic, partial content visible);
/// `../../` escapes the repo entirely (arbitrary write wherever the
/// server user can write). Legal model names match IDENTIFIER_RE
/// (`^[a-zA-Z0-9_-]+$`); the unpack target must be rejected or
/// sanitized when the manifest name is not a plain identifier.
#[tokio::test]
async fn test_auto_unpack_rejects_manifest_name_traversal() {
    let tmp = std::env::temp_dir().join(format!(
        "lite-server-unpack-traversal-{}-{}",
        std::process::id(),
        uuid::Uuid::new_v4()
    ));
    let _ = tokio::fs::remove_dir_all(&tmp).await;
    tokio::fs::create_dir_all(&tmp).await.unwrap();

    // Craft a checksummed-valid artifact whose manifest name escapes
    // the staging dir. Python zipfile sanitizes MEMBER names, but the
    // prepend-name target directory is built from the raw manifest.
    let craft = tmp.join("craft.py");
    tokio::fs::write(
        &craft,
        r#"
import hashlib, json, sys, zipfile
out = sys.argv[1]
content = b"def predict(x): return x\n"
manifest = {
    "manifest_version": "1.0",
    "name": "../escaped_evil",
    "version": "1",
    "created_at": "2026-08-14T00:00:00Z",
    "files": {"1/model.py": {"size": len(content), "sha256": hashlib.sha256(content).hexdigest()}},
    "signature": "",
}
with zipfile.ZipFile(out, "w") as zf:
    zf.writestr("manifest.json", json.dumps(manifest))
    zf.writestr("1/model.py", content)
"#,
    )
    .await
    .unwrap();
    let artifact = tmp.join("evil_v1.lma");
    let output =
        tokio::process::Command::new(crate::worker::interpreter::resolve_python_interpreter())
            .arg(&craft)
            .arg(&artifact)
            .output()
            .await
            .expect("failed to run craft script");
    assert!(
        output.status.success(),
        "craft failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );

    let mut seen = HashSet::new();
    auto_unpack_lma_files(&tmp, &mut seen, Duration::from_secs(60)).await;

    assert!(
        !tmp.join("escaped_evil").exists(),
        "a manifest name with '..' must not escape the staging dir — \
             content landed directly in the repo root, bypassing staging/swap"
    );

    let _ = tokio::fs::remove_dir_all(&tmp).await;
}

/// `seen` must be pruned against the artifacts
/// currently on disk after each scan. A replaced artifact (same path,
/// new mtime) must not leave its old (path, mtime) entry behind —
/// otherwise control_mode="auto" + high-churn artifact replacement grows
/// the set monotonically. The unpack itself fails here (fake content) —
/// irrelevant: the entry is recorded before the attempt.
#[tokio::test]
async fn auto_unpack_prunes_seen_entries_for_replaced_artifacts() {
    use std::io::Write;
    let tmp = std::env::temp_dir().join(format!("lite-server-seen-prune-{}", std::process::id()));
    let _ = tokio::fs::remove_dir_all(&tmp).await;
    tokio::fs::create_dir_all(&tmp).await.unwrap();
    let artifact = tmp.join("m_v1.lma");
    let t1 = std::time::SystemTime::UNIX_EPOCH + std::time::Duration::from_secs(1_700_000_000);
    let t2 = t1 + std::time::Duration::from_secs(1_000);

    let write_with_mtime = |mtime: std::time::SystemTime| {
        let mut f = std::fs::File::create(&artifact).unwrap();
        f.write_all(b"not a zip").unwrap();
        f.set_times(std::fs::FileTimes::new().set_modified(mtime))
            .unwrap();
    };

    let mut seen = HashSet::new();
    write_with_mtime(t1);
    auto_unpack_lma_files(&tmp, &mut seen, Duration::from_secs(30)).await;
    assert_eq!(
        seen.iter().cloned().collect::<Vec<_>>(),
        vec![(artifact.clone(), t1)],
        "the first scan must record the artifact's (path, mtime)"
    );

    write_with_mtime(t2);
    auto_unpack_lma_files(&tmp, &mut seen, Duration::from_secs(30)).await;
    assert_eq!(
        seen.iter().cloned().collect::<Vec<_>>(),
        vec![(artifact.clone(), t2)],
        "a replaced artifact must leave only the new (path, mtime) entry"
    );

    let _ = tokio::fs::remove_dir_all(&tmp).await;
}

/// The walk now runs on the blocking pool; discovery rules must be
/// unchanged: every `model.py` version is found, dot staging dirs and
/// stray files are not models.
#[tokio::test]
async fn scan_repo_models_discovers_after_blocking_offload() {
    let tmp = std::env::temp_dir().join(format!(
        "lite-server-scan-offload-{}-{}",
        std::process::id(),
        uuid::Uuid::new_v4()
    ));
    let _ = tokio::fs::remove_dir_all(&tmp).await;
    for (name, version) in [("alpha", "1"), ("alpha", "2"), ("beta", "1")] {
        let dir = tmp.join(name).join(version);
        tokio::fs::create_dir_all(&dir).await.unwrap();
        tokio::fs::write(dir.join("model.py"), "x = 1\n")
            .await
            .unwrap();
    }
    tokio::fs::write(tmp.join("notes.txt"), b"x").await.unwrap();
    let staging = tmp.join(".tmp-upload-x").join("1");
    tokio::fs::create_dir_all(&staging).await.unwrap();
    tokio::fs::write(staging.join("model.py"), "x = 1\n")
        .await
        .unwrap();

    let mut found: Vec<String> = scan_repo_models(&tmp)
        .await
        .into_iter()
        .map(|m| format!("{}:{}", m.name, m.version))
        .collect();
    found.sort();
    assert_eq!(found, vec!["alpha:1", "alpha:2", "beta:1"]);

    let _ = tokio::fs::remove_dir_all(&tmp).await;
}
