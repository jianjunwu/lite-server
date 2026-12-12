//! Backend-neutral worker launch specification and the Python factory.
//!
//! The initial spawn and the respawn path must produce the same command; when
//! they drifted, a replacement silently lost a flag or ran with a different
//! CWD. One spec built by one factory is the single source of truth. This adds
//! `BackendKind` and the Rust manifest factory alongside the Python one.

use std::ffi::{OsStr, OsString};
use std::fmt;
use std::path::{Path, PathBuf};
use std::time::Duration;

use tokio::process::Command;

use crate::domain::BackendKind;
use crate::error::AppError;

/// Everything needed to start one worker process.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct WorkerLaunchSpec {
    pub program: OsString,
    pub args: Vec<OsString>,
    pub env: Vec<(OsString, OsString)>,
    pub cwd: Option<PathBuf>,
    pub startup_timeout: Duration,
}

impl WorkerLaunchSpec {
    /// Convert the spec into the process command shared by spawn and respawn.
    ///
    /// `kill_on_drop(true)` is the orphan safety net for paths that bypass
    /// graceful shutdown (panic, runtime drop): the child is killed when the
    /// `Child` handle is dropped instead of outliving the server and stealing
    /// the re-bound ZMQ socket.
    pub(crate) fn to_command(&self) -> Command {
        let mut cmd = Command::new(&self.program);
        cmd.args(&self.args);
        for (key, value) in &self.env {
            cmd.env(key, value);
        }
        if let Some(cwd) = &self.cwd {
            cmd.current_dir(cwd);
        }
        #[cfg(unix)]
        {
            // Detach the worker from the terminal's process group so Ctrl+C
            // (SIGINT) only reaches the server. Without this the workers catch
            // KeyboardInterrupt and start their own teardown, racing the
            // server's graceful shutdown ("exited unexpectedly", "ZMQ raw send
            // error"). The group also gives the tree guard a handle: it
            // signals `-pid` to kill the worker and its descendants, which
            // `kill_on_drop` (direct child only) cannot reach.
            cmd.process_group(0);
        }
        #[cfg(windows)]
        {
            // Windows mirror of the process-group detach above: without its
            // own group the worker receives the console's Ctrl+C alongside
            // the core and starts its own teardown, racing the core-owned
            // graceful shutdown. Tree/orphan supervision is the Job Object's
            // job (win_job.rs), not the process group's.
            // Protocol workers need no console: stdout/stderr still use the
            // inherited pipes, while CREATE_NO_WINDOW keeps console Ctrl+C
            // and close broadcasts from racing the core-owned graceful stop.
            cmd.creation_flags(
                windows_sys::Win32::System::Threading::CREATE_NEW_PROCESS_GROUP
                    | windows_sys::Win32::System::Threading::CREATE_NO_WINDOW,
            );
        }
        cmd.kill_on_drop(true);
        cmd
    }

    /// Start a builder from the two fields every launch needs.
    pub(crate) fn builder(
        program: impl Into<OsString>,
        args: Vec<OsString>,
    ) -> WorkerLaunchSpecBuilder {
        WorkerLaunchSpecBuilder {
            program: program.into(),
            args,
            env: Vec::new(),
            cwd: None,
            startup_timeout: Duration::ZERO,
        }
    }
}

/// Structured rejection from [`WorkerLaunchSpecBuilder::build`].
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum LaunchSpecError {
    /// The program path is empty; there is nothing to spawn.
    EmptyProgram,
    /// The argv is empty; every supported backend expects at least one flag.
    EmptyArgs,
}

impl fmt::Display for LaunchSpecError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::EmptyProgram => write!(f, "worker launch spec has an empty program"),
            Self::EmptyArgs => write!(f, "worker launch spec has an empty argv"),
        }
    }
}

impl std::error::Error for LaunchSpecError {}

/// Checked builder for [`WorkerLaunchSpec`].
///
/// `program` and `args` are constructor arguments because a spec without them
/// is meaningless; `env`, `cwd`, and `startup_timeout` default to empty, none,
/// and zero (every production factory sets all three explicitly).
#[derive(Clone, Debug)]
#[must_use]
pub(crate) struct WorkerLaunchSpecBuilder {
    program: OsString,
    args: Vec<OsString>,
    env: Vec<(OsString, OsString)>,
    cwd: Option<PathBuf>,
    startup_timeout: Duration,
}

impl WorkerLaunchSpecBuilder {
    /// Replace the environment overrides applied on top of the inherited one.
    pub(crate) fn env(mut self, env: Vec<(OsString, OsString)>) -> Self {
        self.env = env;
        self
    }

    /// Set the working directory the worker starts in.
    pub(crate) fn cwd(mut self, cwd: PathBuf) -> Self {
        self.cwd = Some(cwd);
        self
    }

    /// Set how long the owner waits for the worker handshake.
    pub(crate) fn startup_timeout(mut self, startup_timeout: Duration) -> Self {
        self.startup_timeout = startup_timeout;
        self
    }

    /// Validate and produce the spec.
    ///
    /// # Errors
    ///
    /// Returns [`LaunchSpecError::EmptyProgram`] when the program path is
    /// empty and [`LaunchSpecError::EmptyArgs`] when the argv is empty; both
    /// would otherwise surface as a confusing spawn failure.
    pub(crate) fn build(self) -> Result<WorkerLaunchSpec, LaunchSpecError> {
        if self.program.is_empty() {
            return Err(LaunchSpecError::EmptyProgram);
        }
        if self.args.is_empty() {
            return Err(LaunchSpecError::EmptyArgs);
        }
        Ok(WorkerLaunchSpec {
            program: self.program,
            args: self.args,
            env: self.env,
            cwd: self.cwd,
            startup_timeout: self.startup_timeout,
        })
    }
}

/// Launches one worker process from a spec.
///
/// The engine-side port: the production adapter spawns a child process, while
/// tests can substitute a launcher that records the command without spawning.
pub(crate) trait WorkerLauncher: Send + Sync {
    fn command(&self, spec: &WorkerLaunchSpec) -> Command;
}

/// Production launcher: a real child process with kill-on-drop.
#[derive(Debug, Default)]
pub(crate) struct ProcessLauncher;

impl WorkerLauncher for ProcessLauncher {
    fn command(&self, spec: &WorkerLaunchSpec) -> Command {
        spec.to_command()
    }
}

/// Inputs of the Python backend factory.
pub(crate) struct PythonWorkerParams<'a> {
    pub model_name: &'a str,
    pub version: &'a str,
    pub model_dir: &'a Path,
    pub device: &'a str,
    pub worker_id: usize,
    pub endpoint: &'a str,
    pub log_level: &'a str,
    pub continuous_batching: bool,
    pub server_http: Option<&'a str>,
    /// Per-worker loopback credential; see
    /// `crate::access_control::worker_token_allows`.
    pub server_token: &'a str,
    pub startup_timeout: f32,
    /// Owned so callers can compute the module path inline without a separate
    /// binding (the file-size ratchet counts every non-comment line).
    pub python_module_dir: Option<String>,
    /// Interpreter resolved once by the owner (server config or test). Passing
    /// it explicitly keeps worker tests independent of process-global
    /// `LITESERVER_PYTHON` mutations.
    pub interpreter: &'a std::ffi::OsStr,
}

/// Build the Python worker launch spec.
///
/// The argv is the 0.8 contract consumed by `lite_server.worker.inference`;
/// it is reproduced byte-for-byte so the unification is behavior-preserving.
/// `PYTHONPATH` is read with `var_os`, so a non-UTF8 inherited value is
/// preserved instead of silently dropped.
pub(crate) fn python_launch_spec(
    params: &PythonWorkerParams<'_>,
) -> Result<WorkerLaunchSpec, AppError> {
    WorkerLaunchSpec::builder(params.interpreter, python_worker_args(params))
        .env(with_worker_token(
            pythonpath_env(
                params.python_module_dir.as_deref(),
                std::env::var_os("PYTHONPATH").as_deref(),
            ),
            params.server_token,
        ))
        .cwd(params.model_dir.to_path_buf())
        .startup_timeout(Duration::from_secs_f32(params.startup_timeout))
        .build()
        .map_err(|error| AppError::Config(format!("invalid python worker launch spec: {error}")))
}

/// Inputs of the Rust backend factory.
///
/// `executable` is the config-declared or default-resolved path relative to
/// the version directory (`ModelConfig::rust_backend_executable` is the single
/// resolver); `manifest` is the optional config-declared path, passed through
/// as `--manifest` only when present. `config::validate_backend` has already
/// confined both to the version directory.
pub(crate) struct RustWorkerParams<'a> {
    pub model_name: &'a str,
    pub version: &'a str,
    pub model_dir: &'a Path,
    pub executable: &'a str,
    pub manifest: Option<&'a str>,
    pub device: &'a str,
    pub worker_id: usize,
    pub endpoint: &'a str,
    pub log_level: &'a str,
    pub continuous_batching: bool,
    pub server_http: Option<&'a str>,
    /// Per-worker loopback credential; see
    /// `crate::access_control::worker_token_allows`.
    pub server_token: &'a str,
    pub startup_timeout: f32,
}

/// Build the Rust worker launch spec.
///
/// The argv contract is implemented by `lite-server-worker`; the executable is
/// user-built and lives inside the version directory. The manifest, when
/// configured, is passed through for the worker's own configuration loading;
/// without one the `--manifest` flag is omitted entirely (the worker's
/// `manifest_path` stays `None`).
pub(crate) fn rust_launch_spec(
    params: &RustWorkerParams<'_>,
) -> Result<WorkerLaunchSpec, AppError> {
    WorkerLaunchSpec::builder(
        params.model_dir.join(params.executable),
        rust_worker_args(params),
    )
    .env(with_worker_token(Vec::new(), params.server_token))
    .cwd(params.model_dir.to_path_buf())
    .startup_timeout(Duration::from_secs_f32(params.startup_timeout))
    .build()
    .map_err(|error| AppError::Config(format!("invalid rust worker launch spec: {error}")))
}

fn rust_worker_args(params: &RustWorkerParams<'_>) -> Vec<OsString> {
    let mut args = vec![
        OsString::from("--model-name"),
        OsString::from(params.model_name),
        OsString::from("--version"),
        OsString::from(params.version),
        OsString::from("--config"),
        params.model_dir.join("config.yaml").into_os_string(),
    ];
    if let Some(manifest) = params.manifest {
        args.push(OsString::from("--manifest"));
        args.push(params.model_dir.join(manifest).into_os_string());
    }
    args.extend([
        OsString::from("--device"),
        OsString::from(params.device),
        OsString::from("--worker-id"),
        OsString::from(params.worker_id.to_string()),
        OsString::from("--endpoint"),
        OsString::from(params.endpoint),
        OsString::from("--log-level"),
        OsString::from(params.log_level),
    ]);
    if params.continuous_batching {
        args.push(OsString::from("--continuous-batching"));
    }
    if let Some(server_http) = params.server_http {
        args.push(OsString::from("--server-http"));
        args.push(OsString::from(server_http));
    }
    args
}

/// Reject a backend kind this build cannot launch.
pub(crate) fn ensure_supported_backend(
    backend: BackendKind,
    model_name: &str,
    version: &str,
) -> Result<(), crate::error::AppError> {
    match backend {
        BackendKind::Python | BackendKind::Rust => Ok(()),
        BackendKind::External => Err(crate::error::AppError::Config(format!(
            "backend \"external\" is not supported for {} version {}",
            model_name, version
        ))),
    }
}

fn python_worker_args(params: &PythonWorkerParams<'_>) -> Vec<OsString> {
    let mut args = vec![
        OsString::from("-m"),
        OsString::from("lite_server.worker.inference"),
        OsString::from("--model-name"),
        OsString::from(params.model_name),
        OsString::from("--version"),
        OsString::from(params.version),
        OsString::from("--model-py"),
        params.model_dir.join("model.py").into_os_string(),
        OsString::from("--config"),
        params.model_dir.join("config.yaml").into_os_string(),
        OsString::from("--device"),
        OsString::from(params.device),
        OsString::from("--worker-id"),
        OsString::from(params.worker_id.to_string()),
        OsString::from("--endpoint"),
        OsString::from(params.endpoint),
        OsString::from("--log-level"),
        OsString::from(params.log_level),
    ];
    if params.continuous_batching {
        args.push(OsString::from("--continuous-batching"));
    }
    if let Some(server_http) = params.server_http {
        args.push(OsString::from("--server-http"));
        args.push(OsString::from(server_http));
    }
    args
}

/// Append the per-worker loopback credential to the inherited environment.
///
/// The token is delivered through the environment, never argv, so it does not
/// appear in process listings. A worker presents it only on the allowlisted
/// loopback paths.
fn with_worker_token(mut env: Vec<(OsString, OsString)>, token: &str) -> Vec<(OsString, OsString)> {
    env.push((
        OsString::from("LITESERVER_WORKER_TOKEN"),
        OsString::from(token),
    ));
    env
}

/// Prepend the bundled module dir to `PYTHONPATH`, preserving an inherited
/// value exactly as the 0.8 spawn path did.
fn pythonpath_env(
    module_dir: Option<&str>,
    inherited: Option<&OsStr>,
) -> Vec<(OsString, OsString)> {
    let Some(module_dir) = module_dir.filter(|dir| !dir.is_empty()) else {
        return Vec::new();
    };
    let inherited = inherited.unwrap_or_else(|| OsStr::new(""));
    let mut value = OsString::new();
    if !inherited.is_empty() {
        value.push(inherited);
        value.push(if cfg!(windows) { ";" } else { ":" });
    }
    value.push(module_dir);
    vec![(OsString::from("PYTHONPATH"), value)]
}

#[cfg(test)]
mod tests {
    use super::*;

    fn base_params(model_dir: &Path) -> PythonWorkerParams<'_> {
        PythonWorkerParams {
            model_name: "echo",
            version: "1",
            model_dir,
            device: "cpu:0",
            worker_id: 2,
            endpoint: "ipc://echo.sock",
            log_level: "info",
            continuous_batching: false,
            server_http: None,
            server_token: "token-abc",
            startup_timeout: 30.0,
            python_module_dir: None,
            interpreter: std::ffi::OsStr::new("python3"),
        }
    }

    #[test]
    fn python_args_are_byte_for_byte_stable() {
        let model_dir = PathBuf::from("models").join("echo");
        let mut params = base_params(&model_dir);
        params.continuous_batching = true;
        params.server_http = Some("http://127.0.0.1:8000");

        let expected = vec![
            OsString::from("-m"),
            OsString::from("lite_server.worker.inference"),
            OsString::from("--model-name"),
            OsString::from("echo"),
            OsString::from("--version"),
            OsString::from("1"),
            OsString::from("--model-py"),
            model_dir.join("model.py").into_os_string(),
            OsString::from("--config"),
            model_dir.join("config.yaml").into_os_string(),
            OsString::from("--device"),
            OsString::from("cpu:0"),
            OsString::from("--worker-id"),
            OsString::from("2"),
            OsString::from("--endpoint"),
            OsString::from("ipc://echo.sock"),
            OsString::from("--log-level"),
            OsString::from("info"),
            OsString::from("--continuous-batching"),
            OsString::from("--server-http"),
            OsString::from("http://127.0.0.1:8000"),
        ];

        assert_eq!(python_worker_args(&params), expected);
    }

    #[test]
    fn optional_flags_are_absent_when_disabled() {
        let model_dir = PathBuf::from("models").join("echo");
        let args = python_worker_args(&base_params(&model_dir));

        assert!(!args.iter().any(|arg| arg == "--continuous-batching"));
        assert!(!args.iter().any(|arg| arg == "--server-http"));
    }

    #[test]
    fn pythonpath_preserves_and_prepends_inherited_value() {
        let inherited = OsStr::new("/existing/python");
        let env = pythonpath_env(Some("/opt/lite/python"), Some(inherited));
        let separator = if cfg!(windows) { ";" } else { ":" };
        assert_eq!(
            env,
            vec![(
                OsString::from("PYTHONPATH"),
                OsString::from(format!("/existing/python{separator}/opt/lite/python")),
            )]
        );
    }

    #[test]
    fn pythonpath_is_module_dir_when_nothing_is_inherited() {
        assert_eq!(
            pythonpath_env(Some("/opt/lite/python"), None),
            vec![(
                OsString::from("PYTHONPATH"),
                OsString::from("/opt/lite/python"),
            )]
        );
    }

    #[test]
    fn pythonpath_is_absent_without_a_module_dir() {
        assert!(pythonpath_env(None, Some(OsStr::new("/existing"))).is_empty());
        assert!(pythonpath_env(Some(""), Some(OsStr::new("/existing"))).is_empty());
    }

    #[test]
    fn spec_carries_cwd_and_startup_timeout() {
        let model_dir = PathBuf::from("models").join("echo");
        let spec = python_launch_spec(&base_params(&model_dir)).unwrap();

        assert_eq!(spec.cwd.as_deref(), Some(model_dir.as_path()));
        assert_eq!(spec.startup_timeout, Duration::from_secs_f32(30.0));
    }

    fn rust_params(model_dir: &Path) -> RustWorkerParams<'_> {
        RustWorkerParams {
            model_name: "echo",
            version: "1",
            model_dir,
            executable: "bin/echo-worker",
            manifest: Some("worker.toml"),
            device: "cpu:0",
            worker_id: 2,
            endpoint: "ipc://echo.sock",
            log_level: "info",
            continuous_batching: false,
            server_http: None,
            server_token: "token-rust",
            startup_timeout: 15.0,
        }
    }

    fn env_value<'a>(spec: &'a WorkerLaunchSpec, name: &str) -> Option<&'a OsStr> {
        spec.env
            .iter()
            .find(|(key, _)| key == name)
            .map(|(_, value)| value.as_os_str())
    }

    #[test]
    fn python_and_rust_specs_carry_the_worker_token_in_the_environment() {
        let model_dir = PathBuf::from("models").join("echo");
        let python = python_launch_spec(&base_params(&model_dir)).unwrap();
        assert_eq!(
            env_value(&python, "LITESERVER_WORKER_TOKEN"),
            Some(OsStr::new("token-abc")),
            "the Python worker must receive its loopback credential through the environment"
        );
        assert!(
            !python.args.iter().any(|arg| arg == "token-abc"),
            "the token must never appear in argv"
        );

        let rust = rust_launch_spec(&rust_params(&model_dir)).unwrap();
        assert_eq!(
            env_value(&rust, "LITESERVER_WORKER_TOKEN"),
            Some(OsStr::new("token-rust")),
            "the Rust worker must receive its loopback credential through the environment"
        );
        assert!(
            !rust.args.iter().any(|arg| arg == "token-rust"),
            "the token must never appear in argv"
        );
    }

    #[test]
    fn rust_launch_uses_the_sdk_argv_contract() {
        let model_dir = PathBuf::from("models").join("echo");
        let mut params = rust_params(&model_dir);
        params.continuous_batching = true;
        params.server_http = Some("http://127.0.0.1:8000");
        let spec = rust_launch_spec(&params).unwrap();

        assert_eq!(
            spec.program,
            model_dir.join("bin/echo-worker").into_os_string()
        );
        assert_eq!(spec.cwd.as_deref(), Some(model_dir.as_path()));
        assert!(
            !spec.env.iter().any(|(key, _)| key == "PYTHONPATH"),
            "Rust workers inherit no PYTHONPATH"
        );
        assert_eq!(spec.startup_timeout, Duration::from_secs_f32(15.0));

        let expected = vec![
            OsString::from("--model-name"),
            OsString::from("echo"),
            OsString::from("--version"),
            OsString::from("1"),
            OsString::from("--config"),
            model_dir.join("config.yaml").into_os_string(),
            OsString::from("--manifest"),
            model_dir.join("worker.toml").into_os_string(),
            OsString::from("--device"),
            OsString::from("cpu:0"),
            OsString::from("--worker-id"),
            OsString::from("2"),
            OsString::from("--endpoint"),
            OsString::from("ipc://echo.sock"),
            OsString::from("--log-level"),
            OsString::from("info"),
            OsString::from("--continuous-batching"),
            OsString::from("--server-http"),
            OsString::from("http://127.0.0.1:8000"),
        ];
        assert_eq!(spec.args, expected);
    }

    #[test]
    fn rust_launch_omits_the_manifest_flag_when_unconfigured() {
        let model_dir = PathBuf::from("models").join("echo");
        let mut params = rust_params(&model_dir);
        params.manifest = None;
        let spec = rust_launch_spec(&params).unwrap();

        assert!(
            !spec.args.iter().any(|arg| arg == "--manifest"),
            "no --manifest argument may be emitted without a configured manifest: {:?}",
            spec.args
        );
        // The surrounding flags keep their relative order (the worker argv
        // contract is order-stable for operators reading process listings).
        let expected = vec![
            OsString::from("--model-name"),
            OsString::from("echo"),
            OsString::from("--version"),
            OsString::from("1"),
            OsString::from("--config"),
            model_dir.join("config.yaml").into_os_string(),
            OsString::from("--device"),
            OsString::from("cpu:0"),
            OsString::from("--worker-id"),
            OsString::from("2"),
            OsString::from("--endpoint"),
            OsString::from("ipc://echo.sock"),
            OsString::from("--log-level"),
            OsString::from("info"),
        ];
        assert_eq!(spec.args, expected);
    }

    #[test]
    fn external_backend_is_rejected_at_launch() {
        let err = ensure_supported_backend(BackendKind::External, "m", "1").unwrap_err();
        assert!(err.to_string().contains("external"), "{err}");
    }

    fn launcher_spec() -> WorkerLaunchSpec {
        WorkerLaunchSpec::builder(OsString::from("/bin/echo"), vec![OsString::from("hello")])
            .env(vec![(OsString::from("A"), OsString::from("1"))])
            .startup_timeout(Duration::from_secs(1))
            .build()
            .unwrap()
    }

    #[test]
    fn process_launcher_uses_the_spec_program() {
        let cmd = ProcessLauncher.command(&launcher_spec());
        assert_eq!(cmd.as_std().get_program(), OsStr::new("/bin/echo"));
    }

    #[test]
    fn builder_rejects_an_empty_program() {
        let err = WorkerLaunchSpec::builder(OsString::new(), vec![OsString::from("-m")])
            .build()
            .unwrap_err();
        assert_eq!(err, LaunchSpecError::EmptyProgram);
    }

    #[test]
    fn builder_rejects_empty_args() {
        let err = WorkerLaunchSpec::builder(OsString::from("/bin/echo"), Vec::new())
            .build()
            .unwrap_err();
        assert_eq!(err, LaunchSpecError::EmptyArgs);
    }

    #[test]
    fn builder_matches_the_equivalent_struct_literal() {
        let model_dir = PathBuf::from("models").join("echo");
        let built = WorkerLaunchSpec::builder(
            OsString::from("python3"),
            vec![
                OsString::from("-m"),
                OsString::from("lite_server.worker.inference"),
            ],
        )
        .env(vec![(
            OsString::from("PYTHONPATH"),
            OsString::from("/opt/lite"),
        )])
        .cwd(model_dir.clone())
        .startup_timeout(Duration::from_secs(30))
        .build()
        .unwrap();

        let literal = WorkerLaunchSpec {
            program: OsString::from("python3"),
            args: vec![
                OsString::from("-m"),
                OsString::from("lite_server.worker.inference"),
            ],
            env: vec![(OsString::from("PYTHONPATH"), OsString::from("/opt/lite"))],
            cwd: Some(model_dir),
            startup_timeout: Duration::from_secs(30),
        };
        assert_eq!(built, literal);
    }
}
