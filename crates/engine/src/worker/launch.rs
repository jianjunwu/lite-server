//! Backend-neutral worker launch specification and the Python factory.
//!
//! The initial spawn and the respawn path must produce the same command; when
//! they drifted, a replacement silently lost a flag or ran with a different
//! CWD. One spec built by one factory is the single source of truth. This adds
//! `BackendKind` and the Rust manifest factory alongside the Python one.

use std::ffi::{OsStr, OsString};
use std::path::{Path, PathBuf};
use std::time::Duration;

use tokio::process::Command;

use crate::domain::BackendKind;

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
            // error"). SIGKILL (kill_on_drop) crosses process groups, so orphan
            // protection is intact.
            cmd.process_group(0);
        }
        cmd.kill_on_drop(true);
        cmd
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
pub(crate) fn python_launch_spec(params: &PythonWorkerParams<'_>) -> WorkerLaunchSpec {
    WorkerLaunchSpec {
        program: params.interpreter.to_os_string(),
        args: python_worker_args(params),
        env: pythonpath_env(
            params.python_module_dir.as_deref(),
            std::env::var_os("PYTHONPATH").as_deref(),
        ),
        cwd: Some(params.model_dir.to_path_buf()),
        startup_timeout: Duration::from_secs_f32(params.startup_timeout),
    }
}

/// Inputs of the Rust backend factory.
///
/// `executable` and `manifest` are the config-declared paths relative to the
/// version directory; `config::validate_backend` has already confined them.
pub(crate) struct RustWorkerParams<'a> {
    pub model_name: &'a str,
    pub version: &'a str,
    pub model_dir: &'a Path,
    pub executable: &'a str,
    pub manifest: &'a str,
    pub device: &'a str,
    pub worker_id: usize,
    pub endpoint: &'a str,
    pub log_level: &'a str,
    pub continuous_batching: bool,
    pub server_http: Option<&'a str>,
    pub startup_timeout: f32,
}

/// Build the Rust worker launch spec.
///
/// The argv contract is implemented by `lite-server-worker`; the executable is
/// user-built and lives inside the version directory. The manifest is passed
/// through for the worker's own configuration loading.
pub(crate) fn rust_launch_spec(params: &RustWorkerParams<'_>) -> WorkerLaunchSpec {
    WorkerLaunchSpec {
        program: params.model_dir.join(params.executable).into_os_string(),
        args: rust_worker_args(params),
        env: Vec::new(),
        cwd: Some(params.model_dir.to_path_buf()),
        startup_timeout: Duration::from_secs_f32(params.startup_timeout),
    }
}

fn rust_worker_args(params: &RustWorkerParams<'_>) -> Vec<OsString> {
    let mut args = vec![
        OsString::from("--model-name"),
        OsString::from(params.model_name),
        OsString::from("--version"),
        OsString::from(params.version),
        OsString::from("--config"),
        params.model_dir.join("config.yaml").into_os_string(),
        OsString::from("--manifest"),
        params.model_dir.join(params.manifest).into_os_string(),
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
        let spec = python_launch_spec(&base_params(&model_dir));

        assert_eq!(spec.cwd.as_deref(), Some(model_dir.as_path()));
        assert_eq!(spec.startup_timeout, Duration::from_secs_f32(30.0));
    }

    fn rust_params(model_dir: &Path) -> RustWorkerParams<'_> {
        RustWorkerParams {
            model_name: "echo",
            version: "1",
            model_dir,
            executable: "bin/echo-worker",
            manifest: "worker.toml",
            device: "cpu:0",
            worker_id: 2,
            endpoint: "ipc://echo.sock",
            log_level: "info",
            continuous_batching: false,
            server_http: None,
            startup_timeout: 15.0,
        }
    }

    #[test]
    fn rust_launch_uses_the_sdk_argv_contract() {
        let model_dir = PathBuf::from("models").join("echo");
        let mut params = rust_params(&model_dir);
        params.continuous_batching = true;
        params.server_http = Some("http://127.0.0.1:8000");
        let spec = rust_launch_spec(&params);

        assert_eq!(
            spec.program,
            model_dir.join("bin/echo-worker").into_os_string()
        );
        assert_eq!(spec.cwd.as_deref(), Some(model_dir.as_path()));
        assert!(spec.env.is_empty(), "Rust workers inherit no PYTHONPATH");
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
    fn external_backend_is_rejected_at_launch() {
        let err = ensure_supported_backend(BackendKind::External, "m", "1").unwrap_err();
        assert!(err.to_string().contains("external"), "{err}");
    }

    fn launcher_spec() -> WorkerLaunchSpec {
        WorkerLaunchSpec {
            program: OsString::from("/bin/echo"),
            args: vec![OsString::from("hello")],
            env: vec![(OsString::from("A"), OsString::from("1"))],
            cwd: None,
            startup_timeout: Duration::from_secs(1),
        }
    }

    #[test]
    fn process_launcher_uses_the_spec_program() {
        let cmd = ProcessLauncher.command(&launcher_spec());
        assert_eq!(cmd.as_std().get_program(), OsStr::new("/bin/echo"));
    }
}
