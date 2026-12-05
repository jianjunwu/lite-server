//! Launch argv parsing.
//!
//! The core's Rust launch factory emits the same flag names the Python worker
//! consumes, so one operator-facing contract covers both runtimes. Unknown
//! flags fail the launch instead of being silently ignored.

use std::ffi::OsString;
use std::path::PathBuf;

use worker_sdk::context::WorkerConfig;

/// Parsed launch arguments.
#[derive(Clone, Debug)]
pub struct WorkerArgs {
    pub endpoint: String,
    pub worker_id: u32,
    pub config: WorkerConfig,
}

/// Why the launch argv could not be parsed.
///
/// `#[non_exhaustive]`: new failure classes may be added, so downstream
/// `match`es need a wildcard arm.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum ArgsError {
    /// The argv violates the launch contract; the payload is the
    /// operator-facing message (including usage on unknown flags).
    #[error("{message}")]
    Invalid { message: String },
    /// A required flag was not supplied.
    #[error("missing required argument --{flag}")]
    Missing { flag: &'static str },
}

impl WorkerArgs {
    /// Parse from an iterator of OS strings (normally `std::env::args_os`).
    ///
    /// # Errors
    ///
    /// Returns `ArgsError::Missing` when a required flag (`--endpoint`,
    /// `--worker-id`, `--model-name`) is absent, and `ArgsError::Invalid` for
    /// an unknown flag, a missing flag value, non-UTF-8 arguments, or an
    /// unparseable `--worker-id`.
    pub fn parse<I>(args: I) -> Result<Self, ArgsError>
    where
        I: IntoIterator<Item = OsString>,
    {
        let mut model = None;
        let mut version = None;
        let mut config_path = None;
        let mut manifest_path = None;
        let mut device = "cpu:0".to_string();
        let mut worker_id = None;
        let mut endpoint = None;
        let mut log_level = "info".to_string();
        let mut continuous_batching = false;
        let mut server_http = None;

        let mut args = args.into_iter();
        // Skip argv[0].
        let _ = args.next();
        while let Some(arg) = args.next() {
            let arg = arg
                .to_str()
                .ok_or_else(|| ArgsError::Invalid {
                    message: "argument is not valid UTF-8".to_string(),
                })?
                .to_string();
            let (flag, inline) = match arg.split_once('=') {
                Some((flag, value)) => (flag.to_string(), Some(value.to_string())),
                None => (arg, None),
            };
            let mut value = |flag: &str| -> Result<String, ArgsError> {
                inline
                    .clone()
                    .or_else(|| args.next().and_then(|value| value.into_string().ok()))
                    .ok_or_else(|| ArgsError::Invalid {
                        message: format!("{flag} requires a value"),
                    })
            };
            match flag.as_str() {
                "--model-name" => model = Some(value("--model-name")?),
                "--version" => version = Some(value("--version")?),
                "--config" => config_path = Some(PathBuf::from(value("--config")?)),
                "--manifest" | "--backend-manifest" => {
                    manifest_path = Some(PathBuf::from(value(&flag)?))
                }
                "--device" => device = value("--device")?,
                "--worker-id" => {
                    let raw = value("--worker-id")?;
                    worker_id = Some(raw.parse::<u32>().map_err(|_| ArgsError::Invalid {
                        message: format!("invalid --worker-id {raw:?}"),
                    })?);
                }
                "--endpoint" => endpoint = Some(value("--endpoint")?),
                "--log-level" => log_level = value("--log-level")?,
                "--server-http" => server_http = Some(value("--server-http")?),
                "--continuous-batching" => continuous_batching = true,
                "--help" | "-h" => {
                    return Err(ArgsError::Invalid { message: usage() });
                }
                other => {
                    return Err(ArgsError::Invalid {
                        message: format!("unknown argument {other:?}\n{}", usage()),
                    })
                }
            }
        }

        Ok(Self {
            endpoint: endpoint.ok_or(ArgsError::Missing { flag: "endpoint" })?,
            worker_id: worker_id.ok_or(ArgsError::Missing { flag: "worker-id" })?,
            config: WorkerConfig {
                model: model.ok_or(ArgsError::Missing { flag: "model-name" })?,
                version,
                device,
                config_path,
                // Filled by the runtime from `config_path` before setup;
                // argument parsing stays free of file I/O.
                settings: worker_sdk::context::ModelConfig::default(),
                manifest_path,
                continuous_batching,
                server_http_base: server_http,
                log_level,
            },
        })
    }
}

fn usage() -> String {
    "usage: <worker> --model-name NAME --version VERSION --endpoint ENDPOINT \
     --worker-id N [--config PATH] [--manifest PATH] [--device DEVICE] \
     [--log-level LEVEL] [--continuous-batching] [--server-http BASE]"
        .to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn args(rest: &[&str]) -> Vec<OsString> {
        std::iter::once(OsString::from("worker"))
            .chain(rest.iter().map(OsString::from))
            .collect()
    }

    #[test]
    fn parses_the_core_argv_contract() {
        let parsed = WorkerArgs::parse(args(&[
            "--model-name",
            "echo",
            "--version",
            "1",
            "--config",
            "/models/echo/1/config.yaml",
            "--device",
            "cpu:0",
            "--worker-id",
            "2",
            "--endpoint",
            "ipc:///tmp/echo.sock",
            "--log-level",
            "debug",
            "--continuous-batching",
            "--server-http",
            "http://127.0.0.1:8080",
        ]))
        .unwrap();

        assert_eq!(parsed.config.model, "echo");
        assert_eq!(parsed.config.version.as_deref(), Some("1"));
        assert_eq!(
            parsed.config.config_path.as_deref(),
            Some(std::path::Path::new("/models/echo/1/config.yaml"))
        );
        assert!(
            parsed.config.settings.is_empty(),
            "parsing argv never reads the config file"
        );
        assert_eq!(parsed.worker_id, 2);
        assert_eq!(parsed.endpoint, "ipc:///tmp/echo.sock");
        assert!(parsed.config.continuous_batching);
        assert_eq!(
            parsed.config.server_http_base.as_deref(),
            Some("http://127.0.0.1:8080")
        );
    }

    #[test]
    fn supports_inline_values() {
        let parsed = WorkerArgs::parse(args(&[
            "--model-name=m",
            "--version=1",
            "--worker-id=0",
            "--endpoint=ipc://x",
        ]))
        .unwrap();
        assert_eq!(parsed.config.model, "m");
        assert_eq!(parsed.worker_id, 0);
    }

    #[test]
    fn missing_required_arguments_fail() {
        let err = WorkerArgs::parse(args(&["--model-name", "m"])).unwrap_err();
        assert_eq!(err.to_string(), "missing required argument --endpoint");
    }

    #[test]
    fn unknown_arguments_fail() {
        let err = WorkerArgs::parse(args(&["--nope"])).unwrap_err();
        assert!(err.to_string().contains("unknown argument"), "{err}");
    }
}
