//! Command-line entry point for the Rust benchmark client.
//!
//! The CLI parses and validates a benchmark specification. Load generation is
//! not wired up yet, so a valid spec exits with a clear "not implemented"
//! message and status code 2.

use std::path::{Path, PathBuf};
use std::process::ExitCode;

use bench_client::spec::BenchSpec;
use clap::Parser;
use thiserror::Error;

#[derive(Debug, Parser)]
#[command(
    name = "lite-server-bench",
    version,
    about = "Spec-driven load-generation client for lite-server benchmarks"
)]
struct Cli {
    /// Path to the benchmark specification (JSON).
    #[arg(long, value_name = "PATH")]
    spec: PathBuf,
    /// Where to write the result document (JSON).
    #[arg(long, value_name = "PATH")]
    output: Option<PathBuf>,
}

#[derive(Debug, Error)]
enum CliError {
    #[error("failed to read spec {}: {source}", path.display())]
    ReadSpec {
        path: PathBuf,
        source: std::io::Error,
    },
    #[error("failed to parse spec {}: {source}", path.display())]
    ParseSpec {
        path: PathBuf,
        source: serde_json::Error,
    },
    #[error("invalid spec: {0}")]
    InvalidSpec(#[from] bench_client::spec::SpecError),
    #[error(
        "benchmark execution is not implemented yet; the spec validated successfully and would be written to {destination}"
    )]
    NotImplemented { destination: String },
}

fn main() -> ExitCode {
    match run() {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("lite-server-bench: {error}");
            ExitCode::from(2)
        }
    }
}

fn run() -> Result<(), CliError> {
    let cli = Cli::parse();
    let spec = load_spec(&cli.spec)?;
    spec.validate()?;

    let destination = cli
        .output
        .map_or_else(|| String::from("stdout"), |path| path.display().to_string());
    Err(CliError::NotImplemented { destination })
}

fn load_spec(path: &Path) -> Result<BenchSpec, CliError> {
    let text = std::fs::read_to_string(path).map_err(|source| CliError::ReadSpec {
        path: path.to_path_buf(),
        source,
    })?;
    serde_json::from_str(&text).map_err(|source| CliError::ParseSpec {
        path: path.to_path_buf(),
        source,
    })
}
