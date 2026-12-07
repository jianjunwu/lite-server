//! Command-line entry point for the Rust benchmark client.
//!
//! The CLI reads and validates a benchmark specification, builds the unary
//! transport it selects, runs every load profile, and writes a [`BenchReport`]
//! to a file or stdout. Individual request failures are recorded in the report
//! and do not change the exit status; read, parse, validation, and target
//! construction failures exit with status code 2.

use std::path::{Path, PathBuf};
use std::process::ExitCode;

use bench_client::spec::{BenchSpec, GrpcMethod, TargetKind};
use bench_client::{
    build_bidi_target, build_stream_target, build_unary_target, run_spec, run_spec_bidi,
    run_spec_stream, BenchReport,
};
use clap::Parser;
use thiserror::Error;
use tracing_subscriber::EnvFilter;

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
    #[error(transparent)]
    Runner(#[from] bench_client::runner::RunnerError),
    #[error(transparent)]
    Target(#[from] bench_client::targets::TargetError),
    #[error("failed to serialize report: {0}")]
    Serialize(#[from] serde_json::Error),
    #[error("failed to write report {}: {source}", path.display())]
    WriteReport {
        path: PathBuf,
        source: std::io::Error,
    },
}

#[tokio::main(flavor = "multi_thread")]
async fn main() -> ExitCode {
    init_tracing();
    match run().await {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("lite-server-bench: {error}");
            ExitCode::from(2)
        }
    }
}

async fn run() -> Result<(), CliError> {
    let cli = Cli::parse();
    let spec = load_spec(&cli.spec)?;
    spec.validate()?;

    let results = match spec.target.kind {
        TargetKind::Sse => {
            let target = build_stream_target(&spec)?;
            run_spec_stream(&spec, target.as_ref()).await?
        }
        TargetKind::Ws if spec.target.bidi.enabled => {
            let target = build_bidi_target(&spec).await?;
            run_spec_bidi(&spec, target.as_ref()).await?
        }
        TargetKind::Ws => {
            let target = build_stream_target(&spec)?;
            run_spec_stream(&spec, target.as_ref()).await?
        }
        TargetKind::Grpc => match spec.target.grpc.method {
            GrpcMethod::BidiStream => {
                let target = build_bidi_target(&spec).await?;
                run_spec_bidi(&spec, target.as_ref()).await?
            }
            // StreamInfer is rejected by build_unary_target as unsupported.
            GrpcMethod::Infer | GrpcMethod::StreamInfer => {
                let target = build_unary_target(&spec).await?;
                run_spec(&spec, target.as_ref()).await?
            }
        },
        // build_bidi_target reports h2 bidi as unsupported until it lands.
        TargetKind::H2Bidi => {
            let target = build_bidi_target(&spec).await?;
            run_spec_bidi(&spec, target.as_ref()).await?
        }
        TargetKind::Http => {
            let target = build_unary_target(&spec).await?;
            run_spec(&spec, target.as_ref()).await?
        }
    };
    let report = BenchReport {
        engine: spec.engine.clone(),
        results,
    };
    let document = serde_json::to_string_pretty(&report)?;

    match cli.output {
        Some(path) => write_report(&path, &document)?,
        None => println!("{document}"),
    }
    Ok(())
}

fn init_tracing() {
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    tracing_subscriber::fmt().with_env_filter(filter).init();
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

fn write_report(path: &Path, document: &str) -> Result<(), CliError> {
    std::fs::write(path, document).map_err(|source| CliError::WriteReport {
        path: path.to_path_buf(),
        source,
    })
}
