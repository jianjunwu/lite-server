//! Opt-in bound-address announcement (`LITESERVER_BOUND_FILE`).
//!
//! Test infrastructure: when the variable names a destination path, the core
//! writes a small JSON document carrying its pid and the ACTUAL bound
//! addresses of the main listeners (OS-assigned ports included) once every
//! listener has bound and before the initial model load, so a spawning test
//! can learn the addresses without parsing logs. When the variable is unset
//! no file is written and behavior is unchanged. The write is atomic — a
//! uniquely named temp file in the destination directory, then a rename —
//! and the final file is owner-only (0600 on unix) even under a restrictive
//! umask or when replacing a more-permissive file. A failure fails startup
//! before any worker spawns.

use super::listeners::PreboundListeners;
use crate::error::AppError;
use serde::Serialize;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

/// Environment variable naming the announcement destination.
pub const BOUND_FILE_ENV: &str = "LITESERVER_BOUND_FILE";

/// The wire contract read by the e2e harness. `http` is always present
/// after a successful bind; `grpc` and `metrics` are null when the listener
/// is disabled. Values are the actual `host:port` for TCP and
/// `unix:<absolute path>` for a unix-socket bind — never configured values.
#[derive(Debug, Serialize)]
struct BoundAnnouncement {
    pid: u32,
    http: String,
    grpc: Option<String>,
    metrics: Option<String>,
}

/// Write the announcement when `LITESERVER_BOUND_FILE` is set; a no-op when
/// unset (or set to an empty value). Called after every main listener has
/// bound and before the initial model load, so an error here fails startup
/// before any worker spawns.
///
/// # Errors
/// Returns `AppError::Io` when a bound address cannot be read or the atomic
/// write fails, and `AppError::Internal` on a serialization failure.
pub fn announce_if_requested(listeners: &PreboundListeners) -> Result<(), AppError> {
    let Some(dest) = std::env::var_os(BOUND_FILE_ENV) else {
        return Ok(());
    };
    if dest.is_empty() {
        return Ok(());
    }
    let announcement = build(listeners)?;
    let json = serde_json::to_vec(&announcement)
        .map_err(|e| AppError::Internal(format!("bound announcement serialization failed: {e}")))?;
    write_atomic(Path::new(&dest), &json)
}

/// Snapshot the actual bound addresses. `local_addr` failures propagate —
/// the announcement must never fall back to configured values.
fn build(listeners: &PreboundListeners) -> Result<BoundAnnouncement, AppError> {
    Ok(BoundAnnouncement {
        pid: std::process::id(),
        http: listeners.http.announce_addr()?,
        grpc: listeners
            .grpc
            .as_ref()
            .map(|listener| listener.announce_addr())
            .transpose()?,
        metrics: listeners
            .metrics
            .as_ref()
            .map(|listener| {
                listener
                    .local_addr()
                    .map(|addr| addr.to_string())
                    .map_err(AppError::Io)
            })
            .transpose()?,
    })
}

/// Atomically replace `dest` with `bytes`: write a uniquely named temp file
/// in the same directory, pin owner-only permissions, then rename over
/// `dest`. The temp file is opened with `create_new`, so a pre-planted
/// symlink at the temp path fails the open instead of being followed, and it
/// is removed when the write or the rename fails.
fn write_atomic(dest: &Path, bytes: &[u8]) -> Result<(), AppError> {
    static SEQ: AtomicU64 = AtomicU64::new(0);
    // pid + per-process sequence make collisions practically impossible;
    // create_new below is the actual guard against a pre-created temp.
    let tmp = temp_path_for(
        dest,
        std::process::id(),
        SEQ.fetch_add(1, Ordering::Relaxed),
    );
    let mut options = std::fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let mut file = options.open(&tmp).map_err(AppError::Io)?;
    // From here the temp file exists and is ours: any failure removes it.
    let result = write_temp(&mut file, bytes);
    // Close before the rename — renaming an open file fails on Windows.
    drop(file);
    let result = result.and_then(|()| std::fs::rename(&tmp, dest).map_err(AppError::Io));
    if result.is_err() {
        let _ = std::fs::remove_file(&tmp);
    }
    result
}

fn write_temp(file: &mut std::fs::File, bytes: &[u8]) -> Result<(), AppError> {
    file.write_all(bytes).map_err(AppError::Io)?;
    // The create mode is filtered by the umask; pin the final mode so the
    // announcement is exactly owner-only even under a restrictive umask and
    // when the rename replaces a more-permissive destination file.
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        file.set_permissions(std::fs::Permissions::from_mode(0o600))
            .map_err(AppError::Io)?;
    }
    Ok(())
}

/// Temp sibling of `dest` in the same directory: `<name>.tmp.<pid>.<seq>`.
/// OsString concatenation keeps non-UTF8 destination names intact.
fn temp_path_for(dest: &Path, pid: u32, seq: u64) -> PathBuf {
    let mut name = dest
        .file_name()
        .map(std::ffi::OsStr::to_os_string)
        .unwrap_or_default();
    name.push(format!(".tmp.{pid}.{seq}"));
    dest.with_file_name(name)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::Config;

    fn port_zero_config() -> Config {
        let mut config = Config::default();
        config.server.host = "127.0.0.1".to_string();
        config.server.http_port = 0;
        config.server.grpc_port = 0;
        config.server.metrics_port = 0;
        config.grpc.enabled = true;
        config.metrics.enabled = true;
        config
    }

    async fn prebound(config: &Config) -> PreboundListeners {
        PreboundListeners::bind(config, "127.0.0.1", "127.0.0.1")
            .await
            .expect("prebind must succeed")
    }

    fn unique_dir(label: &str) -> PathBuf {
        use std::sync::atomic::{AtomicU64, Ordering};
        static SEQ: AtomicU64 = AtomicU64::new(0);
        let n = SEQ.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!("lsbf-{label}-{}-{n}", std::process::id()));
        std::fs::create_dir(&dir).expect("create per-test temp dir");
        dir
    }

    /// Port 0 on every listener: the announcement must carry the actual
    /// OS-assigned addresses, matching the listeners' own local_addr.
    #[tokio::test]
    async fn port_zero_tcp_announcement_carries_actual_addresses() {
        let config = port_zero_config();
        let listeners = prebound(&config).await;
        let json = serde_json::to_value(build(&listeners).expect("build")).expect("to_value");
        assert_eq!(json["pid"], serde_json::json!(std::process::id()));
        for (key, actual) in [
            (
                "http",
                Some(listeners.http.local_addr().expect("http addr")),
            ),
            (
                "grpc",
                Some(
                    listeners
                        .grpc
                        .as_ref()
                        .and_then(|l| l.local_addr())
                        .expect("grpc addr"),
                ),
            ),
            (
                "metrics",
                Some(
                    listeners
                        .metrics
                        .as_ref()
                        .and_then(|l| l.local_addr().ok())
                        .expect("metrics addr"),
                ),
            ),
        ] {
            let announced: std::net::SocketAddr = json[key]
                .as_str()
                .unwrap_or_else(|| panic!("{key} must be a string: {json}"))
                .parse()
                .unwrap_or_else(|e| panic!("{key} must be host:port: {e}"));
            assert_eq!(Some(announced), actual, "{key} must be the bound address");
            assert_ne!(announced.port(), 0, "{key} must not keep the configured 0");
        }
    }

    /// Disabled gRPC/metrics listeners announce JSON null, not a configured
    /// fallback; http is always present.
    #[tokio::test]
    async fn disabled_listeners_announce_null() {
        let mut config = port_zero_config();
        config.grpc.enabled = false;
        config.metrics.enabled = false;
        let listeners = prebound(&config).await;
        let json = serde_json::to_value(build(&listeners).expect("build")).expect("to_value");
        assert_eq!(json["grpc"], serde_json::Value::Null);
        assert_eq!(json["metrics"], serde_json::Value::Null);
        assert!(json["http"].is_string(), "http is always announced");
    }

    /// A unix-socket HTTP bind announces `unix:<absolute path>` and keeps
    /// the independently bound metrics listener as TCP.
    #[cfg(unix)]
    #[tokio::test]
    async fn uds_http_announces_the_socket_path() {
        let dir = unique_dir("uds");
        let sock = dir.join("http.sock");
        let mut config = port_zero_config();
        config.server.host = format!("unix:{}", sock.display());
        config.grpc.enabled = false;
        let listeners = prebound(&config).await;
        let json = serde_json::to_value(build(&listeners).expect("build")).expect("to_value");
        assert_eq!(
            json["http"].as_str(),
            Some(format!("unix:{}", sock.display()).as_str())
        );
        assert_eq!(json["grpc"], serde_json::Value::Null);
        let metrics: std::net::SocketAddr = json["metrics"]
            .as_str()
            .expect("metrics stays TCP")
            .parse()
            .expect("metrics host:port");
        assert_ne!(metrics.port(), 0);
        drop(listeners);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// The atomic write produces valid JSON with exactly 0600 even when it
    /// replaces a more-permissive file, and leaves no temp file behind.
    #[cfg(unix)]
    #[test]
    fn atomic_write_replaces_with_exact_owner_only_mode() {
        use std::os::unix::fs::PermissionsExt;
        let dir = unique_dir("mode");
        let dest = dir.join("bound.json");
        std::fs::write(&dest, b"stale").expect("seed stale destination");
        std::fs::set_permissions(&dest, std::fs::Permissions::from_mode(0o644))
            .expect("make the stale file more permissive");
        write_atomic(&dest, b"{\"pid\":1}").expect("write");
        let mode = std::fs::metadata(&dest)
            .expect("destination exists")
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(mode, 0o600, "the replaced file must be owner-only");
        let parsed: serde_json::Value =
            serde_json::from_slice(&std::fs::read(&dest).expect("read back")).expect("valid JSON");
        assert_eq!(parsed["pid"], serde_json::json!(1));
        let entries: Vec<_> = std::fs::read_dir(&dir)
            .expect("read dir")
            .collect::<Result<_, _>>()
            .expect("dir entries");
        assert_eq!(entries.len(), 1, "no temp file may survive: {entries:?}");
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// The rename replaces a destination symlink itself instead of writing
    /// through it to the target.
    #[cfg(unix)]
    #[test]
    fn atomic_write_does_not_follow_a_destination_symlink() {
        let dir = unique_dir("symlink");
        let victim = dir.join("victim");
        std::fs::write(&victim, b"keep").expect("seed victim");
        let dest = dir.join("bound.json");
        std::os::unix::fs::symlink(&victim, &dest).expect("plant destination symlink");
        write_atomic(&dest, b"{}").expect("write");
        assert_eq!(
            std::fs::read(&victim).expect("victim unchanged"),
            b"keep",
            "the symlink target must not be written through"
        );
        assert!(
            dest.symlink_metadata()
                .expect("dest metadata")
                .file_type()
                .is_file(),
            "the symlink itself is replaced by a regular file"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A rename failure (destination is an existing directory) removes the
    /// temp file instead of leaving litter next to the destination.
    #[test]
    fn failed_rename_removes_the_temp_file() {
        let dir = unique_dir("cleanup");
        let dest = dir.join("bound.json");
        std::fs::create_dir(&dest).expect("destination as directory blocks the rename");
        let result = write_atomic(&dest, b"{}");
        assert!(result.is_err(), "rename over a directory must fail");
        let names: Vec<_> = std::fs::read_dir(&dir)
            .expect("read dir")
            .filter_map(|entry| entry.ok().map(|e| e.file_name()))
            .collect();
        assert_eq!(
            names,
            vec![std::ffi::OsString::from("bound.json")],
            "the temp file must be cleaned up: {names:?}"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// The temp path is a sibling of the destination, so the rename never
    /// crosses filesystems.
    #[test]
    fn temp_path_stays_next_to_the_destination() {
        let dest = Path::new("/tmp/some dir/bound.json");
        let tmp = temp_path_for(dest, 42, 7);
        assert_eq!(tmp.parent(), dest.parent());
        assert!(
            tmp.file_name()
                .expect("temp has a name")
                .as_encoded_bytes()
                .starts_with(b"bound.json.tmp.42."),
            "temp name derives from the destination: {tmp:?}"
        );
    }
}
