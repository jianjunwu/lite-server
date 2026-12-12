//! Unix-domain socket hygiene shared by the HTTP and gRPC listeners.
//!
//! Startup cleanup is deliberately conservative. Only a stale socket owned by
//! the current user is removed; everything else is a startup error:
//!
//! - a live listener (a successful connect proves another process owns the
//!   endpoint), so a second instance can never steal an active socket;
//! - a socket owned by another uid;
//! - a symbolic link (never follow it, so the target is never deleted);
//! - any non-socket file at the path.
//!
//! A socket left behind by an unclean exit of this user still connects
//! refused, which is the only case that authorizes deletion.

#[cfg(unix)]
use engine::error::AppError;
#[cfg(unix)]
use std::path::Path;

#[cfg(unix)]
use std::os::unix::fs::{FileTypeExt, MetadataExt};
#[cfg(unix)]
use std::time::Duration;

/// Upper bound on the liveness probe. A stale socket refuses immediately and a
/// healthy listener accepts immediately; only a listener whose accept backlog
/// is full can block, and that must not stall startup. On timeout the state is
/// unknown, so cleanup refuses to delete.
#[cfg(unix)]
const UDS_PROBE_TIMEOUT: Duration = Duration::from_millis(250);

/// The current process's real user id. `getuid` cannot fail and touches no
/// memory, so the FFI is safe.
#[cfg(unix)]
#[allow(unsafe_code)]
fn current_uid() -> u32 {
    unsafe { libc::getuid() }
}

/// Filesystem identity of the socket that was probed. A listener that binds
/// again at the same path gets a new inode, so comparing this pair across the
/// probe → delete window detects a replacement another instance made.
#[cfg(unix)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct SocketIdentity {
    dev: u64,
    ino: u64,
}

#[cfg(unix)]
fn socket_identity(metadata: &std::fs::Metadata) -> SocketIdentity {
    SocketIdentity {
        dev: metadata.dev(),
        ino: metadata.ino(),
    }
}

/// The ownership decision, separated from metadata so it can be unit-tested
/// without a second uid.
#[cfg(unix)]
fn verify_owner(file_uid: u32, current: u32, path: &Path, label: &str) -> Result<(), AppError> {
    if file_uid != current {
        return Err(AppError::Config(format!(
            "refusing to remove existing {} UDS {} owned by uid {} (current uid {}); \
             remove it manually or choose a different path",
            label,
            path.display(),
            file_uid,
            current
        )));
    }
    Ok(())
}

/// Delete the probed socket only if the path still names the same socket.
///
/// The liveness probe and the delete are not atomic: another instance can
/// remove the stale entry and bind a fresh listener at the same path in
/// between. Re-stat immediately before deleting and refuse when the path is
/// gone (nothing to delete), is no longer a socket, or names a different
/// `(dev, ino)` — the object we probed is not the object we would remove.
#[cfg(unix)]
async fn remove_same_socket(
    path: &Path,
    expected: SocketIdentity,
    label: &str,
) -> Result<(), AppError> {
    let metadata = match std::fs::symlink_metadata(path) {
        Ok(metadata) => metadata,
        // Another cleanup removed the stale entry first; the path is already
        // clear, which is the outcome this function exists to produce.
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(e) => {
            return Err(AppError::Config(format!(
                "failed to re-inspect {} UDS {} before removal: {}",
                label,
                path.display(),
                e
            )))
        }
    };
    if !metadata.file_type().is_socket() {
        return Err(AppError::Config(format!(
            "refusing to remove {} UDS {}: the path is no longer a socket",
            label,
            path.display()
        )));
    }
    if socket_identity(&metadata) != expected {
        return Err(AppError::Config(format!(
            "refusing to remove {} UDS {}: it was replaced between the stale probe and removal",
            label,
            path.display()
        )));
    }
    tokio::fs::remove_file(path).await.map_err(|e| {
        AppError::Config(format!(
            "failed to remove stale {} UDS {}: {}",
            label,
            path.display(),
            e
        ))
    })
}

/// Remove a pre-existing socket at `path` only when it is provably stale and
/// owned by the current user. A missing path is success.
///
/// # Errors
/// Returns `AppError::Config` when the path is a live socket, is owned by
/// another uid, is a symbolic link, is not a socket, or its state cannot be
/// determined (including a liveness probe that times out); all of these abort
/// startup without deleting anything.
#[cfg(unix)]
pub async fn remove_stale_uds(path: &str, label: &str) -> Result<(), AppError> {
    let path = Path::new(path);
    let metadata = match std::fs::symlink_metadata(path) {
        Ok(metadata) => metadata,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(e) => {
            return Err(AppError::Config(format!(
                "failed to inspect existing {} UDS {}: {}",
                label,
                path.display(),
                e
            )))
        }
    };

    let file_type = metadata.file_type();
    // `symlink_metadata` does not follow links; refuse so an attacker cannot
    // make the cleanup delete an unrelated target.
    if file_type.is_symlink() {
        return Err(AppError::Config(format!(
            "refusing to remove existing {} UDS path {}: it is a symbolic link",
            label,
            path.display()
        )));
    }
    if !file_type.is_socket() {
        return Err(AppError::Config(format!(
            "refusing to remove existing {} UDS path {}: it is not a socket",
            label,
            path.display()
        )));
    }
    verify_owner(metadata.uid(), current_uid(), path, label)?;
    // Captured before the probe: the delete re-stats and refuses if the path
    // no longer names this socket (another instance may have rebound it).
    let identity = socket_identity(&metadata);

    // Probe asynchronously and with a bound: a successful connect means a live
    // listener, a refused connect is the stale-socket signature, and anything
    // else (including a full backlog that times out) leaves the state unknown,
    // which must not authorize deletion.
    match tokio::time::timeout(UDS_PROBE_TIMEOUT, tokio::net::UnixStream::connect(path)).await {
        Ok(Ok(_)) => Err(AppError::Config(format!(
            "refusing to remove active {} UDS {}: another process is listening on it",
            label,
            path.display()
        ))),
        Ok(Err(e)) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Ok(Err(e)) if e.kind() == std::io::ErrorKind::ConnectionRefused => {
            remove_same_socket(path, identity, label).await
        }
        Ok(Err(e)) => Err(AppError::Config(format!(
            "refusing to remove {} UDS {}: cannot determine whether it is stale ({})",
            label,
            path.display(),
            e
        ))),
        Err(_) => Err(AppError::Config(format!(
            "refusing to remove {} UDS {}: liveness probe timed out after {}ms",
            label,
            path.display(),
            UDS_PROBE_TIMEOUT.as_millis()
        ))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(unix)]
    fn temp_sock(tag: &str) -> std::path::PathBuf {
        // `sun_path` is capped at ~104 bytes, so keep the name short. The tag
        // is unique per test, so no random suffix is needed.
        std::env::temp_dir().join(format!("lc-{}-{}.sock", tag, std::process::id()))
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn stale_socket_of_the_current_user_is_removed() {
        let path = temp_sock("stale");
        {
            let _listener = std::os::unix::net::UnixListener::bind(&path).expect("bind");
        }
        assert!(path.exists());

        remove_stale_uds(path.to_str().unwrap(), "test")
            .await
            .expect("stale socket is removable");
        assert!(!path.exists(), "the stale socket must be deleted");
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn live_socket_is_refused_and_left_in_place() {
        let path = temp_sock("live");
        let held = std::os::unix::net::UnixListener::bind(&path).expect("bind");

        let err = remove_stale_uds(path.to_str().unwrap(), "test")
            .await
            .expect_err("a live socket must never be removed");
        assert!(matches!(err, AppError::Config(_)), "got {err:?}");
        assert!(path.exists(), "the live socket must remain");

        drop(held);
        let _ = std::fs::remove_file(&path);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn non_socket_file_is_refused() {
        let path = temp_sock("regular");
        std::fs::write(&path, b"unrelated").expect("write");

        let err = remove_stale_uds(path.to_str().unwrap(), "test")
            .await
            .expect_err("a regular file must never be removed");
        assert!(matches!(err, AppError::Config(_)), "got {err:?}");
        assert_eq!(std::fs::read(&path).unwrap(), b"unrelated");

        let _ = std::fs::remove_file(&path);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn symlink_is_refused_without_touching_the_target() {
        let path = temp_sock("symlink");
        let target = path.with_extension("target");
        std::fs::write(&target, b"keep me").expect("write target");
        std::os::unix::fs::symlink(&target, &path).expect("symlink");

        let err = remove_stale_uds(path.to_str().unwrap(), "test")
            .await
            .expect_err("a symlink must never be followed or removed");
        assert!(matches!(err, AppError::Config(_)), "got {err:?}");
        assert!(std::fs::symlink_metadata(&path).is_ok(), "symlink kept");
        assert_eq!(std::fs::read(&target).unwrap(), b"keep me");

        let _ = std::fs::remove_file(&path);
        let _ = std::fs::remove_file(&target);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn missing_path_is_not_an_error() {
        let path = temp_sock("missing");
        remove_stale_uds(path.to_str().unwrap(), "test")
            .await
            .expect("missing path is a no-op");
    }

    #[cfg(unix)]
    #[test]
    fn foreign_owner_is_refused() {
        let path = Path::new("/tmp/example.sock");
        let err =
            verify_owner(1000, 1001, path, "test").expect_err("a different uid must be refused");
        assert!(matches!(err, AppError::Config(_)), "got {err:?}");
        assert!(verify_owner(1001, 1001, path, "test").is_ok());
    }

    /// Identity comparison is the guard against the probe/delete race: the
    /// same path bound to a different inode (or on a different filesystem)
    /// is a different socket and must not authorize the delete.
    #[cfg(unix)]
    #[test]
    fn socket_identity_distinguishes_inode_and_device() {
        let captured = SocketIdentity { dev: 7, ino: 42 };
        assert_eq!(captured, SocketIdentity { dev: 7, ino: 42 });
        assert_ne!(
            captured,
            SocketIdentity { dev: 7, ino: 43 },
            "a rebind produces a new inode at the same path"
        );
        assert_ne!(
            captured,
            SocketIdentity { dev: 8, ino: 42 },
            "the same inode number on another filesystem is not the same socket"
        );
    }

    /// Regression: another instance can bind a fresh socket at the path
    /// between our stale probe and the delete. Replacing the entry (a rename
    /// over the captured path) changes the inode, so the delete must refuse
    /// and leave the new listener in place.
    #[cfg(unix)]
    #[tokio::test]
    async fn replacing_the_socket_between_capture_and_removal_is_refused() {
        let captured_path = temp_sock("replace-original");
        let replacement_path = temp_sock("replace-new");
        let _original =
            std::os::unix::net::UnixListener::bind(&captured_path).expect("bind original");
        let captured =
            socket_identity(&std::fs::symlink_metadata(&captured_path).expect("stat original"));

        let _replacement =
            std::os::unix::net::UnixListener::bind(&replacement_path).expect("bind replacement");
        std::fs::rename(&replacement_path, &captured_path).expect("replace path");
        let current =
            socket_identity(&std::fs::symlink_metadata(&captured_path).expect("stat replacement"));
        assert_ne!(current, captured, "fixture must replace the inode");

        let err = remove_same_socket(&captured_path, captured, "test")
            .await
            .expect_err("a socket replaced after the probe must never be deleted");
        assert!(matches!(err, AppError::Config(_)), "got {err:?}");
        assert!(
            std::fs::symlink_metadata(&captured_path).is_ok(),
            "the replacement socket must survive"
        );

        let _ = std::fs::remove_file(&captured_path);
    }

    /// A path replaced by a non-socket between capture and removal is not the
    /// object we probed, so the delete must refuse even though the identity
    /// cannot be compared as sockets.
    #[cfg(unix)]
    #[tokio::test]
    async fn replacing_the_socket_with_a_regular_file_is_refused() {
        let path = temp_sock("replace-file");
        {
            let _listener = std::os::unix::net::UnixListener::bind(&path).expect("bind");
        }
        let captured = socket_identity(&std::fs::symlink_metadata(&path).expect("stat original"));

        let _ = std::fs::remove_file(&path);
        std::fs::write(&path, b"unrelated").expect("write replacement");

        let err = remove_same_socket(&path, captured, "test")
            .await
            .expect_err("a non-socket replacement must never be deleted");
        assert!(matches!(err, AppError::Config(_)), "got {err:?}");
        assert_eq!(std::fs::read(&path).unwrap(), b"unrelated");

        let _ = std::fs::remove_file(&path);
    }
}
