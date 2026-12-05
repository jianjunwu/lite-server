//! Worker ZMQ endpoint construction and binding.
//!
//! Unix binds a per-process-unique ipc path whose name is stable across a
//! worker's kill+respawn, so the bound PAIR socket is reused and never
//! re-bound. Windows has no ipc transport: the launcher binds a localhost
//! wildcard (`tcp://127.0.0.1:*`), the OS assigns the port at bind time,
//! and the concrete address is read back via ZMQ_LAST_ENDPOINT
//! ([`WorkerZmqClient::resolved_endpoint`]). No port is derived from a
//! hash (collisions across parallel servers) and no listener is
//! reserved-and-closed to probe for a free one (bind race).

use super::WorkerManager;
use crate::config::ModelConfig;
use crate::error::AppError;
use crate::transport::zmq::WorkerZmqClient;
use std::sync::Arc;

/// Build the platform-appropriate ZMQ bind address for a worker.
///
/// Unix: `ipc://{tmp}/lite-server/{model}_{version}_{worker_id}_{pid}.sock`
/// — per-process-unique (the pid is the SERVER process), so parallel server
/// processes never collide on a path and no second `bind` ever occurs
/// within a run (the EEXIST-on-rebind hazard does not apply).
///
/// Windows: the localhost wildcard; the connectable address exists only
/// after bind, so callers go through [`WorkerManager::spawn_endpoint`] /
/// [`WorkerManager::respawn_endpoint`], never this raw value.
fn worker_endpoint(model_name: &str, version: &str, worker_id: usize) -> String {
    #[cfg(unix)]
    {
        let sock_path = std::env::temp_dir().join("lite-server").join(format!(
            "{}_{}_{}_{}.sock",
            model_name,
            version,
            worker_id,
            std::process::id()
        ));
        format!("ipc://{}", sock_path.display())
    }
    #[cfg(windows)]
    {
        // No per-worker key material feeds the bind address: the OS assigns
        // a collision-free port per bind.
        let _ = (model_name, version, worker_id);
        "tcp://127.0.0.1:*".to_string()
    }
}

impl WorkerManager {
    /// Resolve the endpoint a freshly spawned worker must dial, plus the
    /// pre-bound client that owns it where the address exists only after
    /// bind.
    ///
    /// Unix keeps the historical order: remove any stale socket file and
    /// return the stable ipc path with NO client — phase 2 binds as before.
    /// Windows binds the wildcard NOW (the address is unknowable before
    /// bind) and returns the bound client, which rides `WorkerReady` into
    /// phase-2 registration — the launch spec carries the resolved
    /// OS-assigned address, and a bind failure fails the spawn before any
    /// child exists.
    pub(super) async fn spawn_endpoint(
        &self,
        model_name: &str,
        version: &str,
        worker_id: usize,
        config: &ModelConfig,
    ) -> Result<(String, Option<Arc<WorkerZmqClient>>), AppError> {
        #[cfg(unix)]
        {
            let _ = config;
            let endpoint = worker_endpoint(model_name, version, worker_id);
            // Remove stale socket (TCP ports are released on process exit;
            // ipc files are not).
            let socket_str = endpoint.strip_prefix("ipc://").unwrap_or(&endpoint);
            let socket_path = std::path::Path::new(socket_str);
            let _ = tokio::fs::remove_file(socket_path).await;
            if let Some(parent) = socket_path.parent() {
                let _ = tokio::fs::create_dir_all(parent).await;
            }
            Ok((endpoint, None))
        }
        #[cfg(windows)]
        {
            let client = Arc::new(WorkerZmqClient::new_with_channel_size(
                worker_endpoint(model_name, version, worker_id),
                config.continuous_batching,
                self.stream_channel_size,
            ));
            let endpoint = client.resolved_endpoint().await?;
            Ok((endpoint, Some(client)))
        }
    }

    /// The endpoint a respawned replacement must dial. Unix recomputes the
    /// stable pid-scoped ipc path (the bound socket never moved); Windows
    /// reads back the wildcard-resolved address recorded on the reused
    /// bound client — a fresh [`worker_endpoint`] would be an
    /// unconnectable wildcard.
    pub(super) async fn respawn_endpoint(
        &self,
        key: &str,
        model_name: &str,
        version: &str,
        worker_id: u32,
    ) -> Result<String, AppError> {
        #[cfg(unix)]
        {
            let _ = key;
            Ok(worker_endpoint(model_name, version, worker_id as usize))
        }
        #[cfg(windows)]
        {
            let client = {
                let clients = self.zmq_clients.read().await;
                clients
                    .get(key)
                    .and_then(|cs| cs.get(worker_id as usize).cloned())
            };
            match client {
                Some(c) => c.resolved_endpoint().await,
                None => Err(AppError::Internal(format!(
                    "respawn of {model_name} {version} worker {worker_id}: \
                     no bound ZMQ client to reuse"
                ))),
            }
        }
    }
}

/// The client phase 2 registers for a worker: the pre-bound one when the
/// spawn path already bound the transport (Windows wildcard — binding the
/// same address again would hit EADDRINUSE), or a freshly created one bound
/// to the ipc path (Unix, unchanged order).
pub(super) fn into_worker_client(
    prebound: Option<Arc<WorkerZmqClient>>,
    endpoint: &str,
    config: &ModelConfig,
    stream_channel_size: usize,
) -> Arc<WorkerZmqClient> {
    prebound.unwrap_or_else(|| {
        Arc::new(WorkerZmqClient::new_with_channel_size(
            endpoint.to_string(),
            config.continuous_batching,
            stream_channel_size,
        ))
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Parallel server processes must never collide on worker IPC paths: the
    /// endpoint embeds the server pid, and stays stable within one process
    /// across a worker's kill+respawn (the bound PAIR socket is reused, not
    /// re-bound).
    #[cfg(unix)]
    #[test]
    fn worker_endpoint_is_pid_scoped_and_stable() {
        let ep = worker_endpoint("m", "1", 0);
        assert!(
            ep.contains(&std::process::id().to_string()),
            "endpoint {ep} must embed the pid for cross-process uniqueness"
        );
        assert_eq!(
            ep,
            worker_endpoint("m", "1", 0),
            "same process → stable path"
        );
        assert_ne!(
            ep,
            worker_endpoint("m", "1", 1),
            "worker_id still distinguishes"
        );
    }

    /// Windows bind address is a localhost wildcard (OS-assigned port,
    /// resolved via ZMQ_LAST_ENDPOINT on the bound client), so no port is
    /// derived from the worker key and parallel servers can never collide
    /// on a hash bucket. Windows-only: the cfg arm does not compile
    /// elsewhere.
    #[cfg(windows)]
    #[test]
    fn worker_bind_endpoint_is_localhost_wildcard() {
        assert_eq!(worker_endpoint("m", "1", 0), "tcp://127.0.0.1:*");
        assert_eq!(worker_endpoint("m", "1", 1), "tcp://127.0.0.1:*");
    }
}
