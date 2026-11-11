//! Transport-neutral socket tuning shared by the plaintext, TLS, and gRPC
//! accept loops.

/// L5 (resource-leak-plan): OS-level TCP keepalive on an accepted socket —
/// half-open peers (dead client, dropped NAT state) are reaped by the kernel
/// even when no application frame is in flight. Fixed policy (idle 60s,
/// interval 10s, 3 probes), deliberately not a knob (simple-first).
pub(crate) fn set_tcp_keepalive(stream: &tokio::net::TcpStream) {
    let sock = socket2::SockRef::from(stream);
    let params = socket2::TcpKeepalive::new()
        .with_time(std::time::Duration::from_secs(60))
        .with_interval(std::time::Duration::from_secs(10));
    // Windows SIO_KEEPALIVE_VALS exposes only idle + interval — no retry
    // count (TCP_KEEPCNT) — so the probe count is applied where the OS has it.
    #[cfg(not(windows))]
    let params = params.with_retries(3);
    if let Err(e) = sock.set_tcp_keepalive(&params) {
        tracing::warn!(error = %e, "failed to set TCP keepalive on accepted socket");
    }
}
