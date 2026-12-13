//! Transport-neutral socket tuning shared by the plaintext, TLS, and gRPC
//! accept loops.

/// OS-level TCP keepalive on an accepted socket —
/// half-open peers (dead client, dropped NAT state) are reaped by the kernel
/// even when no application frame is in flight. Fixed policy (idle 60s,
/// interval 10s, 3 probes), deliberately not a knob (simple-first).
pub fn set_tcp_keepalive(stream: &tokio::net::TcpStream) {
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

/// Build a TCP bind address from a configured host and port.
///
/// Parsing the combined `host:port` string only accepts bracketed IPv6
/// literals, so a bare configured `::1` became `::1:8080` and aborted startup.
/// Parse the host as an IP first (stripping optional brackets) so both `::1`
/// and `[::1]` work; a non-IP host is a configuration error, not a DNS lookup.
///
/// # Errors
///
/// Returns a configuration message naming the host when it is not an IP
/// address; hostnames are deliberately not resolved here.
pub fn bind_addr(host: &str, port: u16) -> Result<std::net::SocketAddr, String> {
    let host = host.trim();
    let host = host
        .strip_prefix('[')
        .and_then(|inner| inner.strip_suffix(']'))
        .unwrap_or(host);
    let ip: std::net::IpAddr = host
        .parse()
        .map_err(|_| format!("host '{host}' is not an IP address"))?;
    Ok(std::net::SocketAddr::new(ip, port))
}

#[cfg(test)]
mod tests {
    use super::bind_addr;

    #[test]
    fn bind_addr_accepts_a_bare_ipv4_host() {
        assert_eq!(
            bind_addr("127.0.0.1", 8080).unwrap(),
            "127.0.0.1:8080".parse().unwrap()
        );
    }

    #[test]
    fn bind_addr_accepts_a_bare_ipv6_host() {
        assert_eq!(
            bind_addr("::1", 8080).unwrap(),
            "[::1]:8080".parse().unwrap()
        );
    }

    #[test]
    fn bind_addr_accepts_a_bracketed_ipv6_host() {
        assert_eq!(
            bind_addr("[::1]", 8080).unwrap(),
            "[::1]:8080".parse().unwrap()
        );
    }

    #[test]
    fn bind_addr_rejects_a_non_ip_host() {
        let error = bind_addr("localhost", 8080).expect_err("a non-IP host must be rejected");
        assert!(
            error.contains("localhost") && error.contains("not an IP address"),
            "the config error must name the offending host: {error}"
        );
    }
}
