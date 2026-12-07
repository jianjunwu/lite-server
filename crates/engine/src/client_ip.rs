//! Trusted-proxy client-IP cleansing (fail-safe, peer-anchored).
//!
//! The old `extract_client_ip` / `http_client_ip` treated the client's whole
//! `X-Forwarded-For` string as truth — any direct client could forge XFF and
//! bypass per-IP rate limiting (key="ip") with a string of fake addresses.
//! This module uses a **peer-anchored** algorithm to take the first untrusted
//! hop; with the default empty `trusted_proxies` it uses the TCP peer directly
//! and ignores all XFF/X-Real-IP.
//!
//! **Algorithm (peer anchoring is step one)**:
//! 1. peer exists and ∉ trusted_proxies → **use the peer, ignore XFF/X-Real-IP**
//!    (blocks direct forgery; this is the core security step the old main path
//!    missed).
//! 2. peer exists and ∈ trusted → the first non-trusted segment walking XFF
//!    right-to-left is the client; an invalid segment **terminates** the walk
//!    (no skipping); if every hop is trusted, take the leftmost.
//! 3. peer is None (UDS has no `ConnectInfo`, no anchor) → keep the existing
//!    header-first semantics (XFF > X-Real-IP); no new behavior.
//! 4. no usable XFF → X-Real-IP (only when the peer is trusted or absent) →
//!    peer → None.
//!
//! **Fail-safe default**: empty trusted → use the peer (prevents forged
//! bypass). CIDR matching uses `ipnet` (pure Rust, cross-platform). Loopback
//! decisions use the peer, not XFF, consistently with access control.

use ipnet::IpNet;
use std::net::IpAddr;

/// Parsed trusted networks from the `trusted_proxies` entries (CIDR or bare IP).
pub type TrustedNetworks = Vec<IpNet>;

/// Parse one `trusted_proxies` entry: CIDR first, falling back to a bare IP as
/// `/32` (v4) or `/128` (v6). Both failing → None (the caller collects errors
/// at startup).
pub fn parse_network(entry: &str) -> Option<IpNet> {
    if let Ok(net) = entry.trim().parse::<IpNet>() {
        return Some(net);
    }
    let ip = entry.trim().parse::<IpAddr>().ok()?;
    match ip {
        IpAddr::V4(v4) => Some(IpNet::V4(ipnet::Ipv4Net::new(v4, 32).ok()?)),
        IpAddr::V6(v6) => Some(IpNet::V6(ipnet::Ipv6Net::new(v6, 128).ok()?)),
    }
}

/// Whether `ip` falls inside any trusted CIDR (v4/v6 mismatches return false).
fn is_trusted(ip: IpAddr, trusted: &[IpNet]) -> bool {
    trusted.iter().any(|net| net.contains(&ip))
}

/// Merge (possibly several, in RFC appearance order) `X-Forwarded-For`
/// segments into one comma-separated string. The caller supplies them in header
/// order; this function only joins with `", "`.
pub fn merge_xff(values: impl IntoIterator<Item = impl AsRef<str>>) -> Option<String> {
    let joined: Vec<String> = values
        .into_iter()
        .map(|v| v.as_ref().trim().to_string())
        .filter(|s| !s.is_empty())
        .collect();
    if joined.is_empty() {
        None
    } else {
        Some(joined.join(", "))
    }
}

/// Walk the XFF string right-to-left and return the first non-trusted segment
/// (= the client):
/// - trusted segment → keep moving left;
/// - untrusted but valid segment → that segment is the client;
/// - invalid segment → **terminate** (do not trust segments further left) and
///   return None (fail-safe);
/// - entire chain trusted → take the leftmost segment (best-guess client).
fn walk_xff(xff: &str, trusted: &[IpNet]) -> Option<IpAddr> {
    let segs: Vec<&str> = xff
        .split(',')
        .map(|s| s.trim())
        .filter(|s| !s.is_empty())
        .collect();
    let mut client: Option<IpAddr> = None;
    let mut hit_invalid = false;
    for seg in segs.iter().rev() {
        match seg.parse::<IpAddr>() {
            Ok(ip) if is_trusted(ip, trusted) => continue,
            Ok(ip) => {
                client = Some(ip);
                break;
            }
            Err(_) => {
                hit_invalid = true;
                break;
            }
        }
    }
    if let Some(c) = client {
        return Some(c);
    }
    if hit_invalid {
        // An invalid segment terminates the walk — segments further left are
        // untrusted, so fail-safe to None.
        return None;
    }
    // Whole chain valid and trusted → leftmost segment (best-guess client).
    segs.iter().filter_map(|s| s.parse::<IpAddr>().ok()).next()
}

/// Header-only resolution (no peer fallback): XFF > X-Real-IP.
fn resolve_from_headers(
    xff: Option<&str>,
    x_real_ip: Option<&str>,
    trusted: &[IpNet],
) -> Option<IpAddr> {
    if let Some(xff_str) = xff.map(str::trim).filter(|s| !s.is_empty()) {
        if let Some(ip) = walk_xff(xff_str, trusted) {
            return Some(ip);
        }
    }
    if let Some(xri) = x_real_ip.map(str::trim).filter(|s| !s.is_empty()) {
        if let Ok(ip) = xri.parse::<IpAddr>() {
            return Some(ip);
        }
    }
    None
}

/// Authoritative client-IP cleansing entry point. `xff`/`x_real_ip` are the
/// merged whole strings (repeated XFF headers are merged by the caller in RFC
/// order, see [`merge_xff`]). `peer` is the direct TCP/UDS peer (None = no
/// `ConnectInfo`, e.g. UDS).
///
/// Returns `Option<IpAddr>`: None = no source at all (UDS with no peer and no
/// header).
pub fn extract_client_ip(
    xff: Option<&str>,
    x_real_ip: Option<&str>,
    peer: Option<IpAddr>,
    trusted: &[IpNet],
) -> Option<IpAddr> {
    match peer {
        // 1. Peer exists and is untrusted → use the peer, ignore all headers
        //    (anti-forgery).
        Some(p) if !is_trusted(p, trusted) => Some(p),
        // 2. Trusted peer: use headers; if none, fall back to the peer (the
        //    trusted proxy itself).
        Some(p) => resolve_from_headers(xff, x_real_ip, trusted).or(Some(p)),
        // 3. Peer is None (UDS, no anchor): keep header-first semantics; none
        //    at all → None.
        None => resolve_from_headers(xff, x_real_ip, trusted),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ip(s: &str) -> IpAddr {
        s.parse().unwrap()
    }
    fn nets(items: &[&str]) -> TrustedNetworks {
        items.iter().map(|s| parse_network(s).unwrap()).collect()
    }
    fn peer(s: &str) -> Option<IpAddr> {
        Some(ip(s))
    }

    // ===== parse_network: CIDR + bare IP =====

    #[test]
    fn parse_network_accepts_cidr_and_bare_ip() {
        assert!(parse_network("10.0.0.0/8")
            .unwrap()
            .contains(&ip("10.1.2.3")));
        assert!(parse_network("192.168.1.1")
            .unwrap()
            .contains(&ip("192.168.1.1")));
        assert!(
            parse_network("::1").unwrap().contains(&ip("::1")),
            "bare v6 → /128"
        );
        assert!(parse_network("garbage").is_none());
        assert!(parse_network("").is_none());
    }

    #[test]
    fn parse_network_trims_whitespace() {
        assert!(parse_network("  10.0.0.0/8  ").is_some());
    }

    // ===== Fail-safe default: empty trusted =====

    #[test]
    fn empty_trusted_uses_peer_and_ignores_xff() {
        // A direct client forging XFF → must be ignored, use the peer (before
        // the fix XFF was trusted).
        let r = extract_client_ip(Some("10.0.0.99"), None, peer("203.0.113.7"), &[]);
        assert_eq!(r, Some(ip("203.0.113.7")));
    }

    #[test]
    fn empty_trusted_uses_xff_when_no_peer() {
        // UDS has no peer: keep the existing header-first semantics (no anchor,
        // no new behavior).
        let r = extract_client_ip(Some("10.0.0.1"), None, None, &[]);
        assert_eq!(r, Some(ip("10.0.0.1")));
    }

    // ===== Untrusted peer carrying XFF → ignore XFF =====

    #[test]
    fn untrusted_peer_with_xff_ignores_xff() {
        let trusted = nets(&["10.0.0.0/8"]);
        // Peer 203.0.113.7 is not trusted → use the peer and ignore XFF (even
        // when XFF looks valid).
        let r = extract_client_ip(
            Some("10.0.0.5, 10.0.0.6"),
            None,
            peer("203.0.113.7"),
            &trusted,
        );
        assert_eq!(r, Some(ip("203.0.113.7")));
    }

    #[test]
    fn untrusted_peer_with_x_real_ip_ignores_real_ip() {
        let trusted = nets(&["10.0.0.0/8"]);
        let r = extract_client_ip(None, Some("10.0.0.9"), peer("203.0.113.7"), &trusted);
        assert_eq!(r, Some(ip("203.0.113.7")));
    }

    // ===== Trusted peer: walk XFF right-to-left =====

    #[test]
    fn single_trusted_proxy_yields_rightmost_untrusted() {
        // Client → trusted proxy (10.0.0.1) → us. XFF=[client].
        let trusted = nets(&["10.0.0.0/8"]);
        let r = extract_client_ip(Some("203.0.113.55"), None, peer("10.0.0.1"), &trusted);
        assert_eq!(r, Some(ip("203.0.113.55")));
    }

    #[test]
    fn multi_hop_walks_right_to_left_to_first_untrusted() {
        // Client → p1 (trusted) → p2 (trusted) → us. XFF=[client, p1, p2].
        let trusted = nets(&["10.0.0.0/8"]);
        let xff = "203.0.113.55, 10.0.0.1, 10.0.0.2";
        let r = extract_client_ip(Some(xff), None, peer("10.0.0.2"), &trusted);
        assert_eq!(r, Some(ip("203.0.113.55")));
    }

    #[test]
    fn all_trusted_hops_yield_leftmost() {
        // Entire chain trusted → take the leftmost (best-guess client).
        let trusted = nets(&["10.0.0.0/8"]);
        let xff = "10.0.0.7, 10.0.0.8, 10.0.0.9";
        let r = extract_client_ip(Some(xff), None, peer("10.0.0.9"), &trusted);
        assert_eq!(r, Some(ip("10.0.0.7")));
    }

    // ===== An invalid segment terminates (does not skip) =====

    #[test]
    fn invalid_segment_terminates_walk_not_skips() {
        // XFF=[real client, GARBAGE, trusted proxy]. Walking from the right:
        // trusted proxy (continue), GARBAGE (invalid → terminate). The real
        // client is left of the invalid segment → untrusted → fail-safe falls
        // back.
        let trusted = nets(&["10.0.0.0/8"]);
        let xff = "203.0.113.55, GARBAGE, 10.0.0.1";
        let r = extract_client_ip(Some(xff), None, peer("10.0.0.1"), &trusted);
        // Terminated at the invalid segment; no valid untrusted candidate → fall
        // back to the trusted peer.
        assert_eq!(r, Some(ip("10.0.0.1")));
    }

    #[test]
    fn invalid_segment_before_untrusted_still_terminates() {
        // XFF=[trusted proxy, GARBAGE]. From the right: GARBAGE → terminate.
        // No candidate → fall back to the peer.
        let trusted = nets(&["10.0.0.0/8"]);
        let xff = "10.0.0.1, not-an-ip";
        let r = extract_client_ip(Some(xff), None, peer("10.0.0.1"), &trusted);
        assert_eq!(r, Some(ip("10.0.0.1")));
    }

    // ===== No XFF → X-Real-IP / peer =====

    #[test]
    fn trusted_peer_no_xff_uses_real_ip() {
        let trusted = nets(&["10.0.0.0/8"]);
        let r = extract_client_ip(None, Some("203.0.113.55"), peer("10.0.0.1"), &trusted);
        assert_eq!(r, Some(ip("203.0.113.55")));
    }

    #[test]
    fn trusted_peer_no_headers_falls_back_to_peer() {
        let trusted = nets(&["10.0.0.0/8"]);
        let r = extract_client_ip(None, None, peer("10.0.0.1"), &trusted);
        assert_eq!(r, Some(ip("10.0.0.1")));
    }

    #[test]
    fn no_peer_no_headers_returns_none() {
        assert_eq!(extract_client_ip(None, None, None, &[]), None);
    }

    // ===== Repeated XFF headers merged (RFC appearance order) =====

    #[test]
    fn merge_xff_preserves_rfc_order() {
        // Two XFF headers merged in appearance order, then walked right-to-left
        // for the first untrusted segment.
        let merged = merge_xff(["203.0.113.55, 10.0.0.1", "10.0.0.2"]).unwrap();
        let trusted = nets(&["10.0.0.0/8"]);
        let r = extract_client_ip(Some(&merged), None, peer("10.0.0.2"), &trusted);
        assert_eq!(r, Some(ip("203.0.113.55")));
    }

    #[test]
    fn merge_xff_empty_when_all_blank() {
        assert_eq!(merge_xff(["", "  "]), None);
        assert_eq!(merge_xff(std::iter::empty::<&str>()), None);
    }

    // ===== v4/v6 mix =====

    #[test]
    fn mixed_v4_v6_segments() {
        // The trusted proxy is v6; the client is v4.
        let trusted = nets(&["2001:db8::/32"]);
        let xff = "203.0.113.55, 2001:db8::1";
        let r = extract_client_ip(Some(xff), None, peer("2001:db8::1"), &trusted);
        assert_eq!(r, Some(ip("203.0.113.55")));
    }

    #[test]
    fn v6_client_returned_verbatim() {
        let trusted = nets(&["10.0.0.0/8"]);
        let r = extract_client_ip(Some("2001:db8::42"), None, peer("10.0.0.1"), &trusted);
        assert_eq!(r, Some(ip("2001:db8::42")));
    }

    // ===== Property-style: trusted peer + single-segment XFF = that segment =====

    #[test]
    fn fuzz_single_segment_xff_under_trusted_proxy() {
        // Any valid single-segment XFF under a trusted peer must be returned
        // verbatim (cleansing never alters valid input).
        let trusted = nets(&["10.0.0.0/8"]);
        for raw in [
            "1.2.3.4",
            "0.0.0.0",
            "255.255.255.255",
            "::1",
            "fe80::1",
            "198.51.100.7",
        ] {
            let parsed: IpAddr = raw.parse().unwrap();
            let r = extract_client_ip(Some(raw), None, peer("10.0.0.1"), &trusted);
            assert_eq!(
                r,
                Some(parsed),
                "single XFF segment {raw} should pass through"
            );
        }
    }

    #[test]
    fn fuzz_untrusted_peer_always_ignores_headers() {
        // For any header combination, an untrusted peer always wins (the core
        // fail-safe invariant).
        let trusted = nets(&["10.0.0.0/8"]);
        for (xff, xri) in [
            (Some("10.0.0.5"), None),
            (None, Some("10.0.0.6")),
            (Some("10.0.0.5, 10.0.0.6"), Some("10.0.0.7")),
            (Some("not-an-ip"), None),
        ] {
            let r = extract_client_ip(xff, xri, peer("203.0.113.7"), &trusted);
            assert_eq!(
                r,
                Some(ip("203.0.113.7")),
                "untrusted peer must win over any header (xff={xff:?})"
            );
        }
    }

    // ===== Loopback decisions do not rely on XFF =====

    #[test]
    fn loopback_peer_untrusted_when_not_configured() {
        // 127.0.0.1 is not trusted → use 127.0.0.1 (the peer); XFF is ignored.
        // Access-control loopback decisions also use the peer, not XFF —
        // consistent.
        let r = extract_client_ip(Some("10.0.0.99"), None, peer("127.0.0.1"), &[]);
        assert_eq!(r, Some(ip("127.0.0.1")));
    }
}

/// Parser property tests (proptest): safety invariants of XFF/CIDR cleansing —
/// an untrusted peer always wins, results are never fabricated, and an invalid
/// segment terminates the walk (no skipping).
#[cfg(test)]
mod prop_tests {
    use super::*;
    use proptest::prelude::*;
    use std::net::{Ipv4Addr, Ipv6Addr};

    /// Any v4/v6 address.
    fn arb_ip() -> impl Strategy<Value = IpAddr> {
        prop_oneof![
            any::<u32>().prop_map(|b| IpAddr::from(Ipv4Addr::from(b))),
            any::<u128>().prop_map(|b| IpAddr::from(Ipv6Addr::from(b))),
        ]
    }

    /// Any valid CIDR.
    fn arb_net() -> impl Strategy<Value = IpNet> {
        prop_oneof![
            (any::<u32>(), 0u8..=32)
                .prop_map(|(a, p)| IpNet::V4(ipnet::Ipv4Net::new(Ipv4Addr::from(a), p).unwrap())),
            (any::<u128>(), 0u8..=128)
                .prop_map(|(a, p)| IpNet::V6(ipnet::Ipv6Net::new(Ipv6Addr::from(a), p).unwrap())),
        ]
    }

    /// XFF segments: valid IPs / v4-ish / v6-ish / pure garbage, approximating
    /// real malformed input.
    fn arb_segment() -> impl Strategy<Value = String> {
        prop_oneof![
            3 => arb_ip().prop_map(|ip| ip.to_string()),
            1 => "[0-9.]{1,10}",
            1 => "[0-9a-fA-F:]{1,16}",
            1 => "[a-zA-Z]{1,8}",
        ]
    }

    /// Trusted-peer scenario: with 50% probability, add a peer-derived network
    /// to trusted, so the `is_trusted(p)` assumption has enough passing samples.
    fn arb_trusted_scenario(
    ) -> impl Strategy<Value = (Vec<String>, Option<IpAddr>, IpAddr, Vec<IpNet>)> {
        (
            prop::collection::vec(arb_segment(), 0..8),
            prop::option::of(arb_ip()),
            arb_ip(),
            prop::collection::vec(arb_net(), 0..2),
            any::<bool>(),
            0u8..=128,
        )
            .prop_map(|(segs, xri, p, mut nets, include_peer, prefix)| {
                if include_peer {
                    let max = if p.is_ipv4() { 32 } else { 128 };
                    nets.push(IpNet::new(p, prefix.min(max)).unwrap());
                }
                (segs, xri, p, nets)
            })
    }

    proptest! {
        /// Core fail-safe invariant: an untrusted peer always wins; headers are
        /// ignored no matter how elaborate.
        #[test]
        fn untrusted_peer_always_wins(
            xff in prop::option::of(prop::collection::vec(arb_segment(), 0..6)
                .prop_map(|v| v.join(", "))),
            xri in prop::option::of("[a-zA-Z0-9.:]{1,20}"),
            p in arb_ip(),
            trusted in prop::collection::vec(arb_net(), 0..3),
        ) {
            prop_assume!(!is_trusted(p, &trusted));
            let r = extract_client_ip(xff.as_deref(), xri.as_deref(), Some(p), &trusted);
            prop_assert_eq!(r, Some(p));
        }

        /// No fabrication: the returned IP comes from the peer / X-Real-IP / a
        /// valid XFF segment. If it comes from XFF, its index is to the right of
        /// the rightmost invalid segment (an invalid segment terminates the walk;
        /// no skipping).
        #[test]
        fn result_never_fabricated_and_respects_termination(
            (segs, xri, p, trusted) in arb_trusted_scenario(),
        ) {
            prop_assume!(is_trusted(p, &trusted)); // exercises the header path
            let xff = segs.join(", ");
            let xri_s = xri.map(|i| i.to_string());
            let r = extract_client_ip(Some(&xff), xri_s.as_deref(), Some(p), &trusted);
            let Some(r) = r else { return Ok(()); };
            if r == p || Some(r) == xri {
                return Ok(());
            }
            // Clean the segment sequence exactly like walk_xff
            // (split/trim/filter empty) before comparing
            let cleaned: Vec<&str> =
                xff.split(',').map(|s| s.trim()).filter(|s| !s.is_empty()).collect();
            prop_assert!(
                cleaned.iter().any(|s| s.parse::<IpAddr>() == Ok(r)),
                "result {} not from any XFF segment of {:?}", r, xff
            );
            let rightmost_invalid =
                cleaned.iter().rposition(|s| s.parse::<IpAddr>().is_err());
            if let Some(ri) = rightmost_invalid {
                prop_assert!(
                    cleaned.iter().enumerate()
                        .any(|(i, s)| i > ri && s.parse::<IpAddr>() == Ok(r)),
                    "segment left of invalid segment {} was trusted (xff={:?})", ri, xff
                );
            }
        }

        /// parse_network is strictly equivalent to std parsing: Some ⟺ the
        /// trimmed input parses as IpNet or IpAddr; a bare-IP entry contains
        /// itself (/32, /128 host routes).
        #[test]
        fn parse_network_iff_std_parses(s in ".*") {
            let parsed = parse_network(&s);
            let std_ok =
                s.trim().parse::<IpNet>().is_ok() || s.trim().parse::<IpAddr>().is_ok();
            prop_assert_eq!(parsed.is_some(), std_ok, "input: {:?}", s);
            if let (Some(net), Ok(ip)) = (parsed, s.trim().parse::<IpAddr>()) {
                prop_assert!(net.contains(&ip));
            }
        }

        /// merge_xff: None ⟺ all blank; Some = each non-empty segment trimmed
        /// and joined with ", " (order preserved).
        #[test]
        fn merge_xff_preserves_segments(
            vals in prop::collection::vec("[a-zA-Z0-9.: ]{0,12}", 0..6),
        ) {
            let merged = merge_xff(&vals);
            let nonblank: Vec<&str> =
                vals.iter().map(|v| v.trim()).filter(|s| !s.is_empty()).collect();
            if nonblank.is_empty() {
                prop_assert!(merged.is_none());
            } else {
                let m = merged.unwrap();
                let parts: Vec<&str> = m.split(", ").collect();
                prop_assert_eq!(parts, nonblank);
            }
        }
    }
}
