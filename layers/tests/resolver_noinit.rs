//! `lookup_host` with no resolver machinery initialized at all (no
//! modes, no map — this binary never calls the init functions for
//! domain mode/map): lookup must degrade to the system resolver
//! instead of erroring, and IP literals pass through regardless.
//! Sequential phases inside one test because the globals are
//! process-wide singletons:
//! 1. nothing initialized -> system fallback works for domains and IPs;
//! 2. only `ResolverMode::Chilled` initialized -> still system fallback
//!    (domain mode/map missing is fine in Chilled).
//! `localhost` resolves from /etc/hosts, so no network is needed.

use cray_layers::dns::lookup_host;
use cray_layers::dns::maps::{ResolverMode, init_resolver_mode};
use std::net::IpAddr;

#[tokio::test]
async fn lookup_without_resolver_initialized_falls_back_to_system() {
    // IP literal: short-circuits before any init check.
    let (ip, ech) = lookup_host("192.0.2.1", false).await.unwrap();
    assert_eq!(ip, IpAddr::from([192, 0, 2, 1]));
    assert_eq!(ech, None);

    // Domain with nothing initialized: system resolver fallback.
    let (ip, ech) = lookup_host("localhost", false).await.unwrap();
    assert!(ip.is_loopback(), "expected a loopback ip, got {ip}");
    assert_eq!(ech, None);

    // Chilled initialized, domain mode + map still missing: same fallback.
    init_resolver_mode(ResolverMode::Chilled).unwrap();
    let (ip, ech) = lookup_host("localhost", false).await.unwrap();
    assert!(ip.is_loopback(), "expected a loopback ip, got {ip}");
    assert_eq!(ech, None);
}
