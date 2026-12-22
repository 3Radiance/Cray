//! Strict-mode counterpart of `resolver_noinit`: with only
//! `ResolverMode::Strict` initialized (no domain mode, no map),
//! `lookup_host` must fail loudly instead of degrading to the system
//! resolver — fallback is a Chilled-only behavior.

use cray_layers::dns::lookup_host;
use cray_layers::dns::maps::{ResolverMode, init_resolver_mode};

#[tokio::test]
async fn lookup_strict_without_map_is_error_not_fallback() {
    init_resolver_mode(ResolverMode::Strict).unwrap();

    let e = lookup_host("localhost", false).await.unwrap_err();
    let msg = format!("{e:#}");
    assert!(msg.contains("not initialized"), "{msg}");
}
