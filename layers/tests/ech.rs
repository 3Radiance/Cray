use btls::ssl::{Ssl, SslConnector, SslMethod, SslVerifyMode};
use cray_layers::dns::maps::{
    DNSReq, DNSRes, DomainMode, ResolverMode, get_resolver_map, init_domain_mode, init_map,
    init_resolver_mode,
};
use cray_layers::fingerprint::tls::builder::set_ech_with_fallback;
use cray_layers::profiles::TlsConfig;
use std::future::Future;
use std::net::Ipv4Addr;
use std::pin::Pin;
use std::sync::Once;
use std::time::Duration;
use tokio::io::{AsyncReadExt, duplex};
use tokio_btls::SslStream;

// btls test/echconfiglist with config_id changed from 0x00 to 0x42.
const REAL_CONFIG_ID: u8 = 0x42;
const ECH_CONFIG_LIST_HEX: &str = "003efe0d003a4200200020bb2f29e3e3057e0419d52fc5f44118776f8db61cea4fdf76079b93606c5a62480008000100010001000300076563682e636f6d0000";

static INIT: Once = Once::new();

fn ensure_resolver() {
    INIT.call_once(|| {
        let _ = init_map(64);
        let _ = init_domain_mode(DomainMode::OnlyIpv4);
        let _ = init_resolver_mode(ResolverMode::Strict);
        let map = get_resolver_map().expect("resolver map");
        let expires_at = tokio::time::Instant::now() + Duration::from_secs(300);
        let ech = hex::decode(ECH_CONFIG_LIST_HEX).expect("valid ech config hex");
        map.insert(
            DNSReq::HTTPS {
                domain: "ech.test".into(),
            },
            DNSRes::ResolvedHTTPS {
                ip4: Some(Ipv4Addr::new(192, 0, 2, 1)),
                ip6: None,
                ech: Some(ech),
                expires_at,
            },
        )
        .expect("insert ech.test");
        map.insert(
            DNSReq::HTTPS {
                domain: "noech.test".into(),
            },
            DNSRes::ResolvedHTTPS {
                ip4: Some(Ipv4Addr::new(192, 0, 2, 2)),
                ip6: None,
                ech: None,
                expires_at,
            },
        )
        .expect("insert noech.test");
    });
}

fn tls_config(ech: Option<bool>, grease: Option<bool>) -> TlsConfig {
    let mut toml = String::new();
    if let Some(v) = ech {
        toml.push_str(&format!("enable_ech = {v}\n"));
    }
    if let Some(v) = grease {
        toml.push_str(&format!("enable_ech_grease = {v}\n"));
    }
    toml::from_str(&toml).expect("tls config")
}

fn make_ssl(host: &str) -> Ssl {
    let mut builder = SslConnector::builder(SslMethod::tls()).expect("connector builder");
    builder.set_verify(SslVerifyMode::NONE);
    builder
        .build()
        .configure()
        .expect("configure")
        .into_ssl(host)
        .expect("ssl")
}

async fn with_timeout<F: Future>(what: &str, fut: F) -> F::Output {
    tokio::time::timeout(Duration::from_secs(3), fut)
        .await
        .unwrap_or_else(|_| panic!("{what}: timed out"))
}

/// Starts a client handshake and reads its first TLS record (ClientHello).
async fn capture_client_hello(ssl: Ssl) -> Vec<u8> {
    let (client_wire, mut server_wire) = duplex(64 * 1024);
    let task = tokio::spawn(async move {
        let mut stream = SslStream::new(ssl, client_wire).expect("ssl stream");
        let _ = Pin::new(&mut stream).connect().await;
    });

    let mut header = [0u8; 5];
    with_timeout(
        "read ClientHello header",
        server_wire.read_exact(&mut header),
    )
    .await
    .expect("read ClientHello header");
    assert_eq!(header[0], 0x16, "expected TLS handshake record");
    let len = u16::from_be_bytes([header[3], header[4]]) as usize;
    let mut record = header.to_vec();
    record.resize(5 + len, 0);
    with_timeout(
        "read ClientHello body",
        server_wire.read_exact(&mut record[5..]),
    )
    .await
    .expect("read ClientHello body");
    task.abort();
    record
}

fn client_hello_extensions(record: &[u8]) -> Vec<(u16, Vec<u8>)> {
    assert_eq!(record[0], 0x16);
    let record_len = u16::from_be_bytes([record[3], record[4]]) as usize;
    let hs = &record[5..5 + record_len];
    assert_eq!(hs[0], 0x01, "expected ClientHello");
    let hs_len = u32::from_be_bytes([0, hs[1], hs[2], hs[3]]) as usize;
    let body = &hs[4..4 + hs_len];

    let mut off = 2 + 32; // version + random
    off += 1 + body[off] as usize; // session id
    let cs_len = u16::from_be_bytes([body[off], body[off + 1]]) as usize;
    off += 2 + cs_len;
    off += 1 + body[off] as usize; // compression methods
    if off >= body.len() {
        return Vec::new();
    }
    let ext_len = u16::from_be_bytes([body[off], body[off + 1]]) as usize;
    off += 2;
    let end = off + ext_len;
    assert!(end <= body.len(), "extensions truncated");

    let mut out = Vec::new();
    while off < end {
        let kind = u16::from_be_bytes([body[off], body[off + 1]]);
        let len = u16::from_be_bytes([body[off + 2], body[off + 3]]) as usize;
        off += 4;
        out.push((kind, body[off..off + len].to_vec()));
        off += len;
    }
    out
}

fn ech_extension(record: &[u8]) -> Option<Vec<u8>> {
    client_hello_extensions(record)
        .into_iter()
        .find(|(kind, _)| *kind == 0xfe0d)
        .map(|(_, body)| body)
}

#[tokio::test]
async fn ech_and_grease_uses_real_ech_when_available() {
    ensure_resolver();
    let cfg = tls_config(Some(true), Some(true));
    let mut ssl = make_ssl("ech.test");
    set_ech_with_fallback(&mut ssl, &cfg, "ech.test")
        .await
        .expect("ECH is available");
    let hello = capture_client_hello(ssl).await;
    let ext = ech_extension(&hello).expect("ClientHello must carry ECH");
    assert_eq!(ext[0], 0, "encrypted_client_hello outer type");
    assert_eq!(ext[5], REAL_CONFIG_ID, "must use the real ECH config");
}

#[tokio::test]
async fn ech_and_grease_falls_back_to_grease_without_ech() {
    ensure_resolver();
    let cfg = tls_config(Some(true), Some(true));
    let mut ssl = make_ssl("noech.test");
    set_ech_with_fallback(&mut ssl, &cfg, "noech.test")
        .await
        .expect("missing ECH must fall back to GREASE when grease is enabled");
    let hello = capture_client_hello(ssl).await;
    assert!(
        ech_extension(&hello).is_some(),
        "fallback must still send an ECH GREASE extension"
    );
}

#[tokio::test]
async fn grease_only_does_not_resolve_or_use_real_ech() {
    ensure_resolver();
    let cfg = tls_config(Some(false), Some(true));
    let mut ssl = make_ssl("grease.test");
    set_ech_with_fallback(&mut ssl, &cfg, "grease.test")
        .await
        .expect("grease-only must not resolve DNS");
    let hello = capture_client_hello(ssl).await;
    assert!(
        ech_extension(&hello).is_some(),
        "grease-only must send an ECH GREASE extension"
    );
}

#[tokio::test]
async fn real_ech_only_uses_real_ech() {
    ensure_resolver();
    let cfg = tls_config(Some(true), Some(false));
    let mut ssl = make_ssl("ech.test");
    set_ech_with_fallback(&mut ssl, &cfg, "ech.test")
        .await
        .expect("real ECH is available");
    let hello = capture_client_hello(ssl).await;
    let ext = ech_extension(&hello).expect("ClientHello must carry ECH");
    assert_eq!(ext[5], REAL_CONFIG_ID, "must use the real ECH config");
}

#[tokio::test]
async fn real_ech_only_fails_without_ech() {
    ensure_resolver();
    let cfg = tls_config(Some(true), Some(false));
    let mut ssl = make_ssl("noech.test");
    let err = set_ech_with_fallback(&mut ssl, &cfg, "noech.test")
        .await
        .expect_err("real-ECH-only must fail when no ECH config exists");
    assert!(
        format!("{err:#}").contains("ECH"),
        "error should mention missing ECH, got: {err:#}"
    );
}

#[tokio::test]
async fn no_ech_flags_send_no_ech_extension() {
    ensure_resolver();
    let cfg = tls_config(Some(false), Some(false));
    let mut ssl = make_ssl("plain.test");
    set_ech_with_fallback(&mut ssl, &cfg, "plain.test")
        .await
        .expect("disabled ECH must succeed without DNS");
    let hello = capture_client_hello(ssl).await;
    assert!(
        ech_extension(&hello).is_none(),
        "disabled ECH must not send any ECH extension"
    );
}
