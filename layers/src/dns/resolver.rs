use super::maps::{
    DNSReq, DNSRes, DomainMode, ResolverMode, get_resolver_map, init_domain_mode, init_map,
    init_resolver_mode,
};
use crate::DurationSecs;
use anyhow::{Context, Result, bail};
use cray_core::engine::EngineKind;
use cray_core::{
    AsyncDatagramReadExt, AsyncDatagramWriteExt, BoxFuture, BoxedDatagram, BuildCx, Cx, Engine,
    Input, Layer, Output, Ports, Side, log_tag,
};
use hickory_proto::op::{Message, Query, ResponseCode};
use hickory_proto::rr::RData;
use hickory_proto::rr::rdata::svcb::SvcParamValue;
use hickory_proto::rr::{Name, RecordType};
use serde::Deserialize;
use std::net::IpAddr;
use std::net::{Ipv4Addr, Ipv6Addr};
use std::sync::Arc;
use std::task::Waker;
use tokio::time::{Duration, Instant, interval};

use crate::{submit_docs, submit_layer};

submit_layer!("resolver", build);
submit_docs!(
    "resolver",
    "eng",
    include_str!("../../../docs/eng/dns/resolver.md")
);
submit_docs!(
    "resolver",
    "ru",
    include_str!("../../../docs/ru/dns/resolver.md")
);

fn default_request_timeout() -> DurationSecs {
    DurationSecs::Secs(5)
}

#[derive(Deserialize)]
struct ConstDomain {
    domain: String,
    ip: IpAddr,
}

#[derive(Deserialize)]
struct ResolverCfg {
    domain_mode: DomainMode,
    resolver_mode: ResolverMode,
    interval: DurationSecs,
    #[serde(default = "default_request_timeout")]
    request_timeout: DurationSecs,
    branch: String,
    domains: Option<Vec<ConstDomain>>,
}

pub fn build(params: &toml::Table, bcx: &BuildCx) -> Result<Box<dyn Layer>> {
    let cfg: ResolverCfg = params.clone().try_into()?;
    if bcx.side == Side::Outbound {
        bail!("Resolver only inbound")
    }
    let interval = cfg.interval.to_duration()?;
    if interval.is_zero() {
        bail!("resolver interval must be > 0");
    }
    let request_timeout = cfg.request_timeout.to_duration()?;
    if request_timeout.is_zero() {
        bail!("resolver request_timeout must be > 0");
    }
    init_domain_mode(cfg.domain_mode)?;
    init_resolver_mode(cfg.resolver_mode)?;
    init_map()?;
    let eng = bcx.built_branch(cfg.branch)?;
    if eng.kind() != EngineKind::OutBranch {
        bail!("resolver need outbound branch")
    }
    if let Some(domains) = cfg.domains {
        let map = get_resolver_map()?;
        for record in domains {
            let domain = if record.ip.is_ipv4() {
                DNSReq::A {
                    domain: record.domain.clone(),
                }
            } else {
                DNSReq::AAAA {
                    domain: record.domain.clone(),
                }
            };
            map.insert(domain, DNSRes::ConstResolved { ip: record.ip });
        }
    }
    start_resolver(interval, request_timeout, eng);

    Ok(Box::new(Resolver))
}

struct Resolver;

impl Layer for Resolver {
    fn ports(&self) -> Ports {
        Ports::INIT
    }

    fn call<'a>(&'a self, input: Input, _cx: &'a mut Cx) -> BoxFuture<'a, Result<Output>> {
        Box::pin(async move { Ok(Output::Skip(input)) })
    }
}

#[cfg(test)]
mod duration_tests {
    use super::*;

    #[derive(Deserialize)]
    struct Cfg {
        interval: DurationSecs,
        request_timeout: DurationSecs,
    }

    #[test]
    fn duration_accepts_seconds_float_and_table() {
        let cfg: Cfg = toml::from_str(
            r#"
interval = { secs = 0, nanos = 500_000_000 }
request_timeout = 1.5
"#,
        )
        .unwrap();
        assert_eq!(
            cfg.interval.to_duration().unwrap(),
            Duration::from_millis(500)
        );
        assert_eq!(
            cfg.request_timeout.to_duration().unwrap(),
            Duration::from_millis(1500)
        );

        let cfg: Cfg = toml::from_str(
            r#"
interval = 2
request_timeout = { secs = 1, nanos = 250_000_000 }
"#,
        )
        .unwrap();
        assert_eq!(cfg.interval.to_duration().unwrap(), Duration::from_secs(2));
        assert_eq!(
            cfg.request_timeout.to_duration().unwrap(),
            Duration::from_millis(1250)
        );
    }

    #[test]
    fn duration_rejects_invalid_nanos() {
        let cfg: Cfg = toml::from_str(
            r#"
interval = { secs = 0, nanos = 1_500_000_000 }
request_timeout = 1
"#,
        )
        .unwrap();
        assert!(cfg.interval.to_duration().is_err());
    }
}

async fn connect(eng: &Arc<Engine>, timeout: Duration) -> Result<BoxedDatagram> {
    let input = tokio::time::timeout(timeout, eng.apply_out(&mut Cx::default(), Input::None))
        .await
        .map_err(|_| anyhow::anyhow!("DNS branch connect timed out after {timeout:?}"))??;
    Ok(input.datagram()?)
}

pub fn start_resolver(interval_time: Duration, request_timeout: Duration, eng: Arc<Engine>) {
    tokio::spawn(async move {
        let mut tick = interval(interval_time.max(Duration::from_millis(1)));
        let mut udp: Option<BoxedDatagram> = None;
        let mut buf = [0u8; 5000];
        let map = match get_resolver_map() {
            Ok(map) => map.clone(),
            Err(e) => {
                log_tag!(error, "DNS", "resolver map unavailable, stopping: {e:#}");
                return;
            }
        };
        loop {
            tick.tick().await;
            let now = Instant::now();
            let pending: Vec<DNSReq> = map
                .iter()
                .filter(|e| match e.value() {
                    DNSRes::NonResolved { .. } => true,
                    DNSRes::Resolved { expires_at, .. }
                    | DNSRes::ResolvedHTTPS { expires_at, .. } => expires_at <= &now,
                    DNSRes::ConstResolved { .. } => false,
                    DNSRes::Incorrect => false,
                })
                .map(|e| e.key().clone())
                .collect();
            if pending.is_empty() {
                continue;
            }

            if udp.is_none() {
                match connect(&eng, request_timeout).await {
                    Ok(u) => udp = Some(u),
                    Err(e) => {
                        log_tag!(warn, "DNS", "connect failed, retry next tick: {e:#}");
                        continue;
                    }
                }
            }

            let mut dead = false;
            {
                let udp = udp.as_mut().expect("connected above");
                for req in pending {
                    let msg = match build_msg(&req) {
                        Ok(msg) => msg,
                        Err(e) => {
                            log_tag!(warn, "DNS", "invalid DNS request for {req:?}: {e:#}");
                            if let Some(mut slot) = map.get_mut(&req) {
                                if !matches!(*slot, DNSRes::ConstResolved { .. }) {
                                    *slot = DNSRes::Incorrect;
                                }
                            }
                            continue;
                        }
                    };
                    let expected_id = u16::from_be_bytes([msg[0], msg[1]]);
                    let exchange = async {
                        udp.send(&msg).await?;
                        Ok::<usize, anyhow::Error>(udp.recv(&mut buf).await?)
                    };
                    let n = match tokio::time::timeout(request_timeout, exchange).await {
                        Ok(Ok(n)) => n,
                        Ok(Err(e)) => {
                            log_tag!(warn, "DNS", "exchange for {req:?} failed: {e:#}");
                            dead = true;
                            break;
                        }
                        Err(_) => {
                            log_tag!(
                                warn,
                                "DNS",
                                "exchange for {req:?} timed out after {request_timeout:?}"
                            );
                            dead = true;
                            break;
                        }
                    };
                    if n == 0 {
                        log_tag!(warn, "DNS", "udp closed by peer");
                        dead = true;
                        break;
                    }
                    match read_response(&buf[..n], expected_id) {
                        Ok(new_slot) => {
                            let mut wakers: Vec<Waker> = Vec::new();
                            if let Some(mut slot) = map.get_mut(&req) {
                                if !matches!(&*slot, DNSRes::ConstResolved { .. }) {
                                    if let DNSRes::NonResolved { waker } = &mut *slot {
                                        wakers = std::mem::take(waker);
                                    }
                                    *slot = new_slot;
                                }
                            }
                            for waker in wakers {
                                waker.wake();
                            }
                        }
                        Err(e) => {
                            log_tag!(warn, "DNS", "bad DNS response for {req:?}: {e:#}");
                            dead = true;
                            break;
                        }
                    }
                }
            }
            if dead {
                udp = None;
            }
        }
    });
}

pub fn build_msg(req: &DNSReq) -> Result<Vec<u8>> {
    let mut msg = Message::query();
    match req {
        DNSReq::A { domain } => {
            msg.add_query(Query::query(Name::from_ascii(domain)?, RecordType::A));
        }
        DNSReq::AAAA { domain } => {
            msg.add_query(Query::query(Name::from_ascii(domain)?, RecordType::AAAA));
        }
        DNSReq::HTTPS { domain } => {
            msg.add_query(Query::query(Name::from_ascii(domain)?, RecordType::HTTPS));
        }
    }
    msg.metadata.recursion_desired = true;
    Ok(msg.to_vec()?)
}

pub fn read_response(buf: &[u8], expected_id: u16) -> Result<DNSRes> {
    let msg = Message::from_vec(buf).context("parse DNS response")?;
    if msg.id != expected_id {
        bail!(
            "DNS response id mismatch: expected {expected_id:#06x}, got {:#06x}",
            msg.id
        );
    }
    match msg.metadata.response_code {
        ResponseCode::NoError => {}
        ResponseCode::NXDomain => return Ok(DNSRes::Incorrect),
        code => {
            log_tag!(warn, "DNS", "DNS error response {code:?}, will retry");
            return Ok(DNSRes::NonResolved { waker: Vec::new() });
        }
    }
    for rec in &msg.answers {
        let ttl = rec.ttl;

        match &rec.data {
            RData::A(a) => {
                let ip: IpAddr = IpAddr::V4(a.0);
                return Ok(DNSRes::Resolved {
                    ip,
                    expires_at: Instant::now() + Duration::from_secs(ttl as u64),
                });
            }
            RData::AAAA(a) => {
                let ip: IpAddr = IpAddr::V6(a.0);
                return Ok(DNSRes::Resolved {
                    ip,
                    expires_at: Instant::now() + Duration::from_secs(ttl as u64),
                });
            }
            RData::HTTPS(h) => {
                let (mut ip4, mut ip6, mut ech) =
                    (None::<Ipv4Addr>, None::<Ipv6Addr>, None::<Vec<u8>>);

                for (_key, val) in &h.svc_params {
                    match val {
                        SvcParamValue::Ipv4Hint(hint) => ip4 = hint.0.first().map(|a| a.0),
                        SvcParamValue::Ipv6Hint(hint) => ip6 = hint.0.first().map(|a| a.0),
                        SvcParamValue::EchConfigList(e) => ech = Some(e.0.clone()),
                        _ => {}
                    }
                }

                return Ok(DNSRes::ResolvedHTTPS {
                    ip4,
                    ip6,
                    ech,
                    expires_at: Instant::now() + Duration::from_secs(ttl as u64),
                });
            }
            _ => {}
        }
    }
    Ok(DNSRes::Incorrect)
}
