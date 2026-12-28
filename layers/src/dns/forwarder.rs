use super::maps::{DNSReq, DNSRes, DomainMode, get_domain_mode, get_resolver_map, init_map};
use anyhow::{Context, Result, anyhow};
use cray_core::{
    AsyncDatagramReadExt, AsyncDatagramWriteExt, BoxFuture, BuildCx, Cx, Input, Layer, Output,
    Ports, log_tag,
};
use dashmap::DashMap;
use dashmap::mapref::entry::Entry;
use hickory_proto::op::{Message, ResponseCode};
use hickory_proto::rr::RData;
use hickory_proto::rr::rdata::svcb::{EchConfigList, IpHint, SvcParamKey, SvcParamValue};
use hickory_proto::rr::rdata::{A, AAAA, HTTPS, SVCB};
use hickory_proto::rr::{Name, Record, RecordType};
use std::future::{Future, poll_fn};
use std::net::IpAddr;
use std::sync::Arc;
use std::time::Duration;
use tokio::time::Instant;

use crate::{submit_docs, submit_layer};
submit_layer!("forwarder", build);
submit_docs!(
    "forwarder",
    "eng",
    include_str!("../../../docs/eng/dns/forwarder.md")
);
submit_docs!(
    "forwarder",
    "ru",
    include_str!("../../../docs/ru/dns/forwarder.md")
);

const WAIT_TIMEOUT: Duration = Duration::from_secs(5);

pub fn build(_params: &toml::Table, _bcx: &BuildCx) -> Result<Box<dyn Layer>> {
    let _ = init_map();
    let map = get_resolver_map()?.clone();
    Ok(Box::new(Forwarder { map }))
}

#[derive(Clone)]
struct Forwarder {
    map: Arc<DashMap<DNSReq, DNSRes>>,
}

impl Layer for Forwarder {
    fn ports(&self) -> Ports {
        Ports::TERMINAL_DGRAM
    }

    fn default_timeout(&self) -> Option<Duration> {
        Some(Duration::from_secs(5))
    }

    fn call<'a>(&'a self, input: Input, _cx: &'a mut Cx) -> BoxFuture<'a, Result<Output>> {
        Box::pin(async move {
            let mut dgram = input.datagram()?;
            let this = self.clone();
            tokio::spawn(async move {
                let mut buf = [0u8; 4096];
                loop {
                    match dgram.recv(&mut buf).await {
                        Ok(0) | Err(_) => break,
                        Ok(n) => {
                            let resp = this.handle_query(&buf[..n]).await;
                            if resp.is_empty() {
                                continue;
                            }
                            if dgram.send(&resp).await.is_err() {
                                break;
                            }
                        }
                    }
                }
            });
            Ok(Output::Done)
        })
    }
}

fn parse_query(bytes: &[u8]) -> Result<(Message, String, RecordType)> {
    let msg = Message::from_vec(bytes).context("parse DNS query")?;
    let (domain, qtype) = {
        let q = msg
            .queries
            .first()
            .ok_or_else(|| anyhow!("DNS query has no questions"))?;
        (q.name().to_string(), q.query_type())
    };
    Ok((msg, domain, qtype))
}

fn build_req(domain: &str, qtype: RecordType, mode: &DomainMode) -> Option<DNSReq> {
    let domain = normalize_domain(domain);
    match qtype {
        RecordType::A if *mode != DomainMode::OnlyIpv6 => Some(DNSReq::A { domain }),
        RecordType::AAAA if *mode != DomainMode::OnlyIpv4 => Some(DNSReq::AAAA { domain }),
        RecordType::HTTPS => Some(DNSReq::HTTPS { domain }),
        _ => None,
    }
}

fn normalize_domain(domain: &str) -> String {
    let mut d = domain.trim().to_lowercase();
    if !d.ends_with('.') {
        d.push('.');
    }
    d
}

impl Forwarder {
    async fn handle_query(&self, bytes: &[u8]) -> Vec<u8> {
        let (msg, domain, qtype) = match parse_query(bytes) {
            Ok(parsed) => parsed,
            Err(e) => {
                log_tag!(warn, "Forwarder", "bad DNS query dropped: {e:#}");
                return Vec::new();
            }
        };

        let mode = match get_domain_mode() {
            Ok(mode) => *mode,
            Err(e) => {
                log_tag!(error, "Forwarder", "domain mode unavailable: {e:#}");
                return nxdomain_response(&msg);
            }
        };

        let req = match build_req(&domain, qtype, &mode) {
            Some(req) => req,
            None => return nxdomain_response(&msg),
        };

        if let Some(slot) = self.map.get(&req).map(|s| s.clone()) {
            match &slot {
                DNSRes::Incorrect => return nxdomain_response(&msg),
                DNSRes::NonResolved { .. } => {}
                resolved => {
                    return build_answer(&msg, resolved, &mode)
                        .unwrap_or_else(|| nxdomain_response(&msg));
                }
            }
        } else {
            match self.map.entry(req.clone()) {
                Entry::Vacant(e) => {
                    e.insert(DNSRes::NonResolved { waker: Vec::new() });
                }
                Entry::Occupied(_) => {}
            }
        }

        match wait_for_slot(&self.map, &req, WAIT_TIMEOUT).await {
            Ok(slot) => build_answer(&msg, &slot, &mode).unwrap_or_else(|| nxdomain_response(&msg)),
            Err(_) => nxdomain_response(&msg),
        }
    }
}

async fn wait_for_slot(
    map: &Arc<DashMap<DNSReq, DNSRes>>,
    req: &DNSReq,
    timeout: Duration,
) -> Result<DNSRes> {
    let mut inner = Box::pin(super::ResolveFuture::new(req.clone(), map.clone()));
    let fut = poll_fn(move |cx| inner.as_mut().poll(cx));
    tokio::time::timeout(timeout, fut)
        .await
        .map_err(|_| anyhow!("timed out waiting for resolver after {timeout:?}"))?
}

fn remaining_ttl(slot: &DNSRes) -> u32 {
    match slot {
        DNSRes::Resolved { expires_at, .. } | DNSRes::ResolvedHTTPS { expires_at, .. } => {
            expires_at
                .checked_duration_since(Instant::now())
                .map(|d| d.as_secs() as u32)
                .unwrap_or(0)
        }
        DNSRes::ConstResolved { .. } => 86_400,
        _ => 0,
    }
}

fn build_answer(msg: &Message, slot: &DNSRes, mode: &DomainMode) -> Option<Vec<u8>> {
    let q = msg.queries.first()?;
    let name: Name = q.name().clone();
    let ttl = remaining_ttl(slot);

    let record = match slot {
        DNSRes::Resolved { ip, .. } | DNSRes::ConstResolved { ip } => match (q.query_type(), ip) {
            (RecordType::A, IpAddr::V4(v4)) => Record::from_rdata(name, ttl, RData::A(A(*v4))),
            (RecordType::AAAA, IpAddr::V6(v6)) => {
                Record::from_rdata(name, ttl, RData::AAAA(AAAA(*v6)))
            }
            _ => return None,
        },
        DNSRes::ResolvedHTTPS { ip4, ip6, ech, .. } => {
            if q.query_type() != RecordType::HTTPS {
                return None;
            }
            let mut params: Vec<(SvcParamKey, SvcParamValue)> = Vec::new();
            if *mode != DomainMode::OnlyIpv6 {
                if let Some(v4) = ip4 {
                    params.push((
                        SvcParamKey::Ipv4Hint,
                        SvcParamValue::Ipv4Hint(IpHint(vec![A(*v4)])),
                    ));
                }
            }
            if let Some(ech) = ech {
                params.push((
                    SvcParamKey::EchConfigList,
                    SvcParamValue::EchConfigList(EchConfigList(ech.clone())),
                ));
            }
            if *mode != DomainMode::OnlyIpv4 {
                if let Some(v6) = ip6 {
                    params.push((
                        SvcParamKey::Ipv6Hint,
                        SvcParamValue::Ipv6Hint(IpHint(vec![AAAA(*v6)])),
                    ));
                }
            }
            if params.is_empty() {
                return None;
            }
            let svcb = SVCB::new(1, Name::root(), params);
            Record::from_rdata(name, ttl, RData::HTTPS(HTTPS(svcb)))
        }
        _ => return None,
    };

    let mut resp = Message::response(msg.id, msg.metadata.op_code);
    resp.add_queries(msg.queries.iter().cloned());
    resp.metadata.recursion_desired = msg.metadata.recursion_desired;
    if let Some(edns) = &msg.edns {
        resp.set_edns(edns.clone());
    }
    resp.add_answer(record);
    resp.to_vec().ok()
}

fn nxdomain_response(msg: &Message) -> Vec<u8> {
    let mut resp = Message::response(msg.id, msg.metadata.op_code);
    resp.add_queries(msg.queries.iter().cloned());
    resp.metadata.recursion_desired = msg.metadata.recursion_desired;
    if let Some(edns) = &msg.edns {
        resp.set_edns(edns.clone());
    }
    resp.metadata.response_code = ResponseCode::NXDomain;
    resp.to_vec().unwrap_or_default()
}
