use crate::dns::maps::{
    DomainMode, ResolverMode, get_domain_mode, get_resolver_map, get_resolver_mode,
};
use anyhow::{Result, anyhow};
use cray_core::bounded::BoundedDashMap;
use cray_core::with_timeout;
use std::future::Future;
use std::future::poll_fn;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;
use tokio::net::lookup_host as lookup_host_tokio;
use tokio::time::Instant;

pub mod forwarder;
pub mod maps;
pub mod resolver;

pub use maps::{DNSReq, DNSRes};

/// Split an optional `:port` suffix off, keeping bare IPv6 literals intact.
/// Returns `(host, port)` where port is `""` when absent:
/// `example.com:443` -> `("example.com", "443")`, `[::1]:443` -> `("::1", "443")`,
/// `::1` -> `("::1", "")`.
pub fn strip_host_port(addr: &str) -> (&str, &str) {
    if let Some(rest) = addr.strip_prefix('[') {
        return match rest.find(']') {
            Some(end) => {
                let host = &rest[..end];
                let port = rest[end + 1..].strip_prefix(':').unwrap_or("");
                (host, port)
            }
            None => (addr, ""),
        };
    }
    if addr.parse::<IpAddr>().is_ok() {
        return (addr, "");
    }
    match addr.rsplit_once(':') {
        Some((h, p)) => (h, p),
        None => (addr, ""),
    }
}

#[derive(Clone)]
pub enum LookupTarget {
    IpAddr(IpAddr),
    Domain(String),
    Req(DNSReq),
}

impl From<String> for LookupTarget {
    fn from(s: String) -> Self {
        Self::Domain(s)
    }
}

impl From<&str> for LookupTarget {
    fn from(s: &str) -> Self {
        Self::Domain(s.to_owned())
    }
}

impl From<DNSReq> for LookupTarget {
    fn from(req: DNSReq) -> Self {
        Self::Req(req)
    }
}

impl LookupTarget {
    pub fn domain(&self) -> Option<String> {
        match self {
            LookupTarget::Domain(d) => Some(d.clone()),
            LookupTarget::Req(d) => Some(d.domain()),
            LookupTarget::IpAddr(_) => None,
        }
    }

    pub fn ip(&self) -> Option<IpAddr> {
        match self {
            LookupTarget::IpAddr(ip) => Some(ip.clone()),
            _ => None,
        }
    }
}

/// Init state for `lookup_host`: no mode set at all (no resolver layer
/// in the chain) or Chilled with missing pieces -> `None` (caller
/// degrades to the system resolver); Strict with missing pieces -> Err.
fn initialized() -> Result<
    Option<(
        ResolverMode,
        DomainMode,
        Arc<BoundedDashMap<DNSReq, DNSRes>>,
    )>,
> {
    match get_resolver_mode() {
        Err(_) => Ok(None),
        Ok(mode) if *mode == ResolverMode::Chilled => {
            Ok(match (get_domain_mode(), get_resolver_map()) {
                (Ok(dm), Ok(map)) => Some((*mode, *dm, map)),
                _ => None,
            })
        }
        Ok(mode) => {
            let dm = get_domain_mode()?;
            let map = get_resolver_map()?;
            Ok(Some((*mode, *dm, map)))
        }
    }
}

pub async fn lookup_host(
    addr: impl Into<LookupTarget>,
    ech: bool,
) -> Result<(IpAddr, Option<Vec<u8>>)> {
    let into = addr.into();
    let addr = into.clone();
    let (record, host, timeout_label, mode, domain_mode, map) = match addr {
        LookupTarget::Domain(addrd) => {
            let (host, _port) = strip_host_port(&addrd);
            if let Ok(v) = host.parse::<IpAddr>() {
                return Ok((v, None));
            }
            let Some((mode, domain_mode, map)) = initialized()? else {
                return system_lookup(host).await;
            };
            if !ech && domain_mode == DomainMode::DualStack {
                return lookup_dual_stack(into, &mode, &map).await;
            }
            let record = choice_record(host, ech, &domain_mode);
            (record, host.to_owned(), addrd, mode, domain_mode, map)
        }
        LookupTarget::Req(req) => {
            let domain = match &req {
                DNSReq::A { domain } | DNSReq::AAAA { domain } | DNSReq::HTTPS { domain } => {
                    domain.clone()
                }
            };
            let Some((mode, domain_mode, map)) = initialized()? else {
                return system_lookup(&domain).await;
            };
            if !ech && domain_mode == DomainMode::DualStack {
                return lookup_dual_stack(into, &mode, &map).await;
            }
            (req, domain.clone(), domain, mode, domain_mode, map)
        }
        LookupTarget::IpAddr(addr) => {
            return Ok((addr, None));
        }
    };

    if let Some(res) = map.get(&record) {
        let res = check_response(res.clone(), &domain_mode, ech)?;
        if let Some(res) = res {
            return Ok(res);
        }
    } else {
        let _ = map.insert_if_absent(
            record.clone(),
            DNSRes::NonResolved {
                waker: Vec::new(),
                since: Instant::now(),
            },
        );
    }

    let mut inner = Box::pin(ResolveFuture::new(record, map.clone()));
    let fut = poll_fn(move |cx| inner.as_mut().poll(cx));
    let res = with_timeout(timeout_label.as_str(), Some(Duration::from_secs(5)), fut).await;
    if let Ok(res) = res {
        let res = check_response(res, &domain_mode, ech)?.expect("Impossible");
        return Ok(res);
    }
    choice_fallback(&host, &mode).await
}

async fn lookup_dual_stack(
    host: LookupTarget,
    mode: &ResolverMode,
    map: &Arc<BoundedDashMap<DNSReq, DNSRes>>,
) -> Result<(IpAddr, Option<Vec<u8>>)> {
    if host.domain().is_none() {
        let ip = host.ip().expect("Impossible");
        return Ok((ip, None));
    }
    let host = host.domain().unwrap();
    let reqs = [
        DNSReq::A {
            domain: host.clone(),
        },
        DNSReq::AAAA {
            domain: host.clone(),
        },
    ];
    let dual = DomainMode::DualStack;

    let pick = |req: &DNSReq,
                map: &Arc<BoundedDashMap<DNSReq, DNSRes>>|
     -> Result<Option<(IpAddr, Option<Vec<u8>>)>> {
        match map.get(req) {
            Some(slot) => check_response(slot.clone(), &dual, false),
            None => Ok(None),
        }
    };

    let https_req = DNSReq::HTTPS {
        domain: host.clone(),
    };
    for req in reqs.iter().chain(std::iter::once(&https_req)) {
        if let Some(res) = pick(req, map)? {
            return Ok(res);
        }
    }

    for req in &reqs {
        let _ = map.insert_if_absent(
            req.clone(),
            DNSRes::NonResolved {
                waker: Vec::new(),
                since: Instant::now(),
            },
        );
    }

    let fa = ResolveFuture::new(reqs[0].clone(), map.clone());
    let fb = ResolveFuture::new(reqs[1].clone(), map.clone());
    let mut joined = Box::pin(async move { tokio::join!(fa, fb) });
    let fut = poll_fn(move |cx| joined.as_mut().poll(cx));
    let _ = tokio::time::timeout(Duration::from_secs(5), fut).await;

    for req in &reqs {
        if let Some(res) = pick(req, map)? {
            return Ok(res);
        }
    }
    choice_fallback(&host, mode).await
}

pub fn register_domain(addr: &str, ech: bool) -> Result<DNSReq> {
    let (host, _port) = strip_host_port(&addr);
    match host.parse::<IpAddr>() {
        Ok(_) => Err(anyhow!("expected a domain name, got IP address '{host}'")),
        Err(_) => {
            let domain_mode = get_domain_mode()?;
            let map = get_resolver_map()?;
            if !ech && *domain_mode == DomainMode::DualStack {
                let records = choice_record_dualstack(host, &domain_mode);
                for record in &records {
                    let _ = map.insert_if_absent(
                        record.clone(),
                        DNSRes::NonResolved {
                            waker: Vec::new(),
                            since: Instant::now(),
                        },
                    );
                }
                return Ok(records.first().unwrap().clone());
            } else {
                let record = choice_record(host, ech, &domain_mode);

                let _ = map.insert_if_absent(
                    record.clone(),
                    DNSRes::NonResolved {
                        waker: Vec::new(),
                        since: Instant::now(),
                    },
                );
                return Ok(record);
            }
        }
    }
}

pub fn check_response(
    res: DNSRes,
    domain_mode: &DomainMode,
    ech_bool: bool,
) -> Result<Option<(IpAddr, Option<Vec<u8>>)>> {
    match res {
        DNSRes::ConstResolved { ip } => return Ok(Some((ip, None))),
        DNSRes::Resolved { ip, .. } => return Ok(Some((ip, None))),
        DNSRes::ResolvedHTTPS { ip4, ip6, ech, .. } => {
            let ip = check_domain_ip(ip4, ip6, domain_mode)?;
            if ech_bool {
                if let Some(ech_raw) = ech {
                    return Ok(Some((ip, Some(ech_raw))));
                } else {
                    return Err(anyhow!("HTTPS record has no ECH config"));
                }
            } else {
                return Ok(Some((ip, None)));
            }
        }
        DNSRes::Incorrect { .. } => Ok(None),
        _ => Ok(None),
    }
}

pub fn check_domain_ip(
    ip4: Option<Ipv4Addr>,
    ip6: Option<Ipv6Addr>,
    domain_mode: &DomainMode,
) -> Result<IpAddr> {
    match domain_mode {
        DomainMode::OnlyIpv4 => {
            if let Some(ip4) = ip4 {
                return Ok(IpAddr::V4(ip4));
            } else {
                return Err(anyhow!("HTTPS record has no IPv4 hint"));
            }
        }

        DomainMode::OnlyIpv6 => {
            if let Some(ip6) = ip6 {
                return Ok(IpAddr::V6(ip6));
            } else {
                return Err(anyhow!("HTTPS record has no IPv6 hint"));
            }
        }

        DomainMode::DualStack => {
            if let Some(ip4) = ip4 {
                return Ok(IpAddr::V4(ip4));
            } else if let Some(ip6) = ip6 {
                return Ok(IpAddr::V6(ip6));
            } else {
                return Err(anyhow!("HTTPS record has no IP hints"));
            }
        }
    }
}

pub fn choice_record(addr: &str, ech: bool, domain_mode: &DomainMode) -> DNSReq {
    if ech {
        DNSReq::HTTPS {
            domain: addr.to_string(),
        }
    } else {
        match &domain_mode {
            DomainMode::OnlyIpv4 => DNSReq::A {
                domain: addr.to_string(),
            },
            DomainMode::OnlyIpv6 => DNSReq::AAAA {
                domain: addr.to_string(),
            },
            DomainMode::DualStack => DNSReq::HTTPS {
                domain: addr.to_string(),
            },
        }
    }
}

pub fn choice_record_dualstack(addr: &str, domain_mode: &DomainMode) -> Vec<DNSReq> {
    let mut vec = Vec::new();

    match &domain_mode {
        DomainMode::OnlyIpv4 => {
            let req = DNSReq::A {
                domain: addr.to_string(),
            };
            vec.push(req);
            return vec;
        }
        DomainMode::OnlyIpv6 => {
            let req = DNSReq::AAAA {
                domain: addr.to_string(),
            };
            vec.push(req);
            return vec;
        }
        DomainMode::DualStack => {
            let a = DNSReq::A {
                domain: addr.to_string(),
            };
            let aaaa = DNSReq::AAAA {
                domain: addr.to_string(),
            };
            vec.push(a);
            vec.push(aaaa);
            return vec;
        }
    }
}

/// Resolve through the system resolver (tokio `lookup_host`): used by the
/// Chilled fallback, and whenever the resolver machinery (modes/map) was
/// never initialized — lookup degrades to system DNS instead of erroring.
async fn system_lookup(host: &str) -> Result<(IpAddr, Option<Vec<u8>>)> {
    let mut addrs = lookup_host_tokio((host, 443)).await?;
    let ip = addrs
        .next()
        .map(|a| a.ip())
        .ok_or_else(|| anyhow!("system resolver returned no addresses"))?;
    Ok((ip, None))
}

async fn choice_fallback(addr: &str, mode: &ResolverMode) -> Result<(IpAddr, Option<Vec<u8>>)> {
    match mode {
        ResolverMode::Strict => {
            return Err(anyhow!(
                "domain resolution failed and fallback is disabled (Strict mode)"
            ));
        }
        ResolverMode::Chilled => system_lookup(addr).await,
    }
}

pub struct ResolveFuture {
    req: DNSReq,
    map: Arc<BoundedDashMap<DNSReq, DNSRes>>,
}

impl ResolveFuture {
    pub fn new(req: DNSReq, map: Arc<BoundedDashMap<DNSReq, DNSRes>>) -> Self {
        Self { req, map }
    }
}

impl Future for ResolveFuture {
    type Output = Result<DNSRes>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();

        if let Some(slot) = this.map.get(&this.req) {
            match &*slot {
                DNSRes::Incorrect { .. } => return Poll::Ready(Err(anyhow!("nxdomain"))),
                DNSRes::NonResolved { .. } => {}
                record => return Poll::Ready(Ok(record.clone())),
            }
        }

        if let Some(mut slot) = this.map.get_mut(&this.req) {
            if let DNSRes::NonResolved { waker, .. } = &mut *slot {
                let cur = cx.waker().clone();
                if !waker.iter().any(|w| w.will_wake(&cur)) {
                    waker.push(cur);
                }
            }
        }

        match this.map.get(&this.req).as_deref() {
            Some(DNSRes::Incorrect { .. }) => return Poll::Ready(Err(anyhow!("nxdomain"))),
            Some(DNSRes::NonResolved { .. }) => return Poll::Pending,
            Some(record) => Poll::Ready(Ok(record.clone())),
            _ => return Poll::Ready(Err(anyhow!("domain is not in the resolver map"))),
        }
    }
}
