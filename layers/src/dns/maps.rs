use anyhow::{Result, anyhow};
use cray_core::bounded::BoundedDashMap;
use serde::Deserialize;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};
use std::sync::{Arc, OnceLock};
use std::task::Waker;
use tokio::time::Instant;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
pub enum DomainMode {
    OnlyIpv4,
    OnlyIpv6,
    DualStack,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
pub enum ResolverMode {
    Strict,
    Chilled,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum DNSReq {
    A { domain: String },
    AAAA { domain: String },
    HTTPS { domain: String },
}

impl DNSReq {
    pub fn domain(&self) -> String {
        match self {
            DNSReq::AAAA { domain } => domain.clone(),
            DNSReq::HTTPS { domain } => domain.clone(),
            DNSReq::A { domain } => domain.clone(),
        }
    }
}

#[derive(Debug, Clone)]
pub enum DNSRes {
    NonResolved {
        waker: Vec<Waker>,
        since: Instant,
    },
    Resolved {
        ip: IpAddr,
        expires_at: Instant,
    },
    ResolvedHTTPS {
        ip4: Option<Ipv4Addr>,
        ip6: Option<Ipv6Addr>,
        ech: Option<Vec<u8>>,
        expires_at: Instant,
    },
    ConstResolved {
        ip: IpAddr,
    },
    Incorrect {
        since: Instant,
    },
}

pub static DOMAIN_MODE: OnceLock<DomainMode> = OnceLock::new();
pub static RESOLVER_MAP: OnceLock<Arc<BoundedDashMap<DNSReq, DNSRes>>> = OnceLock::new();
pub static RESOLVER_MODE: OnceLock<ResolverMode> = OnceLock::new();

pub fn get_domain_mode() -> Result<&'static DomainMode> {
    DOMAIN_MODE
        .get()
        .ok_or_else(|| anyhow!("DOMAIN_MODE is not initialized"))
}

pub fn init_domain_mode(mode: DomainMode) -> Result<()> {
    if let Err(_) = DOMAIN_MODE.set(mode) {
        Err(anyhow!("DOMAIN_MODE already initialized;"))
    } else {
        Ok(())
    }
}

pub fn get_resolver_map() -> Result<Arc<BoundedDashMap<DNSReq, DNSRes>>> {
    RESOLVER_MAP
        .get()
        .cloned()
        .ok_or_else(|| anyhow!("RESOLVER_MAP is not initialized"))
}

pub fn init_map(cap: usize) -> Result<()> {
    if let Err(_) = RESOLVER_MAP.set(Arc::new(BoundedDashMap::new(cap))) {
        Err(anyhow!(
            "RESOLVER_MAP already initialized; keeping the existing map."
        ))
    } else {
        Ok(())
    }
}

pub fn get_resolver_mode() -> Result<&'static ResolverMode> {
    RESOLVER_MODE
        .get()
        .ok_or_else(|| anyhow!("RESOLVER_MODE is not initialized"))
}

pub fn init_resolver_mode(mode: ResolverMode) -> Result<()> {
    if let Err(_) = RESOLVER_MODE.set(mode) {
        Err(anyhow!("RESOLVER_MODE already initialized;"))
    } else {
        Ok(())
    }
}
