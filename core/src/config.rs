use anyhow::{Context, Result, anyhow};
use serde::Deserialize;
use std::{collections::HashMap, time::Duration};

#[derive(Debug, Clone, Deserialize)]
#[serde(untagged)]
pub enum TimeoutRef {
    Secs(u64),
    Named(String),
}

#[derive(Debug, Clone, Deserialize)]
pub struct LayerSpec {
    #[serde(rename = "type")]
    pub name: String,
    pub timeout: Option<TimeoutRef>,
    #[serde(flatten)]
    pub params: toml::Table,
}

#[derive(Debug, Clone, Deserialize)]
pub struct ChainConfig {
    pub layers: Vec<LayerSpec>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct Chain {
    pub name: String,
    pub inbound: Option<ChainConfig>,
    pub outbound: Option<ChainConfig>,
    #[serde(default)]
    pub timeouts: HashMap<String, u64>,
    #[serde(default)]
    pub tag: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct AppConfig {
    pub chains: Vec<Chain>,
}

impl AppConfig {
    pub fn load(path: &str) -> Result<Self> {
        let text = std::fs::read_to_string(path).with_context(|| format!("read {path}"))?;
        Self::parse(&text)
    }

    pub fn parse(text: &str) -> Result<Self> {
        // New format: [[chains]] with name/inbound/outbound.
        if let Ok(cfg) = toml::from_str::<Self>(text) {
            if !cfg.chains.is_empty() {
                return Ok(cfg);
            }
        }
        // Legacy fallback: flat { inbound, outbound } = single "main" chain.
        #[derive(Deserialize)]
        struct Legacy {
            inbound: ChainConfig,
            outbound: ChainConfig,
            #[serde(default)]
            timeouts: HashMap<String, u64>,
        }
        let leg: Legacy = toml::from_str(text)?;
        Ok(Self {
            chains: vec![Chain {
                name: "main".to_owned(),
                inbound: Some(leg.inbound),
                outbound: Some(leg.outbound),
                timeouts: leg.timeouts,
                tag: None,
            }],
        })
    }

    pub fn main_chain(&self) -> Result<&Chain> {
        self.chains
            .iter()
            .find(|c| c.name.eq_ignore_ascii_case("main"))
            .ok_or_else(|| anyhow!("no chain named 'main'"))
    }
}

impl Chain {
    pub fn resolve_timeout(
        &self,
        t: Option<&TimeoutRef>,
        default: Option<Duration>,
    ) -> Result<Option<Duration>> {
        match t {
            None => Ok(default),
            Some(TimeoutRef::Secs(0)) => Ok(None),
            Some(TimeoutRef::Secs(n)) => Ok(Some(Duration::from_secs(*n))),
            Some(TimeoutRef::Named(name)) => self
                .timeouts
                .get(name)
                .map(|n| Some(Duration::from_secs(*n)))
                .ok_or_else(|| anyhow!("unknown timeout preset '{name}'")),
        }
    }
}
