use anyhow::{Result, anyhow, bail};
use cray_core::{Factory, Registry};
use serde::Deserialize;
use std::collections::BTreeMap;
use std::collections::HashMap;
use tokio::time::Duration;

pub use inventory;

pub(crate) fn deserialize_from_str<'de, T, D>(deserializer: D) -> Result<T, D::Error>
where
    T: std::str::FromStr,
    T::Err: std::fmt::Display,
    D: serde::Deserializer<'de>,
{
    let s = String::deserialize(deserializer)?;
    T::from_str(&s).map_err(serde::de::Error::custom)
}

pub(crate) fn deserialize_opt_from_str<'de, T, D>(deserializer: D) -> Result<Option<T>, D::Error>
where
    T: std::str::FromStr,
    T::Err: std::fmt::Display,
    D: serde::Deserializer<'de>,
{
    let opt: Option<String> = Option::deserialize(deserializer)?;
    opt.map(|s| T::from_str(&s).map_err(serde::de::Error::custom))
        .transpose()
}

pub mod crypto;
pub mod dispatch;
pub mod dns;
pub mod fingerprint;
pub mod profiles;
pub mod protocol;
pub mod proxy;
pub mod router;
pub mod source;
pub mod transport;
pub mod wrappers;
pub struct LayerEntry {
    pub name: &'static str,
    pub factory: Factory,
}

inventory::collect!(LayerEntry);

pub fn register_all(r: &mut Registry) {
    for entry in inventory::iter::<LayerEntry> {
        r.add(entry.name, entry.factory);
    }
}

#[macro_export]
macro_rules! submit_layer {
    ($name:expr, $factory:expr) => {
        inventory::submit!($crate::LayerEntry {
            name: $name,
            factory: $factory,
        });
    };
}

pub fn register(r: &mut Registry) {
    register_all(r);
}

pub struct LayerDocs {
    pub name: &'static str,
    pub lang: &'static str,
    pub docs: &'static str,
}

inventory::collect!(LayerDocs);

#[macro_export]
macro_rules! submit_docs {
    ($name:expr, $lang:expr, $docs:expr) => {
        $crate::inventory::submit! {
            $crate::LayerDocs {
                name: $name,
                lang: $lang,
                docs: $docs
            }
        }
    };
}

pub fn register_docs(r: &mut Docs) {
    for entry in inventory::iter::<LayerDocs> {
        r.add(entry.name, entry.lang, entry.docs);
    }
}

#[derive(Default, Clone)]
pub struct Docs(HashMap<(String, String), &'static str>);

impl Docs {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn add(&mut self, name: &str, lang: &str, docs: &'static str) -> &mut Self {
        if self
            .0
            .insert((name.to_string(), lang.to_string()), docs)
            .is_some()
        {
            panic!("duplicate layer name '{name}'");
        }
        self
    }

    pub fn get(&self, name: &str, lang: &str) -> Option<&'static str> {
        self.0.get(&(name.to_string(), lang.to_string())).copied()
    }

    pub fn names(&self) -> Vec<&str> {
        let mut names: Vec<&str> = self.0.keys().map(|(name, _)| name.as_str()).collect();
        names.sort_unstable();
        names.dedup();
        names
    }

    pub fn names_with_langs(&self) -> Vec<(&str, Vec<&str>)> {
        let mut grouped: BTreeMap<&str, Vec<&str>> = BTreeMap::new();
        for (name, lang) in self.0.keys() {
            grouped
                .entry(name.as_str())
                .or_default()
                .push(lang.as_str());
        }
        grouped
            .into_iter()
            .map(|(name, mut langs)| {
                langs.sort_unstable();
                (name, langs)
            })
            .collect()
    }
}

#[derive(Deserialize)]
#[serde(untagged)]
pub enum DurationSecs {
    Secs(u64),
    SecsFloat(f64),
    Table {
        secs: u64,
        #[serde(default)]
        nanos: u32,
    },
}

impl DurationSecs {
    pub fn to_duration(&self) -> Result<Duration> {
        match *self {
            DurationSecs::Secs(secs) => Ok(Duration::from_secs(secs)),
            DurationSecs::SecsFloat(secs) => Duration::try_from_secs_f64(secs)
                .map_err(|e| anyhow!("invalid duration {secs}: {e}")),
            DurationSecs::Table { secs, nanos } => {
                if nanos >= 1_000_000_000 {
                    bail!("duration nanos must be < 1_000_000_000, got {nanos}");
                }
                Ok(Duration::new(secs, nanos))
            }
        }
    }
}
