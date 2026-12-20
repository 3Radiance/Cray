use crate::api::{BuildCx, Layer, Port, Ports};
use crate::config::{Chain as ChainConf, LayerSpec};
use crate::cx::Key;
use crate::registry::Registry;
use anyhow::{Result, anyhow, bail, ensure};
use std::{collections::HashSet, time::Duration};

pub struct Entry {
    pub name: String,
    pub layer: Box<dyn Layer>,
    pub timeout: Option<Duration>,
}

pub struct Chain {
    pub entries: Vec<Entry>,
}

pub(crate) fn build_entries(
    specs: &[LayerSpec],
    bcx: &BuildCx,
    reg: &Registry,
    cfg: &ChainConf,
) -> Result<Vec<Entry>> {
    specs
        .iter()
        .map(|s| {
            let f = reg.get(&s.name).ok_or_else(|| {
                anyhow!(
                    "unknown layer '{}' (known: {})",
                    s.name,
                    reg.names().join(", ")
                )
            })?;
            let layer = f(&s.params, bcx).map_err(|e| anyhow!("layer '{}': {e:#}", s.name))?;
            let timeout = cfg.resolve_timeout(s.timeout.as_ref(), layer.default_timeout())?;
            Ok(Entry {
                name: s.name.clone(),
                layer,
                timeout,
            })
        })
        .collect()
}

pub(crate) fn feeds(gives: Port, takes: Port) -> bool {
    match (gives, takes) {
        (Port::Stream, Port::Stream | Port::Datagram) => true,
        (Port::Datagram, Port::Stream | Port::Datagram) => true,
        (Port::Streams, Port::Stream) => true,
        (Port::Datagrams, Port::Datagram) => true,
        _ => false,
    }
}

pub(crate) fn feeds_branch(gives: Port, takes: Port) -> bool {
    matches!(
        (gives, takes),
        (Port::Stream, Port::Stream | Port::Datagram)
            | (Port::Datagram, Port::Stream | Port::Datagram)
    )
}

pub(crate) fn check_links(entries: &[Entry], label: &str) -> Result<()> {
    let layers: Vec<&Entry> = entries
        .iter()
        .filter(|e| e.layer.ports() != Ports::INIT)
        .collect();
    let first = layers
        .first()
        .ok_or_else(|| anyhow!("{label}: no layers"))?;
    ensure!(
        first.layer.ports().takes == Port::Nothing,
        "{label}: first layer '{}' must be a source (tcp, unix...)",
        first.name
    );
    for w in layers.windows(2) {
        let (a, b) = (w[0].layer.ports(), w[1].layer.ports());
        ensure!(
            feeds(a.gives, b.takes),
            "{label}: layer '{}' gives {:?}, but '{}' takes {:?}",
            w[0].name,
            a.gives,
            w[1].name,
            b.takes
        );
    }
    Ok(())
}

pub(crate) fn check_links_leg(entries: &[Entry], label: &str) -> Result<()> {
    let layers: Vec<&Entry> = entries
        .iter()
        .filter(|e| e.layer.ports() != Ports::INIT)
        .collect();
    let first = layers
        .first()
        .ok_or_else(|| anyhow!("{label}: no layers"))?;
    ensure!(
        first.layer.ports().takes == Port::Nothing
            || first.layer.ports().takes == Port::Stream
            || first.layer.ports().takes == Port::Datagram,
        "{label}: first layer '{}' must be a source (tcp, unix...)",
        first.name
    );
    for w in layers.windows(2) {
        let (a, b) = (w[0].layer.ports(), w[1].layer.ports());
        ensure!(
            feeds(a.gives, b.takes),
            "{label}: layer '{}' gives {:?}, but '{}' takes {:?}",
            w[0].name,
            a.gives,
            w[1].name,
            b.takes
        );
    }
    Ok(())
}

pub(crate) fn check_links_branch(entries: &[Entry], label: &str) -> Result<()> {
    let layers: Vec<&Entry> = entries
        .iter()
        .filter(|e| e.layer.ports() != Ports::INIT)
        .collect();
    let first = layers
        .first()
        .ok_or_else(|| anyhow!("{label}: no layers"))?;
    ensure!(
        first.layer.ports().takes == Port::Nothing
            || first.layer.ports().takes == Port::Stream
            || first.layer.ports().takes == Port::Datagram,
        "{label}: first layer '{}' must be a source (tcp, unix...)",
        first.name
    );
    for w in layers.windows(2) {
        let (a, b) = (w[0].layer.ports(), w[1].layer.ports());
        ensure!(
            feeds_branch(a.gives, b.takes),
            "{label}: layer '{}' gives {:?}, but '{}' takes {:?}",
            w[0].name,
            a.gives,
            w[1].name,
            b.takes
        );
    }
    Ok(())
}

pub(crate) fn last_stream_giver(entries: &[Entry]) -> Option<&Entry> {
    entries
        .iter()
        .rev()
        .find(|e| e.layer.ports() != Ports::INIT)
}

pub(crate) fn check_requires(
    entries: &[Entry],
    provided: &mut HashSet<Key>,
    label: &str,
) -> Result<()> {
    for e in entries {
        for k in e.layer.requires() {
            if !provided.contains(&k) {
                bail!(
                    "{label}: layer '{}' requires {} but nothing before it provides it",
                    e.name,
                    k.name
                );
            }
        }
        provided.extend(e.layer.provides());
    }
    Ok(())
}

pub(crate) fn check_requires_leg(entries: &[Entry], provided: &mut HashSet<Key>) -> Vec<Key> {
    let mut requires: HashSet<Key> = HashSet::new();
    for e in entries {
        for k in e.layer.requires() {
            if !provided.contains(&k) {
                requires.insert(k);
            }
        }
        provided.extend(e.layer.provides());
    }
    requires.into_iter().collect()
}

pub(crate) fn check_requires_branch(entries: &[Entry]) -> (Vec<Key>, Vec<Key>) {
    let mut requires: HashSet<Key> = HashSet::new();
    let mut provided: HashSet<Key> = HashSet::new();
    for e in entries {
        for k in e.layer.requires() {
            if !provided.contains(&k) {
                requires.insert(k);
            }
        }
        for k in e.layer.provides() {
            requires.remove(&k);
            provided.insert(k);
        }
    }
    (
        requires.into_iter().collect(),
        provided.into_iter().collect(),
    )
}
