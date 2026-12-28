use crate::api::{BuildCx, Layer, Port, Ports};
use crate::config::{Chain as ChainConf, LayerSpec};
use crate::cx::{Key, key};
use crate::dial::Dialer;
use crate::registry::Registry;
use anyhow::{Result, anyhow, bail, ensure};
use std::sync::Arc;
use std::{collections::HashSet, time::Duration};

pub struct Entry {
    pub name: String,
    pub layer: Box<dyn Layer>,
    pub timeout: Option<Duration>,
}

pub struct Chain {
    pub entries: Vec<Entry>,
}

pub fn world_bcx(p: Port) -> Port {
    match p {
        Port::Stream | Port::Streams => Port::Stream,
        Port::Datagram | Port::Datagrams => Port::Datagram,
        port => port,
    }
}

pub(crate) fn build_entries(
    specs: &[LayerSpec],
    bcx: &BuildCx,
    reg: &Registry,
    cfg: &ChainConf,
) -> Result<Vec<Entry>> {
    let mut bcx = bcx.clone();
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
            let layer = f(&s.params, &bcx).map_err(|e| anyhow!("layer '{}': {e:#}", s.name))?;
            if layer.ports() != Ports::INIT {
                bcx.input = world_bcx(layer.ports().gives);
            }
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
        (_, Port::Any) => true,
        (Port::Any, _) => true,
        _ => false,
    }
}

pub(crate) fn feeds_passthrough(gives: Port, takes: Port) -> bool {
    matches!(
        (gives, takes),
        (Port::Stream, Port::Stream | Port::Datagram)
            | (Port::Datagram, Port::Stream | Port::Datagram)
            | (_, Port::Any)
            | (Port::Any, _)
    )
}

pub(crate) fn feeds_non_proto_and_init(gives: Port, takes: Port) -> bool {
    match (gives, takes) {
        (Port::Nothing, Port::Nothing) => false,
        (Port::Done, _) => false,
        _ => true,
    }
}

pub fn world(p: Port) -> Option<Port> {
    match p {
        Port::Stream | Port::Streams => Some(Port::Stream),
        Port::Datagram | Port::Datagrams => Some(Port::Datagram),
        _ => None,
    }
}

fn resolve_worlds(entries: &[Entry], label: &str) -> Result<(Vec<Option<Port>>, Option<Port>)> {
    let mut known: Option<Port> = None;
    let mut worlds: Vec<Option<Port>> = vec![None; entries.len()];
    for (i, e) in entries.iter().enumerate() {
        let ports = e.layer.ports();
        if ports == Ports::INIT {
            worlds[i] = known.filter(|w| *w != Port::Any);
            continue;
        }
        if let Some(w) = world(ports.takes)
            && let Some(k) = known
            && k != w
        {
            bail!(
                "{label}: layer '{}' expects {:?} world, but previous layers give {:?}",
                e.name,
                w,
                k
            );
        }
        if let Some(w) = world(ports.takes) {
            known = Some(w);
        }

        if ports.takes == Port::Any
            && let Some(w) = world(ports.gives)
            && let Some(k) = known
            && k != w
        {
            bail!(
                "{label}: layer '{}' gives {:?} world, but chain world is {:?}",
                e.name,
                w,
                k
            );
        }
        if let Some(w) = world(ports.gives) {
            known = Some(w);
            worlds[i] = Some(w);
        } else if ports.gives == Port::Any {
            if ports.takes == Port::Nothing {
                known = Some(Port::Any);
                worlds[i] = None;
            } else {
                worlds[i] = known.filter(|w| *w != Port::Any);
            }
        }
    }

    Ok((worlds, known))
}

pub(crate) fn check_world_flow(entries: &[Entry], label: &str) -> Result<Option<Port>> {
    Ok(resolve_worlds(entries, label)?.1)
}

pub(crate) fn at_world(chain: Arc<Chain>, idx: usize) -> Result<Option<Port>> {
    ensure!(
        idx < chain.entries.len(),
        "chain has no layer at index {idx}"
    );
    Ok(resolve_worlds(&chain.entries, "dial")?.0[idx])
}

pub(crate) fn check_terminal_world(terminal: &Entry, world: &Port) -> Result<()> {
    let takes = terminal.layer.ports().takes;
    if takes != Port::Any && takes != *world {
        bail!(
            "terminal layer '{}' expects {:?} world, but chain world is {:?}",
            terminal.name,
            takes,
            world
        );
    }
    Ok(())
}

pub(crate) fn check_links(entries: &[Entry], label: &str) -> Result<()> {
    let layers: Vec<&Entry> = entries
        .iter()
        .filter(|e| feeds_non_proto_and_init(e.layer.ports().gives, e.layer.ports().takes))
        .collect();
    let first = layers
        .first()
        .ok_or_else(|| anyhow!("{label}: no layers"))?;
    let last = layers.last().ok_or_else(|| anyhow!("{label}: no layers"))?;
    ensure!(
        first.layer.ports().takes == Port::Nothing,
        "{label}: first layer '{}' must be a source (tcp, unix...)",
        first.name
    );
    ensure!(
        last.layer.ports().gives == Port::Stream
            || last.layer.ports().gives == Port::Datagram
            || last.layer.ports().gives == Port::Any
            || last.layer.ports().gives == Port::Datagrams
            || last.layer.ports().gives == Port::Streams,
        "{label}: last layer '{}' must be a passthrough",
        last.name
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
        .filter(|e| feeds_non_proto_and_init(e.layer.ports().gives, e.layer.ports().takes))
        .collect();
    let first = layers
        .first()
        .ok_or_else(|| anyhow!("{label}: no layers"))?;
    let last = layers.last().ok_or_else(|| anyhow!("{label}: no layers"))?;
    ensure!(
        first.layer.ports().takes == Port::Nothing
            || first.layer.ports().takes == Port::Stream
            || first.layer.ports().takes == Port::Datagram
            || first.layer.ports().takes == Port::Any,
        "{label}: first layer '{}' must be a source (tcp, unix...) or passthrough",
        first.name
    );
    ensure!(
        last.layer.ports().gives == Port::Stream
            || last.layer.ports().gives == Port::Datagram
            || last.layer.ports().gives == Port::Any
            || last.layer.ports().gives == Port::Datagrams
            || last.layer.ports().gives == Port::Streams,
        "{label}: last layer '{}' must be a passthrough",
        last.name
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

pub(crate) fn check_links_passthrough(entries: &[Entry], label: &str) -> Result<()> {
    let layers: Vec<&Entry> = entries
        .iter()
        .filter(|e| feeds_non_proto_and_init(e.layer.ports().gives, e.layer.ports().takes))
        .collect();
    let first = layers
        .first()
        .ok_or_else(|| anyhow!("{label}: no layers"))?;
    let last = layers.last().ok_or_else(|| anyhow!("{label}: no layers"))?;
    ensure!(
        first.layer.ports().takes == Port::Nothing
            || first.layer.ports().takes == Port::Stream
            || first.layer.ports().takes == Port::Datagram
            || first.layer.ports().takes == Port::Any,
        "{label}: first layer '{}' must be a source (tcp, unix...) or passthrough",
        first.name
    );
    ensure!(
        last.layer.ports().gives == Port::Stream
            || last.layer.ports().gives == Port::Datagram
            || last.layer.ports().gives == Port::Any,
        "{label}: last layer '{}' must be a passthrough",
        last.name
    );
    for w in layers.windows(2) {
        let (a, b) = (w[0].layer.ports(), w[1].layer.ports());
        ensure!(
            feeds_passthrough(a.gives, b.takes),
            "{label}: layer '{}' gives {:?}, but '{}' takes {:?}",
            w[0].name,
            a.gives,
            w[1].name,
            b.takes
        );
    }
    Ok(())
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

pub(crate) fn last_stream_giver(entries: &[Entry]) -> Option<&Entry> {
    entries
        .iter()
        .rev()
        .find(|e| e.layer.ports() != Ports::INIT)
}

pub(crate) fn check_inbound_handoff(
    head: &[Entry],
    head_protos: &[Entry],
    terminal: &Entry,
) -> Result<()> {
    let last =
        last_stream_giver(head).ok_or_else(|| anyhow!("inbound: no layer gives a stream"))?;
    let next = head_protos.first().unwrap_or(terminal);
    ensure!(
        feeds(last.layer.ports().gives, next.layer.ports().takes),
        "inbound: last layer '{}' gives {:?}, but '{}' takes {:?}",
        last.name,
        last.layer.ports().gives,
        next.name,
        next.layer.ports().takes
    );
    Ok(())
}

pub(crate) fn check_gives_single(entries: &[Entry], label: &str) -> Result<()> {
    for (i, e) in entries.iter().enumerate() {
        let gives = e.layer.ports().gives;
        let any_before_bridge = gives == Port::Any
            && entries
                .get(i + 1)
                .is_some_and(|next| next.layer.ports().takes == Port::Any);
        ensure!(
            matches!(gives, Port::Stream | Port::Datagram) || any_before_bridge,
            "{label}: layer '{}' must give a single stream or datagram (it is used for dialing)",
            e.name
        );
    }
    Ok(())
}

pub(crate) fn find_terminal_and_check(
    head_protos: Option<&mut Vec<Entry>>,
    dial_protos: Option<&mut Vec<Entry>>,
) -> Result<Option<Entry>> {
    let terminal: Option<Entry> = if let Some(head) = head_protos {
        let h = head.pop();
        if h.is_none() {
            if let Some(dial) = dial_protos {
                dial.pop()
            } else {
                None
            }
        } else {
            h
        }
    } else if let Some(dial) = dial_protos {
        dial.pop()
    } else {
        None
    };

    if let Some(terminal) = &terminal {
        ensure!(
            matches!(
                terminal.layer.ports().takes,
                Port::Stream | Port::Datagram | Port::Any
            ),
            "terminal layer '{}' must take a stream or datagram or any",
            terminal.name
        );
    }

    Ok(terminal)
}

pub(crate) fn check_terminal(entries: &Vec<Entry>) -> bool {
    for layer in entries {
        if layer.layer.ports().gives == Port::Done {
            return true;
        }
    }
    false
}

pub(crate) fn check_requirements(
    head: &[Entry],
    head_protos: &[Entry],
    dial: &[Entry],
    dial_protos: &[Entry],
    terminal: &Entry,
) -> Result<()> {
    let mut provided: HashSet<Key> = HashSet::new();

    check_requires(head, &mut provided, "inbound")?;

    let mut term_env = provided.clone();
    term_env.insert(key::<Dialer>());
    check_requires(std::slice::from_ref(terminal), &mut term_env, "terminal")?;
    provided.extend(terminal.layer.provides());
    let mut stage_env = provided.clone();
    stage_env.insert(key::<Dialer>());
    let iter = head_protos.into_iter().chain(dial_protos.into_iter());
    for s in iter {
        ensure!(
            matches!(s.layer.ports().takes, Port::Stream | Port::Datagram),
            "stage '{}' must take a stream or datagram",
            s.name
        );
        check_requires(std::slice::from_ref(s), &mut stage_env.clone(), "stage")?;
    }

    let mut dial_provided = provided.clone();
    check_requires(&dial, &mut dial_provided, "outbound")?;

    Ok(())
}

pub(crate) fn check_requirements_legs(
    head: Option<&[Entry]>,
    head_protos: Option<&[Entry]>,
    dial: Option<&[Entry]>,
    dial_protos: Option<&[Entry]>,
    terminal: &Entry,
) -> Result<Vec<Key>> {
    let mut provided: HashSet<Key> = HashSet::new();
    let mut requires: Vec<Key> = Vec::new();
    if let Some(head) = head {
        let mut req = check_requires_leg(head, &mut provided);
        requires.append(&mut req);
    }
    if dial.is_some() {
        provided.insert(key::<Dialer>());
    }
    let mut req = check_requires_leg(std::slice::from_ref(terminal), &mut provided);
    provided.extend(terminal.layer.provides());
    requires.append(&mut req);

    let iter = head_protos
        .into_iter()
        .flatten()
        .chain(dial_protos.into_iter().flatten());
    for s in iter {
        ensure!(
            matches!(s.layer.ports().takes, Port::Stream | Port::Datagram),
            "stage '{}' must take a stream or datagram",
            s.name
        );
        let mut req = check_requires_leg(std::slice::from_ref(s), &mut provided.clone());
        requires.append(&mut req);
    }

    if let Some(dial) = dial {
        let mut req = check_requires_leg(dial, &mut provided);
        requires.append(&mut req);
    }

    Ok(requires)
}

fn is_proto(e: &Entry) -> bool {
    e.layer.ports().gives == Port::Done
}

pub(crate) fn split_protocols(entries: &mut Vec<Entry>, label: &str) -> Result<Vec<Entry>> {
    let at = entries
        .iter()
        .position(|e| is_proto(e))
        .unwrap_or(entries.len());
    let protos = entries.split_off(at);
    ensure!(
        protos.iter().all(|e| is_proto(e)),
        "{label}: protocol layers must be contiguous at the end of the list"
    );
    Ok(protos)
}
