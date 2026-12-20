use crate::api::{BoxFuture, BuildCx, Input, Output, Port, Side};
use crate::chain::{
    Chain, Entry, build_entries, check_links, check_links_branch, check_links_leg, check_requires,
    check_requires_branch, check_requires_leg, feeds, last_stream_giver,
};
use crate::config::{AppConfig, Chain as ChainConf};
use crate::cx::{Cx, Key, key};
use crate::dgram::DatagramDuplex;
use crate::dial::Dialer;
use crate::log_tag;
use crate::registry::Registry;
use anyhow::{Ok, Result, anyhow, bail, ensure};
use std::collections::HashMap;
use std::{
    collections::HashSet,
    future::Future,
    sync::{Arc, Mutex},
    time::Duration,
};

pub enum Engine {
    Full {
        head: Arc<Chain>,
        head_stages: Vec<Arc<Entry>>,
        terminal: Entry,
        dialer: Dialer,
    },
    InLeg {
        head: Arc<Chain>,
        head_stages: Vec<Arc<Entry>>,
        terminal: Entry,
        requires: Vec<Key>,
    },
    OutLeg {
        terminal: Entry,
        dialer: Dialer,
        requires: Vec<Key>,
    },
    InBranch {
        branch: Arc<Chain>,
        requires: Vec<Key>,
        provided: Vec<Key>,
    },
    OutBranch {
        branch: Arc<Chain>,
        requires: Vec<Key>,
        provided: Vec<Key>,
    },
}

#[derive(Debug, PartialEq, Eq)]
pub enum EngineKind {
    Full,
    InLeg,
    OutLeg,
    InBranch,
    OutBranch,
}

impl Engine {
    pub fn build(cfg: &ChainConf, reg: &Registry, bcx: impl Fn(Side) -> BuildCx) -> Result<Engine> {
        if cfg.inbound.is_none() || cfg.outbound.is_none() {
            return Self::build_leg(cfg, reg, &bcx);
        }

        let mut head = build_entries(
            &cfg.inbound.as_ref().unwrap().layers,
            &bcx(Side::Inbound),
            reg,
            cfg,
        )?;
        let mut dial = build_entries(
            &cfg.outbound.as_ref().unwrap().layers,
            &bcx(Side::Outbound),
            reg,
            cfg,
        )?;

        let head_protos = split_protocols(&mut head, "inbound")?;
        let dial_protos = split_protocols(&mut dial, "outbound")?;
        if dial_protos.is_none() && head_protos.is_none() {
            bail!(
                "chain '{}': full chain requires protocol layers on both inbound and outbound",
                cfg.name
            )
        }
        let mut head_protos = head_protos.unwrap_or(vec![]);
        let mut dial_protos = dial_protos.unwrap_or(vec![]);

        let terminal = find_terminal_and_check(Some(&mut head_protos), Some(&mut dial_protos))?;

        check_links(&head, "inbound")?;
        check_links(&dial, "outbound")?;
        check_inbound_handoff(&head, &head_protos, &terminal)?;
        check_dial_gives_single(&dial)?;

        check_requirements_and_stage_ports(&head, &head_protos, &dial, &dial_protos, &terminal)?;

        let dialer = make_dialer(dial, dial_protos)?;

        Ok(Engine::Full {
            head: Arc::new(Chain { entries: head }),
            head_stages: head_protos.into_iter().map(Arc::new).collect(),
            terminal: terminal,
            dialer: dialer,
        })
    }

    pub fn build_leg(
        cfg: &ChainConf,
        reg: &Registry,
        bcx: impl Fn(Side) -> BuildCx,
    ) -> Result<Engine> {
        if let Some(head_cfg) = &cfg.inbound {
            let mut head = build_entries(&head_cfg.layers, &bcx(Side::Inbound), reg, cfg)?;
            let head_protos = split_protocols(&mut head, "inbound")?;
            if head_protos.is_none() {
                return Self::build_branch(cfg, reg, bcx);
            }
            let mut head_protos = head_protos.unwrap();
            let terminal = find_terminal_and_check(Some(&mut head_protos), None)?;

            check_links_leg(&head, "inbound")?;
            check_inbound_handoff(&head, &head_protos, &terminal)?;
            let req = check_requirements_and_stage_port_legs(
                Some(&head),
                Some(&head_protos),
                None,
                None,
                &terminal,
            )?;

            return Ok(Engine::InLeg {
                head: Arc::new(Chain { entries: head }),
                head_stages: head_protos.into_iter().map(Arc::new).collect(),
                terminal,
                requires: req,
            });
        }

        if let Some(dial_cfg) = &cfg.outbound {
            let mut dial = build_entries(&dial_cfg.layers, &bcx(Side::Outbound), reg, cfg)?;
            let dial_protos = split_protocols(&mut dial, "outbound")?;
            if dial_protos.is_none() {
                return Self::build_branch(cfg, reg, bcx);
            }
            let mut dial_protos = dial_protos.unwrap();
            let terminal = find_terminal_and_check(None, Some(&mut dial_protos))?;

            check_links_leg(&dial, "outbound")?;
            check_dial_gives_single(&dial)?;

            let req = check_requirements_and_stage_port_legs(
                None,
                None,
                Some(&dial),
                Some(&dial_protos),
                &terminal,
            )?;

            let dialer = make_dialer(dial, dial_protos)?;

            return Ok(Engine::OutLeg {
                terminal,
                dialer,
                requires: req,
            });
        }

        Err(anyhow!(
            "chain '{}' has no inbound or outbound layers",
            cfg.name
        ))
    }

    pub fn build_branch(
        cfg: &ChainConf,
        reg: &Registry,
        bcx: impl Fn(Side) -> BuildCx,
    ) -> Result<Engine> {
        if let Some(inb) = &cfg.inbound {
            let mut head = build_entries(&inb.layers, &bcx(Side::Inbound), reg, cfg)?;
            let head_protos = split_protocols(&mut head, "inbound")?;
            if head_protos.is_some() {
                bail!(
                    "chain '{}': branch must not define protocol layers",
                    cfg.name
                )
            }
            check_links_branch(&head, "inbound")?;
            let (req, prov) = check_requires_branch(&head);
            for e in &head {
                ensure!(
                    matches!(e.layer.ports().gives, Port::Stream | Port::Datagram),
                    "inbound: layer '{}' must give a single stream or datagram (it is used for dialing)",
                    e.name
                );
            }
            return Ok(Engine::InBranch {
                branch: Arc::new(Chain { entries: head }),
                requires: req,
                provided: prov,
            });
        }
        if let Some(out) = &cfg.outbound {
            let mut dial = build_entries(&out.layers, &bcx(Side::Outbound), reg, cfg)?;
            let dial_protos = split_protocols(&mut dial, "outbound")?;
            if dial_protos.is_some() {
                bail!(
                    "chain '{}': branch must not define protocol layers",
                    cfg.name
                )
            }
            check_links_branch(&dial, "outbound")?;
            let (req, prov) = check_requires_branch(&dial);
            for e in &dial {
                ensure!(
                    matches!(e.layer.ports().gives, Port::Stream | Port::Datagram),
                    "outbound: layer '{}' must give a single stream or datagram (it is used for dialing)",
                    e.name
                );
            }
            return Ok(Engine::OutBranch {
                branch: Arc::new(Chain { entries: dial }),
                requires: req,
                provided: prov,
            });
        }

        Err(anyhow!(
            "chain '{}' has no inbound or outbound layers",
            cfg.name
        ))
    }

    pub async fn apply(&self, mut cx: &mut Cx, input: Input) -> Result<Input> {
        let branch = {
            match self {
                Engine::InBranch { branch, .. } => branch,
                Engine::OutBranch { branch, .. } => branch,
                _ => bail!("apply is only supported for branch engines"),
            }
        };
        let mut input = input;
        for e in &branch.entries {
            log_tag!(debug, "BRANCH", "calling layer: {}", e.name);
            match with_timeout(&e.name, e.timeout, e.layer.call(input, &mut cx)).await? {
                Output::Stream(s) => input = Input::Stream(s),
                Output::Datagram(s) => input = Input::Datagram(s),
                Output::Skip(inp) => input = inp,
                _ => bail!(
                    "branch chain: layer '{}' must give stream, datagram or skip",
                    e.name
                ),
            }
        }
        Ok(input)
    }

    pub async fn apply_in(&self, mut cx: &mut Cx, input: Input) -> Result<Input> {
        match self {
            Engine::InBranch { branch, .. } => {
                let mut input = input;
                for e in &branch.entries {
                    log_tag!(debug, "BRANCH", "calling layer: {}", e.name);
                    match with_timeout(&e.name, e.timeout, e.layer.call(input, &mut cx)).await? {
                        Output::Stream(s) => input = Input::Stream(s),
                        Output::Datagram(s) => input = Input::Datagram(s),
                        Output::Skip(inp) => input = inp,
                        _ => bail!(
                            "branch chain: layer '{}' must give stream, datagram or skip",
                            e.name
                        ),
                    }
                }
                Ok(input)
            }
            Engine::OutBranch { .. } => {
                bail!("apply_in is only supported for branch inbound engines")
            }

            _ => bail!("apply is only supported for branch engines"),
        }
    }

    pub async fn apply_out(&self, mut cx: &mut Cx, input: Input) -> Result<Input> {
        match self {
            Engine::OutBranch { branch, .. } => {
                let mut input = input;
                for e in &branch.entries {
                    log_tag!(debug, "BRANCH", "calling layer: {}", e.name);
                    match with_timeout(&e.name, e.timeout, e.layer.call(input, &mut cx)).await? {
                        Output::Stream(s) => input = Input::Stream(s),
                        Output::Datagram(s) => input = Input::Datagram(s),
                        Output::Skip(inp) => input = inp,
                        _ => bail!(
                            "branch chain: layer '{}' must give stream, datagram or skip",
                            e.name
                        ),
                    }
                }
                Ok(input)
            }

            Engine::InBranch { .. } => {
                bail!("apply_out is only supported for branch outbound engines")
            }
            _ => bail!("apply is only supported for branch engines"),
        }
    }

    pub fn kind(&self) -> EngineKind {
        match self {
            Engine::Full { .. } => EngineKind::Full,
            Engine::InBranch { .. } => EngineKind::InBranch,
            Engine::InLeg { .. } => EngineKind::InLeg,
            Engine::OutBranch { .. } => EngineKind::OutBranch,
            Engine::OutLeg { .. } => EngineKind::OutLeg,
        }
    }

    pub fn requires(&self) -> Vec<Key> {
        match &self {
            Engine::Full { .. } => Vec::new(),
            Engine::InLeg { requires, .. } => requires.clone(),
            Engine::OutLeg { requires, .. } => requires.clone(),
            Engine::InBranch { requires, .. } => requires.clone(),
            Engine::OutBranch { requires, .. } => requires.clone(),
        }
    }

    pub fn provided(&self) -> Vec<Key> {
        match &self {
            Engine::Full { .. } => Vec::new(),
            Engine::InLeg { .. } => Vec::new(),
            Engine::OutLeg { .. } => Vec::new(),
            Engine::InBranch { provided, .. } => provided.clone(),
            Engine::OutBranch { provided, .. } => provided.clone(),
        }
    }

    pub async fn run(self: Arc<Self>, input: Input, cx: &Cx) -> Result<()> {
        drive(self, 0, input, cx.clone()).await
    }
}

fn is_main(chain: &&ChainConf) -> bool {
    chain.name.eq_ignore_ascii_case("main")
}

pub fn build_chains(cfg: &AppConfig, reg: &Registry) -> Result<Arc<Engine>> {
    let main = cfg
        .chains
        .iter()
        .find(|x| is_main(x))
        .ok_or_else(|| anyhow!("no chain named 'main'"))?;

    if main.tag.is_some() {
        bail!("The main chain must not have a tag");
    }

    if main.inbound.is_none() || main.outbound.is_none() {
        bail!("The main chain must have both inbound and outbound");
    }

    let mut chains: HashMap<String, ChainConf> = HashMap::new();
    for chain in &cfg.chains {
        if chain.name.eq_ignore_ascii_case("main") {
            continue;
        }

        if let Some(tag) = &chain.tag {
            let key = tag.to_lowercase();
            if chains.contains_key(&key) {
                bail!("duplicate tag '{tag}'");
            }
            chains.insert(key, chain.clone());
        } else {
            bail!("Chain: {}, need tag", chain.name)
        }
    }
    let bcx = |side| BuildCx {
        side,
        chains: chains.clone(),
        reg: reg.clone(),
    };

    let main_built = Engine::build(main, reg, bcx)?;
    log_tag!(
        info,
        "CHAIN",
        "built chain 'main' ({} inbound, {} outbound layers)",
        main.inbound.as_ref().map_or(0, |c| c.layers.len()),
        main.outbound.as_ref().map_or(0, |c| c.layers.len())
    );
    Ok(Arc::new(main_built))
}

fn find_terminal_and_check(
    head_protos: Option<&mut Vec<Entry>>,
    dial_protos: Option<&mut Vec<Entry>>,
) -> Result<Entry> {
    let terminal = match (head_protos, dial_protos) {
        (Some(h), Some(d)) => {
            let terminal = match (h.pop(), d.is_empty()) {
                (Some(t), _) => t,
                (None, false) => {
                    let terminal = if let Some(t) = d.pop() {
                        t
                    } else {
                        bail!("no terminal (protocol) layer in outbound")
                    };
                    terminal
                }
                (None, true) => bail!("no terminal (protocol) layer in inbound or outbound"),
            };
            terminal
        }

        (Some(h), None) => {
            let terminal = if let Some(t) = h.pop() {
                t
            } else {
                bail!("no terminal (protocol) layer in inbound")
            };
            terminal
        }

        (None, Some(d)) => {
            let terminal = if let Some(t) = d.pop() {
                t
            } else {
                bail!("no terminal (protocol) layer in outbound")
            };
            terminal
        }

        (None, None) => {
            return Err(anyhow!(
                "both inbound and outbound are empty, nothing to build"
            ));
        }
    };

    ensure!(
        matches!(terminal.layer.ports().takes, Port::Stream | Port::Datagram),
        "terminal layer '{}' must take a stream or datagram",
        terminal.name
    );

    Ok(terminal)
}

fn split_protocols(entries: &mut Vec<Entry>, label: &str) -> Result<Option<Vec<Entry>>> {
    let at = entries.iter().position(is_proto).unwrap_or(entries.len());
    let protos = entries.split_off(at);
    if protos.is_empty() {
        return Ok(None);
    }
    ensure!(
        protos.iter().all(is_proto),
        "{label}: protocol layers must be contiguous at the end of the list"
    );
    Ok(Some(protos))
}

fn is_proto(e: &Entry) -> bool {
    e.layer.ports().gives == Port::Done
}

fn check_inbound_handoff(head: &[Entry], head_protos: &[Entry], terminal: &Entry) -> Result<()> {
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

fn check_dial_gives_single(dial: &[Entry]) -> Result<()> {
    for e in dial {
        ensure!(
            matches!(e.layer.ports().gives, Port::Stream | Port::Datagram),
            "outbound: layer '{}' must give a single stream or datagram (it is used for dialing)",
            e.name
        );
    }
    Ok(())
}

fn check_requirements_and_stage_ports(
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

fn check_requirements_and_stage_port_legs(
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

fn make_dialer(dial: Vec<Entry>, stages: Vec<Entry>) -> Result<Dialer> {
    let mut dialer = Dialer::Chain(Arc::new(Chain { entries: dial }));
    for p in stages.into_iter().rev() {
        let below = Arc::new(dialer);
        let stage = Arc::new(p);
        dialer = match stage.layer.ports().takes {
            Port::Stream => Dialer::Stage { below, stage },
            Port::Datagram => Dialer::DgramStage { below, stage },
            other => bail!("stage '{}' takes {:?}", stage.name, other),
        };
    }
    Ok(dialer)
}

fn pipe(kind: Port) -> Result<(Input, Dialer)> {
    match kind {
        Port::Stream => {
            let (a, b) = tokio::io::duplex(32 * 1024);
            Ok((
                Input::Stream(Box::pin(a)),
                Dialer::Once(Arc::new(Mutex::new(Some(Box::pin(b))))),
            ))
        }
        Port::Datagram => {
            let (a, b) = DatagramDuplex::new(64);
            Ok((
                Input::Datagram(Box::pin(a)),
                Dialer::DgramOnce(Arc::new(Mutex::new(Some(Box::pin(b))))),
            ))
        }
        other => bail!("cannot build a pipe for {:?}", other),
    }
}

pub(crate) async fn with_timeout<T>(
    what: &str,
    dur: Option<Duration>,
    fut: impl Future<Output = Result<T>>,
) -> Result<T> {
    match dur {
        None => fut.await,
        Some(d) => tokio::time::timeout(d, fut)
            .await
            .map_err(|_| anyhow!("{what}: timed out after {d:?}"))?,
    }
}

fn drive(eng: Arc<Engine>, i: usize, input: Input, mut cx: Cx) -> BoxFuture<'static, Result<()>> {
    Box::pin(async move {
        let head_d;
        let head_stages_d;
        let terminal_d;
        let mut dialer_d: Option<&Dialer> = None;
        match eng.as_ref() {
            Engine::Full {
                head,
                head_stages,
                terminal,
                dialer,
            } => {
                head_d = head;
                head_stages_d = head_stages;
                terminal_d = terminal;
                dialer_d = Some(dialer);
            }
            Engine::InLeg {
                head,
                head_stages,
                terminal,
                ..
            } => {
                head_d = head;
                head_stages_d = head_stages;
                terminal_d = terminal;
            }

            Engine::OutLeg {
                terminal, dialer, ..
            } => {
                cx.put(dialer.clone());
                log_tag!(debug, "CHAIN", "calling layer: {}", terminal.name);
                return match with_timeout(
                    &terminal.name,
                    terminal.timeout,
                    terminal.layer.call(input, &mut cx),
                )
                .await?
                {
                    Output::Done => Ok(()),
                    _ => bail!("terminal layer '{}' must give Done", terminal.name),
                };
            }
            _ => bail!("not supported yet"),
        }

        let Some(e) = head_d.entries.get(i) else {
            let mut input = input;
            for (k, st) in head_stages_d.iter().enumerate() {
                let right_takes = match head_stages_d.get(k + 1) {
                    Some(next) => next.layer.ports().takes,
                    None => terminal_d.layer.ports().takes,
                };
                let (a, dialer_p) = pipe(right_takes)?;
                let mut c = cx.clone();
                c.put(dialer_p);
                let inp = std::mem::replace(&mut input, a);
                let st = st.clone();
                tokio::spawn(async move {
                    log_tag!(debug, "CHAIN", "calling stage: {}", st.name);
                    if let Err(e) =
                        with_timeout(&st.name, st.timeout, st.layer.call(inp, &mut c)).await
                    {
                        log_tag!(error, "CHAIN", "stage '{}': {:#}", st.name, e);
                    }
                });
            }
            if let Some(dialer) = dialer_d {
                cx.put(dialer.clone());
            }
            log_tag!(debug, "CHAIN", "calling layer: {}", terminal_d.name);
            return match with_timeout(
                &terminal_d.name,
                terminal_d.timeout,
                terminal_d.layer.call(input, &mut cx),
            )
            .await?
            {
                Output::Done => Ok(()),
                _ => bail!("terminal layer '{}' must give Done", terminal_d.name),
            };
        };

        log_tag!(debug, "CHAIN", "calling layer: {}", e.name);
        let out = with_timeout(&e.name, e.timeout, e.layer.call(input, &mut cx)).await?;

        match out {
            Output::Stream(s) => drive(eng, i + 1, Input::Stream(s), cx).await,
            Output::Streams(mut inc) => {
                while let Some(s) = inc.accept().await {
                    let (eng, cx) = (eng.clone(), cx.clone());
                    tokio::spawn(async move {
                        if let Err(err) = drive(eng, i + 1, Input::Stream(s), cx).await {
                            log_tag!(error, "CHAIN", "connection: {:#}", err);
                        }
                    });
                }
                Ok(())
            }
            Output::Datagram(s) => drive(eng, i + 1, Input::Datagram(s), cx).await,
            Output::Datagrams(mut inc) => {
                while let Some(s) = inc.accept().await {
                    let (eng, cx) = (eng.clone(), cx.clone());
                    tokio::spawn(async move {
                        if let Err(err) = drive(eng, i + 1, Input::Datagram(s), cx).await {
                            log_tag!(error, "CHAIN", "connection: {:#}", err);
                        }
                    });
                }
                Ok(())
            }
            Output::Done => bail!(
                "layer '{}' gave Done in the middle of the chain",
                head_d.entries[i].name
            ),
            Output::Consumed => Ok(()),
            Output::Skip(inp) => drive(eng, i + 1, inp, cx).await,
        }
    })
}
