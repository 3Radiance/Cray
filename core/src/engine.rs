use crate::api::{BoxFuture, BuildCx, Input, Output, Port, Side};
use crate::chain::{
    Chain, Entry, build_entries, check_gives_single, check_inbound_handoff, check_links,
    check_links_leg, check_links_passthrough, check_requirements, check_requirements_legs,
    check_requires_branch, check_terminal, check_terminal_world, check_world_flow,
    find_terminal_and_check, split_protocols,
};
use crate::config::{AppConfig, Chain as ChainConf};
use crate::cx::{Cx, Key};
use crate::dgram::DatagramDuplex;
use crate::dial::Dialer;
use crate::lazyconn::lazy_chain;
use crate::log_tag;
use crate::registry::Registry;
use anyhow::{Ok, Result, anyhow, bail};
use std::collections::HashMap;
use std::{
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
        world: Port,
    },
    OutLeg {
        terminal: Entry,
        dialer: Dialer,
        requires: Vec<Key>,
        world: Port,
    },
    InBranch {
        branch: Arc<Chain>,
        requires: Vec<Key>,
        provided: Vec<Key>,
        world: Port,
    },
    OutBranch {
        branch: Arc<Chain>,
        requires: Vec<Key>,
        provided: Vec<Key>,
        world: Port,
    },
}

#[derive(Debug, PartialEq, Eq, Clone)]
pub enum EngineKind {
    Full,
    Leg,
    Branch,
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

        check_links(&head, "inbound")?;

        let mut outbound = cfg.outbound.clone().unwrap();
        outbound.layers.reverse(); // before (uuid -> tls -> tcp) after (tcp -> tls -> uuid)
        let mut dial = build_entries(&outbound.layers, &bcx(Side::Outbound), reg, cfg)?;
        let mut head_protos = split_protocols(&mut head, "inbound")?;
        let mut dial_protos = split_protocols(&mut dial, "outbound")?;
        let terminal = {
            if let Some(head_terminal) = find_terminal_and_check(Some(&mut head_protos), None)? {
                let head_world = check_world_flow(&head, "inbound")?.unwrap_or(Port::Any);
                check_terminal_world(&head_terminal, &head_world)?;
                head_terminal
            } else if let Some(dial_terminal) =
                find_terminal_and_check(None, Some(&mut dial_protos))?
            {
                let dial_world = check_world_flow(&dial, "outbound")?.unwrap_or(Port::Any);
                let adapted = dial_protos.iter().any(|s| {
                    let t = s.layer.ports().takes;
                    (t == Port::Datagram && dial_world == Port::Stream)
                        || (t == Port::Stream && dial_world == Port::Datagram)
                });
                if !adapted {
                    check_terminal_world(&dial_terminal, &dial_world)?;
                }
                dial_terminal
            } else {
                return Err(anyhow!(
                    "no terminal (protocol) layer in inbound or outbound"
                ));
            }
        };
        dial.reverse(); // before (tcp -> tls -> uuid) after (uuid -> tls -> tcp)
        dial_protos.reverse();
        check_requirements(&head, &head_protos, &dial, &dial_protos, &terminal)?;
        dial_protos.reverse();
        dial.reverse(); // before (uuid -> tls -> tcp) after  (tcp -> tls -> uuid)
        check_links(&dial, "outbound")?;

        check_inbound_handoff(&head, &head_protos, &terminal)?;
        check_gives_single(&dial, "outbound")?;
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
            let protos = check_terminal(&head);
            if !protos {
                return Self::build_branch(cfg, reg, bcx);
            }
            check_links_leg(&head, "inbound")?;
            let mut head_protos = split_protocols(&mut head, "inbound")?;
            let terminal = find_terminal_and_check(Some(&mut head_protos), None)?
                .ok_or_else(|| anyhow!("both inbound and outbound are empty, nothing to build"))?;

            let req =
                check_requirements_legs(Some(&head), Some(&head_protos), None, None, &terminal)?;
            check_inbound_handoff(&head, &head_protos, &terminal)?;
            let world = check_world_flow(&head, "inbound")?.unwrap_or(Port::Any);
            check_terminal_world(&terminal, &world)?;
            let world = if terminal.layer.ports().takes == Port::Any {
                world
            } else {
                terminal.layer.ports().takes
            };

            return Ok(Engine::InLeg {
                head: Arc::new(Chain { entries: head }),
                head_stages: head_protos.into_iter().map(Arc::new).collect(),
                terminal,
                requires: req,
                world: world,
            });
        }

        if let Some(dial_cfg) = &cfg.outbound {
            let mut outbound = dial_cfg.clone();
            outbound.layers.reverse(); // before (uuid -> tls -> tcp) after (tcp -> tls -> uuid)
            let mut dial = build_entries(&outbound.layers, &bcx(Side::Outbound), reg, cfg)?;
            let protos = check_terminal(&dial);
            if !protos {
                return Self::build_branch(cfg, reg, bcx);
            }
            let mut dial_protos = split_protocols(&mut dial, "outbound")?;
            let terminal = find_terminal_and_check(None, Some(&mut dial_protos))?
                .ok_or_else(|| anyhow!("both inbound and outbound are empty, nothing to build"))?;
            dial.reverse(); // before (tcp -> tls -> uuid) after (uuid -> tls -> tcp)
            dial_protos.reverse();
            let req =
                check_requirements_legs(None, None, Some(&dial), Some(&dial_protos), &terminal)?;
            dial_protos.reverse();
            dial.reverse(); // before (uuid -> tls -> tcp) after  (tcp -> tls -> uuid)

            check_links_leg(&dial, "outbound")?;
            check_gives_single(&dial, "outbound")?;
            let world = check_world_flow(&dial, "outbound")?.unwrap_or(Port::Any);
            // Same adapter exemption as in the full-chain dial branch.
            let adapted = dial_protos.iter().any(|s| {
                let t = s.layer.ports().takes;
                (t == Port::Datagram && world == Port::Stream)
                    || (t == Port::Stream && world == Port::Datagram)
            });
            if !adapted {
                check_terminal_world(&terminal, &world)?;
            }
            let world = if terminal.layer.ports().takes == Port::Any {
                world
            } else {
                terminal.layer.ports().takes
            };

            let dialer = make_dialer(dial, dial_protos)?;

            return Ok(Engine::OutLeg {
                terminal,
                dialer,
                requires: req,
                world,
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
            let protos = check_terminal(&mut head);
            if protos {
                bail!(
                    "chain '{}': branch must not define protocol layers",
                    cfg.name
                )
            }
            check_links_passthrough(&head, "inbound")?;
            let (req, prov) = check_requires_branch(&head);
            check_gives_single(&head, "inbound")?;
            let world = check_world_flow(&head, "inbound")?;

            return Ok(Engine::InBranch {
                branch: Arc::new(Chain { entries: head }),
                requires: req,
                provided: prov,
                world: world.unwrap_or(Port::Any),
            });
        }
        if let Some(out) = &cfg.outbound {
            let mut outbound = out.clone();
            outbound.layers.reverse(); // before (uuid -> tls -> tcp) after (tcp -> tls -> uuid)
            let mut dial = build_entries(&outbound.layers, &bcx(Side::Outbound), reg, cfg)?;
            let protos = check_terminal(&mut dial);
            if protos {
                bail!(
                    "chain '{}': branch must not define protocol layers",
                    cfg.name
                )
            }
            dial.reverse(); // before (tcp -> tls -> uuid) after (uuid -> tls -> tcp)
            let (req, prov) = check_requires_branch(&dial);
            dial.reverse(); // before (uuid -> tls -> tcp) after (tcp -> tls -> uuid)
            check_links_passthrough(&dial, "outbound")?;
            check_gives_single(&dial, "outbound")?;
            let world = check_world_flow(&dial, "outbound")?;

            return Ok(Engine::OutBranch {
                branch: Arc::new(Chain { entries: dial }),
                requires: req,
                provided: prov,
                world: world.unwrap_or(Port::Any),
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
                Engine::OutBranch { branch, .. } => {
                    return lazy_chain(branch.clone(), cx, Some(input), "BRANCH").await;
                }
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

    pub async fn apply_out(&self, cx: &mut Cx, input: Input) -> Result<Input> {
        match self {
            Engine::OutBranch { branch, .. } => {
                return lazy_chain(branch.clone(), cx, Some(input), "BRANCH").await;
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

    pub fn world(&self) -> Option<Port> {
        match &self {
            Engine::Full { .. } => None,
            Engine::InLeg { world, .. } => Some(world.clone()),
            Engine::OutLeg { world, .. } => Some(world.clone()),
            Engine::InBranch { world, .. } => Some(world.clone()),
            Engine::OutBranch { world, .. } => Some(world.clone()),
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

fn is_main(chain: &ChainConf) -> bool {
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
        input: Port::Nothing,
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

pub async fn with_timeout<T>(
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
                cx.put(dialer.clone());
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

                let pipe_kind = match right_takes {
                    Port::Any => match &input {
                        Input::Stream(_) => Port::Stream,
                        Input::Datagram(_) => Port::Datagram,
                        Input::None => st.layer.ports().takes,
                    },
                    other => other,
                };
                let (a, dialer_p) = pipe(pipe_kind)?;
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
