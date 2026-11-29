use crate::api::{BoxFuture, BuildCx, ConnectRequest, Input, Output, Port, Side};
use crate::chain::{
    Chain, Entry, build_entries, check_links, check_links_leg, check_requires, feeds,
    last_stream_giver,
};
use crate::config::{AppConfig, Chain as ChainConf};
use crate::cx::{Cx, Key, key};
use crate::dgram::DatagramDuplex;
use crate::dial::Dialer;
use crate::log_tag;
use crate::registry::Registry;
use anyhow::{Result, anyhow, bail, ensure};
use dashmap::DashMap;
use std::{
    collections::HashSet,
    future::Future,
    sync::{Arc, LazyLock, Mutex},
    time::Duration,
};

pub static TAG: LazyLock<DashMap<String, Option<Arc<Engine>>>> = LazyLock::new(DashMap::new);

pub fn get_eng(tag: &String) -> Result<Arc<Engine>> {
    let eng = TAG
        .get(&tag.to_lowercase())
        .map(|r| r.value().clone().unwrap())
        .ok_or_else(|| anyhow!("unknown tag '{}'", tag))?;
    Ok(eng)
}

pub fn check_eng(tag: &str) -> bool {
    TAG.contains_key(&tag.to_lowercase())
}

pub struct Engine {
    head: Option<Arc<Chain>>,
    head_stages: Option<Vec<Arc<Entry>>>,
    terminal: Entry,
    dialer: Dialer,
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

fn is_proto(e: &Entry) -> bool {
    e.layer.ports().gives == Port::Done
}

fn split_protocols(entries: &mut Vec<Entry>, label: &str) -> Result<Vec<Entry>> {
    let at = entries.iter().position(is_proto).unwrap_or(entries.len());
    let protos = entries.split_off(at);
    ensure!(
        protos.iter().all(is_proto),
        "{label}: protocol layers must be contiguous at the end of the list"
    );
    Ok(protos)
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

pub fn build_chains(cfg: &AppConfig, reg: &Registry) -> Result<Arc<Engine>> {
    let main = cfg
        .chains
        .iter()
        .find(|x| x.name.eq_ignore_ascii_case("main"))
        .ok_or_else(|| anyhow!("no chain named 'main'"))?;

    if main.tag.is_some() {
        bail!("Main chain dont need tag remove this")
    }
    if main.inbound.is_none() || main.outbound.is_none() {
        bail!("Main chain need inbound and outbound")
    }

    TAG.clear();
    for chain in &cfg.chains {
        if chain.name.eq_ignore_ascii_case("main") {
            continue;
        }

        if chain.inbound.is_none() || chain.outbound.is_none() {
            if let Some(tag) = &chain.tag {
                let key = tag.to_lowercase();
                if TAG.contains_key(&key) {
                    bail!("duplicate tag '{tag}'");
                }
                TAG.insert(key, None);
            } else {
                bail!("Chain: {}, need tag", chain.name)
            }
            continue;
        }

        if let Some(tag) = &chain.tag {
            let key = tag.to_lowercase();
            if TAG.contains_key(&key) {
                bail!("duplicate tag '{tag}'");
            }
            TAG.insert(key, None);
        } else {
            bail!("Chain: {}, need tag", chain.name)
        }
    }

    for chain in &cfg.chains {
        if chain.name.eq_ignore_ascii_case("main") {
            continue;
        }
        if chain.inbound.is_none() || chain.outbound.is_none() {
            if let Some(tag) = &chain.tag {
                let key = tag.to_lowercase();
                let eng = Engine::build_leg(chain, reg)?;
                log_tag!(
                    info,
                    "CHAIN",
                    "registered leg '{}' with tag '{}'",
                    chain.name,
                    tag
                );
                TAG.insert(key, Some(Arc::new(eng)));
            } else {
                bail!("Chain: {}, need tag", chain.name)
            }
            continue;
        }

        if let Some(tag) = &chain.tag {
            let key = tag.to_lowercase();
            let eng = Engine::build(chain, reg)?;
            log_tag!(
                info,
                "CHAIN",
                "registered chain '{}' with tag '{}'",
                chain.name,
                tag
            );
            TAG.insert(key, Some(Arc::new(eng)));
        } else {
            bail!("Chain: {}, need tag", chain.name)
        }
    }

    let main_built = Engine::build(main, reg)?;
    log_tag!(
        info,
        "CHAIN",
        "built chain 'main' ({} inbound, {} outbound layers)",
        main.inbound.as_ref().map_or(0, |c| c.layers.len()),
        main.outbound.as_ref().map_or(0, |c| c.layers.len())
    );
    Ok(Arc::new(main_built))
}

impl Engine {
    pub fn build(cfg: &ChainConf, reg: &Registry) -> Result<Engine> {
        let bcx = |side| BuildCx { side };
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

        let mut head_protos = split_protocols(&mut head, "inbound")?;
        let dial_protos = split_protocols(&mut dial, "outbound")?;

        let (terminal, head_stages, dial_stages) = match (head_protos.pop(), dial_protos.is_empty())
        {
            (Some(t), _) => (t, head_protos, dial_protos),
            (None, false) => {
                let mut p = dial_protos;
                let t = p.remove(0);
                (t, Vec::new(), p)
            }
            (None, true) => bail!("no terminal (protocol) layer in inbound or outbound"),
        };
        ensure!(
            matches!(terminal.layer.ports().takes, Port::Stream | Port::Datagram),
            "terminal layer '{}' must take a stream or datagram",
            terminal.name
        );

        check_links(&head, "inbound")?;
        check_links(&dial, "outbound")?;
        let last = last_stream_giver(&head).expect("checked");
        let next = head_stages.first().unwrap_or(&terminal);
        ensure!(
            feeds(last.layer.ports().gives, next.layer.ports().takes),
            "inbound: last layer '{}' gives {:?}, but '{}' takes {:?}",
            last.name,
            last.layer.ports().gives,
            next.name,
            next.layer.ports().takes
        );
        for e in &dial {
            ensure!(
                matches!(e.layer.ports().gives, Port::Stream | Port::Datagram),
                "outbound: layer '{}' must give a single stream or datagram (it is used for dialing)",
                e.name
            );
        }

        let mut provided: HashSet<Key> = HashSet::new();
        check_requires(&head, &mut provided, "inbound")?;
        provided.extend(terminal.layer.provides());

        let mut term_env = provided.clone();
        term_env.insert(key::<Dialer>());
        check_requires(std::slice::from_ref(&terminal), &mut term_env, "terminal")?;

        let mut stage_env = provided.clone();
        stage_env.insert(key::<Dialer>());
        stage_env.insert(key::<ConnectRequest>());
        for s in head_stages.iter().chain(dial_stages.iter()) {
            ensure!(
                matches!(s.layer.ports().takes, Port::Stream | Port::Datagram),
                "stage '{}' must take a stream or datagram",
                s.name
            );
            check_requires(std::slice::from_ref(s), &mut stage_env.clone(), "stage")?;
        }

        let mut dial_provided = provided.clone();
        dial_provided.insert(key::<ConnectRequest>());
        check_requires(&dial, &mut dial_provided, "outbound")?;

        let dialer = make_dialer(dial, dial_stages)?;

        Ok(Engine {
            head: Some(Arc::new(Chain { entries: head })),
            head_stages: Some(head_stages.into_iter().map(Arc::new).collect()),
            terminal,
            dialer,
        })
    }

    pub async fn run(self: Arc<Self>, input: Input, cx: &Cx) -> Result<()> {
        drive(self, 0, input, cx.clone()).await
    }

    pub fn build_leg(cfg: &ChainConf, reg: &Registry) -> Result<Engine> {
        if let Some(inb) = &cfg.inbound {
            let bcx = BuildCx {
                side: Side::Inbound,
            };
            let mut inb = build_entries(&inb.layers, &bcx, reg, cfg)?;
            let mut head_protos = split_protocols(&mut inb, "inbound")?;
            let terminal = if let Some(t) = head_protos.pop() {
                t
            } else {
                bail!("failed get terminal in the chain")
            };

            ensure!(
                matches!(terminal.layer.ports().takes, Port::Stream | Port::Datagram),
                "terminal layer '{}' must take a stream or datagram",
                terminal.name
            );

            check_links_leg(&inb, "inbound")?;
            let last = last_stream_giver(&inb).expect("checked");
            let next = head_protos.first().unwrap_or(&terminal);
            ensure!(
                feeds(last.layer.ports().gives, next.layer.ports().takes),
                "inbound: last layer '{}' gives {:?}, but '{}' takes {:?}",
                last.name,
                last.layer.ports().gives,
                next.name,
                next.layer.ports().takes
            );

            let mut provided: HashSet<Key> = HashSet::new();
            check_requires(&inb, &mut provided, "inbound")?;
            provided.extend(terminal.layer.provides());

            let mut term_env = provided.clone();
            term_env.insert(key::<Dialer>());
            check_requires(std::slice::from_ref(&terminal), &mut term_env, "terminal")?;

            let mut stage_env = provided.clone();
            stage_env.insert(key::<Dialer>());
            stage_env.insert(key::<ConnectRequest>());
            for s in head_protos.iter() {
                ensure!(
                    matches!(s.layer.ports().takes, Port::Stream | Port::Datagram),
                    "stage '{}' must take a stream or datagram",
                    s.name
                );
                check_requires(std::slice::from_ref(s), &mut stage_env.clone(), "stage")?;
            }

            return Ok(Engine {
                head: Some(Arc::new(Chain { entries: inb })),
                head_stages: Some(head_protos.into_iter().map(Arc::new).collect()),
                terminal,
                dialer: Dialer::None,
            });
        }

        if let Some(out) = &cfg.outbound {
            let bcx = BuildCx {
                side: Side::Outbound,
            };

            let mut dial = build_entries(&out.layers, &bcx, reg, cfg)?;
            let mut dial_protos = split_protocols(&mut dial, "outbound")?;
            if dial_protos.is_empty() {
                bail!("failed get terminal in the chain")
            }
            let terminal = dial_protos.remove(0);

            ensure!(
                matches!(terminal.layer.ports().takes, Port::Stream | Port::Datagram),
                "terminal layer '{}' must take a stream or datagram",
                terminal.name
            );

            check_links_leg(&dial, "outbound")?;
            for e in &dial {
                ensure!(
                    matches!(e.layer.ports().gives, Port::Stream | Port::Datagram),
                    "outbound: layer '{}' must give a single stream or datagram (it is used for dialing)",
                    e.name
                );
            }

            let provided: HashSet<Key> = HashSet::new();

            let mut term_env = provided.clone();
            term_env.insert(key::<Dialer>());
            check_requires(std::slice::from_ref(&terminal), &mut term_env, "terminal")?;

            let mut stage_env = provided.clone();
            stage_env.insert(key::<Dialer>());
            stage_env.insert(key::<ConnectRequest>());
            for s in dial_protos.iter() {
                ensure!(
                    matches!(s.layer.ports().takes, Port::Stream | Port::Datagram),
                    "stage '{}' must take a stream or datagram",
                    s.name
                );
                check_requires(std::slice::from_ref(s), &mut stage_env.clone(), "stage")?;
            }

            let mut dial_provided = provided.clone();
            dial_provided.insert(key::<ConnectRequest>());
            check_requires(&dial, &mut dial_provided, "outbound")?;

            let dialer = make_dialer(dial, dial_protos)?;

            return Ok(Engine {
                head: None,
                head_stages: None,
                terminal,
                dialer,
            });
        }

        Err(anyhow!("Chain: {}, dont have layers", cfg.name))
    }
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

fn drive(eng: Arc<Engine>, i: usize, input: Input, mut cx: Cx) -> BoxFuture<'static, Result<()>> {
    Box::pin(async move {
        if eng.head.is_none() || eng.head_stages.is_none() {
            match eng.dialer {
                Dialer::None => {}
                _ => cx.put(eng.dialer.clone()),
            }
            return match eng.terminal.layer.call(input, &mut cx).await? {
                Output::Done => Ok(()),
                _ => bail!("terminal layer '{}' must give Done", eng.terminal.name),
            };
        } else {
            let (Some(head), Some(head_stages)) = (eng.head.as_ref(), eng.head_stages.as_ref())
            else {
                unreachable!("checked above")
            };
            let Some(e) = head.entries.get(i) else {
                let mut input = input;
                for (k, st) in head_stages.iter().enumerate() {
                    let right_takes = match head_stages.get(k + 1) {
                        Some(next) => next.layer.ports().takes,
                        None => eng.terminal.layer.ports().takes,
                    };
                    let (a, dialer) = pipe(right_takes)?;
                    let mut c = cx.clone();
                    c.put(dialer);
                    let inp = std::mem::replace(&mut input, a);
                    let st = st.clone();
                    tokio::spawn(async move {
                        if let Err(e) = st.layer.call(inp, &mut c).await {
                            log_tag!(error, "CHAIN", "stage '{}': {:#}", st.name, e);
                        }
                    });
                }
                match eng.dialer {
                    Dialer::None => {}
                    _ => cx.put(eng.dialer.clone()),
                }
                return match eng.terminal.layer.call(input, &mut cx).await? {
                    Output::Done => Ok(()),
                    _ => bail!("terminal layer '{}' must give Done", eng.terminal.name),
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
                    head.entries[i].name
                ),
                Output::Consumed => Ok(()),
                Output::Skip(inp) => drive(eng, i + 1, inp, cx).await,
            }
        }
    })
}
