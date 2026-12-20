use anyhow::Result;
use cray_core::config::Chain as ChainConf;
use cray_core::*;
use std::future::poll_fn;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt, ReadBuf};

static TEST_MU: Mutex<()> = Mutex::new(());

fn lock_mu() -> std::sync::MutexGuard<'static, ()> {
    TEST_MU.lock().unwrap_or_else(|e| e.into_inner())
}

struct Src;
impl Layer for Src {
    fn ports(&self) -> Ports {
        Ports::LISTENER
    }
    fn call<'a>(&'a self, _i: Input, _cx: &'a mut Cx) -> BoxFuture<'a, Result<Output>> {
        Box::pin(async move { Ok(Output::Consumed) })
    }
}

struct Wrap;
impl Layer for Wrap {
    fn ports(&self) -> Ports {
        Ports::WRAP
    }
    fn call<'a>(&'a self, i: Input, _cx: &'a mut Cx) -> BoxFuture<'a, Result<Output>> {
        Box::pin(async move { Ok(Output::Stream(i.stream()?)) })
    }
}

struct FakeDial;
impl Layer for FakeDial {
    fn ports(&self) -> Ports {
        Ports::SOURCE
    }
    fn call<'a>(&'a self, _i: Input, _cx: &'a mut Cx) -> BoxFuture<'a, Result<Output>> {
        Box::pin(async move { Ok(Output::Consumed) })
    }
}

struct Term;
impl Layer for Term {
    fn ports(&self) -> Ports {
        Ports::TERMINAL
    }
    fn call<'a>(&'a self, _i: Input, _cx: &'a mut Cx) -> BoxFuture<'a, Result<Output>> {
        Box::pin(async move { Ok(Output::Done) })
    }
}

/// Takes nothing, gives a stream: only valid as the very first layer.
struct TakesNothing;
impl Layer for TakesNothing {
    fn ports(&self) -> Ports {
        Ports {
            takes: Port::Nothing,
            gives: Port::Stream,
        }
    }
    fn call<'a>(&'a self, _i: Input, _cx: &'a mut Cx) -> BoxFuture<'a, Result<Output>> {
        Box::pin(async move { Ok(Output::Consumed) })
    }
}

struct BadTerm;
impl Layer for BadTerm {
    fn ports(&self) -> Ports {
        Ports {
            takes: Port::Nothing,
            gives: Port::Done,
        }
    }
    fn call<'a>(&'a self, _i: Input, _cx: &'a mut Cx) -> BoxFuture<'a, Result<Output>> {
        Box::pin(async move { Ok(Output::Done) })
    }
}

struct Secret;

static PROBED_TAGS: Mutex<Vec<String>> = Mutex::new(Vec::new());

/// WRAP probe: records which chain tags are registered at build time.
struct TagProbe;
impl Layer for TagProbe {
    fn ports(&self) -> Ports {
        Ports::WRAP
    }
    fn call<'a>(&'a self, i: Input, _cx: &'a mut Cx) -> BoxFuture<'a, Result<Output>> {
        Box::pin(async move { Ok(Output::Stream(i.stream()?)) })
    }
}

struct Needy;
impl Layer for Needy {
    fn ports(&self) -> Ports {
        Ports::WRAP
    }
    fn requires(&self) -> Vec<Key> {
        vec![key::<Secret>()]
    }
    fn call<'a>(&'a self, i: Input, _cx: &'a mut Cx) -> BoxFuture<'a, Result<Output>> {
        Box::pin(async move { Ok(Output::Stream(i.stream()?)) })
    }
}

/// Datagram head stage, Relay-style: reads the inbound datagram, dials the
/// runtime Once dialer and forwards the bytes with a marker.
struct DgramRelay;
impl Layer for DgramRelay {
    fn ports(&self) -> Ports {
        Ports::TERMINAL_DGRAM
    }
    fn requires(&self) -> Vec<Key> {
        vec![key::<Dialer>()]
    }
    fn call<'a>(&'a self, i: Input, cx: &'a mut Cx) -> BoxFuture<'a, Result<Output>> {
        Box::pin(async move {
            let mut up = i.datagram()?;
            let mut buf = vec![0u8; 1024];
            let mut rb = ReadBuf::new(&mut buf);
            poll_fn(|cx| Pin::new(&mut up).poll_recv(cx, &mut rb))
                .await
                .map_err(|e| anyhow::anyhow!("{e:#}"))?;
            let n = rb.filled().len();
            let dialer = cx
                .get::<Dialer>()
                .ok_or_else(|| anyhow::anyhow!("no Dialer in Cx"))?
                .clone();
            let mut d = dialer
                .dial_to_datagram(
                    cx,
                    Some(ConnectRequest {
                        addr: "stage-pipe".into(),
                        port: 0,
                    }),
                )
                .await?;
            let mut msg = b"relayed:".to_vec();
            msg.extend_from_slice(&buf[..n]);
            poll_fn(|cx| Pin::new(&mut d).poll_send(cx, &msg))
                .await
                .map_err(|e| anyhow::anyhow!("{e:#}"))?;
            Ok(Output::Done)
        })
    }
}

/// Datagram dial stage: answers one datagram with a fixed reply.
struct DgramEcho;
impl Layer for DgramEcho {
    fn ports(&self) -> Ports {
        Ports::TERMINAL_DGRAM
    }
    fn call<'a>(&'a self, i: Input, _cx: &'a mut Cx) -> BoxFuture<'a, Result<Output>> {
        Box::pin(async move {
            let mut up = i.datagram()?;
            let mut buf = vec![0u8; 64];
            let mut rb = ReadBuf::new(&mut buf);
            poll_fn(|cx| Pin::new(&mut up).poll_recv(cx, &mut rb))
                .await
                .map_err(|e| anyhow::anyhow!("{e:#}"))?;
            if rb.filled().is_empty() {
                return Ok(Output::Done);
            }
            poll_fn(|cx| Pin::new(&mut up).poll_send(cx, b"staged"))
                .await
                .map_err(|e| anyhow::anyhow!("{e:#}"))?;
            Ok(Output::Done)
        })
    }
}

/// Bridge layer: takes one datagram, emits it as a one-shot stream.
struct DgramToStream;
impl Layer for DgramToStream {
    fn ports(&self) -> Ports {
        Ports::DGRAM_STREAM
    }
    fn call<'a>(&'a self, i: Input, _cx: &'a mut Cx) -> BoxFuture<'a, Result<Output>> {
        Box::pin(async move {
            let mut up = i.datagram()?;
            let mut buf = vec![0u8; 65536];
            let mut rb = ReadBuf::new(&mut buf);
            poll_fn(|cx| Pin::new(&mut up).poll_recv(cx, &mut rb))
                .await
                .map_err(|e| anyhow::anyhow!("{e:#}"))?;
            let n = rb.filled().len();
            let (a, mut b) = tokio::io::duplex(1024);
            b.write_all(&buf[..n]).await?;
            b.shutdown().await?;
            Ok(Output::Stream(Box::pin(a)))
        })
    }
}

/// Stream terminal that dials out: dials via the runtime dialer and
/// records the reply. Bridge counterpart of DgramPipeTerm.
struct StreamPipeTerm;
impl Layer for StreamPipeTerm {
    fn ports(&self) -> Ports {
        Ports::TERMINAL
    }
    fn requires(&self) -> Vec<Key> {
        vec![key::<Dialer>()]
    }
    fn call<'a>(&'a self, i: Input, cx: &'a mut Cx) -> BoxFuture<'a, Result<Output>> {
        Box::pin(async move {
            let _up = i.stream()?;
            let dialer = cx
                .get::<Dialer>()
                .ok_or_else(|| anyhow::anyhow!("no Dialer in Cx"))?
                .clone();
            let mut w = dialer
                .dial_to(
                    cx,
                    Some(ConnectRequest {
                        addr: "example.com".into(),
                        port: 443,
                    }),
                )
                .await?;
            let mut buf = Vec::new();
            w.read_to_end(&mut buf).await?;
            DGRAM_LOG
                .lock()
                .unwrap()
                .push(format!("out-s|{}", String::from_utf8_lossy(&buf)));
            Ok(Output::Done)
        })
    }
}

fn b<L: Layer>(l: L) -> Result<Box<dyn Layer>> {
    Ok(Box::new(l))
}

struct OneShotDgram(Option<BoxedDatagram>);
impl IncomingDgram for OneShotDgram {
    fn accept(&mut self) -> BoxFuture<'_, Option<BoxedDatagram>> {
        Box::pin(async move { self.0.take() })
    }
}

/// Datagram listener: yields one "hello-dg" datagram, then ends.
struct DgramSrc;
impl Layer for DgramSrc {
    fn ports(&self) -> Ports {
        Ports::LISTENER_DGRAM
    }
    fn call<'a>(&'a self, _i: Input, _cx: &'a mut Cx) -> BoxFuture<'a, Result<Output>> {
        Box::pin(async move {
            let (mut a, b) = DatagramDuplex::new(8);
            poll_fn(|cx| Pin::new(&mut a).poll_send(cx, b"hello-dg"))
                .await
                .map_err(|e| anyhow::anyhow!("{e:#}"))?;
            Ok(Output::Datagrams(Box::new(OneShotDgram(Some(Box::pin(b))))))
        })
    }
}

/// Datagram terminal: reads one datagram and records it.
struct DgramTerm;
impl Layer for DgramTerm {
    fn ports(&self) -> Ports {
        Ports::TERMINAL_DGRAM
    }
    fn call<'a>(&'a self, i: Input, _cx: &'a mut Cx) -> BoxFuture<'a, Result<Output>> {
        Box::pin(async move {
            let mut s = i.datagram()?;
            let mut buf = vec![0u8; 65536];
            let mut rb = ReadBuf::new(&mut buf);
            poll_fn(|cx| Pin::new(&mut s).poll_recv(cx, &mut rb))
                .await
                .map_err(|e| anyhow::anyhow!("{e:#}"))?;
            let n = rb.filled().len();
            DGRAM_LOG
                .lock()
                .unwrap()
                .push(format!("in-dg|{}", String::from_utf8_lossy(&buf[..n])));
            Ok(Output::Done)
        })
    }
}

/// Datagram source for dialing: answers every dial with "dgram-reply".
struct DgramDial;
impl Layer for DgramDial {
    fn ports(&self) -> Ports {
        Ports::SOURCE_DGRAM
    }
    fn call<'a>(&'a self, _i: Input, _cx: &'a mut Cx) -> BoxFuture<'a, Result<Output>> {
        Box::pin(async move {
            let (a, mut b) = DatagramDuplex::new(8);
            tokio::spawn(async move {
                let _ = poll_fn(|cx| Pin::new(&mut b).poll_send(cx, b"dgram-reply")).await;
            });
            Ok(Output::Datagram(Box::pin(a)))
        })
    }
}

/// Datagram terminal that dials out: dials via the runtime dialer,
/// forwards one reply and records it.
struct DgramPipeTerm;
impl Layer for DgramPipeTerm {
    fn ports(&self) -> Ports {
        Ports::TERMINAL_DGRAM
    }
    fn requires(&self) -> Vec<Key> {
        vec![key::<Dialer>()]
    }
    fn call<'a>(&'a self, i: Input, cx: &'a mut Cx) -> BoxFuture<'a, Result<Output>> {
        Box::pin(async move {
            let _up = i.datagram()?;
            let dialer = cx
                .get::<Dialer>()
                .ok_or_else(|| anyhow::anyhow!("no Dialer in Cx"))?
                .clone();
            let mut w = dialer
                .dial_to_datagram(
                    cx,
                    Some(ConnectRequest {
                        addr: "example.com".into(),
                        port: 443,
                    }),
                )
                .await?;
            poll_fn(|cx| Pin::new(&mut w).poll_send(cx, b"ping"))
                .await
                .map_err(|e| anyhow::anyhow!("{e:#}"))?;
            let mut buf = vec![0u8; 64];
            let mut rb = ReadBuf::new(&mut buf);
            poll_fn(|cx| Pin::new(&mut w).poll_recv(cx, &mut rb))
                .await
                .map_err(|e| anyhow::anyhow!("{e:#}"))?;
            let n = rb.filled().len();
            DGRAM_LOG
                .lock()
                .unwrap()
                .push(format!("out-dg|{}", String::from_utf8_lossy(&buf[..n])));
            Ok(Output::Done)
        })
    }
}

fn reg() -> Registry {
    let mut r = Registry::new();
    r.add("src", |_, _| b(Src));
    r.add("wrap", |_, _| b(Wrap));
    r.add("fakedial", |_, _| b(FakeDial));
    r.add("term", |_, _| b(Term));
    r.add("takesnothing", |_, _| b(TakesNothing));
    r.add("badterm", |_, _| b(BadTerm));
    r.add("needy", |_, _| b(Needy));
    r.add("tagprobe", |_, bcx| {
        PROBED_TAGS
            .lock()
            .unwrap()
            .extend(bcx.chains.iter().map(|(tag, _conf)| tag.clone()));
        b(TagProbe)
    });
    r.add("dgramsrc", |_, _| b(DgramSrc));
    r.add("dgramterm", |_, _| b(DgramTerm));
    r.add("dgramdial", |_, _| b(DgramDial));
    r.add("dgrampipeterm", |_, _| b(DgramPipeTerm));
    r.add("dgramrelay", |_, _| b(DgramRelay));
    r.add("dgramecho", |_, _| b(DgramEcho));
    r.add("dgramtostream", |_, _| b(DgramToStream));
    r.add("streampipeterm", |_, _| b(StreamPipeTerm));
    r
}

fn layers_toml(kind: &str, layers: &[&str]) -> String {
    let mut s = String::new();
    for name in layers {
        s.push_str(&format!("[[chains.{kind}.layers]]\ntype = \"{name}\"\n"));
    }
    s
}

fn inbound_leg(layers: &[&str]) -> ChainConf {
    let toml = format!(
        "[[chains]]\nname = \"leg\"\n{}",
        layers_toml("inbound", layers)
    );
    AppConfig::parse(&toml)
        .unwrap()
        .chains
        .into_iter()
        .next()
        .unwrap()
}

fn outbound_leg(layers: &[&str]) -> ChainConf {
    let toml = format!(
        "[[chains]]\nname = \"leg\"\n{}",
        layers_toml("outbound", layers)
    );
    AppConfig::parse(&toml)
        .unwrap()
        .chains
        .into_iter()
        .next()
        .unwrap()
}

fn err(e: Result<Engine>) -> String {
    match e {
        Ok(_) => panic!("expected a build error"),
        Err(e) => format!("{e:#}"),
    }
}

fn bcx(side: Side) -> BuildCx {
    BuildCx {
        side,
        chains: Default::default(),
        reg: Default::default(),
    }
}

// --- inbound halves ------------------------------------------------------

#[test]
fn inbound_leg_from_source_builds() {
    let _g = lock_mu();
    Engine::build_leg(&inbound_leg(&["src", "term"]), &reg(), bcx).unwrap();
}

#[test]
fn inbound_leg_from_stream_builds() {
    let _g = lock_mu();
    // a leg continuing someone else's stream starts with takes = Stream
    Engine::build_leg(&inbound_leg(&["wrap", "term"]), &reg(), bcx).unwrap();
}

#[test]
fn inbound_leg_with_stage_builds() {
    let _g = lock_mu();
    Engine::build_leg(&inbound_leg(&["src", "term", "term"]), &reg(), bcx).unwrap();
}

#[test]
fn inbound_leg_terminal_must_take_a_stream() {
    let _g = lock_mu();
    let e = err(Engine::build_leg(
        &inbound_leg(&["src", "badterm"]),
        &reg(),
        bcx,
    ));
    assert!(e.contains("must take a stream"), "{e}");
}

#[test]
fn inbound_leg_bad_link_is_rejected() {
    let _g = lock_mu();
    // takesnothing can only be first; after src it breaks the stream feed
    let e = err(Engine::build_leg(
        &inbound_leg(&["src", "takesnothing", "term"]),
        &reg(),
        bcx,
    ));
    assert!(e.contains("takes"), "{e}");
}

#[test]
fn inbound_leg_stage_must_take_a_stream() {
    let _g = lock_mu();
    let e = err(Engine::build_leg(
        &inbound_leg(&["src", "badterm", "term"]),
        &reg(),
        bcx,
    ));
    assert!(e.contains("takes"), "{e}");
}

#[test]
fn inbound_leg_requires_are_reported() {
    let _g = lock_mu();
    // Needy requires Secret, nobody in the leg provides it: the leg now
    // builds and reports the unsatisfied key in its `requires` (the parent
    // layer that runs the leg substitutes it into its own requires).
    let eng = Engine::build_leg(&inbound_leg(&["needy", "term"]), &reg(), bcx).unwrap();
    match eng {
        Engine::InLeg { requires, .. } => {
            assert!(
                requires.contains(&key::<Secret>()),
                "requires should contain Secret, got {requires:?}"
            );
        }
        other => panic!("expected InLeg, got {:?}", other.kind()),
    }
}

// --- outbound halves -----------------------------------------------------

#[test]
fn outbound_leg_builds() {
    let _g = lock_mu();
    Engine::build_leg(&outbound_leg(&["fakedial", "term"]), &reg(), bcx).unwrap();
}

#[test]
fn outbound_leg_protos_must_be_contiguous() {
    let _g = lock_mu();
    let e = err(Engine::build_leg(
        &outbound_leg(&["term", "fakedial"]),
        &reg(),
        bcx,
    ));
    assert!(e.contains("contiguous"), "{e}");
}

#[test]
fn outbound_leg_bad_link_is_rejected() {
    let _g = lock_mu();
    let e = err(Engine::build_leg(
        &outbound_leg(&["wrap", "fakedial", "term"]),
        &reg(),
        bcx,
    ));
    assert!(e.contains("takes"), "{e}");
}

// --- halves through build_chains -----------------------------------------

fn main_conf() -> ChainConf {
    // tagprobe в main: при сборке main он видит bcx.chains (карту тегов).
    // Сами leg-цепочки при новом дизайне строятся лениво через built_*,
    // поэтому проба в них при build_chains никогда не выполнится.
    let toml = r#"
[[chains]]
name = "main"
[[chains.inbound.layers]]
type = "src"
[[chains.inbound.layers]]
type = "tagprobe"
[[chains.inbound.layers]]
type = "term"
[[chains.outbound.layers]]
type = "fakedial"
[[chains.outbound.layers]]
type = "term"
"#;
    AppConfig::parse(toml)
        .unwrap()
        .chains
        .into_iter()
        .next()
        .unwrap()
}

#[test]
fn tagged_inbound_half_lands_in_tag_map() {
    let _g = lock_mu();
    PROBED_TAGS.lock().unwrap().clear();
    let mut leg = inbound_leg(&["src", "term"]);
    leg.name = "worker".to_owned();
    leg.tag = Some("half-in".to_owned());
    let cfg = AppConfig {
        chains: vec![main_conf(), leg],
    };
    build_chains(&cfg, &reg()).unwrap();
    assert!(PROBED_TAGS.lock().unwrap().contains(&"half-in".to_owned()));
}

#[test]
fn tagged_outbound_half_lands_in_tag_map() {
    let _g = lock_mu();
    PROBED_TAGS.lock().unwrap().clear();
    let mut leg = outbound_leg(&["fakedial", "term"]);
    leg.name = "worker".to_owned();
    leg.tag = Some("half-out".to_owned());
    let cfg = AppConfig {
        chains: vec![main_conf(), leg],
    };
    build_chains(&cfg, &reg()).unwrap();
    assert!(PROBED_TAGS.lock().unwrap().contains(&"half-out".to_owned()));
}

// --- datagram halves -----------------------------------------------------

static DGRAM_LOG: Mutex<Vec<String>> = Mutex::new(Vec::new());

fn dgram_log() -> Vec<String> {
    DGRAM_LOG.lock().unwrap().clone()
}

async fn wait_for_dgram(needle: &str) {
    for _ in 0..200 {
        if dgram_log().iter().any(|l| l == needle) {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("timed out waiting for {needle:?}, got {:?}", dgram_log());
}

#[test]
fn inbound_datagram_leg_builds() {
    let _g = lock_mu();
    Engine::build_leg(&inbound_leg(&["dgramsrc", "dgramterm"]), &reg(), bcx).unwrap();
}

#[test]
fn inbound_datagram_leg_bad_link_is_rejected() {
    let _g = lock_mu();
    // stream wrap after a datagram source breaks the feed
    let e = err(Engine::build_leg(
        &inbound_leg(&["dgramsrc", "wrap", "dgramterm"]),
        &reg(),
        bcx,
    ));
    assert!(e.contains("takes"), "{e}");
}

#[test]
fn outbound_datagram_leg_builds() {
    let _g = lock_mu();
    Engine::build_leg(&outbound_leg(&["dgramdial", "dgrampipeterm"]), &reg(), bcx).unwrap();
}

#[tokio::test]
async fn inbound_datagram_leg_runs_end_to_end() {
    let eng = {
        let _g = lock_mu();
        Arc::new(Engine::build_leg(&inbound_leg(&["dgramsrc", "dgramterm"]), &reg(), bcx).unwrap())
    };
    eng.run(Input::None, &Cx::default()).await.unwrap();
    wait_for_dgram("in-dg|hello-dg").await;
}

#[tokio::test]
async fn inbound_datagram_leg_with_stage_runs() {
    let eng = {
        let _g = lock_mu();
        Arc::new(
            Engine::build_leg(
                &inbound_leg(&["dgramsrc", "dgramrelay", "dgramterm"]),
                &reg(),
                bcx,
            )
            .unwrap(),
        )
    };
    eng.run(Input::None, &Cx::default()).await.unwrap();
    wait_for_dgram("in-dg|relayed:hello-dg").await;
}

fn dummy_datagram() -> Input {
    let (a, _b) = DatagramDuplex::new(8);
    Input::Datagram(Box::pin(a))
}

#[tokio::test]
async fn outbound_datagram_leg_dials_through_own_dialer() {
    let eng = {
        let _g = lock_mu();
        Arc::new(
            Engine::build_leg(&outbound_leg(&["dgramdial", "dgrampipeterm"]), &reg(), bcx).unwrap(),
        )
    };
    eng.run(dummy_datagram(), &Cx::default()).await.unwrap();
    wait_for_dgram("out-dg|dgram-reply").await;
}

#[tokio::test]
async fn outbound_datagram_leg_with_dial_stage_runs() {
    let eng = {
        let _g = lock_mu();
        // terminal is the LAST proto, stages are the rest
        Arc::new(
            Engine::build_leg(
                &outbound_leg(&["dgramdial", "dgramecho", "dgrampipeterm"]),
                &reg(),
                bcx,
            )
            .unwrap(),
        )
    };
    eng.run(dummy_datagram(), &Cx::default()).await.unwrap();
    wait_for_dgram("out-dg|staged").await;
}

#[tokio::test]
async fn outbound_datagram_leg_stream_stage_fails_loudly() {
    let eng = {
        let _g = lock_mu();
        // 'term' takes a stream: wrapped as a stream Stage, but the datagram
        // terminal dials with dial_to_datagram.
        Arc::new(
            Engine::build_leg(
                &outbound_leg(&["dgramdial", "term", "dgrampipeterm"]),
                &reg(),
                bcx,
            )
            .unwrap(),
        )
    };
    let err = eng
        .run(dummy_datagram(), &Cx::default())
        .await
        .expect_err("stream stage in a datagram dial chain must fail");
    let msg = format!("{err:#}");
    assert!(msg.contains("use dial_to"), "{msg}");
}

fn dummy_stream() -> Input {
    let (a, _b) = tokio::io::duplex(64);
    Input::Stream(Box::pin(a))
}

/// Datagram stage over a stream (tcp-like) dialer, driven via
/// dial_to_datagram: the whole tree works end to end.
#[tokio::test]
async fn outbound_leg_dgram_stage_over_stream_dialer() {
    let eng = {
        let _g = lock_mu();
        // terminal is the LAST proto, stages are the rest
        Arc::new(
            Engine::build_leg(
                &outbound_leg(&["fakedial", "dgramecho", "dgrampipeterm"]),
                &reg(),
                bcx,
            )
            .unwrap(),
        )
    };
    eng.run(dummy_datagram(), &Cx::default()).await.unwrap();
    wait_for_dgram("out-dg|staged").await;
}

/// Same tree driven the wrong way: a stream terminal dialing through a
/// datagram stage must fail loudly with guidance, not misdial.
#[tokio::test]
async fn dial_to_on_dgram_stage_fails_loudly() {
    let eng = {
        let _g = lock_mu();
        Arc::new(
            Engine::build_leg(
                &outbound_leg(&["fakedial", "dgramecho", "streampipeterm"]),
                &reg(),
                bcx,
            )
            .unwrap(),
        )
    };
    let err = eng
        .run(dummy_stream(), &Cx::default())
        .await
        .expect_err("dial_to on a datagram stage must fail");
    let msg = format!("{err:#}");
    assert!(msg.contains("use dial_to_datagram"), "{msg}");
}

/// Bridge layer inside a dial chain: datagram in the middle, stream out.
#[tokio::test]
async fn outbound_leg_dgram_to_stream_bridge_runs() {
    let eng = {
        let _g = lock_mu();
        Arc::new(
            Engine::build_leg(
                &outbound_leg(&["dgramdial", "dgramtostream", "streampipeterm"]),
                &reg(),
                bcx,
            )
            .unwrap(),
        )
    };
    eng.run(dummy_stream(), &Cx::default()).await.unwrap();
    wait_for_dgram("out-s|dgram-reply").await;
}
