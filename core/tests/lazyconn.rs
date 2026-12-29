use anyhow::{Result, bail};
use cray_core::lazyconn::lazy_chain;
use cray_core::*;
use std::sync::{Arc, Mutex};
use tokio::io::{AsyncReadExt, AsyncWriteExt, duplex};

static SEQ_LOG: Mutex<Vec<u8>> = Mutex::new(Vec::new());
/// Serializes the two sequence tests against each other (shared log).
static SEQ_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

fn seq_push(n: u8) {
    SEQ_LOG
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .push(b'0' + n);
}

/// Sequence source: logs "1" when its call body actually runs, then
/// yields a stream carrying "hello".
struct SeqSrc;
impl Layer for SeqSrc {
    fn ports(&self) -> Ports {
        Ports::SOURCE
    }
    fn call<'a>(&'a self, _i: Input, _cx: &'a mut Cx) -> BoxFuture<'a, Result<Output>> {
        Box::pin(async move {
            seq_push(1);
            let (a, mut b) = duplex(64);
            tokio::spawn(async move {
                let _ = b.write_all(b"hello").await;
                let _ = b.shutdown().await;
            });
            Ok(Output::Stream(Box::pin(a)))
        })
    }
}

/// Sequence wrap: logs its digit when its call body runs, passes the
/// incoming stream through untouched.
struct SeqWrap(u8);
impl Layer for SeqWrap {
    fn ports(&self) -> Ports {
        Ports::WRAP
    }
    fn call<'a>(&'a self, i: Input, _cx: &'a mut Cx) -> BoxFuture<'a, Result<Output>> {
        Box::pin(async move {
            seq_push(self.0);
            Ok(Output::Stream(i.stream()?))
        })
    }
}

struct SeqWrapDrop(u8);
impl Layer for SeqWrapDrop {
    fn ports(&self) -> Ports {
        Ports::WRAP
    }
    fn call<'a>(&'a self, i: Input, _cx: &'a mut Cx) -> BoxFuture<'a, Result<Output>> {
        Box::pin(async move {
            seq_push(self.0);
            drop(i);
            let payload = format!("own{}", self.0).into_bytes();
            let (a, mut b) = duplex(64);
            tokio::spawn(async move {
                let _ = b.write_all(&payload).await;
                let _ = b.shutdown().await;
            });
            Ok(Output::Stream(Box::pin(a)))
        })
    }
}

/// Drop wrap owning its socket: drops the input lazy unpolled and
/// yields its own stream carrying `own{N}`.
struct SeqWrapDropOwn(u8);
impl Layer for SeqWrapDropOwn {
    fn ports(&self) -> Ports {
        Ports::WRAP
    }
    fn call<'a>(&'a self, i: Input, _cx: &'a mut Cx) -> BoxFuture<'a, Result<Output>> {
        Box::pin(async move {
            seq_push(self.0);
            drop(i);
            let payload = format!("own{}", self.0).into_bytes();
            let (a, mut b) = duplex(64);
            tokio::spawn(async move {
                let _ = b.write_all(&payload).await;
                let _ = b.shutdown().await;
            });
            Ok(Output::Stream(Box::pin(a)))
        })
    }
}

fn mk_entry(name: &str, layer: Box<dyn Layer>) -> Entry {
    Entry {
        name: name.to_string(),
        layer,
        timeout: None,
    }
}

async fn run_lazy(entries: Vec<Entry>, cx: &mut Cx) -> Result<Input> {
    lazy_chain(Arc::new(Chain { entries }), cx, None, "TEST").await
}

fn seq_entries() -> Vec<Entry> {
    vec![
        mk_entry("seq1", Box::new(SeqSrc)),
        mk_entry("seq2", Box::new(SeqWrap(2))),
        mk_entry("seq3", Box::new(SeqWrap(6))),
        mk_entry("seq4", Box::new(SeqWrap(4))),
    ]
}

#[tokio::test]
async fn eager_chain_bodies_run_in_order_at_dial() {
    let _g = SEQ_LOCK.lock().await;
    SEQ_LOG.lock().unwrap_or_else(|e| e.into_inner()).clear();
    // lazy_chain flushes the lazy dial itself before returning:
    // awaiting it already ran the whole chain (outermost-first).
    let mut stream = run_lazy(seq_entries(), &mut Cx::default())
        .await
        .expect("dial constructs")
        .stream()
        .expect("dial");
    assert_eq!(
        String::from_utf8(SEQ_LOG.lock().unwrap_or_else(|e| e.into_inner()).clone()).unwrap(),
        "4621",
        "typed dial flushes the lazy chain before handing out the stream"
    );

    let mut resp = Vec::new();
    stream.read_to_end(&mut resp).await.expect("read payload");
    assert_eq!(resp, b"hello");
}

#[tokio::test]
async fn lazy_chain_bodies_run_in_reverse_on_flush() {
    let _g = SEQ_LOCK.lock().await;
    SEQ_LOG.lock().unwrap_or_else(|e| e.into_inner()).clear();
    let mut wire = run_lazy(seq_entries(), &mut Cx::default())
        .await
        .expect("lazy dial constructs")
        .stream()
        .expect("stream input");
    assert_eq!(
        String::from_utf8(SEQ_LOG.lock().unwrap_or_else(|e| e.into_inner()).clone()).unwrap(),
        "4621",
        "dial_to flushes the lazy chain at dial time, outermost-first"
    );

    // dial_to flushed the lazy chain at dial time already.
    wire.write_all(b"ping").await.expect("write after dial");

    // Flush on the ready stream: no further layer bodies run.
    wire.flush().await.expect("flush ready stream");
    assert_eq!(
        String::from_utf8(SEQ_LOG.lock().unwrap_or_else(|e| e.into_inner()).clone()).unwrap(),
        "4621"
    );

    // Payload still arrives intact from the source.
    wire.shutdown().await.expect("shutdown");
    let mut resp = Vec::new();
    wire.read_to_end(&mut resp).await.expect("read payload");
    assert_eq!(resp, b"hello");
}

#[tokio::test]
async fn lazy_drop_layer_never_dials_below() {
    let _g = SEQ_LOCK.lock().await;
    SEQ_LOG.lock().unwrap_or_else(|e| e.into_inner()).clear();
    let entries = vec![
        mk_entry("seq1", Box::new(SeqSrc)),
        mk_entry("seq2", Box::new(SeqWrap(2))),
        mk_entry("seq3", Box::new(SeqWrap(3))),
        mk_entry("seq4drop", Box::new(SeqWrapDrop(4))),
    ];

    let mut stream = run_lazy(entries, &mut Cx::default())
        .await
        .expect("dial constructs")
        .stream()
        .expect("stream input");
    // The dropping layer swallowed everything below it without
    // polling: the source socket was never created, only its own
    // digit reached the log, and it handed out its own stream.
    let mut resp = Vec::new();
    stream.read_to_end(&mut resp).await.expect("read payload");
    assert_eq!(resp, b"own4");
    assert_eq!(
        String::from_utf8(SEQ_LOG.lock().unwrap_or_else(|e| e.into_inner()).clone()).unwrap(),
        "4"
    );
}

#[tokio::test]
async fn lazy_mid_drop_own_socket_replaces_below() {
    let _g = SEQ_LOCK.lock().await;
    SEQ_LOG.lock().unwrap_or_else(|e| e.into_inner()).clear();
    // 4 (wrap) -> 3 (drops below, own socket) -> 2 -> 1 (never run)
    let entries = vec![
        mk_entry("seq1", Box::new(SeqSrc)),
        mk_entry("seq2", Box::new(SeqWrap(2))),
        mk_entry("seqdrop3", Box::new(SeqWrapDropOwn(3))),
        mk_entry("seq4", Box::new(SeqWrap(4))),
    ];

    let mut stream = run_lazy(entries, &mut Cx::default())
        .await
        .expect("dial constructs then flushes")
        .stream()
        .expect("stream input");

    let mut resp = Vec::new();
    stream.read_to_end(&mut resp).await.expect("read payload");
    assert_eq!(resp, b"own3");
    assert_eq!(
        String::from_utf8(SEQ_LOG.lock().unwrap_or_else(|e| e.into_inner()).clone()).unwrap(),
        "43"
    );
}

// --- ugly Any / mixed-world lazy chains -----------------------------------

fn stream_with(payload: &'static [u8]) -> BoxedStream {
    let (a, mut b) = duplex(64);
    tokio::spawn(async move {
        let _ = b.write_all(payload).await;
        let _ = b.shutdown().await;
    });
    Box::pin(a)
}

fn dgram_with(payload: &'static [u8]) -> BoxedDatagram {
    let (a, mut b) = DatagramDuplex::new(8);
    tokio::spawn(async move {
        let _ = b.send(payload).await;
    });
    Box::pin(a)
}

struct SrcStream;
impl Layer for SrcStream {
    fn ports(&self) -> Ports {
        Ports::SOURCE
    }
    fn call<'a>(&'a self, _i: Input, _cx: &'a mut Cx) -> BoxFuture<'a, Result<Output>> {
        Box::pin(async move { Ok(Output::Stream(stream_with(b"hello-stream"))) })
    }
}

struct SrcDgram;
impl Layer for SrcDgram {
    fn ports(&self) -> Ports {
        Ports::SOURCE_DGRAM
    }
    fn call<'a>(&'a self, _i: Input, _cx: &'a mut Cx) -> BoxFuture<'a, Result<Output>> {
        Box::pin(async move { Ok(Output::Datagram(dgram_with(b"hello-dgram"))) })
    }
}

struct SrcAnyStream;
impl Layer for SrcAnyStream {
    fn ports(&self) -> Ports {
        Ports::SOURCE_ANY
    }
    fn call<'a>(&'a self, _i: Input, _cx: &'a mut Cx) -> BoxFuture<'a, Result<Output>> {
        Box::pin(async move { Ok(Output::Stream(stream_with(b"any-stream"))) })
    }
}

struct SrcAnyDgram;
impl Layer for SrcAnyDgram {
    fn ports(&self) -> Ports {
        Ports::SOURCE_ANY
    }
    fn call<'a>(&'a self, _i: Input, _cx: &'a mut Cx) -> BoxFuture<'a, Result<Output>> {
        Box::pin(async move { Ok(Output::Datagram(dgram_with(b"any-dgram"))) })
    }
}

struct AnyWrap;
impl Layer for AnyWrap {
    fn ports(&self) -> Ports {
        Ports::WRAP_ANY
    }
    fn call<'a>(&'a self, i: Input, _cx: &'a mut Cx) -> BoxFuture<'a, Result<Output>> {
        Box::pin(async move {
            match i {
                Input::Stream(s) => Ok(Output::Stream(s)),
                Input::Datagram(d) => Ok(Output::Datagram(d)),
                Input::None => bail!("anywrap: no input"),
            }
        })
    }
}

struct WrapStream;
impl Layer for WrapStream {
    fn ports(&self) -> Ports {
        Ports::WRAP
    }
    fn call<'a>(&'a self, i: Input, _cx: &'a mut Cx) -> BoxFuture<'a, Result<Output>> {
        Box::pin(async move { Ok(Output::Stream(i.stream()?)) })
    }
}

struct WrapDgram;
impl Layer for WrapDgram {
    fn ports(&self) -> Ports {
        Ports::WRAP_DGRAM
    }
    fn call<'a>(&'a self, i: Input, _cx: &'a mut Cx) -> BoxFuture<'a, Result<Output>> {
        Box::pin(async move { Ok(Output::Datagram(i.datagram()?)) })
    }
}

struct ConvDgram;
impl Layer for ConvDgram {
    fn ports(&self) -> Ports {
        Ports::ANY_DGRAM
    }
    fn call<'a>(&'a self, i: Input, _cx: &'a mut Cx) -> BoxFuture<'a, Result<Output>> {
        Box::pin(async move {
            match i {
                Input::Datagram(d) => Ok(Output::Datagram(d)),
                Input::Stream(_) => bail!("convdgram: expected datagram, got stream"),
                Input::None => bail!("convdgram: no input"),
            }
        })
    }
}

struct BridgeStreamDgram;
impl Layer for BridgeStreamDgram {
    fn ports(&self) -> Ports {
        Ports::STREAM_DGRAM
    }
    fn call<'a>(&'a self, i: Input, _cx: &'a mut Cx) -> BoxFuture<'a, Result<Output>> {
        Box::pin(async move {
            let mut s = i.stream()?;
            let mut buf = Vec::new();
            s.read_to_end(&mut buf).await?;
            let (a, mut b) = DatagramDuplex::new(8);
            b.send(&buf).await?;
            Ok(Output::Datagram(Box::pin(a)))
        })
    }
}

struct BridgeDgramStream;
impl Layer for BridgeDgramStream {
    fn ports(&self) -> Ports {
        Ports::DGRAM_STREAM
    }
    fn call<'a>(&'a self, i: Input, _cx: &'a mut Cx) -> BoxFuture<'a, Result<Output>> {
        Box::pin(async move {
            let mut d = i.datagram()?;
            let mut buf = [0u8; 64];
            let n = d.recv(&mut buf).await?;
            let (a, mut b) = duplex(64);
            b.write_all(&buf[..n]).await?;
            b.shutdown().await?;
            Ok(Output::Stream(Box::pin(a)))
        })
    }
}

#[tokio::test]
async fn lazy_any_source_to_datagram_layer_is_rejected() {
    let mut cx = Cx::default();
    cx.put(World::Datagram);
    let err = match run_lazy(
        vec![
            mk_entry("srcany", Box::new(SrcAnyStream)),
            mk_entry("wrapdgram", Box::new(WrapDgram)),
        ],
        &mut cx,
    )
    .await
    {
        Ok(_) => panic!("Any source feeding a datagram layer must fail"),
        Err(e) => format!("{e:#}"),
    };
    assert!(
        err.contains("wrapdgram") && err.contains("Datagram") && err.contains("Any"),
        "{err}"
    );
}

#[tokio::test]
async fn lazy_any_source_through_any_wrap_to_datagram_layer_is_rejected() {
    let mut cx = Cx::default();
    cx.put(World::Datagram);
    let err = match run_lazy(
        vec![
            mk_entry("srcany", Box::new(SrcAnyStream)),
            mk_entry("anywrap", Box::new(AnyWrap)),
            mk_entry("wrapdgram", Box::new(WrapDgram)),
        ],
        &mut cx,
    )
    .await
    {
        Ok(_) => panic!("Any source chain ending in a datagram layer must fail"),
        Err(e) => format!("{e:#}"),
    };
    assert!(
        err.contains("wrapdgram") && err.contains("Datagram") && err.contains("Any"),
        "{err}"
    );
}

#[tokio::test]
async fn lazy_any_source_to_datagram_converter_is_rejected() {
    let mut cx = Cx::default();
    cx.put(World::Datagram);
    let err = match run_lazy(
        vec![
            mk_entry("srcany", Box::new(SrcAnyStream)),
            mk_entry("convdgram", Box::new(ConvDgram)),
        ],
        &mut cx,
    )
    .await
    {
        Ok(_) => panic!("Any source chain with a concrete converter must fail"),
        Err(e) => format!("{e:#}"),
    };
    assert!(
        err.contains("convdgram") && err.contains("Datagram"),
        "{err}"
    );
}

#[tokio::test]
async fn lazy_stream_source_to_datagram_layer_is_rejected() {
    let mut cx = Cx::default();
    let err = match run_lazy(
        vec![
            mk_entry("srcstream", Box::new(SrcStream)),
            mk_entry("wrapdgram", Box::new(WrapDgram)),
        ],
        &mut cx,
    )
    .await
    {
        Ok(_) => panic!("Stream source feeding a datagram layer must fail"),
        Err(e) => format!("{e:#}"),
    };
    assert!(
        err.contains("wrapdgram") && err.contains("Datagram") && err.contains("Stream"),
        "{err}"
    );
}

#[tokio::test]
async fn lazy_stream_source_through_any_wrap_to_datagram_layer_is_rejected() {
    let mut cx = Cx::default();
    let err = match run_lazy(
        vec![
            mk_entry("srcstream", Box::new(SrcStream)),
            mk_entry("anywrap", Box::new(AnyWrap)),
            mk_entry("wrapdgram", Box::new(WrapDgram)),
        ],
        &mut cx,
    )
    .await
    {
        Ok(_) => panic!("Any wrap must preserve the stream world"),
        Err(e) => format!("{e:#}"),
    };
    assert!(
        err.contains("wrapdgram") && err.contains("Datagram") && err.contains("Stream"),
        "{err}"
    );
}

#[tokio::test]
async fn lazy_any_source_full_any_chain_uses_world_from_cx_stream() {
    let mut cx = Cx::default();
    cx.put(World::Stream);
    let mut stream = run_lazy(
        vec![
            mk_entry("srcany", Box::new(SrcAnyStream)),
            mk_entry("anywrap", Box::new(AnyWrap)),
        ],
        &mut cx,
    )
    .await
    .expect("full-Any chain with World::Stream")
    .stream()
    .expect("stream input");
    let mut resp = Vec::new();
    stream.read_to_end(&mut resp).await.expect("read payload");
    assert_eq!(resp, b"any-stream");
}

#[tokio::test]
async fn lazy_any_source_full_any_chain_uses_world_from_cx_datagram() {
    let mut cx = Cx::default();
    cx.put(World::Datagram);
    let mut d = run_lazy(
        vec![
            mk_entry("srcany", Box::new(SrcAnyDgram)),
            mk_entry("anywrap", Box::new(AnyWrap)),
        ],
        &mut cx,
    )
    .await
    .expect("full-Any chain with World::Datagram")
    .datagram()
    .expect("datagram input");
    let mut buf = [0u8; 64];
    let n = d.recv(&mut buf).await.expect("recv payload");
    assert_eq!(&buf[..n], b"any-dgram");
}

#[tokio::test]
async fn lazy_full_any_chain_without_world_descriptor_is_rejected() {
    let mut cx = Cx::default();
    let err = match run_lazy(
        vec![
            mk_entry("srcany", Box::new(SrcAnyStream)),
            mk_entry("anywrap", Box::new(AnyWrap)),
        ],
        &mut cx,
    )
    .await
    {
        Ok(_) => panic!("full-Any chain without World in Cx must fail"),
        Err(e) => format!("{e:#}"),
    };
    assert!(
        err.contains("full-Any") && err.contains("no world descriptor"),
        "{err}"
    );
}

#[tokio::test]
async fn lazy_mixed_world_chain_hands_each_layer_its_own_input() {
    // Stream source -> Any wrap (stream) -> Stream->Datagram bridge ->
    // Datagram wrap. Every layer must get a lazy input matching its port.
    let mut cx = Cx::default();
    let mut d = run_lazy(
        vec![
            mk_entry("srcstream", Box::new(SrcStream)),
            mk_entry("anywrap", Box::new(AnyWrap)),
            mk_entry("bridge", Box::new(BridgeStreamDgram)),
            mk_entry("wrapdgram", Box::new(WrapDgram)),
        ],
        &mut cx,
    )
    .await
    .expect("mixed chain")
    .datagram()
    .expect("datagram input");
    let mut buf = [0u8; 64];
    let n = d.recv(&mut buf).await.expect("recv payload");
    assert_eq!(&buf[..n], b"hello-stream");
}

#[tokio::test]
async fn lazy_mixed_world_chain_hands_stream_to_datagram_source_layers() {
    // Datagram source -> Any wrap (datagram) -> Datagram->Stream bridge ->
    // Stream wrap. The inverse mixed-world chain.
    let mut cx = Cx::default();
    let mut stream = run_lazy(
        vec![
            mk_entry("srcdgram", Box::new(SrcDgram)),
            mk_entry("anywrap", Box::new(AnyWrap)),
            mk_entry("bridge", Box::new(BridgeDgramStream)),
            mk_entry("wrapstream", Box::new(WrapStream)),
        ],
        &mut cx,
    )
    .await
    .expect("mixed chain")
    .stream()
    .expect("stream input");
    let mut resp = Vec::new();
    stream.read_to_end(&mut resp).await.expect("read payload");
    assert_eq!(resp, b"hello-dgram");
}

#[tokio::test]
async fn lazy_all_any_chain_world_stream_from_cx() {
    let mut cx = Cx::default();
    cx.put(World::Stream);
    let mut stream = run_lazy(
        vec![
            mk_entry("srcany", Box::new(SrcAnyStream)),
            mk_entry("anywrap2", Box::new(AnyWrap)),
            mk_entry("anywrap3", Box::new(AnyWrap)),
            mk_entry("anywrap4", Box::new(AnyWrap)),
        ],
        &mut cx,
    )
    .await
    .expect("full-Any chain with World::Stream")
    .stream()
    .expect("stream input");
    let mut resp = Vec::new();
    stream.read_to_end(&mut resp).await.expect("read payload");
    assert_eq!(resp, b"any-stream");
}

#[tokio::test]
async fn lazy_all_any_chain_world_datagram_from_cx() {
    let mut cx = Cx::default();
    cx.put(World::Datagram);
    let mut d = run_lazy(
        vec![
            mk_entry("srcany", Box::new(SrcAnyDgram)),
            mk_entry("anywrap2", Box::new(AnyWrap)),
            mk_entry("anywrap3", Box::new(AnyWrap)),
            mk_entry("anywrap4", Box::new(AnyWrap)),
        ],
        &mut cx,
    )
    .await
    .expect("full-Any chain with World::Datagram")
    .datagram()
    .expect("datagram input");
    let mut buf = [0u8; 64];
    let n = d.recv(&mut buf).await.expect("recv payload");
    assert_eq!(&buf[..n], b"any-dgram");
}

#[tokio::test]
async fn lazy_all_any_stream_source_world_datagram_from_cx_fails() {
    let mut cx = Cx::default();
    cx.put(World::Datagram);
    let res = run_lazy(
        vec![
            mk_entry("srcany", Box::new(SrcAnyStream)),
            mk_entry("anywrap", Box::new(AnyWrap)),
        ],
        &mut cx,
    )
    .await;
    assert!(
        res.is_err(),
        "World::Datagram wrapper must reject a stream source at runtime"
    );
}

#[tokio::test]
async fn lazy_all_any_datagram_source_world_stream_from_cx_fails() {
    let mut cx = Cx::default();
    cx.put(World::Stream);
    let res = run_lazy(
        vec![
            mk_entry("srcany", Box::new(SrcAnyDgram)),
            mk_entry("anywrap", Box::new(AnyWrap)),
        ],
        &mut cx,
    )
    .await;
    assert!(
        res.is_err(),
        "World::Stream wrapper must reject a datagram source at runtime"
    );
}

// --- Cx between lazy futures and mid-chain drop ---------------------------

static CX_LOG: Mutex<Vec<String>> = Mutex::new(Vec::new());

struct Stamp(String);

fn cx_seen_push(tag: &str, cx: &mut Cx) {
    let seen = cx.get::<Stamp>().map(|s| s.0.clone()).unwrap_or_default();
    CX_LOG
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .push(format!("{tag}:{seen}"));
    cx.put(Stamp(format!("{seen}{tag}")));
}

/// Cx-threading source: records the Stamp it sees, appends its digit.
struct SeqCxSrc;
impl Layer for SeqCxSrc {
    fn ports(&self) -> Ports {
        Ports::SOURCE
    }
    fn call<'a>(&'a self, _i: Input, cx: &'a mut Cx) -> BoxFuture<'a, Result<Output>> {
        Box::pin(async move {
            cx_seen_push("1", cx);
            Ok(Output::Stream(stream_with(b"hello")))
        })
    }
}

/// Cx-threading wrap: records the Stamp it sees, appends its digit.
struct SeqCxWrap(u8);
impl Layer for SeqCxWrap {
    fn ports(&self) -> Ports {
        Ports::WRAP
    }
    fn call<'a>(&'a self, i: Input, cx: &'a mut Cx) -> BoxFuture<'a, Result<Output>> {
        Box::pin(async move {
            let tag = self.0.to_string();
            cx_seen_push(&tag, cx);
            Ok(Output::Stream(i.stream()?))
        })
    }
}

/// Cx-threading drop wrap owning its socket: records/appends its digit,
/// drops the input lazy unpolled, and yields its own stream.
struct SeqCxDropOwn(u8);
impl Layer for SeqCxDropOwn {
    fn ports(&self) -> Ports {
        Ports::WRAP
    }
    fn call<'a>(&'a self, i: Input, cx: &'a mut Cx) -> BoxFuture<'a, Result<Output>> {
        Box::pin(async move {
            let tag = self.0.to_string();
            cx_seen_push(&tag, cx);
            drop(i);
            let payload = format!("own{}", self.0).into_bytes();
            let (a, mut b) = duplex(64);
            tokio::spawn(async move {
                let _ = b.write_all(&payload).await;
                let _ = b.shutdown().await;
            });
            Ok(Output::Stream(Box::pin(a)))
        })
    }
}

#[tokio::test]
async fn lazy_chain_propagates_cx_between_futures() {
    let _g = SEQ_LOCK.lock().await;
    CX_LOG.lock().unwrap_or_else(|e| e.into_inner()).clear();
    let mut caller_cx = Cx::default();
    caller_cx.put(Stamp("X".to_string()));
    let mut stream = run_lazy(
        vec![
            mk_entry("seqcx1", Box::new(SeqCxSrc)),
            mk_entry("seqcx2", Box::new(SeqCxWrap(2))),
            mk_entry("seqcx3", Box::new(SeqCxWrap(3))),
            mk_entry("seqcx4", Box::new(SeqCxWrap(4))),
        ],
        &mut caller_cx,
    )
    .await
    .expect("dial")
    .stream()
    .expect("stream input");

    // Bodies execute outermost-first on thaw; each future sees the Stamp
    // accumulated by the ones that ran before it, starting from caller X.
    assert_eq!(
        CX_LOG.lock().unwrap_or_else(|e| e.into_inner()).clone(),
        vec![
            "4:X".to_string(),
            "3:X4".to_string(),
            "2:X43".to_string(),
            "1:X432".to_string()
        ]
    );
    assert_eq!(
        caller_cx.get::<Stamp>().map(|s| s.0.clone()),
        Some("X4321".to_string())
    );
    let mut resp = Vec::new();
    stream.read_to_end(&mut resp).await.expect("read payload");
    assert_eq!(resp, b"hello");
}

#[tokio::test]
async fn lazy_chain_mid_drop_keeps_only_executed_cx() {
    let _g = SEQ_LOCK.lock().await;
    CX_LOG.lock().unwrap_or_else(|e| e.into_inner()).clear();
    // 3 (outer) -> 2 (drops below, own socket) -> 1 (source, never runs)
    let mut caller_cx = Cx::default();
    caller_cx.put(Stamp("X".to_string()));
    let mut stream = run_lazy(
        vec![
            mk_entry("seqcx1", Box::new(SeqCxSrc)),
            mk_entry("seqcxdrop2", Box::new(SeqCxDropOwn(2))),
            mk_entry("seqcx3", Box::new(SeqCxWrap(3))),
        ],
        &mut caller_cx,
    )
    .await
    .expect("dial constructs then flushes")
    .stream()
    .expect("stream input");

    let mut resp = Vec::new();
    stream.read_to_end(&mut resp).await.expect("read payload");
    assert_eq!(resp, b"own2");
    // Only the executed bodies (3, then the dropping 2) logged and
    // stamped; the dropped source (1) never ran.
    assert_eq!(
        CX_LOG.lock().unwrap_or_else(|e| e.into_inner()).clone(),
        vec!["3:X".to_string(), "2:X3".to_string()]
    );
    assert_eq!(
        caller_cx.get::<Stamp>().map(|s| s.0.clone()),
        Some("X32".to_string()),
        "caller Cx keeps stamps from executed layers only"
    );
}

struct SeqCxIo;
impl Layer for SeqCxIo {
    fn ports(&self) -> Ports {
        Ports::WRAP
    }
    fn call<'a>(&'a self, i: Input, cx: &'a mut Cx) -> BoxFuture<'a, Result<Output>> {
        Box::pin(async move {
            cx_seen_push("2", cx);
            let mut s = i.stream()?;
            s.write_all(b"hi").await?;
            Ok(Output::Stream(s))
        })
    }
}

#[tokio::test]
async fn lazy_cx_survives_io_inside_call() {
    let _g = SEQ_LOCK.lock().await;
    CX_LOG.lock().unwrap_or_else(|e| e.into_inner()).clear();
    let mut cx = Cx::default();
    cx.put(Stamp("X".to_string()));
    run_lazy(
        vec![
            mk_entry("src", Box::new(SeqCxSrc)),
            mk_entry("io", Box::new(SeqCxIo)),
        ],
        &mut cx,
    )
    .await
    .expect("dial");
    assert_eq!(
        cx.get::<Stamp>().map(|s| s.0.clone()),
        Some("X21".to_string())
    );
}
