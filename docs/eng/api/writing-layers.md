# Writing Layers

Layers are the building blocks of Cray. Each layer does one thing: accepts a
connection, transforms a stream, or implements a protocol. Layers are
composable — the engine chains them based on your config, and validates the
chain when the program starts.

This page walks through the layer contract, a complete small layer, Ports,
`Cx`, timeouts, logging and testing. For the poll-level details of
`AsyncRead`/`AsyncWrite` wrappers, see [stream-wrappers.md](stream-wrappers.md).

[Читать на русском ->](../../ru/api/writing-layers.md)

> **Stability:** the engine API is not frozen yet. This guide documents
> the current contract — code and tests are the source of truth and may
> move ahead of this page; expect signatures and validation rules to
> change while the API settles.

## The layer contract

Every layer implements the `Layer` trait in `core/src/api.rs`:

| Method | Purpose | Default |
|--------|---------|---------|
| `ports()` | What the layer takes and gives; the engine validates chain order with it | required |
| `requires()` | `Cx` keys the layer needs from earlier layers | empty |
| `provides()` | `Cx` keys the layer puts for other layers | empty |
| `default_timeout()` | Timeout for `call()` when the config is silent | `None` |
| `call()` | The main logic: consume `Input`, return `Output` | required |

`Input` is one of `Input::None` (nothing yet — this is what a source layer
receives), `Input::Stream(BoxedStream)`, or `Input::Datagram(BoxedDatagram)`
(one datagram packet; `input.stream()?` / `input.datagram()?` unwrap the
matching variant and error clearly on a mismatch). `Output` mirrors that:
`Stream` / `Datagram` (one item to hand to the next layer), `Streams` /
`Datagrams` (a connection acceptor — each accepted stream/datagram session
starts a new run of the rest of the chain), `Done` (terminal layer finished),
`Consumed`, or `Skip(Input)` (pass the received input to the next layer
untouched — used by `INIT` layers, see below; the engine, the dialer and
branch `apply()` forward it as-is).

Sessions stay stateless from the engine's point of view: layers that need
shared state (session tables, counters) own it internally.

## Layer anatomy

Every layer consists of **three parts**:

| Part | Purpose |
|------|---------|
| **Config struct** | Deserializes TOML parameters from the config file |
| **Layer struct** | Holds runtime state; implements the `Layer` trait |
| **`build()` function** | Factory that parses config and constructs the layer |

All real layers live in `layers/src`, grouped by kind:
`transport/`, `proxy/`, `protocol/`, `wrappers/`, `source/` (`tcp.rs`,
`unix.rs`, `udp.rs`, `tun.rs`), plus `dispatch.rs` and `router.rs` at the crate root.

## Step-by-step: the `fragment` layer

Let's walk through a real small layer, `fragment` from
[`layers/src/wrappers/fragment.rs`](../../../layers/src/wrappers/fragment.rs).
It takes a stream and cuts every write into smaller pieces.

### 1. Define the config struct

```rust
use serde::Deserialize;

use crate::deserialize_from_str;

#[derive(Debug, Deserialize, Clone)]
pub struct FragStage {
    pub bytes: Option<u64>,          // stage upper bound, in total written bytes
    #[serde(deserialize_with = "deserialize_from_str")]
    pub size: FragSize,              // parsed from a TOML string like "600-1000"
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct FragmentCfg {
    stages: Option<Vec<FragStage>>,
}
```

The config struct maps directly to the TOML table of the layer:

```toml
[[chains]]
name = "main"

[[chains.outbound.layers]]
type = "fragment"
stages = [
    { bytes = 2000, size = "1-1" },
    { size = "600-1000" },
]
```

Notes:

- `#[serde(deny_unknown_fields)]` rejects unknown fields — typos fail with a
  message instead of being ignored.
- `deserialize_from_str` is a helper in `layers/src/lib.rs` that parses a
  string value (here `"1-1"`) through the type's `FromStr` impl and reports
  the error as a config error.
- `params.clone().try_into()?` in `build()` is how a factory turns the TOML
  table into this struct: `deny_unknown_fields` makes the table strictly
  match.

### 2. Define the layer struct

```rust
pub struct Fragment {
    stages: Vec<FragStage>,
}
```

No `Side` field here — `fragment` behaves the same inbound and outbound. See
[Side-Specific Behavior](#side-specific-behavior) below for when you do need
one.

### 3. Implement the `Layer` trait

```rust
use anyhow::Result;
use cray_core::{BoxFuture, BoxedStream, Cx, Input, Layer, Output, Ports};

impl Layer for Fragment {
    fn ports(&self) -> Ports {
        Ports::WRAP // takes one stream, gives one stream
    }

    fn call<'a>(&'a self, input: Input, _cx: &'a mut Cx) -> BoxFuture<'a, Result<Output>> {
        Box::pin(async move {
            let stream: BoxedStream = input.stream()?;
            Ok(Output::Stream(Box::pin(FragmentStream::new(
                stream,
                self.stages.clone(),
            ))))
        })
    }
}
```

`input.stream()?` unwraps `Input::Stream` and fails with a clear error if the
chain gave this layer nothing. `requires()`, `provides()` and
`default_timeout()` have default implementations, so a layer that needs
nothing may leave them out.

### 4. Write the `build()` function

```rust
use anyhow::{Result, bail};
use cray_core::{BuildCx, Layer};

pub fn build(params: &toml::Table, _bcx: &BuildCx) -> Result<Box<dyn Layer>> {
    let cfg: FragmentCfg = params.clone().try_into()?;
    let stages = cfg
        .stages
        .ok_or_else(|| anyhow::anyhow!("stages is required"))?;
    if stages.is_empty() {
        bail!("stages must not be empty");
    }
    Ok(Box::new(Fragment { stages }))
}
```

Everything that can be rejected without running — unknown fields, missing
required fields, out-of-range sizes — belongs here, not in `call()`. The
engine builds all chains at startup and fails fast, so a bad config never
reaches `call()`.

### 5. Register the layer

Layer names are keys in a `Registry`. Each layer module self-registers with
the `submit_layer!` macro (backed by `inventory`), and
[`layers/src/lib.rs`](../../../layers/src/lib.rs) collects them:

```rust
use crate::submit_layer;

submit_layer!("fragment", build);
```

```rust
inventory::collect!(LayerEntry);

pub fn register_all(r: &mut Registry) {
    for entry in inventory::iter::<LayerEntry> {
        r.add(entry.name, entry.factory);
    }
}
```

Create the module file (for example `layers/src/wrappers/fragment.rs`),
add `pub mod fragment;` to the parent `mod.rs`, and put one
`submit_layer!(...)` line at the top of the module. The binary in
`cray/src/main.rs` calls `cray_layers::register()`, so nothing else is
needed. Registering a duplicate name panics at startup, so keep
names unique.

Layer docs self-register the same way with `submit_docs!`, backed by
`inventory::iter::<LayerDocs>` and collected by `register_docs` into `Docs`:

```rust
use crate::{submit_docs, submit_layer};

submit_layer!("fragment", build);
submit_docs!("fragment", "eng", include_str!("../../../docs/eng/wrappers/fragment.md"));
submit_docs!("fragment", "ru", include_str!("../../../docs/ru/wrappers/fragment.md"));
```

`Docs` stores `(name, lang) -> doc`; `Docs::names()` lists unique layer names
and `Docs::names_with_langs()` groups languages per name. The CLI exposes the
registries directly: `cray --layers` lists registered layer names, bare
`cray --docs` lists documented layers with their languages, and
`cray --docs <name> --lang eng|ru` prints one embedded doc.

The name in `submit_layer!("...")` is the `type = "..."` value in TOML.
Layer names are lowercase, hyphen-separated.

## Understanding `Ports`

`ports()` tells the engine what your layer does. A `Ports` value is a
`(takes, gives)` pair over
`Port::{Nothing, Stream, Streams, Datagram, Datagrams, Done, Any}`. There are
two item worlds — streams and datagrams — with the same roles mirrored
(`_DGRAM` suffix), plus cross-world single-item bridges (`DGRAM_STREAM`,
`STREAM_DGRAM`, ...). Choose the right constant:

| Constant | Takes | Gives | Use Case |
|----------|-------|-------|----------|
| `Ports::SOURCE` | `Nothing` | `Stream` | Produces a single connection: outbound socket dialing, or an inbound source that yields one stream instead of accepting many |
| `Ports::LISTENER` | `Nothing` | `Streams` | Accepts incoming connections continuously (inbound listen) |
| `Ports::WRAP` | `Stream` | `Stream` | Transforms one stream into another |
| `Ports::ACCEPT` | `Stream` | `Streams` | Multiplexing: accepts requests on the stream and exposes them as separate streams |
| `Ports::TERMINAL` | `Stream` | `Done` | Protocol handler — consumes the stream |
| `Ports::INIT` | `Nothing` | `Nothing` | Setup-only layer: takes no stream, gives no stream — runs once per connection (e.g. to put values into `Cx`), then passes the input through with `Output::Skip` |
| `Ports::SOURCE_DGRAM` / `LISTENER_DGRAM` | `Nothing` | `Datagram` / `Datagrams` | Datagram source / listener (`udp`) |
| `Ports::WRAP_DGRAM` / `ACCEPT_DGRAM` / `TERMINAL_DGRAM` | `Datagram` | `Datagram` / `Datagrams` / `Done` | Datagram transform / multiplex / protocol (no built-in layers use these yet) |
| bridges (`DGRAM_STREAM`, `STREAM_DGRAM`, `DGRAM_STREAMS`, `STREAM_DGRAMS`) | one single item of the other world | one single item (or acceptor) | Cross-world single links — the link validator accepts `Stream -> Datagram` and `Datagram -> Stream` |
| `*_ANY` (`SOURCE_ANY`, `WRAP_ANY`, `TERMINAL_ANY`, `ANY_STREAM`, `ANY_DGRAM`, ...) | `Any` | `Any` / `Done` | Either world, decided at runtime: an `Any` taker accepts a stream or a datagram (it matches on `Input`), an `Any` giver may produce either, and `Any → Any` passes the world through unchanged. Build checks are propagation-based, not pairwise: `feeds` allows `Any` in both directions, `check_world_flow` tracks the single concrete world fixed by typed ports (`Any` leaves it unchanged; contradictions are rejected), `check_terminal_world` applies it at terminals, and legs/branches store the result as their engine `world`. A `Nothing -> Any` source fixes the whole chain to `Any`: any typed `takes`/`gives` above it is a build error. A full-`Any` chain takes its world from a `World` descriptor in `Cx` to type each lazy layer. Dial/branch segments may end on either a typed port or `Any` — `check_gives_single` accepts `Stream`/`Datagram`/`Any`; non-world givers (`Streams`/`Datagrams`) are rejected. `TERMINAL_ANY` is a valid terminal; the stage pipe into it is built for the world actually flowing into the preceding stage |

Real layers:

- `tcp` / `unix` are `SOURCE` outbound and `LISTENER` inbound; `udp` is their datagram twin (`SOURCE_DGRAM` / `LISTENER_DGRAM`); `tun` is a stream `SOURCE` (inbound only);
- `tls` is `WRAP` — takes a stream, gives a (de)crypted stream, both ways;
- `http-proxy` is `WRAP` — CONNECT through the previous stream, both ways;
- `http2` / `xhttp2` are `WRAP` outbound (one request → one virtual stream)
  and `ACCEPT` inbound (accept requests, each matching one gives a virtual
  stream);
- `uuid` and `pipe` are `TERMINAL`.

Chain classification and rules the engine enforces at startup
(`core/src/engine.rs`, `core/src/chain.rs`):

- **Full** (both sides): inbound is written source-first, outbound top-down
  (protocol → transports → source). For port/world/link checks the engine
  reverses outbound to source-first, so internally both sides are checked
  from the source: ignoring `INIT` layers, the first layer of the reversed
  side must take `Nothing`; neighbors must link up (`feeds`: `Stream`/`Datagram`
  feed a single-stream/datagram taker — cross-world single links included —
  `Streams` → `Stream`, `Datagrams` → `Datagram`, anything → `Any`, `Any` → anything);
  protocol layers (`gives = Done`) are contiguous (a suffix on inbound, a
  prefix on outbound), exactly one becomes the terminal (last inbound
  protocol, else first outbound protocol) and the rest run as stages; every
  outbound transport layer must give a single `Stream`/`Datagram` or `Any` so
  the side can be used for dialing. `Cx` `requires()`/`provides()` checks follow the
  written order: inbound source → handler, outbound protocol → transport
  (upper keys are available to the layers below).
- **Leg** (one side with protocol layers — suffix inbound, prefix outbound):
  like a full side, but it may also start from a layer that takes a
  `Stream`/`Datagram`/`Any`, because something else drives it (an inbound leg
  may own a listener/accept loop — the driver accepts per connection and runs
  the terminal).
- **Branch** (one side, no protocols): any `gives = Done` fails the build,
  and every layer must give a single `Stream`/`Datagram` or `Any` — no
  `Streams`/`Datagrams` givers, hence no listener/accept loop of its own. Outbound branches are
  written top-down too and reversed for link checks. Links use
  `feeds_passthrough` (single-item links only, cross-world and `Any`
  bridges allowed), and the first layer may take `Nothing`, `Stream`,
  `Datagram` or `Any`.
- `INIT` layers are transparent to link validation: they are skipped when
  checking the first layer, neighbor links and the last stream giver, so they
  may appear anywhere in the list (including first). Their
  `requires()`/`provides()` still participate in `Cx` validation, and at
  runtime they must return `Output::Skip` with the input they received.

## Using `requires()`, `provides()` and `Cx`

Layers communicate through the shared `Cx` (context) object. It maps type
keys to values: `key::<T>()` returns the `Key` for type `T`, `cx.put(v)`
stores a value by its type, `cx.get::<T>()` reads it back. Values must be
`Send + Sync`; there is no fixed schema, any type works, and the engine
checks at startup that every `requires()` is satisfied by some earlier
`provides()` in the chain.

There is also a **named** key space for cases where one type needs several
independent values (e.g. two different `Dialer`-like handles, or the same
config type under different layer names): `Key::named::<T>("my-name")` keys
by `(TypeId, name)`, stored/read with `cx.put_named("my-name", v)` /
`cx.get_named::<T>("my-name")`. Named and typed keys never collide, and
`requires()` checks them the same way. Prefer typed keys for the well-known
singletons (`ConnectRequest`, `Dialer`); use named keys for your own
multi-instance values.

**Example**: a handshake layer produces session keys, a crypto layer
consumes them:

```rust
// Define your shared struct
pub struct SessionKeys {
    pub send_key: [u8; 32],
    pub recv_key: [u8; 32],
}

use anyhow::{anyhow, Result};
use cray_core::{BoxFuture, Cx, Input, Output};

// Producer layer — stores keys in Cx
impl Layer for Handshake {
    fn provides(&self) -> Vec<cray_core::Key> {
        vec![cray_core::key::<SessionKeys>()]
    }

    fn call<'a>(&'a self, input: Input, cx: &'a mut Cx) -> BoxFuture<'a, Result<Output>> {
        Box::pin(async move {
            let mut stream = input.stream()?;
            let mut keys = SessionKeys { send_key: [0; 32], recv_key: [0; 32] };
            do_handshake(&mut stream, &mut keys).await?;
            cx.put(keys);  // now available to downstream layers
            Ok(Output::Stream(stream))
        })
    }
}

// Consumer layer — reads keys from Cx
impl Layer for Crypto {
    fn requires(&self) -> Vec<cray_core::Key> {
        vec![cray_core::key::<SessionKeys>()]
    }

    fn call<'a>(&'a self, input: Input, cx: &'a mut Cx) -> BoxFuture<'a, Result<Output>> {
        Box::pin(async move {
            let keys = cx
                .get::<SessionKeys>()
                .ok_or_else(|| anyhow!("no SessionKeys in Cx"))?;
            let stream = input.stream()?;
            Ok(Output::Stream(stream)) // ... use keys in a wrapper here ...
        })
    }
}
```

(`do_handshake` here stands for your own handshake code.)

### Built-in context keys

Two types live in the context out of the box, both defined in
`core/src/api.rs` and `core/src/dial.rs`:

- **`ConnectRequest`** — the target address for this connection
  (`addr: String`, `port: u16`). Layers earlier in the chain put the actual
  value into the context during the run: `http-proxy` inbound parses an HTTP
  CONNECT request and puts the parsed target there, and the `uuid` server
  puts the target it parsed from the framing (`cx.put(req)`) before dialing.
  The dialer does **not** inject a target anymore — if the outbound layers
  below need one, the caller puts it into `Cx` itself before dialing, so
  outbound layers and dial stages may declare `ConnectRequest` in
  `requires()` only when something earlier provides it. `tcp` outbound with
  no `addr` dials it. A terminal layer may require it only if something
  earlier in its chain provides it.
- **`Dialer`** — how to create an outbound connection. The engine itself
  puts `Dialer` into the context (at the start of a full run, head layers
  included, and a per-stage dialer for intermediate stages), so no layer
  needs to declare it in `provides()`. `Dialer::dial_to(cx)` is the
  generalized dial: it runs the wrapped outbound chain and returns an
  `Input` — whichever world (`Stream` or `Datagram`) the chain produced.
  Use `input.stream()?` or `input.datagram()?` to extract the expected
  world; a wrong-world extraction is a runtime error, not a silent fallback.
- **`World`** — `Stream` or `Datagram` descriptor put into `Cx` by a protocol
  or terminal; full-`Any` lazy outbound chains read it to type each lazy
  layer's input/output.

## DNS layers: who owns what

Name resolution has exactly one upstream owner — see
[dns.md](../dns.md) for the full reference. The contract
for layer authors:

- **The `resolver` layer** (INIT, inbound only) initializes the global
  map and modes and spawns the resolver loop — the sole upstream DNS
  client. It owns one outbound branch (`branch = "..."`) that yields a
  datagram endpoint (`send`/`recv`); for DoH the branch starts with
  unary HTTP/2 (`http2 unary → tls → tcp`), which exposes a `Datagram`
  endpoint, and it fills
  `DashMap<DNSReq, DNSRes>` in `layers/src/dns/maps.rs`.
- **The `forwarder` layer** (terminal datagram) only *serves* the map:
  it parses a client query, answers from the slot when present, and on
  a miss registers `NonResolved` and waits for the resolver to fill and
  wake it (NXDOMAIN on timeout/`Incorrect`). It never dials upstream.
- **Your layer dials**: call `cray_layers::dns::lookup_host(target, ech)`
  (accepts `String`, `&str` or a pre-built `DNSReq`) instead of resolving
  through tokio/system DNS — you get `(IpAddr, Option<ECH>)` and the
  resolver's modes/fallback policy for free. Call `register_domain`
  early (e.g. when your inbound protocol parses the target out of the
  client stream, like http-proxy/uuid do) so the cache warms up before
  the dial happens.
- **Modes are global singletons** (`DomainMode`, `ResolverMode` in
  `maps.rs`), set once by the resolver layer's `build()`. Layers must
  not initialize them. Fallback when the machinery is unset depends on
  the mode: in `Chilled` mode (or with no mode set at all — no
  `resolver` layer in the chain) `lookup_host` degrades to the system
  resolver; only an initialized `Strict` mode with missing pieces
  errors out (IP literals short-circuit before any of this). Under `DualStack`
  without ECH, `lookup_host` asks A+AAAA and prefers A over AAAA; this
  mode logic is input-independent (string and `DNSReq` inputs alike).
- **Forward sub-engine requirements**: a layer that builds a tagged
  engine (`router`, `dispatch`) must return that engine's
  `requires()`/`provided()` from its own, so the parent chain's checker
  enforces that whatever the sub-engine needs is provided before it.

## Side-Specific Behavior

A config is a TOML file with a list of `[[chains]]`; each chain has `name`, an
optional `tag`, and one or both of `inbound.layers` / `outbound.layers`.
**`main`** is the entrypoint and is always started: the name matches
case-insensitively, `tag` is forbidden, and it may be a full chain or a leg.
Every other chain must have a unique `tag` (lowercased on lookup). A legacy
flat config (`{ inbound, outbound }` at top level, no `[[chains]]`) becomes a
single `main` chain. Role follows position: inbound layers listen and accept,
outbound layers dial. Tagged chains are classified by shape (full/leg/branch,
see [Understanding `Ports`](#understanding-ports)); `Full`, `InLeg` and
`OutLeg` are driven through `Engine::run`, while `Branch` only exposes
`Engine::apply(cx, input) -> Input` (`run()` on a branch fails, and no built-in
layer consumes branches via `apply()` yet).

`build()` receives a `BuildCx { side: Side, chains, reg }` — `Side::Inbound` or
`Side::Outbound`, plus `chains`: the map of tag → `ChainConf` for every tagged
chain, collected before `main` is built. Resolve on demand at build time:
`bcx.built(tag)` builds any kind, the kind-checked `bcx.built_leg(tag)` /
`bcx.built_branch(tag)` build only legs/branches, and
`bcx.built_layer(name, params)` builds another layer by name from the
registry (it inherits the caller's side/chains/registry; forwarding the
built layer's `requires()`/`provides()` outward is your job).
`bcx.input` carries the previous layer's normalized `gives` in canonical source-first order (threaded by `build_entries`, `INIT` layers skipped; outbound is reversed before build, so this is the layer directly below it in the data flow), and legs/branches expose
their resulting world as the engine's `world` — a layer holding a
sub-engine compares the two and rejects mismatches at build time.
Storing `side` in
your struct is not required in general (`pipe`, for example, does not keep
it); store it if your layer behaves differently inbound and outbound.

Layer structs that do store it branch in `ports()`, `requires()` and
`call()`:

```rust
fn ports(&self) -> Ports {
    match self.side {
        Side::Inbound => Ports::LISTENER,
        Side::Outbound => Ports::SOURCE,
    }
}

fn requires(&self) -> Vec<Key> {
    match self.side {
        Side::Outbound if self.addr.is_none() => vec![key::<ConnectRequest>()],
        _ => Vec::new(),
    }
}
```

(from `layers/src/source/tcp.rs` — real code)

Validate config against the side in `build()`:

```rust
pub fn build(params: &toml::Table, bcx: &BuildCx) -> Result<Box<dyn Layer>> {
    let cfg: HTTPConnectCfg = params.clone().try_into()?;
    if cfg.addr.is_none() && bcx.side == Side::Outbound {
        return Err(anyhow!("Client HTTPConnect Need addr"));
    }
    // ...
}
```

(from `layers/src/proxy/http.rs` — real code)

## Lazy outbound

Outbound chains are built lazily (`core/src/lazyconn.rs`). `lazy_chain` wraps
each layer's `call` into a future stored in a typed holder (`LazyInputStream`
or `LazyInputDgram`) and nests them: construction alone runs no layer body,
creates no socket and does no I/O. The first read, write, datagram send/recv
or flush drives the outermost future; when that layer asks for its input, the
next layer below is thawed, all the way down to the source socket. The
outermost layer therefore starts first and the connection/socket is created
last — which is why configs list outbound top-down (`uuid → tls → tcp`) and
the engine reverses the list for port/world/link checks.

Each layer gets a concrete typed input: the world for a layer is resolved by
`at_world` (same flow rules as `check_world_flow`); a full-`Any` chain takes
its world from the `World` descriptor in `Cx`. There is no pending buffer in
the holders — any I/O thaws immediately; an empty shutdown/drop before polling
cancels the lazy future without dialing.

Why lazy: a layer may drop its input or replace it with its own socket/route
without ever polling the lower chain, so the lower layers never run and no
socket is created. This is the base for routing/multiplexing layers: a future
outbound `router` can inspect the target, drop the dial chain and hand the
stream to another leg, and a future `mux` can reuse an existing connection or
reroute before the bottom transport dials. Eager construction would connect
the bottom socket before the upper layer even decides whether it wants it.

`lazy_chain` is also generalized with an optional starting input
(`lazy_chain(chain, cx, Some(input), label)`), used by outbound branch
`apply`/`apply_out`: if a layer's static world is unresolved (`Any`) and there
is a concrete starting input (`Stream`/`Datagram`), the lazy wrapper takes its
world from that input first and only falls back to the `World` descriptor in
`Cx` when there is no concrete input.

## Default timeout and timeouts in the config

The engine applies a timeout around layer `call()`s in the inbound and
outbound chains and in the dial chain (`core/src/engine.rs`,
`core/src/dial.rs`):

- the layer declares a default via `default_timeout()`:

  ```rust
  fn default_timeout(&self) -> Option<Duration> {
      Some(Duration::from_secs(5))
  }
  ```
- a per-layer `timeout = <seconds>` in TOML overrides it;
- a named preset from the top-level `[timeouts]` table also overrides it
  (`timeout = "handshake"` → `timeouts.handshake` in seconds);
- `timeout = 0` disables the timeout for this layer.

The default timeout applies only when the config is silent for the layer.
On timeout, `call()` is cancelled and the connection is dropped with a
`timed out after …` error.

## Logging

Use tagged logging for consistent output:

```rust
use cray_core::log_tag;

log_tag!(debug, "HTTP-PROXY", "CONNECT {}:{}", cr.addr, cr.port);
log_tag!(trace, "JITTER", "write {n}");
log_tag!(warn, "TCP", "accept failed: {}", e);
```

The tag goes both into the `tracing` target and as a `[TAG]` prefix into the
message text. Use your layer's name in uppercase with no separator
(`FRAG` for `fragment`). A tag may be matched in `RUST_LOG`:

```bash
RUST_LOG=info,TLS=debug,FRAG=trace ./cray --config client.toml
```

Tags in use across the codebase:

| Tag | Who logs under it |
|-----|-------------------|
| `MAIN` | the `cray` binary (startup) |
| `CHAIN` / `BRANCH` / `DIALER` | `core`: engine and chain building / branch `apply()` / dialer |
| `TCP` / `UNIX` / `UDP` / `UOL` / `TUN` | `tcp`, `unix`, `udp` layer; `UOL` is the core UDP listener internals; `tun` |
| `HTTP-PROXY` | `http-proxy` |
| `TLS` / `CERT` | `tls`, TLS builder and certificates |
| `H2` / `XH2` | `http2` / `xhttp2` |
| `UUID` / `PIPE` | `uuid` / `pipe` |
| `ROUTER` / `DISPATCH` | `router` / `dispatch` |
| `JITTER` / `FRAG` / `PAD` / `AUTH` | `jitter`, `fragment`, `pad`, `auth` |

## How to test a layer

Integration tests live in `layers/tests/` (`pad.rs`, `auth.rs`, `http2.rs`,
`tls.rs`, `xhttp2.rs`, `reorder.rs`, `gc.rs`, `profiles.rs`). The canonical
pattern for wrapper layers is [`layers/tests/pad.rs`](../../../layers/tests/pad.rs):

1. **Build the layer the way the engine does** — via the real registry, so
   the test also verifies registration:

   ```rust
   use cray_core::*;
   use tokio::io::{AsyncReadExt, AsyncWriteExt, duplex};

   fn try_pad(stages: &str, side: Side) -> anyhow::Result<Box<dyn Layer>> {
       let mut reg = Registry::new();
       cray_layers::register(&mut reg);
       let f = reg.get("pad").expect("pad registered");
       let params: toml::Table = format!("stages = [{stages}]").parse().unwrap();
       f(&params, &BuildCx { side, chains: Default::default() })
   }
   ```

2. **Run the layer over a duplex pair** — call the layer directly and wrap
   both ends, then assert the roundtrip:

   ```rust
   async fn roundtrip(stages: &str, msg: &[u8]) -> Vec<u8> {
       let (a, b) = duplex(65536);
       let mut up = wrap(&*pad_layer(stages, Side::Outbound), Box::pin(a) as BoxedStream).await;
       let mut dn = wrap(&*pad_layer(stages, Side::Inbound), Box::pin(b) as BoxedStream).await;

       up.write_all(msg).await.unwrap();
       up.shutdown().await.unwrap();

       let mut out = Vec::new();
       dn.read_to_end(&mut out).await.unwrap();
       out
   }
   ```

3. **Test the wire format directly** — where a layer adds framing, take the
   raw side of the duplex and parse its bytes, as in `pad.rs`
   (`frames(&wire)`, `wire_of(...)`).
4. **Test build-time validation** — call the factory with bad parameters and
   match on the error text, as in `build_err(...)` in `pad.rs`.
5. **Force partial writes** — a small duplex buffer (100 bytes) makes every
   frame write partial, which is how `pad.rs` exercises its draining loop
   (`survives_a_tiny_pipe`).

Run the suite with `cargo test --workspace`, or one crate with
`cargo test -p cray-layers`.

## Checklist for a new layer

- code: one module under `layers/src/`, self-registered with `submit_layer!`
- docs: `submit_docs!` for both languages, embedding pages from `docs/eng/` **and** `docs/ru/`
- tests in `layers/tests/`
- updated `README.md` / `README.ru.md`, if the layer changes the list of
  capabilities

The process-level requirements (branches, commit format) are in
[CONTRIBUTING.md](../../../CONTRIBUTING.md).
