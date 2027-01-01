# `cx.rs`: shared values

`Cx` is a small typed context passed to every layer call. It stores values by
type (`TypeId`) and optional name, so layers can hand data to later layers
without knowing each other directly.

```rust
cx.put(ConnectRequest { addr, port });
let target: Option<Arc<ConnectRequest>> = cx.get::<ConnectRequest>();
```

Internally `Cx` is `Arc<Mutex<HashMap<Key, Arc<dyn Any + Send + Sync>>>>`.
`Key` is `(TypeId, name)`, so `key::<T>()` and `Key::named::<T>(name)` are
different slots. Values must be `Send + Sync` and are returned as `Arc<T>`;
a `put` of the same key replaces the stored `Arc`.

| Method | Result |
|---|---|
| `put` / `get` | unnamed slot for `T` (`get` returns `Option<Arc<T>>`) |
| `put_named` / `get_named` | named slot, for two values of the same type |
| `shared()` | a handle to the **same** map: writes are visible to both |
| `fork()` | a **copy** of the current map in a new `Arc`: later writes are isolated |

`shared()` is used along one lazy call chain and inside `lazy_chain` so layers
of one execution see each other's `put`s immediately. `fork()` is used when
execution branches: every accepted connection, every dial stage and every
forked task gets its own map; values that already existed (usually `Arc`)
remain shared references, new `put`s do not leak back.

## Declaring dependencies

Layers declare what they read and write so the engine can validate the chain at
build time:

```rust
fn requires(&self) -> Vec<Key> {
    vec![key::<ConnectRequest>()]
}

fn provides(&self) -> Vec<Key> {
    vec![key::<MyState>()]
}
```

`requires()` keys must be provided by an earlier layer in the chain order
(inbound, protocol, outbound as written). The engine itself puts `Dialer` into
`Cx` before running a full chain, so no layer lists `Dialer` in `provides()`.
`ConnectRequest` is **not** automatic: an earlier layer must put it.

`Cx` is passed as `&mut Cx` to `Layer::call` and as `&Cx` to `Engine::run`; the
engine clones/shareds it for spawned work and passes a fork to each accepted
item. Keep per-connection state here or in returned endpoints, not in `&self`.
