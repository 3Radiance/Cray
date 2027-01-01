# Writing a layer

[Читать на русском ->](../../ru/core/writing-a-layer.md)

## 1. The smallest layer

`layers/src/wrappers/noop.rs`:

```rust
use anyhow::Result;
use cray_core::{BoxFuture, BuildCx, Cx, Input, Layer, Output, Ports};

use crate::submit_layer;

submit_layer!("noop", build);

pub struct Noop;

impl Layer for Noop {
    fn ports(&self) -> Ports {
        Ports::WRAP // takes a stream, gives a stream
    }

    fn call<'a>(&'a self, input: Input, _cx: &'a mut Cx) -> BoxFuture<'a, Result<Output>> {
        Box::pin(async move {
            let stream = input.stream()?;
            Ok(Output::Stream(stream)) // wrap the stream here
        })
    }
}

pub fn build(_params: &toml::Table, _bcx: &BuildCx) -> Result<Box<dyn Layer>> {
    Ok(Box::new(Noop))
}
```

Add `pub mod noop;` to `layers/src/wrappers/mod.rs`. Now `type = "noop"` works.

## 2. Config

```rust
#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct NoopCfg {
    size: Option<usize>,
}

// in build():
let cfg: NoopCfg = params.clone().try_into()?;
```

Reject bad values in `build()`, not in `call()`: the program then fails at start.

If the layer differs by side, read `bcx.side` and keep it in the struct.

## 3. Docs

```rust
use crate::submit_docs;

submit_docs!("noop", "eng", include_str!("../../../docs/eng/wrappers/noop.md"));
submit_docs!("noop", "ru", include_str!("../../../docs/ru/wrappers/noop.md"));
```

`cray --docs noop --lang eng` prints it.

## 4. Test

`layers/tests/noop.rs`:

```rust
use cray_core::*;

#[tokio::test]
async fn passes_the_stream() {
    let mut reg = Registry::new();
    cray_layers::register(&mut reg);
    let build = reg.get("noop").expect("registered");
    let bcx = BuildCx {
        side: Side::Outbound,
        chains: Default::default(),
        reg: reg.clone(),
        input: Port::Stream,
    };
    let layer = build(&toml::Table::new(), &bcx).unwrap();

    let (a, _b) = tokio::io::duplex(1024);
    let out = layer.call(Input::Stream(Box::pin(a)), &mut Cx::default()).await;
    assert!(matches!(out, Ok(Output::Stream(_))));
}
```

## Checklist

* module with `submit_layer!`
* docs in `eng` and `ru`
* tests
* `README.md` and `README.ru.md`, if the list of features changes

## Next

* [Core API](README.md)
* [Stream wrappers](stream-wrappers.md)
* [DNS in your layer](dns.md)
