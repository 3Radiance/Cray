# Написание слоя

[Read in English ->](../../eng/core/writing-a-layer.md)

## 1. Минимальный слой

`layers/src/wrappers/noop.rs`:

```rust
use anyhow::Result;
use cray_core::{BoxFuture, BuildCx, Cx, Input, Layer, Output, Ports};

use crate::submit_layer;

submit_layer!("noop", build);

pub struct Noop;

impl Layer for Noop {
    fn ports(&self) -> Ports {
        Ports::WRAP // принимает поток, отдаёт поток
    }

    fn call<'a>(&'a self, input: Input, _cx: &'a mut Cx) -> BoxFuture<'a, Result<Output>> {
        Box::pin(async move {
            let stream = input.stream()?;
            Ok(Output::Stream(stream)) // здесь оборачиваем поток
        })
    }
}

pub fn build(_params: &toml::Table, _bcx: &BuildCx) -> Result<Box<dyn Layer>> {
    Ok(Box::new(Noop))
}
```

Добавь `pub mod noop;` в `layers/src/wrappers/mod.rs`. Теперь `type = "noop"` работает.

## 2. Конфиг

```rust
#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct NoopCfg {
    size: Option<usize>,
}

// в build():
let cfg: NoopCfg = params.clone().try_into()?;
```

Плохие значения отклоняй в `build()`, а не в `call()`: тогда программа падает
сразу на старте.

Если слой зависит от стороны, прочитай `bcx.side` и сохрани его в структуре.

## 3. Документация

```rust
use crate::submit_docs;

submit_docs!("noop", "eng", include_str!("../../../docs/eng/wrappers/noop.md"));
submit_docs!("noop", "ru", include_str!("../../../docs/ru/wrappers/noop.md"));
```

`cray --docs noop --lang eng` печатает её.

## 4. Тест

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

## Чеклист

* модуль с `submit_layer!`
* документация на `eng` и `ru`
* тесты
* `README.md` и `README.ru.md`, если меняется список возможностей

## Дальше

* [Core API](README.md)
* [Потоковые обёртки](stream-wrappers.md)
* [DNS в слое](dns.md)
