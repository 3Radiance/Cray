use crate::{submit_docs, submit_layer};
use anyhow::{Result, anyhow, bail};
use cray_core::{BoxFuture, BuildCx, Cx, Dialer, Input, Key, Layer, Output, Ports, Side};
use cray_core::{Engine, log_tag};
use serde::Deserialize;
use std::sync::Arc;

submit_layer!("router", build);
submit_docs!("router", "eng", include_str!("../../docs/eng/router.md"));
submit_docs!("router", "ru", include_str!("../../docs/ru/router.md"));

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RouterCfg {
    tag: String,
}

struct Router {
    side: Side,
    eng: Arc<Engine>,
    tag: String,
}

impl Layer for Router {
    fn ports(&self) -> Ports {
        Ports::WRAP
    }

    fn requires(&self) -> Vec<Key> {
        self.eng.requires()
    }

    fn provides(&self) -> Vec<Key> {
        self.eng.provided()
    }

    fn call<'a>(&'a self, input: Input, cx: &'a mut Cx) -> BoxFuture<'a, Result<Output>> {
        Box::pin(async move {
            match self.side {
                Side::Inbound => {
                    let eng = self.eng.clone();
                    let dialer: &Dialer = cx
                        .get::<Dialer>()
                        .ok_or_else(|| anyhow!("no Dialer in Cx"))?;

                    let inp = input;
                    let mut cx = cx.clone();
                    let dial = dialer.clone();
                    cx.put(dial);
                    log_tag!(info, "ROUTER", "Handing stream to leg '{}'", self.tag);
                    tokio::spawn(async move {
                        if let Err(e) = eng.run(inp, &cx).await {
                            log_tag!(error, "ROUTER", "Error chain: {}", e)
                        }
                    });

                    Ok(Output::Consumed)
                }
                Side::Outbound => {
                    let eng = self.eng.clone();
                    let (a, b) = tokio::io::duplex(32 * 1024);
                    let inp = Input::Stream(Box::pin(b));
                    let cx = cx.clone();
                    log_tag!(info, "ROUTER", "Spawning leg '{}' for dial", self.tag);
                    tokio::spawn(async move {
                        if let Err(e) = eng.run(inp, &cx).await {
                            log_tag!(error, "ROUTER", "Error chain: {}", e)
                        }
                    });

                    Ok(Output::Stream(Box::pin(a)))
                }
            }
        })
    }
}

pub fn build(params: &toml::Table, bcx: &BuildCx) -> Result<Box<dyn Layer>> {
    let cfg: RouterCfg = params.clone().try_into()?;

    let eng = { bcx.built(cfg.tag.to_lowercase())? };
    if let Some(world) = eng.world() {
        let both_concrete = matches!(world, cray_core::Port::Stream | cray_core::Port::Datagram)
            && matches!(
                bcx.input,
                cray_core::Port::Stream | cray_core::Port::Datagram
            );
        if both_concrete && world != bcx.input {
            bail!(
                "layer above gives '{:?}', but chain: {} accepts '{:?}'",
                bcx.input,
                cfg.tag,
                world
            )
        }
    }
    Ok(Box::new(Router {
        side: bcx.side,
        eng: eng.clone(),
        tag: cfg.tag,
    }))
}
