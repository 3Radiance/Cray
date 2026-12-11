use crate::submit_layer;
use anyhow::{Result, anyhow, bail};
use cray_core::log_tag;
use cray_core::{BoxFuture, BuildCx, Cx, Dialer, Input, Layer, Output, Ports, Side, Slot};
use serde::Deserialize;

submit_layer!("router", build);

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RouterCfg {
    tag: String,
}

struct Router {
    side: Side,
    eng: Slot,
    tag: String,
}

impl Layer for Router {
    fn ports(&self) -> Ports {
        Ports::WRAP
    }

    fn call<'a>(&'a self, input: Input, cx: &'a mut Cx) -> BoxFuture<'a, Result<Output>> {
        Box::pin(async move {
            match self.side {
                Side::Inbound => {
                    let eng = self
                        .eng
                        .get()
                        .cloned()
                        .ok_or_else(|| anyhow!("engine '{}' not ready", self.tag))?;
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
                    let eng = self
                        .eng
                        .get()
                        .cloned()
                        .ok_or_else(|| anyhow!("engine '{}' not ready", self.tag))?;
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

    if let Some(eng) = bcx.chains.get(&cfg.tag.to_lowercase()) {
        Ok(Box::new(Router {
            side: bcx.side,
            eng: eng.clone(),
            tag: cfg.tag,
        }))
    } else {
        bail!("tag {} dont found", cfg.tag)
    }
}
