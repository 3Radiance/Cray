use anyhow::{Result, anyhow, bail};
use cray_core::{BoxFuture, BuildCx, Cx, Input, Layer, Output, Ports, Side, Slot};
use cray_core::{Engine, log_tag};
use serde::Deserialize;
use std::sync::Arc;

use crate::submit_layer;

submit_layer!("dispatch", build);

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct DispatchCfg {
    tags: Vec<String>,
}

struct Dispatch {
    engs: Vec<Slot>,
    tags: Vec<String>,
}

impl Layer for Dispatch {
    fn ports(&self) -> Ports {
        Ports::INIT
    }

    fn call<'a>(&'a self, input: Input, _cx: &'a mut Cx) -> BoxFuture<'a, Result<Output>> {
        Box::pin(async move {
            let engs: Vec<Arc<Engine>> = self
                .engs
                .iter()
                .map(|s| s.get().cloned().ok_or_else(|| anyhow!("engine not ready")))
                .collect::<Result<_, _>>()?;
            log_tag!(
                info,
                "DISPATCH",
                "Dispatching to {} chain(s): '{}'",
                engs.len(),
                self.tags.join(", ")
            );
            for eng in engs {
                tokio::spawn(async move {
                    if let Err(e) = eng.run(Input::None, &Cx::default()).await {
                        log_tag!(error, "DISPATCH", "Error chain: {}", e)
                    }
                });
            }
            Ok(Output::Skip(input))
        })
    }
}

pub fn build(params: &toml::Table, bcx: &BuildCx) -> Result<Box<dyn Layer>> {
    let cfg: DispatchCfg = params.clone().try_into()?;
    if bcx.side == Side::Outbound {
        bail!("Dispatch only in inbound");
    }
    let mut engs: Vec<Slot> = Vec::new();
    for tag in &cfg.tags {
        if let Some(eng) = bcx.chains.get(&tag.to_lowercase()) {
            engs.push(eng.clone());
        } else {
            bail!("'{}' dont found", tag)
        }
    }

    Ok(Box::new(Dispatch {
        engs,
        tags: cfg.tags,
    }))
}
