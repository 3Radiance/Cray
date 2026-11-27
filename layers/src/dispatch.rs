use anyhow::{Result, anyhow, bail};
use cray_core::{BoxFuture, BuildCx, Cx, Input, Layer, Output, Ports, Side, TAG};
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
    engs: Vec<Arc<Engine>>,
}

impl Layer for Dispatch {
    fn ports(&self) -> Ports {
        Ports::INIT
    }

    fn call<'a>(&'a self, input: Input, _cx: &'a mut Cx) -> BoxFuture<'a, Result<Output>> {
        Box::pin(async move {
            let engs = self.engs.clone();
            for eng in engs {
                tokio::spawn(async move {
                    if let Err(e) = eng.run(Input::None, &Cx::default()).await {
                        log_tag!(error, "INIT", "Error chain: {}", e)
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
    let mut engs: Vec<Arc<Engine>> = Vec::new();
    for tag in cfg.tags {
        let eng: Arc<Engine> = TAG
            .get(&tag.to_lowercase())
            .map(|r| r.value().clone())
            .ok_or_else(|| anyhow!("unknown tag '{}'", tag))?;
        engs.push(eng);
    }

    Ok(Box::new(Dispatch { engs }))
}
