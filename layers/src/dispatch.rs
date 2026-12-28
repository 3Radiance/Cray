use anyhow::{Result, bail};
use cray_core::{BoxFuture, BuildCx, Cx, Input, Layer, Output, Ports, Side};
use cray_core::{Engine, log_tag};
use serde::Deserialize;
use std::sync::Arc;

use crate::{submit_docs, submit_layer};

submit_layer!("dispatch", build);
submit_docs!(
    "dispatch",
    "eng",
    include_str!("../../docs/eng/dispatch.md")
);
submit_docs!("dispatch", "ru", include_str!("../../docs/ru/dispatch.md"));

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct DispatchCfg {
    tags: Vec<String>,
}

struct Dispatch {
    engs: Vec<Arc<Engine>>,
    tags: Vec<String>,
}

impl Layer for Dispatch {
    fn ports(&self) -> Ports {
        Ports::INIT
    }

    fn call<'a>(&'a self, input: Input, _cx: &'a mut Cx) -> BoxFuture<'a, Result<Output>> {
        Box::pin(async move {
            log_tag!(
                info,
                "DISPATCH",
                "Dispatching to chain(s): '{}'",
                self.tags.join(", ")
            );
            for eng in self.engs.clone() {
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
    let mut engs: Vec<Arc<Engine>> = Vec::new();
    for tag in &cfg.tags {
        let eng = bcx.built(tag.to_lowercase())?;
        engs.push(eng.clone());
    }

    Ok(Box::new(Dispatch {
        engs,
        tags: cfg.tags,
    }))
}
