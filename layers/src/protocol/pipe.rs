use anyhow::{Result, anyhow};
use cray_core::{
    BoxFuture, BuildCx, ConnectRequest, Cx, Dialer, Input, Key, Layer, Output, Ports, key,
};
use serde::Deserialize;

use crate::submit_layer;

submit_layer!("pipe", build);

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PipeCfg {
    cr: Option<bool>,
}

pub fn build(params: &toml::Table, _bcx: &BuildCx) -> Result<Box<dyn Layer>> {
    let cfg: PipeCfg = params.clone().try_into()?;
    if let Some(c) = cfg.cr {
        Ok(Box::new(Pipe { cr: c }))
    } else {
        Ok(Box::new(Pipe { cr: false }))
    }
}

pub struct Pipe {
    cr: bool,
}

impl Layer for Pipe {
    fn ports(&self) -> Ports {
        Ports::TERMINAL
    }
    fn requires(&self) -> Vec<Key> {
        if self.cr {
            vec![key::<ConnectRequest>()]
        } else {
            vec![]
        }
    }

    fn call<'a>(&'a self, input: Input, cx: &'a mut Cx) -> BoxFuture<'a, Result<Output>> {
        Box::pin(async move {
            let mut client = input.stream()?;
            let dialer: &Dialer = cx
                .get::<Dialer>()
                .ok_or_else(|| anyhow!("Dialer dont have"))?;
            let cr = if self.cr {
                let con = cx
                    .get::<ConnectRequest>()
                    .ok_or_else(|| anyhow!("ConnectRequest dont have"))?;
                con
            } else {
                &ConnectRequest {
                    addr: String::new(),
                    port: 0,
                }
            };

            let mut stream = dialer.dial_to(cx, cr.to_owned()).await?;

            tokio::io::copy_bidirectional(&mut client, &mut stream).await?;

            Ok(Output::Done)
        })
    }
}
