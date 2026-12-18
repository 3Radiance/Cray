use std::time::Duration;

use anyhow::{Result, anyhow, bail};
use cray_core::log_tag;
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
        bail!("Pipe need flag cr true or false this is need ConnectRequest or no")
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

    fn default_timeout(&self) -> Option<std::time::Duration> {
        Some(Duration::from_secs(5))
    }

    fn call<'a>(&'a self, input: Input, cx: &'a mut Cx) -> BoxFuture<'a, Result<Output>> {
        Box::pin(async move {
            let client = input.stream()?;
            let dialer: &Dialer = cx
                .get::<Dialer>()
                .ok_or_else(|| anyhow!("Dialer dont have"))?;
            let stream = if self.cr {
                let con = cx
                    .get::<ConnectRequest>()
                    .ok_or_else(|| anyhow!("ConnectRequest dont have"))?;
                log_tag!(info, "PIPE", "Piping to {}:{}", con.addr, con.port);
                dialer.dial_to(cx, Some(con.to_owned())).await?
            } else {
                log_tag!(debug, "PIPE", "Piping with empty target (cr = false)");
                dialer.dial_to(cx, None).await?
            };

            tokio::spawn(async move {
                let mut client = client;
                let mut steam = stream;
                if let Err(e) = tokio::io::copy_bidirectional(&mut client, &mut steam).await {
                    log_tag!(error, "PIPE", "Error copy_bidirectional: {e}");
                }
            });

            Ok(Output::Done)
        })
    }
}
