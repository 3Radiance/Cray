use std::time::Duration;

use anyhow::{Result, anyhow};
use cray_core::log_tag;
use cray_core::{BoxFuture, BuildCx, Cx, Dialer, Input, Layer, Output, Ports, World, key};

use crate::{submit_docs, submit_layer};

submit_layer!("pipe", build);
submit_docs!(
    "pipe",
    "eng",
    include_str!("../../../docs/eng/protocol/pipe.md")
);
submit_docs!(
    "pipe",
    "ru",
    include_str!("../../../docs/ru/protocol/pipe.md")
);

pub fn build(_params: &toml::Table, _bcx: &BuildCx) -> Result<Box<dyn Layer>> {
    Ok(Box::new(Pipe))
}

pub struct Pipe;

impl Layer for Pipe {
    fn ports(&self) -> Ports {
        Ports::TERMINAL
    }

    fn requires(&self) -> Vec<cray_core::Key> {
        vec![key::<Dialer>()]
    }

    fn provides(&self) -> Vec<cray_core::Key> {
        vec![key::<World>()]
    }

    fn default_timeout(&self) -> Option<std::time::Duration> {
        Some(Duration::from_secs(5))
    }

    fn call<'a>(&'a self, input: Input, cx: &'a mut Cx) -> BoxFuture<'a, Result<Output>> {
        Box::pin(async move {
            let client = input.stream()?;
            let dialer = cx
                .get::<Dialer>()
                .ok_or_else(|| anyhow!("Dialer dont have"))?;
            log_tag!(info, "PIPE", "Piping");
            let stream = dialer.dial_to(cx).await?;
            let stream = stream.stream()?;
            cx.put(World::Stream);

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
