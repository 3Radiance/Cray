use crate::{submit_docs, submit_layer};
use anyhow::{Result, anyhow, bail};
use cray_core::{BoxFuture, BuildCx, Cx, Input, Key, Layer, Output, Ports, Side, World, key};
use std::cmp::max;
use std::time::Duration;

submit_layer!("freedom", build);
submit_docs!(
    "freedom",
    "eng",
    include_str!("../../../docs/eng/source/freedom.md")
);
submit_docs!(
    "freedom",
    "ru",
    include_str!("../../../docs/ru/source/freedom.md")
);

pub fn build(params: &toml::Table, bcx: &BuildCx) -> Result<Box<dyn Layer>> {
    if bcx.side == Side::Inbound {
        bail!("freedom: layer is outbound-only (inbound is not supported)");
    }
    let udp = bcx
        .built_layer("udp", params)
        .map_err(|e| anyhow!("freedom udp error: {e:#}"))?;
    let tcp = bcx
        .built_layer("tcp", params)
        .map_err(|e| anyhow!("freedom tcp error: {e:#}"))?;

    Ok(Box::new(Freedom { tcp, udp }))
}

pub struct Freedom {
    tcp: Box<dyn Layer>,
    udp: Box<dyn Layer>,
}

impl Layer for Freedom {
    fn ports(&self) -> Ports {
        Ports::SOURCE_ANY
    }

    fn requires(&self) -> Vec<Key> {
        let mut vec = Vec::new();
        let mut udp = self.udp.requires();
        let mut tcp = self.tcp.requires();
        vec.append(&mut udp);
        vec.append(&mut tcp);
        vec.push(key::<World>());
        vec
    }

    fn provides(&self) -> Vec<Key> {
        let mut vec = Vec::new();
        let mut udp = self.udp.provides();
        let mut tcp = self.tcp.provides();
        vec.append(&mut udp);
        vec.append(&mut tcp);
        vec
    }

    fn default_timeout(&self) -> Option<Duration> {
        max(self.tcp.default_timeout(), self.udp.default_timeout())
    }

    fn call<'a>(&'a self, input: Input, cx: &'a mut Cx) -> BoxFuture<'a, Result<Output>> {
        Box::pin(async move {
            let world = cx.get::<World>().ok_or_else(|| {
                anyhow!("freedom: World is missing from Cx (put World::Stream or World::Datagram)")
            })?;
            match *world {
                World::Datagram => self
                    .udp
                    .call(input, cx)
                    .await
                    .map_err(|e| anyhow!("freedom udp error: {e:#}")),
                World::Stream => self
                    .tcp
                    .call(input, cx)
                    .await
                    .map_err(|e| anyhow!("freedom tcp error: {e:#}")),
            }
        })
    }
}
