pub mod handshake;

use anyhow::{Result, anyhow};
use cray_core::{
    BoxFuture, BoxedStream, BuildCx, ConnectRequest, Cx, Dialer, Input, Key, Layer, Output, Ports,
    Side, World, key, log_tag,
};
use serde::Deserialize;
use std::{sync::Arc, time::Duration};

use crate::{submit_docs, submit_layer};

submit_layer!("uuid", build);
submit_docs!(
    "uuid",
    "eng",
    include_str!("../../../../docs/eng/protocol/uuid.md")
);
submit_docs!(
    "uuid",
    "ru",
    include_str!("../../../../docs/ru/protocol/uuid.md")
);

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct UuidCfg {
    uuid: Option<String>,
}

pub fn build(params: &toml::Table, bcx: &BuildCx) -> Result<Box<dyn Layer>> {
    let cfg: UuidCfg = params.clone().try_into()?;
    let uuid = match cfg.uuid {
        Some(u) => u,
        None => return Err(anyhow!("uuid is required")),
    };
    let uuid = *uuid::Uuid::parse_str(&uuid)
        .map_err(|_| anyhow!("Invalid UUID format"))?
        .to_owned()
        .as_bytes();

    Ok(Box::new(Uuid {
        uuid,
        side: bcx.side,
    }))
}

pub struct Uuid {
    side: Side,
    uuid: [u8; 16],
}

impl Layer for Uuid {
    fn ports(&self) -> Ports {
        Ports::TERMINAL
    }

    fn requires(&self) -> Vec<Key> {
        match self.side {
            Side::Outbound => vec![key::<ConnectRequest>(), key::<Dialer>()],
            _ => vec![key::<Dialer>()],
        }
    }

    fn provides(&self) -> Vec<Key> {
        match self.side {
            Side::Inbound => vec![key::<ConnectRequest>()],
            _ => vec![key::<World>()],
        }
    }

    fn default_timeout(&self) -> Option<Duration> {
        Some(Duration::from_secs(5))
    }

    fn call<'a>(&'a self, input: Input, cx: &'a mut Cx) -> BoxFuture<'a, Result<Output>> {
        Box::pin(async move {
            match self.side {
                Side::Inbound => {
                    let stream: BoxedStream = input.stream()?;
                    let dialer = cx
                        .get::<Dialer>()
                        .ok_or_else(|| anyhow!("no Dialer in Cx"))?;

                    self.server(stream, dialer, cx).await?;
                    Ok(Output::Done)
                }
                Side::Outbound => {
                    let stream: BoxedStream = input.stream()?;
                    let dialer = cx
                        .get::<Dialer>()
                        .ok_or_else(|| anyhow!("no Dialer in Cx"))?;
                    let t = cx
                        .get::<ConnectRequest>()
                        .ok_or_else(|| anyhow!("no ConnectRequest in Cx"))?;
                    let wire = dialer.dial_to(cx).await?.stream()?;

                    self.client(stream, wire, t).await?;

                    Ok(Output::Done)
                }
            }
        })
    }
}

impl Uuid {
    async fn client(
        &self,
        plain: BoxedStream,
        mut wire: BoxedStream,
        t: Arc<ConnectRequest>,
    ) -> Result<()> {
        log_tag!(
            info,
            "UUID",
            "Client Uuid relay started for target {}:{}",
            t.addr,
            t.port
        );
        handshake::client_handshake(&self.uuid, &mut wire, t.port, &t.addr).await?;

        tokio::spawn(async move {
            let mut plain = plain;
            let mut wire = wire;
            if let Err(e) = tokio::io::copy_bidirectional(&mut plain, &mut wire).await {
                log_tag!(error, "UUID", "Error copy_bidirectional: {e}");
            }
        });
        Ok(())
    }

    async fn server<'a>(
        &self,
        mut wire: BoxedStream,
        dialer: Arc<Dialer>,
        cx: &'a mut Cx,
    ) -> Result<()> {
        log_tag!(info, "UUID", "Server UUID relay started");
        let req = handshake::server_handshake(&self.uuid, &mut wire).await?;
        log_tag!(info, "UUID", "Parsed upstream target: {:?}", req);
        cx.put(req);
        let plain = dialer.dial_to(cx).await?.stream()?;
        cx.put(World::Stream);

        tokio::spawn(async move {
            let mut plain = plain;
            let mut wire = wire;
            if let Err(e) = tokio::io::copy_bidirectional(&mut plain, &mut wire).await {
                log_tag!(error, "UUID", "Error copy_bidirectional: {e}");
            }
        });

        Ok(())
    }
}
