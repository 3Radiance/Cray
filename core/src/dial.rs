use crate::api::{BoxedDatagram, BoxedStream, ConnectRequest, Input, Output};
use crate::chain::{Chain, Entry};
use crate::cx::Cx;
use crate::dgram::DatagramDuplex;
use crate::engine::with_timeout;
use crate::log_tag;
use anyhow::{Result, anyhow, bail};
use std::sync::{Arc, Mutex};

#[derive(Clone)]
pub enum Dialer {
    Chain(Arc<Chain>),
    Stage {
        below: Arc<Dialer>,
        stage: Arc<Entry>,
    },
    Once(Arc<Mutex<Option<BoxedStream>>>),
    DgramStage {
        below: Arc<Dialer>,
        stage: Arc<Entry>,
    },
    DgramOnce(Arc<Mutex<Option<BoxedDatagram>>>),
    None,
}
impl Dialer {
    pub async fn dial_to(&self, cx: &Cx, target: ConnectRequest) -> Result<BoxedStream> {
        match self {
            Dialer::Chain(chain) => {
                let mut cx = cx.clone();
                cx.put(target);
                let mut input = Input::None;
                for e in &chain.entries {
                    log_tag!(debug, "CHAIN", "calling layer: {}", e.name);
                    match with_timeout(&e.name, e.timeout, e.layer.call(input, &mut cx)).await? {
                        Output::Stream(s) => input = Input::Stream(s),
                        Output::Datagram(s) => input = Input::Datagram(s),
                        Output::Skip(inp) => input = inp,
                        _ => bail!("dial chain: layer '{}' must give a single stream", e.name),
                    }
                }
                input.stream()
            }
            Dialer::Stage { below, stage } => {
                let (a, b) = tokio::io::duplex(32 * 1024);
                let mut c = cx.clone();
                c.put(target);
                c.put((**below).clone());
                let st = stage.clone();
                tokio::spawn(async move {
                    log_tag!(debug, "CHAIN", "calling stage: {}", st.name);
                    if let Err(e) = st.layer.call(Input::Stream(Box::pin(b)), &mut c).await {
                        log_tag!(error, "CHAIN", "stage '{}': {:#}", st.name, e);
                    }
                });
                Ok(Box::pin(a))
            }
            Dialer::Once(slot) => slot
                .lock()
                .unwrap()
                .take()
                .ok_or_else(|| anyhow!("Once dialer: stream already taken")),

            Dialer::None => {
                bail!("Dialer None")
            }
            _ => bail!("dial_to called on datagram dialer, use dial_to_datagram"),
        }
    }

    pub async fn dial_to_datagram(&self, cx: &Cx, target: ConnectRequest) -> Result<BoxedDatagram> {
        match &self {
            Dialer::Chain(chain) => {
                let mut cx = cx.clone();
                cx.put(target);
                let mut input = Input::None;
                for e in &chain.entries {
                    log_tag!(debug, "CHAIN", "calling layer: {}", e.name);
                    match with_timeout(&e.name, e.timeout, e.layer.call(input, &mut cx)).await? {
                        Output::Stream(s) => input = Input::Stream(s),
                        Output::Datagram(s) => input = Input::Datagram(s),
                        Output::Skip(inp) => input = inp,
                        _ => bail!("dial chain: layer '{}' must give a single datagram", e.name),
                    }
                }
                input.datagram()
            }
            Dialer::DgramStage { below, stage } => {
                let (a, b) = DatagramDuplex::new(64);
                let mut c = cx.clone();
                c.put(target);
                c.put((**below).clone());
                let st = stage.clone();
                tokio::spawn(async move {
                    log_tag!(debug, "CHAIN", "calling stage: {}", st.name);
                    if let Err(e) = st.layer.call(Input::Datagram(Box::pin(b)), &mut c).await {
                        log_tag!(error, "CHAIN", "stage '{}': {:#}", st.name, e);
                    }
                });
                Ok(Box::pin(a))
            }
            Dialer::DgramOnce(once) => once
                .lock()
                .unwrap()
                .take()
                .ok_or_else(|| anyhow!("Once dialer: datagram already taken")),
            Dialer::None => {
                bail!("Dialer None")
            }
            _ => bail!("dial_to_datagram called on stream dialer, use dial_to"),
        }
    }
}
