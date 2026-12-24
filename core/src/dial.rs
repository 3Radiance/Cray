use crate::api::{BoxedDatagram, BoxedStream, Input, Output};
use crate::chain::{Chain, Entry};
use crate::cx::Cx;
use crate::dgram::DatagramDuplex;
use crate::engine::with_timeout;
use crate::log_tag;
use anyhow::{Ok, Result, anyhow, bail};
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
}
impl Dialer {
    pub async fn dial_to<'a>(&self, cx: &'a mut Cx) -> Result<Input> {
        match self {
            Dialer::Chain(chain) => {
                let mut input = Input::None;
                for e in &chain.entries {
                    log_tag!(debug, "DIALER", "calling layer: {}", e.name);
                    match with_timeout(&e.name, e.timeout, e.layer.call(input, cx)).await? {
                        Output::Stream(s) => input = Input::Stream(s),
                        Output::Datagram(s) => input = Input::Datagram(s),
                        Output::Skip(inp) => input = inp,
                        _ => bail!("dial chain: layer '{}' must give a single", e.name),
                    }
                }
                Ok(input)
            }
            Dialer::Stage { below, stage } => {
                let (a, b) = tokio::io::duplex(32 * 1024);
                let mut cx = cx.clone();
                cx.put((**below).clone());
                let st = stage.clone();
                tokio::spawn(async move {
                    log_tag!(debug, "DIALER", "calling stage: {}", st.name);
                    if let Err(e) = st.layer.call(Input::Stream(Box::pin(b)), &mut cx).await {
                        log_tag!(error, "DIALER", "stage '{}': {:#}", st.name, e);
                    }
                });
                Ok(Input::Stream(Box::pin(a)))
            }
            Dialer::Once(slot) => {
                let slot = slot
                    .lock()
                    .unwrap()
                    .take()
                    .ok_or_else(|| anyhow!("Once dialer: stream already taken"))?;
                Ok(Input::Stream(slot))
            }

            Dialer::DgramStage { below, stage } => {
                let (a, b) = DatagramDuplex::new(64);
                let mut cx = cx.clone();
                cx.put((**below).clone());
                let st = stage.clone();
                tokio::spawn(async move {
                    log_tag!(debug, "DIALER", "calling stage: {}", st.name);
                    if let Err(e) = st.layer.call(Input::Datagram(Box::pin(b)), &mut cx).await {
                        log_tag!(error, "DIALER", "stage '{}': {:#}", st.name, e);
                    }
                });
                Ok(Input::Datagram(Box::pin(a)))
            }
            Dialer::DgramOnce(once) => {
                let once = once
                    .lock()
                    .unwrap()
                    .take()
                    .ok_or_else(|| anyhow!("Once dialer: datagram already taken"))?;
                Ok(Input::Datagram(once))
            }
        }
    }
    pub async fn dial_to_stream<'a>(&self, cx: &'a mut Cx) -> Result<BoxedStream> {
        match self {
            Dialer::Chain(chain) => {
                let mut input = Input::None;
                for e in &chain.entries {
                    log_tag!(debug, "DIALER", "calling layer: {}", e.name);
                    match with_timeout(&e.name, e.timeout, e.layer.call(input, cx)).await? {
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
                let mut cx = cx.clone();
                cx.put((**below).clone());
                let st = stage.clone();
                tokio::spawn(async move {
                    log_tag!(debug, "DIALER", "calling stage: {}", st.name);
                    if let Err(e) = st.layer.call(Input::Stream(Box::pin(b)), &mut cx).await {
                        log_tag!(error, "DIALER", "stage '{}': {:#}", st.name, e);
                    }
                });
                Ok(Box::pin(a))
            }
            Dialer::Once(slot) => slot
                .lock()
                .unwrap()
                .take()
                .ok_or_else(|| anyhow!("Once dialer: stream already taken")),

            _ => bail!("dial_to called on datagram dialer, use dial_to_datagram"),
        }
    }

    pub async fn dial_to_datagram<'a>(&self, cx: &'a mut Cx) -> Result<BoxedDatagram> {
        match &self {
            Dialer::Chain(chain) => {
                let mut input = Input::None;
                for e in &chain.entries {
                    log_tag!(debug, "DIALER", "calling layer: {}", e.name);
                    match with_timeout(&e.name, e.timeout, e.layer.call(input, cx)).await? {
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
                let mut cx = cx.clone();
                cx.put((**below).clone());
                let st = stage.clone();
                tokio::spawn(async move {
                    log_tag!(debug, "DIALER", "calling stage: {}", st.name);
                    if let Err(e) = st.layer.call(Input::Datagram(Box::pin(b)), &mut cx).await {
                        log_tag!(error, "DIALER", "stage '{}': {:#}", st.name, e);
                    }
                });
                Ok(Box::pin(a))
            }
            Dialer::DgramOnce(once) => once
                .lock()
                .unwrap()
                .take()
                .ok_or_else(|| anyhow!("Once dialer: datagram already taken")),
            _ => bail!("dial_to_datagram called on stream dialer, use dial_to"),
        }
    }
}
