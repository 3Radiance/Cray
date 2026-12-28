use crate::api::{BoxedDatagram, BoxedStream, Input};
use crate::chain::{Chain, Entry};
use crate::cx::Cx;
use crate::dgram::DatagramDuplex;
use crate::log_tag;
use anyhow::{Result, anyhow};
use std::sync::{Arc, Mutex};

use crate::lazyconn::lazy_chain;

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
            Dialer::Chain(chain) => lazy_chain(chain.clone(), cx, None, "DIALER").await,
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
}
