use cray_core::{Factory, Registry};
use serde::Deserialize;

pub(crate) fn deserialize_from_str<'de, T, D>(deserializer: D) -> Result<T, D::Error>
where
    T: std::str::FromStr,
    T::Err: std::fmt::Display,
    D: serde::Deserializer<'de>,
{
    let s = String::deserialize(deserializer)?;
    T::from_str(&s).map_err(serde::de::Error::custom)
}

pub(crate) fn deserialize_opt_from_str<'de, T, D>(deserializer: D) -> Result<Option<T>, D::Error>
where
    T: std::str::FromStr,
    T::Err: std::fmt::Display,
    D: serde::Deserializer<'de>,
{
    let opt: Option<String> = Option::deserialize(deserializer)?;
    opt.map(|s| T::from_str(&s).map_err(serde::de::Error::custom))
        .transpose()
}

pub mod crypto;
pub mod dispatch;
pub mod dns;
pub mod fingerprint;
pub mod profiles;
pub mod protocol;
pub mod proxy;
pub mod router;
pub mod tcp;
pub mod transport;
pub mod tun;
pub mod udp;
pub mod unix;
pub mod wrappers;

pub struct LayerEntry {
    pub name: &'static str,
    pub factory: Factory,
}

inventory::collect!(LayerEntry);

pub fn register_all(r: &mut Registry) {
    for entry in inventory::iter::<LayerEntry> {
        r.add(entry.name, entry.factory);
    }
}

#[macro_export]
macro_rules! submit_layer {
    ($name:expr, $factory:expr) => {
        inventory::submit!($crate::LayerEntry {
            name: $name,
            factory: $factory,
        });
    };
}

pub fn register(r: &mut Registry) {
    register_all(r);
}

pub fn layer_docs(name: &str, lang: &str) -> Option<&'static str> {
    match (name, lang) {
        ("tcp", "eng") => Some(include_str!("../../docs/eng/tcp.md")),
        ("tcp", "ru") => Some(include_str!("../../docs/ru/tcp.md")),
        ("unix", "eng") => Some(include_str!("../../docs/eng/unix.md")),
        ("unix", "ru") => Some(include_str!("../../docs/ru/unix.md")),
        ("udp", "eng") => Some(include_str!("../../docs/eng/udp.md")),
        ("udp", "ru") => Some(include_str!("../../docs/ru/udp.md")),
        ("tun", "eng") => Some(include_str!("../../docs/eng/tun.md")),
        ("tun", "ru") => Some(include_str!("../../docs/ru/tun.md")),
        ("dispatch", "eng") => Some(include_str!("../../docs/eng/dispatch.md")),
        ("dispatch", "ru") => Some(include_str!("../../docs/ru/dispatch.md")),
        ("router", "eng") => Some(include_str!("../../docs/eng/router.md")),
        ("router", "ru") => Some(include_str!("../../docs/ru/router.md")),
        ("tls", "eng") => Some(include_str!("../../docs/eng/transport/tls.md")),
        ("tls", "ru") => Some(include_str!("../../docs/ru/transport/tls.md")),
        ("http2", "eng") => Some(include_str!("../../docs/eng/transport/http2.md")),
        ("http2", "ru") => Some(include_str!("../../docs/ru/transport/http2.md")),
        ("xhttp2", "eng") => Some(include_str!("../../docs/eng/transport/xhttp2.md")),
        ("xhttp2", "ru") => Some(include_str!("../../docs/ru/transport/xhttp2.md")),
        ("uuid", "eng") => Some(include_str!("../../docs/eng/protocol/uuid.md")),
        ("uuid", "ru") => Some(include_str!("../../docs/ru/protocol/uuid.md")),
        ("pipe", "eng") => Some(include_str!("../../docs/eng/protocol/pipe.md")),
        ("pipe", "ru") => Some(include_str!("../../docs/ru/protocol/pipe.md")),
        ("http-proxy", "eng") => Some(include_str!("../../docs/eng/proxy/http-proxy.md")),
        ("http-proxy", "ru") => Some(include_str!("../../docs/ru/proxy/http-proxy.md")),
        ("jitter", "eng") => Some(include_str!("../../docs/eng/wrappers/jitter.md")),
        ("jitter", "ru") => Some(include_str!("../../docs/ru/wrappers/jitter.md")),
        ("fragment", "eng") => Some(include_str!("../../docs/eng/wrappers/fragment.md")),
        ("fragment", "ru") => Some(include_str!("../../docs/ru/wrappers/fragment.md")),
        ("pad", "eng") => Some(include_str!("../../docs/eng/wrappers/pad.md")),
        ("pad", "ru") => Some(include_str!("../../docs/ru/wrappers/pad.md")),
        ("auth", "eng") => Some(include_str!("../../docs/eng/wrappers/auth.md")),
        ("auth", "ru") => Some(include_str!("../../docs/ru/wrappers/auth.md")),
        ("resolver", "eng") => Some(include_str!("../../docs/eng/dns/resolver.md")),
        ("resolver", "ru") => Some(include_str!("../../docs/ru/dns/resolver.md")),
        ("forwarder", "eng") => Some(include_str!("../../docs/eng/dns/forwarder.md")),
        ("forwarder", "ru") => Some(include_str!("../../docs/ru/dns/forwarder.md")),
        _ => None,
    }
}
