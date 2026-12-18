use anyhow::{Context, Result};
use serde::Deserialize;
use std::collections::HashMap;

/// Shared primitives for the second config file (http headers).
///
/// The connection fingerprint (settings, priorities, pseudo headers) lives in
/// [`super::http2::Http2Config`]. Each layer parses the headers file its own
/// way via the [`HeaderProfile`] trait:
/// - `http2` -> [`HttpHeadersConfig`] (flat, no legs)
/// - `xhttp2` -> [`Xh2HeadersConfig`] (uplink / downlink legs)
pub trait HeaderProfile {
    fn apply_http_headers(
        &self,
        method: &http::Method,
        incoming: &http::HeaderMap,
    ) -> anyhow::Result<Vec<(http::header::HeaderName, http::header::HeaderValue)>>;

    fn apply_response_headers(
        &self,
        method: &http::Method,
    ) -> anyhow::Result<Vec<(http::header::HeaderName, http::header::HeaderValue)>>;

    fn apply_reject_headers(
        &self,
    ) -> anyhow::Result<Vec<(http::header::HeaderName, http::header::HeaderValue)>>;

    fn reject_status(&self) -> u16 {
        404
    }

    fn reject_body(&self) -> Option<&[u8]> {
        None
    }
}

#[derive(Debug, Deserialize, Clone)]
#[serde(deny_unknown_fields)]
#[allow(dead_code)]
pub struct HeadersCfg {
    pub headers_order: Option<Vec<String>>,
    pub http_headers: Option<HashMap<String, Option<String>>>,
}

#[derive(Debug, Deserialize, Clone)]
#[serde(deny_unknown_fields)]
#[allow(dead_code)]
pub struct RejectCfg {
    pub headers_order: Option<Vec<String>>,
    pub http_headers: Option<HashMap<String, Option<String>>>,

    #[serde(default)]
    pub body_path: Option<String>,
}

#[derive(Debug, Deserialize, Clone)]
#[serde(deny_unknown_fields)]
#[allow(dead_code)]
pub struct MethodHeaders {
    pub headers_order: Option<Vec<String>>,
    pub http_headers: Option<HashMap<String, Option<String>>>,

    #[serde(default)]
    pub response: Option<HeadersCfg>,
}

/// Headers file for the plain `http2` layer: flat only, legs rejected.
#[derive(Debug, Deserialize, Clone, Default)]
#[serde(deny_unknown_fields)]
#[allow(dead_code)]
pub struct HttpHeadersConfig {
    pub headers_order: Option<Vec<String>>,
    pub http_headers: Option<HashMap<String, Option<String>>>,

    #[serde(default)]
    pub response: Option<HeadersCfg>,

    #[serde(default)]
    pub reject: Option<RejectCfg>,

    #[serde(default)]
    pub reject_status: Option<u16>,

    #[serde(skip)]
    pub reject_body: Option<Vec<u8>>,
}

impl HttpHeadersConfig {
    pub fn load(path: &str) -> Result<Self> {
        let contents = std::fs::read_to_string(path)
            .with_context(|| format!("cannot read http headers profile '{path}'"))?;
        let mut config: Self = toml::from_str(&contents)
            .with_context(|| format!("invalid http headers profile '{path}'"))?;
        if let Some(status) = config.reject_status {
            http::StatusCode::from_u16(status)
                .map_err(|e| anyhow::anyhow!("[HEADERS] invalid reject_status {status}: {e}"))?;
        }
        if let Some(body_path) = config.reject.as_ref().and_then(|r| r.body_path.as_ref()) {
            config.reject_body = Some(std::fs::read(body_path).map_err(|e| {
                anyhow::anyhow!("[HEADERS] cannot read reject body '{body_path}': {e}")
            })?);
        }
        config.validate()?;
        Ok(config)
    }

    pub fn validate(&self) -> Result<()> {
        use http::{HeaderMap, Method};
        self.apply_http_headers(&Method::POST, &HeaderMap::new())?;
        self.apply_response_headers(&Method::POST)?;
        self.apply_reject_headers()?;
        Ok(())
    }
}

impl HeaderProfile for HttpHeadersConfig {
    fn apply_http_headers(
        &self,
        _method: &http::Method,
        incoming: &http::HeaderMap,
    ) -> anyhow::Result<Vec<(http::header::HeaderName, http::header::HeaderValue)>> {
        build_header_list(
            self.headers_order.as_ref(),
            self.http_headers.as_ref(),
            Some(incoming),
        )
    }

    fn apply_response_headers(
        &self,
        _method: &http::Method,
    ) -> anyhow::Result<Vec<(http::header::HeaderName, http::header::HeaderValue)>> {
        match self.response.as_ref() {
            Some(h) => build_header_list(h.headers_order.as_ref(), h.http_headers.as_ref(), None),
            None => Ok(Vec::new()),
        }
    }

    fn apply_reject_headers(
        &self,
    ) -> anyhow::Result<Vec<(http::header::HeaderName, http::header::HeaderValue)>> {
        match self.reject.as_ref() {
            Some(h) => build_header_list(h.headers_order.as_ref(), h.http_headers.as_ref(), None),
            None => Ok(Vec::new()),
        }
    }

    fn reject_status(&self) -> u16 {
        self.reject_status.unwrap_or(404)
    }

    fn reject_body(&self) -> Option<&[u8]> {
        self.reject_body.as_deref()
    }
}

/// Headers file for the `xhttp2` layer: flat fallback + per-leg overrides.
#[derive(Debug, Deserialize, Clone, Default)]
#[serde(deny_unknown_fields)]
#[allow(dead_code)]
pub struct Xh2HeadersConfig {
    pub headers_order: Option<Vec<String>>,
    pub http_headers: Option<HashMap<String, Option<String>>>,

    #[serde(default, alias = "post", alias = "put")]
    pub uplink: Option<MethodHeaders>,
    #[serde(default, alias = "get")]
    pub downlink: Option<MethodHeaders>,

    #[serde(default)]
    pub response: Option<HeadersCfg>,

    #[serde(default)]
    pub reject: Option<RejectCfg>,

    #[serde(default)]
    pub reject_status: Option<u16>,

    #[serde(skip)]
    pub reject_body: Option<Vec<u8>>,

    #[serde(default)]
    pub max_sessions: Option<usize>,

    #[serde(default)]
    pub gc_interval_secs: Option<u64>,

    #[serde(default)]
    pub gc_timeout_secs: Option<u64>,

    #[serde(default)]
    pub retries: Option<u8>,

    #[serde(default)]
    pub retry_timeout_ms: Option<u64>,
}

impl Xh2HeadersConfig {
    pub fn load(path: &str) -> Result<Self> {
        let contents = std::fs::read_to_string(path)
            .with_context(|| format!("cannot read xhttp2 headers profile '{path}'"))?;
        let mut config: Self = toml::from_str(&contents)
            .with_context(|| format!("invalid xhttp2 headers profile '{path}'"))?;
        if let Some(status) = config.reject_status {
            http::StatusCode::from_u16(status)
                .map_err(|e| anyhow::anyhow!("[XH2] invalid reject_status {status}: {e}"))?;
        }
        if let Some(body_path) = config.reject.as_ref().and_then(|r| r.body_path.as_ref()) {
            config.reject_body = Some(std::fs::read(body_path).map_err(|e| {
                anyhow::anyhow!("[XH2] cannot read reject body '{body_path}': {e}")
            })?);
        }
        config.validate()?;
        Ok(config)
    }

    pub fn validate(&self) -> Result<()> {
        use http::{HeaderMap, Method};
        self.apply_http_headers(&Method::GET, &HeaderMap::new())?;
        self.apply_http_headers(&Method::POST, &HeaderMap::new())?;
        self.apply_response_headers(&Method::GET)?;
        self.apply_response_headers(&Method::POST)?;
        self.apply_reject_headers()?;
        Ok(())
    }
}

impl HeaderProfile for Xh2HeadersConfig {
    fn apply_http_headers(
        &self,
        method: &http::Method,
        incoming: &http::HeaderMap,
    ) -> anyhow::Result<Vec<(http::header::HeaderName, http::header::HeaderValue)>> {
        let (order, map) = if *method == http::Method::GET {
            match &self.downlink {
                Some(h) => (
                    h.headers_order.as_ref().or(self.headers_order.as_ref()),
                    h.http_headers.as_ref().or(self.http_headers.as_ref()),
                ),
                None => (self.headers_order.as_ref(), self.http_headers.as_ref()),
            }
        } else {
            match &self.uplink {
                Some(h) => (
                    h.headers_order.as_ref().or(self.headers_order.as_ref()),
                    h.http_headers.as_ref().or(self.http_headers.as_ref()),
                ),
                None => (self.headers_order.as_ref(), self.http_headers.as_ref()),
            }
        };

        build_header_list(order, map, Some(incoming))
    }

    fn apply_response_headers(
        &self,
        method: &http::Method,
    ) -> anyhow::Result<Vec<(http::header::HeaderName, http::header::HeaderValue)>> {
        let specific = match *method {
            http::Method::GET => self
                .downlink
                .as_ref()
                .and_then(|h| h.response.as_ref())
                .or(self.response.as_ref()),
            _ => self
                .uplink
                .as_ref()
                .and_then(|h| h.response.as_ref())
                .or(self.response.as_ref()),
        };

        let (order, map) = match specific {
            Some(h) => (h.headers_order.as_ref(), h.http_headers.as_ref()),
            None => (None, None),
        };

        build_header_list(order, map, None)
    }

    fn apply_reject_headers(
        &self,
    ) -> anyhow::Result<Vec<(http::header::HeaderName, http::header::HeaderValue)>> {
        match self.reject.as_ref() {
            Some(h) => build_header_list(h.headers_order.as_ref(), h.http_headers.as_ref(), None),
            None => Ok(Vec::new()),
        }
    }

    fn reject_status(&self) -> u16 {
        self.reject_status.unwrap_or(404)
    }

    fn reject_body(&self) -> Option<&[u8]> {
        self.reject_body.as_deref()
    }
}

pub(crate) fn build_header_list(
    order: Option<&Vec<String>>,
    map: Option<&HashMap<String, Option<String>>>,
    incoming: Option<&http::HeaderMap>,
) -> anyhow::Result<Vec<(http::header::HeaderName, http::header::HeaderValue)>> {
    use http::header::{HeaderName, HeaderValue};
    use std::collections::HashSet;

    let mut result = Vec::new();
    let mut processed = HashSet::new();

    if let Some(order) = order {
        for configured_name in order {
            let name_lower = configured_name.to_ascii_lowercase();

            let name = HeaderName::from_bytes(name_lower.as_bytes()).map_err(|err| {
                anyhow::anyhow!("[HEADERS] invalid header name '{configured_name}': {err}")
            })?;

            processed.insert(name.clone());

            let configured_val = map.as_ref().and_then(|m| m.get(&name_lower));

            match configured_val {
                Some(Some(value)) => {
                    let value = HeaderValue::from_str(value).map_err(|err| {
                        anyhow::anyhow!(
                            "[HEADERS] invalid value for header '{configured_name}': {err}"
                        )
                    })?;
                    result.push((name, value));
                }
                Some(None) => {}
                None => {
                    if let Some(incoming) = incoming {
                        for value in incoming.get_all(&name).iter() {
                            result.push((name.clone(), value.clone()));
                        }
                    }
                }
            }
        }
    }

    if let Some(map) = map {
        for (configured_name, configured_value) in map {
            let name_lower = configured_name.to_ascii_lowercase();

            let name = HeaderName::from_bytes(name_lower.as_bytes()).map_err(|err| {
                anyhow::anyhow!("[HEADERS] invalid header name '{configured_name}': {err}")
            })?;

            if processed.contains(&name) {
                continue;
            }

            processed.insert(name.clone());

            if let Some(value) = configured_value {
                let value = HeaderValue::from_str(value).map_err(|err| {
                    anyhow::anyhow!("[HEADERS] invalid value for header '{configured_name}': {err}")
                })?;
                result.push((name, value));
            }
        }
    }

    if let Some(incoming) = incoming {
        for (name, value) in incoming.iter() {
            if processed.contains(name) {
                continue;
            }
            result.push((name.clone(), value.clone()));
        }
    }

    Ok(result)
}
