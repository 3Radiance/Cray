use anyhow::{Context, Result};
use http2::frame::PseudoId;
use http2::frame::SettingId;
use http2::frame::{Priority, StreamDependency};
use serde::Deserialize;

/// Connection fingerprint only: SETTINGS, priorities, pseudo-header order.
///
/// HTTP headers, responses and xhttp2 legs live in the second config file
/// ([`super::headers::HeadersConfig`]).
#[derive(Debug, Deserialize, Clone)]
#[serde(deny_unknown_fields)]
#[allow(dead_code)]
pub struct Http2Config {
    pub settings: Option<Settings>,
    pub settings_order: Option<Vec<String>>,
    pub connection_window_update: Option<u32>,
    #[serde(default)]
    pub initial_stream_id: Option<u32>,
    #[serde(default)]
    pub priority_frames: Option<Vec<H2PriorityFrame>>,
    #[serde(default)]
    pub headers_priority: Option<H2HeadersPriority>,
    pub pseudo_headers_order: Option<Vec<String>>,
}

#[derive(Debug, Deserialize, Clone)]
#[serde(deny_unknown_fields)]
#[allow(dead_code)]
pub struct H2PriorityFrame {
    pub stream_id: u32,
    pub exclusive: bool,
    pub depends_on: u32,
    pub weight: u8,
}

#[derive(Debug, Deserialize, Clone)]
#[serde(deny_unknown_fields)]
#[allow(dead_code)]
pub struct H2HeadersPriority {
    pub exclusive: bool,
    pub depends_on: u32,
    pub weight: u8,
}

#[derive(Debug, Deserialize, Clone)]
#[serde(deny_unknown_fields)]
#[allow(dead_code)]
pub struct Settings {
    pub header_table_size: Option<u32>,
    pub enable_push: Option<bool>,
    pub max_concurrent_streams: Option<u32>,
    pub initial_window_size: Option<u32>,
    pub max_frame_size: Option<u32>,
    pub max_header_list_size: Option<u32>,
    pub enable_connect_protocol: Option<bool>,
    pub no_rfc7540_priorities: Option<bool>,
}

impl Http2Config {
    pub fn load(path: &str) -> Result<Self> {
        let contents = std::fs::read_to_string(path)
            .with_context(|| format!("cannot read http2 profile '{path}'"))?;
        let config: Http2Config =
            toml::from_str(&contents).with_context(|| format!("invalid http2 profile '{path}'"))?;
        config.validate()?;
        Ok(config)
    }

    pub fn validate(&self) -> Result<()> {
        use anyhow::bail;
        const MAX_WINDOW: u32 = (1 << 31) - 1;
        if let Some(s) = &self.settings {
            if let Some(v) = s.max_frame_size
                && !(16_384..=16_777_215).contains(&v)
            {
                bail!("settings.max_frame_size = {v}: must be in 16384..=16777215");
            }
            if let Some(v) = s.initial_window_size
                && v > MAX_WINDOW
            {
                bail!("settings.initial_window_size = {v}: must be <= {MAX_WINDOW}");
            }
        }
        if let Some(v) = self.connection_window_update
            && v > MAX_WINDOW
        {
            bail!("connection_window_update = {v}: must be <= {MAX_WINDOW}");
        }
        if let Some(id) = self.initial_stream_id
            && id % 2 == 0
        {
            bail!("initial_stream_id = {id}: client stream ids must be odd");
        }
        self.parse_pseudo_headers()?;
        self.parse_settings_order()?;
        Ok(())
    }

    pub fn parse_pseudo_headers(&self) -> anyhow::Result<Vec<PseudoId>> {
        self.pseudo_headers_order
            .as_ref()
            .map(|order| {
                order
                    .iter()
                    .map(|name| match name.as_str() {
                        ":method" => Ok(PseudoId::Method),
                        ":path" => Ok(PseudoId::Path),
                        ":authority" => Ok(PseudoId::Authority),
                        ":scheme" => Ok(PseudoId::Scheme),
                        _ => Err(anyhow::anyhow!("unknown pseudo header: {name}")),
                    })
                    .collect()
            })
            .unwrap_or_else(|| Ok(Vec::new()))
    }

    pub fn parse_settings_order(&self) -> anyhow::Result<Vec<SettingId>> {
        self.settings_order
            .as_ref()
            .map(|order| {
                order
                    .iter()
                    .map(|name| match name.to_ascii_lowercase().as_str() {
                        "header_table_size" => Ok(SettingId::HeaderTableSize),
                        "enable_push" => Ok(SettingId::EnablePush),
                        "max_concurrent_streams" => Ok(SettingId::MaxConcurrentStreams),
                        "initial_window_size" => Ok(SettingId::InitialWindowSize),
                        "max_frame_size" => Ok(SettingId::MaxFrameSize),
                        "max_header_list_size" => Ok(SettingId::MaxHeaderListSize),
                        "enable_connect_protocol" => Ok(SettingId::EnableConnectProtocol),
                        "no_rfc7540_priorities" => Ok(SettingId::NoRfc7540Priorities),
                        _ => Err(anyhow::anyhow!("unknown setting: {name}")),
                    })
                    .collect()
            })
            .unwrap_or_else(|| Ok(Vec::new()))
    }

    pub fn parse_priority_frames(&self) -> Vec<Priority> {
        self.priority_frames
            .as_ref()
            .map(|frames| {
                frames
                    .iter()
                    .map(|frame| {
                        Priority::new(
                            frame.stream_id.into(),
                            StreamDependency::new(
                                frame.depends_on.into(),
                                frame.weight,
                                frame.exclusive,
                            ),
                        )
                    })
                    .collect()
            })
            .unwrap_or_default()
    }

    pub fn parse_headers_priority(&self) -> Option<StreamDependency> {
        self.headers_priority
            .as_ref()
            .map(|p| StreamDependency::new(p.depends_on.into(), p.weight, p.exclusive))
    }

    pub fn encode_alps_payload(&self) -> Vec<u8> {
        let mut bytes = Vec::new();
        if let Some(settings_order) = &self.settings_order
            && let Some(settings) = &self.settings
        {
            for setting_name in settings_order {
                match setting_name.to_ascii_lowercase().as_str() {
                    "header_table_size" => {
                        if let Some(val) = settings.header_table_size {
                            bytes.extend_from_slice(&1u16.to_be_bytes());
                            bytes.extend_from_slice(&val.to_be_bytes());
                        }
                    }
                    "enable_push" => {
                        if let Some(val) = settings.enable_push {
                            bytes.extend_from_slice(&2u16.to_be_bytes());
                            let val = if val { 1u32 } else { 0u32 };
                            bytes.extend_from_slice(&val.to_be_bytes());
                        }
                    }
                    "max_concurrent_streams" => {
                        if let Some(val) = settings.max_concurrent_streams {
                            bytes.extend_from_slice(&3u16.to_be_bytes());
                            bytes.extend_from_slice(&val.to_be_bytes());
                        }
                    }
                    "initial_window_size" => {
                        if let Some(val) = settings.initial_window_size {
                            bytes.extend_from_slice(&4u16.to_be_bytes());
                            bytes.extend_from_slice(&val.to_be_bytes());
                        }
                    }
                    "max_frame_size" => {
                        if let Some(val) = settings.max_frame_size {
                            bytes.extend_from_slice(&5u16.to_be_bytes());
                            bytes.extend_from_slice(&val.to_be_bytes());
                        }
                    }
                    "max_header_list_size" => {
                        if let Some(val) = settings.max_header_list_size {
                            bytes.extend_from_slice(&6u16.to_be_bytes());
                            bytes.extend_from_slice(&val.to_be_bytes());
                        }
                    }
                    "enable_connect_protocol" => {
                        if let Some(val) = settings.enable_connect_protocol {
                            bytes.extend_from_slice(&8u16.to_be_bytes());
                            bytes.extend_from_slice(&(val as u32).to_be_bytes());
                        }
                    }
                    "no_rfc7540_priorities" => {
                        if let Some(val) = settings.no_rfc7540_priorities {
                            bytes.extend_from_slice(&9u16.to_be_bytes());
                            bytes.extend_from_slice(&(val as u32).to_be_bytes());
                        }
                    }
                    _ => {}
                }
            }
        }
        bytes
    }
}
