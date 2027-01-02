use anyhow::Result;
use serde::Deserialize;

use super::Config;
use super::auth::AuthSection;
use super::duration::{RawDuration, apply_required_duration};
use super::tls::TlsSection;

#[derive(Debug, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct McpSection {
    enabled: Option<bool>,
    listen_address: Option<String>,
    allow_insecure_remote: Option<bool>,
    default_limit: Option<usize>,
    max_limit: Option<usize>,
    statement_timeout: Option<RawDuration>,
    max_connections: Option<usize>,
    request_timeout: Option<RawDuration>,
    max_response_bytes: Option<usize>,
    max_text_query_bytes: Option<usize>,
    max_sql_bytes: Option<usize>,
    auth: Option<AuthSection>,
    tls: Option<TlsSection>,
}

impl McpSection {
    pub(crate) fn apply_to(self, config: &mut Config) -> Result<()> {
        let mcp = &mut config.mcp;
        if let Some(value) = self.enabled {
            mcp.enabled = value;
        }
        if let Some(value) = self.listen_address {
            mcp.listen_address = value;
        }
        if let Some(value) = self.allow_insecure_remote {
            mcp.allow_insecure_remote = value;
        }
        if let Some(value) = self.default_limit {
            mcp.default_limit = value;
        }
        if let Some(value) = self.max_limit {
            mcp.max_limit = value;
        }
        apply_required_duration(
            &mut mcp.statement_timeout,
            self.statement_timeout,
            "mcp.statement_timeout",
        )?;
        if let Some(value) = self.max_connections {
            mcp.max_connections = value;
        }
        apply_required_duration(
            &mut mcp.request_timeout,
            self.request_timeout,
            "mcp.request_timeout",
        )?;
        if let Some(value) = self.max_response_bytes {
            mcp.max_response_bytes = value;
        }
        if let Some(value) = self.max_text_query_bytes {
            mcp.max_text_query_bytes = value;
        }
        if let Some(value) = self.max_sql_bytes {
            mcp.max_sql_bytes = value;
        }
        if let Some(section) = self.auth {
            mcp.auth = section.apply_to()?;
        }
        if let Some(section) = self.tls {
            mcp.tls = Some(section.apply_to()?);
        }
        Ok(())
    }
}
