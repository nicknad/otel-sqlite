use std::time::Duration;

use otel_sqlite_ingress::{AuthConfig, TlsConfig, expand_bind_address};
use serde::Serialize;
use thiserror::Error;

pub const DEFAULT_LISTEN_ADDRESS: &str = "127.0.0.1:8080";
pub const DEFAULT_LIMIT: usize = 100;
pub const DEFAULT_MAX_LIMIT: usize = 1_000;
pub const MAX_LIMIT_CEILING: usize = 10_000;
pub const DEFAULT_STATEMENT_TIMEOUT: Duration = Duration::from_secs(2);
pub const DEFAULT_REQUEST_TIMEOUT: Duration = Duration::from_secs(5);
pub const DEFAULT_MAX_CONNECTIONS: usize = 4;
pub const DEFAULT_MAX_RESPONSE_BYTES: usize = 4 * 1024 * 1024;
pub const DEFAULT_MAX_TEXT_QUERY_BYTES: usize = 1024;
pub const DEFAULT_MAX_SQL_BYTES: usize = 4096;
pub const MAX_RESPONSE_BYTES_CEILING: usize = 64 * 1024 * 1024;
pub const MAX_TEXT_QUERY_BYTES_CEILING: usize = 16 * 1024;
pub const MAX_SQL_BYTES_CEILING: usize = 64 * 1024;
pub const MAX_TIMEOUT: Duration = Duration::from_secs(60 * 60);

#[derive(Debug, Clone)]
pub struct McpConfig {
    pub enabled: bool,
    pub listen_address: String,
    pub allow_insecure_remote: bool,
    pub default_limit: usize,
    pub max_limit: usize,
    pub statement_timeout: Duration,
    pub max_connections: usize,
    pub request_timeout: Duration,
    pub max_response_bytes: usize,
    pub max_text_query_bytes: usize,
    pub max_sql_bytes: usize,
    pub auth: Option<AuthConfig>,
    pub tls: Option<TlsConfig>,
}

impl Default for McpConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            listen_address: DEFAULT_LISTEN_ADDRESS.to_owned(),
            allow_insecure_remote: false,
            default_limit: DEFAULT_LIMIT,
            max_limit: DEFAULT_MAX_LIMIT,
            statement_timeout: DEFAULT_STATEMENT_TIMEOUT,
            max_connections: DEFAULT_MAX_CONNECTIONS,
            request_timeout: DEFAULT_REQUEST_TIMEOUT,
            max_response_bytes: DEFAULT_MAX_RESPONSE_BYTES,
            max_text_query_bytes: DEFAULT_MAX_TEXT_QUERY_BYTES,
            max_sql_bytes: DEFAULT_MAX_SQL_BYTES,
            auth: None,
            tls: None,
        }
    }
}

#[derive(Debug, Error, PartialEq, Eq)]
pub enum McpConfigError {
    #[error("invalid mcp.listen_address `{address}`: {reason}")]
    InvalidListenAddress { address: String, reason: String },
    #[error("mcp.listen_address must use a non-zero port")]
    ZeroPort,
    #[error("mcp.default_limit must be at least 1")]
    ZeroDefaultLimit,
    #[error("mcp.max_limit must be at least 1 and at most {MAX_LIMIT_CEILING}")]
    InvalidMaxLimit,
    #[error("mcp.default_limit must not exceed mcp.max_limit")]
    DefaultAboveMax,
    #[error("mcp.statement_timeout must be greater than 0 and no more than {MAX_TIMEOUT:?}")]
    InvalidStatementTimeout,
    #[error("mcp.request_timeout must be greater than 0 and no more than {MAX_TIMEOUT:?}")]
    InvalidRequestTimeout,
    #[error(
        "mcp.max_connections must be in 1..={}",
        otel_sqlite_storage::read::MAX_READ_CONNECTIONS
    )]
    InvalidMaxConnections,
    #[error(
        "mcp.max_response_bytes must be at least 1024 and at most {MAX_RESPONSE_BYTES_CEILING}"
    )]
    InvalidMaxResponseBytes,
    #[error(
        "mcp.max_text_query_bytes must be at least 1 and at most {MAX_TEXT_QUERY_BYTES_CEILING}"
    )]
    InvalidMaxTextQueryBytes,
    #[error("mcp.max_sql_bytes must be at least 1 and at most {MAX_SQL_BYTES_CEILING}")]
    InvalidMaxSqlBytes,
    #[error(
        "mcp.listen_address `{address}` is non-loopback but no [mcp.tls] is configured; \
         set allow_insecure_remote = true only for an isolated trusted network"
    )]
    RemoteWithoutTls { address: String },
}

impl McpConfig {
    pub fn socket_addr(&self) -> Result<std::net::SocketAddr, McpConfigError> {
        expand_bind_address(&self.listen_address)
            .parse::<std::net::SocketAddr>()
            .map_err(|error| McpConfigError::InvalidListenAddress {
                address: self.listen_address.clone(),
                reason: error.to_string(),
            })
    }

    pub fn validate(&self) -> Result<(), McpConfigError> {
        let addr = self.socket_addr()?;
        if addr.port() == 0 {
            return Err(McpConfigError::ZeroPort);
        }
        if self.default_limit == 0 {
            return Err(McpConfigError::ZeroDefaultLimit);
        }
        if self.max_limit == 0 || self.max_limit > MAX_LIMIT_CEILING {
            return Err(McpConfigError::InvalidMaxLimit);
        }
        if self.default_limit > self.max_limit {
            return Err(McpConfigError::DefaultAboveMax);
        }
        if self.statement_timeout.is_zero() || self.statement_timeout > MAX_TIMEOUT {
            return Err(McpConfigError::InvalidStatementTimeout);
        }
        if self.request_timeout.is_zero() || self.request_timeout > MAX_TIMEOUT {
            return Err(McpConfigError::InvalidRequestTimeout);
        }
        if self.max_connections == 0
            || self.max_connections > otel_sqlite_storage::read::MAX_READ_CONNECTIONS
        {
            return Err(McpConfigError::InvalidMaxConnections);
        }
        if self.max_response_bytes < 1024 || self.max_response_bytes > MAX_RESPONSE_BYTES_CEILING {
            return Err(McpConfigError::InvalidMaxResponseBytes);
        }
        if self.max_text_query_bytes == 0
            || self.max_text_query_bytes > MAX_TEXT_QUERY_BYTES_CEILING
        {
            return Err(McpConfigError::InvalidMaxTextQueryBytes);
        }
        if self.max_sql_bytes == 0 || self.max_sql_bytes > MAX_SQL_BYTES_CEILING {
            return Err(McpConfigError::InvalidMaxSqlBytes);
        }
        if self.enabled
            && !addr.ip().is_loopback()
            && self.tls.is_none()
            && !self.allow_insecure_remote
        {
            return Err(McpConfigError::RemoteWithoutTls {
                address: self.listen_address.clone(),
            });
        }
        Ok(())
    }

    pub fn effective_dump(&self) -> serde_json::Value {
        let mut value = serde_json::json!({
            "enabled": self.enabled,
            "listen_address": self.listen_address,
            "allow_insecure_remote": self.allow_insecure_remote,
            "default_limit": self.default_limit,
            "max_limit": self.max_limit,
            "statement_timeout_ms": self.statement_timeout.as_millis(),
            "max_connections": self.max_connections,
            "request_timeout_ms": self.request_timeout.as_millis(),
            "max_response_bytes": self.max_response_bytes,
            "max_text_query_bytes": self.max_text_query_bytes,
            "max_sql_bytes": self.max_sql_bytes,
            "auth_configured": self.auth.is_some(),
            "tls_configured": self.tls.is_some(),
        });
        if let Some(object) = value.as_object_mut() {
            object.insert(
                "auth_mode".to_owned(),
                if self.auth.is_some() {
                    serde_json::Value::String("token".to_owned())
                } else {
                    serde_json::Value::String("none".to_owned())
                },
            );
        }
        value
    }
}

/// Effective configuration for diagnostics/tests (no credentials or paths).
#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct McpConfigSummary {
    pub enabled: bool,
    pub listen_address: String,
    pub default_limit: usize,
    pub max_limit: usize,
    pub statement_timeout_ms: u128,
    pub auth_configured: bool,
    pub tls_configured: bool,
}

impl McpConfig {
    pub fn summary(&self) -> McpConfigSummary {
        McpConfigSummary {
            enabled: self.enabled,
            listen_address: self.listen_address.clone(),
            default_limit: self.default_limit,
            max_limit: self.max_limit,
            statement_timeout_ms: self.statement_timeout.as_millis(),
            auth_configured: self.auth.is_some(),
            tls_configured: self.tls.is_some(),
        }
    }
}
