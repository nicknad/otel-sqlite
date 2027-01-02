#![cfg_attr(test, allow(clippy::unwrap_used))]

pub mod config;
mod server;
mod tools;

pub use config::{
    DEFAULT_LIMIT, DEFAULT_LISTEN_ADDRESS, DEFAULT_MAX_CONNECTIONS, DEFAULT_MAX_LIMIT,
    DEFAULT_MAX_RESPONSE_BYTES, DEFAULT_MAX_SQL_BYTES, DEFAULT_MAX_TEXT_QUERY_BYTES,
    DEFAULT_REQUEST_TIMEOUT, DEFAULT_STATEMENT_TIMEOUT, McpConfig, McpConfigError,
};
pub use server::{McpError, McpHandle, McpRuntime, build_runtime, validate_tls_material};
pub use tools::ServingProbe;
