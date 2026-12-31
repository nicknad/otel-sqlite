use std::net::SocketAddr;
use std::path::PathBuf;
use std::time::Duration;

use otel_sqlite_core::storage::DurabilityMode;
use thiserror::Error;

use crate::admission::AdmissionPolicy;
use crate::error::IngressError;

/// Server-side TLS material. `client_ca` present ⇒ mandatory mTLS: only
/// clients presenting a certificate signed by that CA are accepted.
#[derive(Debug, Clone)]
pub struct TlsConfig {
    pub cert: PathBuf,
    pub key: PathBuf,
    pub client_ca: Option<PathBuf>,
}

/// Bearer-token authentication. The file holds one token per line; every
/// line is valid, which makes rotation "append new, migrate, remove old"
/// without restarting.
#[derive(Debug, Clone)]
pub struct AuthConfig {
    pub token_file: PathBuf,
}

/// Default ingress bind: loopback-only. Operators that must accept remote
/// traffic set an explicit non-loopback `listen_address` together with
/// `[tls]`/`[auth]`; a bare `":port"` still expands to all interfaces for
/// backwards compatibility (see `socket_addr`), but it is never the default.
pub const DEFAULT_LISTEN_ADDRESS: &str = "127.0.0.1:4317";
pub const DEFAULT_MAX_RECV_MSG_SIZE: usize = 16 * 1024 * 1024;
/// Default cap on concurrent OTLP exports. Applied twice: as the HTTP/2
/// `max_concurrent_streams` per connection, and as a process-wide semaphore
/// guarding the logs service (see `LogsIngress::new`), so total in-flight exports
/// never exceed this even across many connections.
/// Worst-case in-flight request bytes are roughly
/// `max_concurrent_streams * max_recv_msg_size` (64 * 16 MiB = 1 GiB at the
/// defaults, before JSON/FTS/fingerprint expansion), so raise it only
/// together with memory headroom. Per-request CPU/alloc inside that budget
/// is bounded separately by the per-record caps below plus the mapping
/// timeout.
pub const DEFAULT_MAX_CONCURRENT_STREAMS: u32 = 64;
/// Maximum number of proto→model mapping jobs admitted to tokio's blocking
/// pool at once. `spawn_blocking` cannot be cancelled, so a timed-out request
/// keeps its mapping job (and the request it owns) alive; this bounds that
/// retained work to `mapping_concurrency × grpc_max_recv_msg_size`. The
/// default is twice the default stream cap, which stays well inside the
/// blocking pool.
pub const DEFAULT_MAPPING_CONCURRENCY: usize = 2 * DEFAULT_MAX_CONCURRENT_STREAMS as usize;
/// Upper bound accepted for `mapping_concurrency`; tokio's blocking pool
/// defaults to 512 threads, so more permits only grow the queue and the
/// memory it can retain.
pub const MAX_MAPPING_CONCURRENCY: usize = 512;
pub const DEFAULT_SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(30);
/// Default budget for the occupancy admission policy (A1): reject whole
/// when the estimated queue wait exceeds two seconds.
pub const DEFAULT_ADMIT_MAX_WAIT: Duration = Duration::from_secs(2);
/// Upper bound on how long one export handler waits for its proto→model
/// mapping task (M5). A wedged or hostile mapping job must fail its RPC
/// instead of holding a stream slot (and a process-wide concurrency permit)
/// forever; the handler answers `UNAVAILABLE` so exporters retry.
///
/// Tokio cannot cancel a `spawn_blocking` task: on timeout the request future
/// is released (freeing its stream slot and permit so retries can proceed),
/// but the blocking task itself runs to completion in the background.
pub const MAPPING_TIMEOUT: Duration = Duration::from_secs(30);
pub const DEFAULT_MAX_RECORDS_PER_REQUEST: usize = 100_000;
/// Per-record attribute cap: bounds the `attributes` vector that rides on a
/// single log record (resource and scope attribute vectors are each held to
/// the same bound). The gRPC message size already bounds the request total;
/// this bounds the per-record CPU/alloc an attacker can force with one record
/// inside that budget.
pub const DEFAULT_MAX_ATTRIBUTES_PER_RECORD: usize = 1_000;
/// Max bytes for a single attribute key (`KeyValue.key`; scope names etc. are
/// held to the value bound below where applicable).
pub const DEFAULT_MAX_ATTRIBUTE_KEY_BYTES: usize = 512;
/// Max bytes for a single attribute string/bytes value.
pub const DEFAULT_MAX_ATTRIBUTE_VALUE_BYTES: usize = 64 * 1024;
/// Max bytes for a scalar log body (`StringValue`/`BytesValue` rendered as text).
/// Structured bodies (`ArrayValue`/`KvlistValue`) are bounded by the attribute
/// byte bounds plus `MAX_NESTING_DEPTH` instead.
pub const DEFAULT_MAX_BODY_BYTES: usize = 1024 * 1024;
/// Default cap on span events per span.
pub const DEFAULT_MAX_SPAN_EVENTS_PER_SPAN: usize = 128;
/// Default cap on span links per span.
pub const DEFAULT_MAX_SPAN_LINKS_PER_SPAN: usize = 128;

/// Aggregate scope-metadata expansion budget per request: the estimated model
/// bytes of one `ScopeLogs` metadata block (name + version + schema URL +
/// attributes) multiplied by the number of member records.
///
/// Mapped records share one `InstrumentationScope` per group, so this product is a
/// conservative worst-case bound rather than the actual mapped footprint: it
/// still rejects a small scope block repeated across the 100k-record cap that
/// would have forced multi-GiB mappings (and as many duplicated JSON bytes in
/// SQLite) under the old per-record copy model. Defaults to one wire budget
/// (`DEFAULT_MAX_RECV_MSG_SIZE`), so scope expansion can never exceed the
/// memory the request could already have used on the wire.
pub const DEFAULT_MAX_SCOPE_METADATA_EXPANSION_BYTES: usize = 16 * 1024 * 1024;

/// Largest accepted `max_recv_msg_size` (the per-request wire budget).
pub const MAX_RECV_MSG_SIZE: usize = 256 * 1024 * 1024;

/// Upper bound accepted for `max_concurrent_streams`. Streams are the global
/// inbound-parallelism multiplier, so values above this need an explicit
/// code change — not just a config edit — as justification that the host has
/// the memory headroom (`streams * max_recv_msg_size`).
pub const MAX_CONCURRENT_STREAMS: u32 = 1_024;

pub const MAX_RECORDS_PER_REQUEST: usize = 1_000_000;

/// Operator-tunable upper bounds accepted by [`IngressConfig::validate`]
/// (generous; the wire budget `grpc_max_recv_msg_size` remains the
/// total-request backstop).
pub const MAX_ATTRIBUTES_PER_RECORD: usize = 100_000;
pub const MAX_ATTRIBUTE_KEY_BYTES: usize = 16_384;
pub const MAX_ATTRIBUTE_VALUE_BYTES: usize = 4 * 1024 * 1024;
pub const MAX_BODY_BYTES: usize = 16 * 1024 * 1024;
pub const MAX_SCOPE_METADATA_EXPANSION_BYTES: usize = 256 * 1024 * 1024;
pub const MAX_SPAN_EVENTS_PER_SPAN: usize = 100_000;
pub const MAX_SPAN_LINKS_PER_SPAN: usize = 100_000;

#[derive(Debug, Clone)]
pub struct IngressConfig {
    pub listen_address: String,
    pub max_recv_msg_size: usize,
    pub max_concurrent_streams: u32,
    /// Maximum mapping jobs (running or queued) on the blocking pool at once.
    /// Bounds memory retained by mapping work that outlives its request
    /// deadline. See [`DEFAULT_MAPPING_CONCURRENCY`].
    pub mapping_concurrency: usize,
    pub shutdown_timeout: Duration,
    pub max_records_per_request: usize,
    /// See `DEFAULT_MAX_ATTRIBUTES_PER_RECORD`.
    pub max_attributes_per_record: usize,
    /// See `DEFAULT_MAX_ATTRIBUTE_KEY_BYTES`.
    pub max_attribute_key_bytes: usize,
    /// See `DEFAULT_MAX_ATTRIBUTE_VALUE_BYTES`.
    pub max_attribute_value_bytes: usize,
    /// See `DEFAULT_MAX_BODY_BYTES`.
    pub max_body_bytes: usize,
    /// See `DEFAULT_MAX_SCOPE_METADATA_EXPANSION_BYTES`.
    pub max_scope_metadata_expansion_bytes: usize,
    /// See `DEFAULT_MAX_SPAN_EVENTS_PER_SPAN`.
    pub max_span_events_per_span: usize,
    /// See `DEFAULT_MAX_SPAN_LINKS_PER_SPAN`.
    pub max_span_links_per_span: usize,
    /// When to acknowledge OTLP export requests. `Commit` (the default)
    /// holds each response until the storage writer has committed the
    /// accepted records; `Enqueue` acknowledges as soon as they entered the
    /// bounded ingest queue (acknowledged records may be lost on a crash).
    pub durability_mode: DurabilityMode,
    pub tls: Option<TlsConfig>,
    pub auth: Option<AuthConfig>,
    /// Which admission-shed policy the logs handler enforces (see
    /// [`crate::admission`] and ADR 0005). `None` is today's behaviour.
    pub admission_policy: AdmissionPolicy,
    /// The occupancy policy's server-chosen budget: reject a request
    /// whole when the estimated queue wait exceeds it.
    pub admit_max_wait: Duration,
}

impl Default for IngressConfig {
    fn default() -> Self {
        Self {
            listen_address: DEFAULT_LISTEN_ADDRESS.to_owned(),
            max_recv_msg_size: DEFAULT_MAX_RECV_MSG_SIZE,
            max_concurrent_streams: DEFAULT_MAX_CONCURRENT_STREAMS,
            mapping_concurrency: DEFAULT_MAPPING_CONCURRENCY,
            shutdown_timeout: DEFAULT_SHUTDOWN_TIMEOUT,
            max_records_per_request: DEFAULT_MAX_RECORDS_PER_REQUEST,
            max_attributes_per_record: DEFAULT_MAX_ATTRIBUTES_PER_RECORD,
            max_attribute_key_bytes: DEFAULT_MAX_ATTRIBUTE_KEY_BYTES,
            max_attribute_value_bytes: DEFAULT_MAX_ATTRIBUTE_VALUE_BYTES,
            max_body_bytes: DEFAULT_MAX_BODY_BYTES,
            max_scope_metadata_expansion_bytes: DEFAULT_MAX_SCOPE_METADATA_EXPANSION_BYTES,
            max_span_events_per_span: DEFAULT_MAX_SPAN_EVENTS_PER_SPAN,
            max_span_links_per_span: DEFAULT_MAX_SPAN_LINKS_PER_SPAN,
            durability_mode: DurabilityMode::default(),
            tls: None,
            auth: None,
            admission_policy: AdmissionPolicy::default(),
            admit_max_wait: DEFAULT_ADMIT_MAX_WAIT,
        }
    }
}

/// Expands a bare `":port"` into `"0.0.0.0:port"` so the result always parses
/// as a [`SocketAddr`]; any other form is returned unchanged.
pub fn expand_bind_address(address: &str) -> String {
    if address.starts_with(':') {
        format!("0.0.0.0{address}")
    } else {
        address.to_owned()
    }
}

/// An [`IngressConfig`] that cannot serve traffic.
#[derive(Debug, Clone, PartialEq, Error)]
pub enum IngressConfigError {
    /// A knob sits outside the range this crate publishes for it.
    #[error("config key `{key}` must be in the range {minimum}..={maximum}; got {value}")]
    OutOfRange {
        key: &'static str,
        minimum: u64,
        maximum: u64,
        value: u64,
    },
    /// `listen_address` does not parse as `IP:port` or a bare `:port`.
    #[error("invalid listen_address `{listen_address}`: {source}")]
    InvalidListenAddress {
        listen_address: String,
        source: std::net::AddrParseError,
    },
    /// The graceful-drain budget must be positive.
    #[error("config key `shutdown_timeout` must be greater than zero")]
    ZeroShutdownTimeout,
}

impl IngressConfig {
    /// Rejects values no ingress can serve: a bind address that does not
    /// parse, a zero drain budget, and any wire or mapping limit outside its
    /// published range.
    ///
    /// The binary applies the same rules while loading its config file; this
    /// method protects library embedders that build the struct directly,
    /// keeping this type the single owner of every ingress invariant.
    pub fn validate(&self) -> Result<(), IngressConfigError> {
        expand_bind_address(&self.listen_address)
            .parse::<SocketAddr>()
            .map_err(|source| IngressConfigError::InvalidListenAddress {
                listen_address: self.listen_address.clone(),
                source,
            })?;
        if self.shutdown_timeout.is_zero() {
            return Err(IngressConfigError::ZeroShutdownTimeout);
        }
        // A message floor of 1 KiB rejects obviously broken budgets while
        // staying far above header overhead.
        Self::ensure_range(
            "grpc_max_recv_msg_size",
            self.max_recv_msg_size,
            1024,
            MAX_RECV_MSG_SIZE,
        )?;
        Self::ensure_range(
            "grpc_max_concurrent_streams",
            self.max_concurrent_streams as usize,
            1,
            MAX_CONCURRENT_STREAMS as usize,
        )?;
        Self::ensure_range(
            "mapping_concurrency",
            self.mapping_concurrency,
            1,
            MAX_MAPPING_CONCURRENCY,
        )?;
        Self::ensure_range(
            "max_records_per_request",
            self.max_records_per_request,
            1,
            MAX_RECORDS_PER_REQUEST,
        )?;
        Self::ensure_range(
            "max_attributes_per_record",
            self.max_attributes_per_record,
            1,
            MAX_ATTRIBUTES_PER_RECORD,
        )?;
        Self::ensure_range(
            "max_attribute_key_bytes",
            self.max_attribute_key_bytes,
            1,
            MAX_ATTRIBUTE_KEY_BYTES,
        )?;
        Self::ensure_range(
            "max_attribute_value_bytes",
            self.max_attribute_value_bytes,
            1,
            MAX_ATTRIBUTE_VALUE_BYTES,
        )?;
        Self::ensure_range("max_body_bytes", self.max_body_bytes, 1, MAX_BODY_BYTES)?;
        // One wire budget of scope expansion is the floor: below it, a modest
        // scope block repeated across a full request would be rejected
        // wholesale instead of bounding the expansion.
        Self::ensure_range(
            "max_scope_metadata_expansion_bytes",
            self.max_scope_metadata_expansion_bytes,
            1024,
            MAX_SCOPE_METADATA_EXPANSION_BYTES,
        )?;
        Self::ensure_range(
            "max_span_events_per_span",
            self.max_span_events_per_span,
            1,
            MAX_SPAN_EVENTS_PER_SPAN,
        )?;
        Self::ensure_range(
            "max_span_links_per_span",
            self.max_span_links_per_span,
            1,
            MAX_SPAN_LINKS_PER_SPAN,
        )?;
        // Very large wire budgets multiply by the stream count into
        // gigabytes of worst-case inbound buffering; make sure operators
        // raising them past this mark see the cost in the logs (startup
        // only).
        if self.max_recv_msg_size > 64 * 1024 * 1024 {
            tracing::warn!(
                grpc_max_recv_msg_size = self.max_recv_msg_size,
                grpc_max_concurrent_streams = self.max_concurrent_streams,
                "large grpc_max_recv_msg_size multiplies by the stream count into GiB-scale inbound buffering; raise host memory accordingly",
            );
        }
        Ok(())
    }

    fn ensure_range(
        key: &'static str,
        value: usize,
        minimum: usize,
        maximum: usize,
    ) -> Result<(), IngressConfigError> {
        if value < minimum || value > maximum {
            return Err(IngressConfigError::OutOfRange {
                key,
                minimum: minimum as u64,
                maximum: maximum as u64,
                value: value as u64,
            });
        }
        Ok(())
    }

    /// Parses [`IngressConfig::listen_address`] into a socket address.
    ///
    /// Accepts only `IP:port` or a bare `:port` (which binds all
    /// interfaces as `0.0.0.0:port`); hostnames are not resolved.
    pub fn socket_addr(&self) -> Result<SocketAddr, IngressError> {
        expand_bind_address(&self.listen_address)
            .parse()
            .map_err(|source| IngressError::InvalidListenAddress {
                listen_address: self.listen_address.clone(),
                source,
            })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn socket_addr_accepts_ip_and_expands_bare_port_to_all_interfaces() {
        let ip = IngressConfig {
            listen_address: "127.0.0.1:4317".to_owned(),
            ..IngressConfig::default()
        };
        assert_eq!(
            ip.socket_addr().expect("valid ip:port"),
            "127.0.0.1:4317".parse().unwrap()
        );

        let bare = IngressConfig {
            listen_address: ":4317".to_owned(),
            ..IngressConfig::default()
        };
        assert_eq!(
            bare.socket_addr().expect("bare port expands"),
            "0.0.0.0:4317".parse().unwrap(),
            "a bare `:port` must bind all interfaces"
        );
    }

    #[test]
    fn bind_address_expansion_only_touches_bare_ports() {
        assert_eq!(expand_bind_address(":4317"), "0.0.0.0:4317");
        assert_eq!(expand_bind_address("127.0.0.1:9"), "127.0.0.1:9");
        assert_eq!(expand_bind_address("[::1]:80"), "[::1]:80");
    }

    #[test]
    fn socket_addr_error_names_hostnames_unsupported_and_bare_port_semantics() {
        let config = IngressConfig {
            listen_address: "localhost:4317".to_owned(),
            ..IngressConfig::default()
        };
        let message = config
            .socket_addr()
            .expect_err("hostnames are not supported")
            .to_string();
        assert!(
            message.contains("hostnames are not supported"),
            "unexpected error: {message}"
        );
        assert!(
            message.contains("bare `:port` binds all interfaces"),
            "unexpected error: {message}"
        );
    }

    #[test]
    fn default_config_is_valid() {
        IngressConfig::default()
            .validate()
            .expect("defaults must be usable");
    }

    #[test]
    fn direct_construction_rejects_out_of_range_knobs() {
        macro_rules! reject {
            ($config:expr) => {
                assert!(
                    $config.validate().is_err(),
                    "direct construction must reject nonsense values"
                );
            };
        }
        reject!(IngressConfig {
            listen_address: "not-an-address".to_owned(),
            ..IngressConfig::default()
        });
        reject!(IngressConfig {
            shutdown_timeout: Duration::ZERO,
            ..IngressConfig::default()
        });
        reject!(IngressConfig {
            max_recv_msg_size: 1023,
            ..IngressConfig::default()
        });
        reject!(IngressConfig {
            max_recv_msg_size: MAX_RECV_MSG_SIZE + 1,
            ..IngressConfig::default()
        });
        reject!(IngressConfig {
            max_concurrent_streams: 0,
            ..IngressConfig::default()
        });
        reject!(IngressConfig {
            max_concurrent_streams: MAX_CONCURRENT_STREAMS + 1,
            ..IngressConfig::default()
        });
        reject!(IngressConfig {
            mapping_concurrency: 0,
            ..IngressConfig::default()
        });
        reject!(IngressConfig {
            mapping_concurrency: MAX_MAPPING_CONCURRENCY + 1,
            ..IngressConfig::default()
        });
        reject!(IngressConfig {
            max_records_per_request: 0,
            ..IngressConfig::default()
        });
        reject!(IngressConfig {
            max_records_per_request: MAX_RECORDS_PER_REQUEST + 1,
            ..IngressConfig::default()
        });
        reject!(IngressConfig {
            max_attributes_per_record: 0,
            ..IngressConfig::default()
        });
        reject!(IngressConfig {
            max_attributes_per_record: MAX_ATTRIBUTES_PER_RECORD + 1,
            ..IngressConfig::default()
        });
        reject!(IngressConfig {
            max_attribute_key_bytes: 0,
            ..IngressConfig::default()
        });
        reject!(IngressConfig {
            max_attribute_key_bytes: MAX_ATTRIBUTE_KEY_BYTES + 1,
            ..IngressConfig::default()
        });
        reject!(IngressConfig {
            max_attribute_value_bytes: 0,
            ..IngressConfig::default()
        });
        reject!(IngressConfig {
            max_attribute_value_bytes: MAX_ATTRIBUTE_VALUE_BYTES + 1,
            ..IngressConfig::default()
        });
        reject!(IngressConfig {
            max_body_bytes: 0,
            ..IngressConfig::default()
        });
        reject!(IngressConfig {
            max_body_bytes: MAX_BODY_BYTES + 1,
            ..IngressConfig::default()
        });
        reject!(IngressConfig {
            max_scope_metadata_expansion_bytes: 1023,
            ..IngressConfig::default()
        });
        reject!(IngressConfig {
            max_scope_metadata_expansion_bytes: MAX_SCOPE_METADATA_EXPANSION_BYTES + 1,
            ..IngressConfig::default()
        });
        reject!(IngressConfig {
            max_span_events_per_span: 0,
            ..IngressConfig::default()
        });
        reject!(IngressConfig {
            max_span_events_per_span: MAX_SPAN_EVENTS_PER_SPAN + 1,
            ..IngressConfig::default()
        });
        reject!(IngressConfig {
            max_span_links_per_span: 0,
            ..IngressConfig::default()
        });
        reject!(IngressConfig {
            max_span_links_per_span: MAX_SPAN_LINKS_PER_SPAN + 1,
            ..IngressConfig::default()
        });
    }

    #[test]
    fn boundary_values_validate() {
        IngressConfig {
            max_recv_msg_size: 1024,
            max_concurrent_streams: MAX_CONCURRENT_STREAMS,
            mapping_concurrency: MAX_MAPPING_CONCURRENCY,
            max_records_per_request: MAX_RECORDS_PER_REQUEST,
            max_attributes_per_record: MAX_ATTRIBUTES_PER_RECORD,
            max_attribute_key_bytes: MAX_ATTRIBUTE_KEY_BYTES,
            max_attribute_value_bytes: MAX_ATTRIBUTE_VALUE_BYTES,
            max_body_bytes: MAX_BODY_BYTES,
            max_scope_metadata_expansion_bytes: MAX_SCOPE_METADATA_EXPANSION_BYTES,
            max_span_events_per_span: MAX_SPAN_EVENTS_PER_SPAN,
            max_span_links_per_span: MAX_SPAN_LINKS_PER_SPAN,
            ..IngressConfig::default()
        }
        .validate()
        .expect("every knob at its accepted boundary must validate");
    }

    #[test]
    fn validate_errors_name_the_key_and_the_range() {
        let error = IngressConfig {
            max_recv_msg_size: 1023,
            ..IngressConfig::default()
        }
        .validate()
        .expect_err("a sub-floor wire budget must fail");
        let message = error.to_string();
        assert!(message.contains("grpc_max_recv_msg_size"), "{message}");
        assert!(
            message.contains("1024..=") && message.contains("got 1023"),
            "{message}"
        );

        let error = IngressConfig {
            listen_address: "localhost:4317".to_owned(),
            ..IngressConfig::default()
        }
        .validate()
        .expect_err("hostnames must fail validation");
        assert!(error.to_string().contains("listen_address"), "{}", error);
    }
}
