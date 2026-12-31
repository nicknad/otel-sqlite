//! gRPC server bootstrap for the OTLP ingress.
//!
//! `serve` wires the logs service to the bounded ingest queue
//! and blocks until the OS shutdown signal arrives (or an external halt
//! signal fires, see [`serve_with_shutdown`]), with a drain deadline so
//! in-flight exports finish but a hung connection cannot delay shutdown
//! indefinitely. Enqueue policy lives in `crate::enqueue`, signal handling in
//! `crate::shutdown`.

use std::net::SocketAddr;
use std::sync::Arc;

use otel_sqlite_core::storage::CommitLedger;
use tokio::sync::watch;
use tonic::codegen::InterceptedService;
use tonic::transport::{Certificate, Identity, Server, ServerTlsConfig};

use crate::IngestSender;
use crate::ServingCheck;
use crate::auth::BearerInterceptor;
use crate::config::{IngressConfig, TlsConfig};
use crate::error::IngressError;
use crate::health::{new_health, spawn_health_monitor};
use crate::logs::LogsIngress;
use crate::mapping::pb::collector::logs::v1::logs_service_server::LogsServiceServer;
use crate::mapping::pb::collector::trace::v1::trace_service_server::TraceServiceServer;
use crate::service::IngressCore;
use crate::shutdown::{shutdown_signal, wait_for_halt};
use crate::traces::TracesIngress;

pub async fn serve(
    config: IngressConfig,
    queue: IngestSender,
    commit: Arc<CommitLedger>,
    readiness: Arc<dyn ServingCheck>,
) -> Result<(), IngressError> {
    run(config, queue, commit, readiness, None).await
}

/// Like [`serve`], but additionally stops — with the same graceful drain and
/// deadline semantics as an OS signal — when `halt` transitions to `true`.
///
/// This is how the runtime watchdog stops ingestion after an unhealthy
/// verdict without owning or manipulating the server itself.
pub async fn serve_with_shutdown(
    config: IngressConfig,
    queue: IngestSender,
    halt: watch::Receiver<bool>,
    commit: Arc<CommitLedger>,
    readiness: Arc<dyn ServingCheck>,
) -> Result<(), IngressError> {
    run(config, queue, commit, readiness, Some(halt)).await
}

/// The production-equivalent OTLP logs service, including gzip acceptance,
/// the configured decode-size cap, bearer authentication, and the
/// process-wide stream/mapping limits.
pub type IngressLogsService = InterceptedService<LogsServiceServer<LogsIngress>, BearerInterceptor>;

/// The production-equivalent OTLP traces service with the same transport and
/// authentication contract as the logs service.
pub type IngressTracesService =
    InterceptedService<TraceServiceServer<TracesIngress>, BearerInterceptor>;

/// Both OTLP services built from one shared ingress core.
pub struct IngressServices {
    pub logs: IngressLogsService,
    pub traces: IngressTracesService,
}

fn logs_service_with_core(core: IngressCore, interceptor: BearerInterceptor) -> IngressLogsService {
    let max_recv_msg_size = core.config.max_recv_msg_size;
    let service = LogsServiceServer::new(LogsIngress::with_core(core))
        .accept_compressed(tonic::codec::CompressionEncoding::Gzip)
        .max_decoding_message_size(max_recv_msg_size);
    InterceptedService::new(service, interceptor)
}

fn traces_service_with_core(
    core: IngressCore,
    interceptor: BearerInterceptor,
) -> IngressTracesService {
    let max_recv_msg_size = core.config.max_recv_msg_size;
    let service = TraceServiceServer::new(TracesIngress::with_core(core))
        .accept_compressed(tonic::codec::CompressionEncoding::Gzip)
        .max_decoding_message_size(max_recv_msg_size);
    InterceptedService::new(service, interceptor)
}

/// Builds both OTLP services on one shared ingress core, so the configured
/// stream, mapping and admission limits stay process-wide.
pub fn services(
    config: &IngressConfig,
    queue: IngestSender,
    commit: Arc<CommitLedger>,
    interceptor: BearerInterceptor,
) -> IngressServices {
    let core = IngressCore::new(queue, Arc::new(config.clone()), commit);
    IngressServices {
        logs: logs_service_with_core(core.clone(), interceptor.clone()),
        traces: traces_service_with_core(core, interceptor),
    }
}

/// Builds the OTLP logs service without any transport, TLS, or health wiring.
///
/// This is the reusable assembly used by [`serve`] and by external benchmarks
/// and end-to-end harnesses that want the production request contract on top
/// of their own server/transport.
pub fn logs_service(
    config: &IngressConfig,
    queue: IngestSender,
    commit: Arc<CommitLedger>,
    interceptor: BearerInterceptor,
) -> IngressLogsService {
    let core = IngressCore::new(queue, Arc::new(config.clone()), commit);
    logs_service_with_core(core, interceptor)
}

/// Builds the OTLP traces service without transport, TLS or health wiring.
pub fn traces_service(
    config: &IngressConfig,
    queue: IngestSender,
    commit: Arc<CommitLedger>,
    interceptor: BearerInterceptor,
) -> IngressTracesService {
    let core = IngressCore::new(queue, Arc::new(config.clone()), commit);
    traces_service_with_core(core, interceptor)
}

async fn run(
    config: IngressConfig,
    queue: IngestSender,
    commit: Arc<CommitLedger>,
    readiness: Arc<dyn ServingCheck>,
    external_halt: Option<watch::Receiver<bool>>,
) -> Result<(), IngressError> {
    let addr: SocketAddr = config.socket_addr()?;
    let config = Arc::new(config);

    // Feature-gated allocation histogram reporter; a no-op without
    // OTEL_ALLOC_REPORT_DIR, so an instrumented build still serves normally
    // when the variable is unset.
    #[cfg(feature = "alloc-instrument")]
    otel_sqlite_test_support::alloc_instrument::start_periodic_reporter();

    // TLS is transport-level; mTLS (client_ca present) additionally makes
    // every connection authenticate with a CA-signed client certificate.
    let tls_config = config.tls.as_ref().map(server_tls_config).transpose()?;

    // Bearer-token auth guards the OTLP services only; the health service
    // below stays unauthenticated so probes and load balancers work. The
    // interceptor is always installed (no-op without a token file) so both
    // services keep one concrete type.
    let auth_interceptor =
        BearerInterceptor::new(config.auth.as_ref().map(|auth| auth.token_file.as_path()))
            .map_err(|error| IngressError::Auth(error.to_string()))?;

    let IngressServices {
        logs: logs_service,
        traces: traces_service,
    } = services(&config, queue, commit, auth_interceptor);

    // grpc.health.v1: statuses track `readiness` once per second and flip to
    // NOT_SERVING on shutdown before the drain deadline starts.
    let (health_reporter, health_service) = new_health().await;

    let mut server = Server::builder().max_concurrent_streams(config.max_concurrent_streams);
    if let Some(tls_config) = tls_config {
        server = server
            .tls_config(tls_config)
            .map_err(|source| IngressError::Tls(source.to_string()))?;
    }

    let (signal_tx, mut signal_rx) = watch::channel(false);
    match external_halt {
        Some(mut external) => {
            tokio::spawn(async move {
                tokio::select! {
                    () = shutdown_signal() => {},
                    () = wait_for_halt(&mut external) => {},
                }
                let _ = signal_tx.send(true);
            });
        }
        None => {
            tokio::spawn(async move {
                shutdown_signal().await;
                let _ = signal_tx.send(true);
            });
        }
    }

    spawn_health_monitor(health_reporter, readiness, signal_rx.clone());

    let mut drain_deadline = signal_rx.clone();
    tokio::select! {
        result = server
            .add_service(health_service)
            .add_service(logs_service)
            .add_service(traces_service)
            .serve_with_shutdown(addr, async move {
                let _ = signal_rx.changed().await;
            }) =>
        {
            result?;
        }
        () = async move {
            let _ = drain_deadline.changed().await;
            tokio::time::sleep(config.shutdown_timeout).await;
        } => {}
    }

    // One last histogram at graceful shutdown (same env opt-in; best effort).
    #[cfg(feature = "alloc-instrument")]
    otel_sqlite_test_support::alloc_instrument::flush_report();

    Ok(())
}

/// Loads the server identity (and optional client CA) from disk.
///
/// Key material lives in `Zeroizing` buffers so our copies are cleared on
/// drop. (The TLS stack necessarily retains its own copy for the server's
/// lifetime; this bounds *our* heap residue, not rustls's.)
fn server_tls_config(tls: &TlsConfig) -> Result<ServerTlsConfig, IngressError> {
    let read = |path: &std::path::Path| {
        std::fs::read(path)
            .map(zeroize::Zeroizing::new)
            .map_err(|source| {
                IngressError::Tls(format!("cannot read {}: {source}", path.display()))
            })
    };
    let cert = read(&tls.cert)?;
    let key = read(&tls.key)?;
    let mut config =
        ServerTlsConfig::new().identity(Identity::from_pem(cert.as_slice(), key.as_slice()));
    if let Some(ca_path) = &tls.client_ca {
        let ca = read(ca_path)?;
        config = config.client_ca_root(Certificate::from_pem(ca.as_slice()));
    }
    Ok(config)
}

/// Validates TLS material exactly as server startup does, without binding a
/// listener or spawning anything.
///
/// [`server_tls_config`] only reads the PEM files; deriving the rustls
/// configuration is where certificates and keys are actually parsed, so a
/// corrupt or mismatched pair must pass through `Server::tls_config` to be
/// caught. This is what makes the preflight more than a readability check.
pub fn validate_tls_material(tls: &TlsConfig) -> Result<(), IngressError> {
    let config = server_tls_config(tls)?;
    Server::builder()
        .tls_config(config)
        .map_err(|source| IngressError::Tls(source.to_string()))?;
    Ok(())
}
