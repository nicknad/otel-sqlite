use std::sync::Arc;
use std::time::Instant;

use otel_sqlite_core::storage::CommitLedger;
use tonic::{Request, Response, Status};

use crate::IngestSender;
use crate::config::IngressConfig;
use crate::enqueue::{EnqueueOutcome, enqueue_traces, ensure_chunks_fit};
use crate::mapping::Signal;
use crate::mapping::pb::collector::trace::v1::{
    ExportTracePartialSuccess, ExportTraceServiceRequest, ExportTraceServiceResponse,
    trace_service_server::TraceService,
};
use crate::mapping::traces::{map_chunks, validate_request};
use crate::service::{AckOutcome, IngressCore};

#[derive(Debug, Clone)]
pub struct TracesIngress {
    pub(crate) core: IngressCore,
}

impl TracesIngress {
    pub fn new(queue: IngestSender, config: Arc<IngressConfig>, commit: Arc<CommitLedger>) -> Self {
        Self {
            core: IngressCore::new(queue, config, commit),
        }
    }

    pub(crate) fn with_core(core: IngressCore) -> Self {
        Self { core }
    }

    async fn finish(&self, outcome: EnqueueOutcome) -> Result<ExportTraceServiceResponse, Status> {
        let ack = self.core.finish_ack(outcome, Signal::Traces).await?;
        Ok(match ack {
            AckOutcome::Complete => ExportTraceServiceResponse::default(),
            AckOutcome::Partial { rejected, message } => partial_success(rejected, message),
        })
    }
}

#[tonic::async_trait]
impl TraceService for TracesIngress {
    #[allow(clippy::unused_async)]
    #[tracing::instrument(name = "otlp.traces.export", skip_all)]
    async fn export(
        &self,
        request: Request<ExportTraceServiceRequest>,
    ) -> Result<Response<ExportTraceServiceResponse>, Status> {
        let started = Instant::now();
        ::metrics::counter!("otlp_requests_total", "signal" => "traces").increment(1);
        crate::service::capture_metadata(request.metadata());

        let grpc_timeout = request
            .metadata()
            .get("grpc-timeout")
            .and_then(|value| value.to_str().ok())
            .and_then(crate::admission::parse_grpc_timeout);
        if let Some(status) = self.core.admission_check(grpc_timeout, Signal::Traces) {
            return Err(status);
        }

        let response = self.handle(request.into_inner()).await;

        ::metrics::histogram!("otlp_request_duration", "signal" => "traces")
            .record(started.elapsed().as_secs_f64());

        match response {
            Ok(response) => Ok(Response::new(response)),
            Err(status) => {
                ::metrics::counter!("otlp_request_errors_total", "signal" => "traces",
                    "code" => format!("{:?}", status.code()))
                .increment(1);
                Err(status)
            }
        }
    }
}

impl TracesIngress {
    pub(crate) async fn handle(
        &self,
        request: ExportTraceServiceRequest,
    ) -> Result<ExportTraceServiceResponse, Status> {
        let resource_spans = request.resource_spans;
        if resource_spans.is_empty() {
            return Ok(ExportTraceServiceResponse::default());
        }

        let permit = self.core.acquire_stream(Signal::Traces).await?;

        let limits = Arc::clone(&self.core.config);
        let capacity = self.core.queue.capacity();
        let work = self
            .core
            .run_mapping(Signal::Traces, move || {
                let _span = tracing::info_span!("map").entered();
                #[cfg(feature = "alloc-instrument")]
                let _phase = otel_sqlite_test_support::alloc_instrument::PhaseGuard::enter(
                    otel_sqlite_test_support::alloc_instrument::Phase::Map,
                );
                let shape = validate_request(&resource_spans, &limits)?;
                ::metrics::counter!("otlp_records_received_total", "signal" => "traces")
                    .increment(shape.spans as u64);
                if shape.spans == 0 {
                    return Ok(Vec::new());
                }
                ensure_chunks_fit(shape.chunks, capacity)?;
                map_chunks(resource_spans)
            })
            .await?
            .map_err(|error| Status::invalid_argument(error.to_string()))?;

        let outcome = {
            let queue = self.core.queue.clone();
            let ledger = Arc::clone(&self.core.commit);
            tokio::task::spawn_blocking(move || {
                let _permit = permit;
                let _span = tracing::info_span!("enqueue").entered();
                #[cfg(feature = "alloc-instrument")]
                let _phase = otel_sqlite_test_support::alloc_instrument::PhaseGuard::enter(
                    otel_sqlite_test_support::alloc_instrument::Phase::Enqueue,
                );
                enqueue_traces(&queue, &ledger, work)
            })
            .await
            .map_err(|error| Status::internal(format!("enqueue task failed: {error}")))?
            .map_err(|error| Status::invalid_argument(error.to_string()))?
        };

        self.finish(outcome).await
    }
}

fn partial_success(rejected: u64, message: &str) -> ExportTraceServiceResponse {
    ExportTraceServiceResponse {
        partial_success: Some(ExportTracePartialSuccess {
            rejected_spans: i64::try_from(rejected)
                .expect("span count is bounded by max_records_per_request"),
            error_message: message.to_owned(),
        }),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::channel;
    use crate::mapping::pb::trace::v1::{ResourceSpans, ScopeSpans, Span};
    use otel_sqlite_core::storage::DurabilityMode;

    fn ingress_with(
        capacity: usize,
        durability_mode: DurabilityMode,
        commit: Arc<CommitLedger>,
    ) -> (TracesIngress, Arc<IngressConfig>) {
        let config = Arc::new(IngressConfig {
            durability_mode,
            ..IngressConfig::default()
        });
        let (queue, receiver) = channel(capacity);
        std::mem::forget(receiver);
        (
            TracesIngress::new(queue, Arc::clone(&config), commit),
            config,
        )
    }

    fn request_with(spans: usize) -> ExportTraceServiceRequest {
        ExportTraceServiceRequest {
            resource_spans: vec![ResourceSpans {
                scope_spans: vec![ScopeSpans {
                    spans: (0..spans)
                        .map(|i| Span {
                            name: format!("span-{i}"),
                            trace_id: vec![1; 16],
                            span_id: vec![2; 8],
                            ..Span::default()
                        })
                        .collect(),
                    ..ScopeSpans::default()
                }],
                ..ResourceSpans::default()
            }],
        }
    }

    fn outcome(accepted: u64, rejected: u64, tickets: &[(u64, u64)]) -> EnqueueOutcome {
        EnqueueOutcome {
            accepted,
            rejected,
            total_records: accepted + rejected,
            tickets: tickets.to_vec(),
            ..EnqueueOutcome::default()
        }
    }

    #[tokio::test]
    async fn durable_mode_releases_the_trace_response_only_after_commit() {
        let ledger = Arc::new(CommitLedger::new());
        let (ingress, _) = ingress_with(8, DurabilityMode::Commit, Arc::clone(&ledger));

        let handle = tokio::spawn(async move { ingress.handle(request_with(2)).await });
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        assert!(
            !handle.is_finished(),
            "durable ack must wait for the writer's commit"
        );

        ledger.complete(1);
        let response = tokio::time::timeout(std::time::Duration::from_secs(2), handle)
            .await
            .expect("response released after commit")
            .expect("handler did not panic")
            .expect("export succeeds");
        assert!(response.partial_success.is_none());
        assert_eq!(ledger.watermark().committed_through, 1);
    }

    #[tokio::test]
    async fn enqueue_mode_returns_immediately_for_traces() {
        let ledger = Arc::new(CommitLedger::new());
        let (ingress, _) = ingress_with(8, DurabilityMode::Enqueue, Arc::clone(&ledger));
        let response = tokio::time::timeout(
            std::time::Duration::from_secs(2),
            ingress.handle(request_with(2)),
        )
        .await
        .expect("enqueue mode returns immediately")
        .expect("export succeeds");
        assert!(response.partial_success.is_none());
        assert_eq!(ledger.watermark().committed_through, 0);
    }

    #[tokio::test]
    async fn mapping_more_scopes_than_queue_capacity_is_invalid_argument() {
        let ledger = Arc::new(CommitLedger::new());
        let config = Arc::new(IngressConfig {
            durability_mode: DurabilityMode::Commit,
            ..IngressConfig::default()
        });
        let (queue, receiver) = channel(1);
        let ingress = TracesIngress::new(queue, config, ledger);
        let request = ExportTraceServiceRequest {
            resource_spans: vec![
                ResourceSpans {
                    scope_spans: vec![ScopeSpans {
                        spans: vec![Span::default()],
                        ..ScopeSpans::default()
                    }],
                    ..ResourceSpans::default()
                },
                ResourceSpans {
                    scope_spans: vec![ScopeSpans {
                        spans: vec![Span::default()],
                        ..ScopeSpans::default()
                    }],
                    ..ResourceSpans::default()
                },
            ],
        };
        let status =
            tokio::time::timeout(std::time::Duration::from_secs(2), ingress.handle(request))
                .await
                .expect("permanent rejection returns promptly")
                .expect_err("two chunks cannot fit a one-slot queue");
        assert_eq!(status.code(), tonic::Code::InvalidArgument);
        assert_eq!(receiver.len(), 0, "nothing may be enqueued");
    }

    #[tokio::test]
    async fn quarantine_reports_dropped_spans_as_partial_success() {
        let ledger = Arc::new(CommitLedger::new());
        let (ingress, _) = ingress_with(8, DurabilityMode::Commit, Arc::clone(&ledger));
        ledger.note_committed(1, 1);
        ledger.note_dropped(1, 1);
        ledger.complete(1);

        let response = ingress
            .finish(outcome(2, 0, &[(1, 2)]))
            .await
            .expect("a quarantined span ticket is partial success");
        let partial = response.partial_success.expect("partial success");
        assert_eq!(partial.rejected_spans, 1);
    }

    #[tokio::test]
    async fn enqueue_mode_reports_rejected_tail_as_partial_success() {
        let ledger = Arc::new(CommitLedger::new());
        let (ingress, _) = ingress_with(8, DurabilityMode::Enqueue, ledger);
        let response = ingress
            .finish(outcome(1, 1, &[(1, 1)]))
            .await
            .expect("queued spans must not be resent");
        let partial = response.partial_success.expect("partial success");
        assert_eq!(partial.rejected_spans, 1);
    }
}
