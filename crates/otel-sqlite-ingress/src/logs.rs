#![allow(clippy::print_stderr)]

use std::sync::Arc;
use std::time::Instant;

use otel_sqlite_core::storage::CommitLedger;
use tonic::{Request, Response, Status};

use crate::IngestSender;
use crate::config::IngressConfig;
use crate::enqueue::{EnqueueOutcome, enqueue, ensure_chunks_fit};
use crate::mapping::Signal;
use crate::mapping::logs::{map_chunks, validate_request};
use crate::mapping::pb::collector::logs::v1::{
    ExportLogsPartialSuccess, ExportLogsServiceRequest, ExportLogsServiceResponse,
    logs_service_server::LogsService,
};
use crate::service::{AckOutcome, IngressCore};

#[derive(Debug, Clone)]
pub struct LogsIngress {
    pub(crate) core: IngressCore,
}

impl LogsIngress {
    pub fn new(queue: IngestSender, config: Arc<IngressConfig>, commit: Arc<CommitLedger>) -> Self {
        Self {
            core: IngressCore::new(queue, config, commit),
        }
    }

    pub(crate) fn with_core(core: IngressCore) -> Self {
        Self { core }
    }

    async fn finish(&self, outcome: EnqueueOutcome) -> Result<ExportLogsServiceResponse, Status> {
        let ack = self.core.finish_ack(outcome, Signal::Logs).await?;
        Ok(match ack {
            AckOutcome::Complete => ExportLogsServiceResponse::default(),
            AckOutcome::Partial { rejected, message } => partial_success(rejected, message),
        })
    }
}

#[tonic::async_trait]
impl LogsService for LogsIngress {
    // The async signature is fixed by the tonic service trait.
    #[allow(clippy::unused_async)]
    #[tracing::instrument(name = "otlp.logs.export", skip_all)]
    async fn export(
        &self,
        request: Request<ExportLogsServiceRequest>,
    ) -> Result<Response<ExportLogsServiceResponse>, Status> {
        let started = Instant::now();
        ::metrics::counter!("otlp_requests_total", "signal" => "logs").increment(1);
        crate::service::capture_metadata(request.metadata());

        let grpc_timeout = request
            .metadata()
            .get("grpc-timeout")
            .and_then(|value| value.to_str().ok())
            .and_then(crate::admission::parse_grpc_timeout);
        if let Some(status) = self.core.admission_check(grpc_timeout, Signal::Logs) {
            return Err(status);
        }

        let response = self.handle(request.into_inner()).await;

        ::metrics::histogram!("otlp_request_duration", "signal" => "logs")
            .record(started.elapsed().as_secs_f64());

        match response {
            Ok(response) => Ok(Response::new(response)),
            Err(status) => {
                ::metrics::counter!("otlp_request_errors_total", "signal" => "logs",
                    "code" => format!("{:?}", status.code()))
                .increment(1);
                Err(status)
            }
        }
    }
}

impl LogsIngress {
    pub(crate) async fn handle(
        &self,
        request: ExportLogsServiceRequest,
    ) -> Result<ExportLogsServiceResponse, Status> {
        let resource_logs = request.resource_logs;
        if resource_logs.is_empty() {
            return Ok(ExportLogsServiceResponse::default());
        }

        let permit = self.core.acquire_stream(Signal::Logs).await?;

        let limits = Arc::clone(&self.core.config);
        let capacity = self.core.queue.capacity();
        let work = self
            .core
            .run_mapping(Signal::Logs, move || {
                let _span = tracing::info_span!("map").entered();
                #[cfg(feature = "alloc-instrument")]
                let _phase = otel_sqlite_test_support::alloc_instrument::PhaseGuard::enter(
                    otel_sqlite_test_support::alloc_instrument::Phase::Map,
                );
                let shape = validate_request(&resource_logs, &limits)?;
                ::metrics::counter!("otlp_records_received_total", "signal" => "logs")
                    .increment(shape.records as u64);
                if shape.records == 0 {
                    return Ok(Vec::new());
                }
                ensure_chunks_fit(shape.chunks, capacity)?;
                map_chunks(resource_logs)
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
                enqueue(&queue, &ledger, work)
            })
            .await
            .map_err(|error| Status::internal(format!("enqueue task failed: {error}")))?
            .map_err(|error| Status::invalid_argument(error.to_string()))?
        };

        self.finish(outcome).await
    }
}

fn partial_success(rejected: u64, message: &str) -> ExportLogsServiceResponse {
    ExportLogsServiceResponse {
        partial_success: Some(ExportLogsPartialSuccess {
            rejected_log_records: i64::try_from(rejected)
                .expect("record count is bounded by max_records_per_request"),
            error_message: message.to_owned(),
        }),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::channel;
    use crate::mapping::pb::logs::v1::{LogRecord as ProtoLogRecord, ResourceLogs, ScopeLogs};
    use otel_sqlite_core::storage::DurabilityMode;
    use std::sync::atomic::{AtomicU64, Ordering};

    fn ingress_with(
        capacity: usize,
        durability_mode: DurabilityMode,
        commit: Arc<CommitLedger>,
    ) -> (LogsIngress, Arc<IngressConfig>) {
        let config = Arc::new(IngressConfig {
            durability_mode,
            ..IngressConfig::default()
        });
        let ingress = ingress_with_config(capacity, Arc::clone(&config), commit);
        (ingress, config)
    }

    fn ingress_with_config(
        capacity: usize,
        config: Arc<IngressConfig>,
        commit: Arc<CommitLedger>,
    ) -> LogsIngress {
        let (queue, receiver) = channel(capacity);
        std::mem::forget(receiver);
        LogsIngress::new(queue, config, commit)
    }

    fn request_with(records: usize) -> ExportLogsServiceRequest {
        use crate::mapping::pb::logs::v1::{LogRecord as ProtoLogRecord, ResourceLogs, ScopeLogs};
        static SEQ: AtomicU64 = AtomicU64::new(0);
        let salt = SEQ.fetch_add(1, Ordering::Relaxed);
        ExportLogsServiceRequest {
            resource_logs: vec![ResourceLogs {
                scope_logs: vec![ScopeLogs {
                    log_records: (0..records)
                        .map(|i| ProtoLogRecord {
                            severity_text: format!("INFO{i}{salt}"),
                            ..ProtoLogRecord::default()
                        })
                        .collect(),
                    ..ScopeLogs::default()
                }],
                ..ResourceLogs::default()
            }],
        }
    }

    #[tokio::test]
    async fn durable_mode_releases_the_response_only_after_commit() {
        let ledger = Arc::new(CommitLedger::new());
        let (ingress, _) = ingress_with(8, DurabilityMode::Commit, Arc::clone(&ledger));

        let handle = tokio::spawn(async move { ingress.handle(request_with(4)).await });
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        assert!(
            !handle.is_finished(),
            "durable ack must wait for the writer's commit"
        );

        ledger.complete(1);

        let _response = tokio::time::timeout(std::time::Duration::from_secs(2), handle)
            .await
            .expect("response released after commit")
            .expect("handler did not panic")
            .expect("export succeeds");
        assert_eq!(
            ledger.watermark().committed_through,
            1,
            "the response must not be released before the ticket committed"
        );
    }

    #[tokio::test]
    async fn mapping_permit_is_released_before_the_durable_ack_waits() {
        let ledger = Arc::new(CommitLedger::new());
        let config = Arc::new(IngressConfig {
            durability_mode: DurabilityMode::Commit,
            mapping_concurrency: 1,
            ..IngressConfig::default()
        });
        let ingress = ingress_with_config(8, config, Arc::clone(&ledger));
        let probe = ingress.core.mapping_budget.clone();

        let handle = tokio::spawn(async move { ingress.handle(request_with(2)).await });
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        assert!(
            !handle.is_finished(),
            "the request waits for the durable ack"
        );
        assert_eq!(
            probe.available_permits(),
            1,
            "the mapping permit must not be held while waiting for a commit"
        );

        ledger.complete(1);
        tokio::time::timeout(std::time::Duration::from_secs(2), handle)
            .await
            .expect("released after commit")
            .expect("handler did not panic")
            .expect("export succeeds");
    }

    #[tokio::test]
    async fn durable_mode_fails_fast_when_the_pipeline_closes() {
        let ledger = Arc::new(CommitLedger::new());
        let (ingress, _) = ingress_with(8, DurabilityMode::Commit, Arc::clone(&ledger));

        let handle = tokio::spawn(async move { ingress.handle(request_with(2)).await });
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        ledger.close();

        let status = tokio::time::timeout(std::time::Duration::from_secs(2), handle)
            .await
            .expect("closed ledger must release the waiter")
            .expect("handler did not panic")
            .expect_err("uncommittable records must fail the export");
        assert_eq!(status.code(), tonic::Code::Unavailable);
    }

    #[tokio::test]
    async fn enqueue_mode_never_waits_for_commits() {
        let ledger = Arc::new(CommitLedger::new());
        let (ingress, _) = ingress_with(8, DurabilityMode::Enqueue, Arc::clone(&ledger));

        let _response = tokio::time::timeout(
            std::time::Duration::from_secs(2),
            ingress.handle(request_with(2)),
        )
        .await
        .expect("enqueue mode returns immediately")
        .expect("export succeeds");
        assert_eq!(ledger.watermark().committed_through, 0);
    }

    #[tokio::test]
    async fn saturated_queue_rejects_the_whole_request_without_a_durable_wait() {
        let ledger = Arc::new(CommitLedger::new());
        let config = Arc::new(IngressConfig {
            durability_mode: DurabilityMode::Commit,
            ..IngressConfig::default()
        });
        // Two of the three ingest slots are already occupied, so this
        // request's two chunks can never both fit right now. That is
        // transient backpressure (a drain could make room), not a permanent
        // mapping error, so it stays retryable UNAVAILABLE.
        let (queue, receiver) = channel(3);
        queue
            .send(otel_sqlite_core::storage::IngestMessage::Flush)
            .expect("prefill");
        queue
            .send(otel_sqlite_core::storage::IngestMessage::Flush)
            .expect("prefill");
        let ingress = LogsIngress::new(queue, config, Arc::clone(&ledger));

        let group = |severity: &str| ResourceLogs {
            scope_logs: vec![ScopeLogs {
                log_records: vec![ProtoLogRecord {
                    severity_text: severity.to_owned(),
                    ..ProtoLogRecord::default()
                }],
                ..ScopeLogs::default()
            }],
            ..ResourceLogs::default()
        };
        let request = ExportLogsServiceRequest {
            resource_logs: vec![group("A"), group("B")],
        };

        let status =
            tokio::time::timeout(std::time::Duration::from_secs(2), ingress.handle(request))
                .await
                .expect("rejection must not wait for a commit that cannot come")
                .expect_err("whole request rejected");
        assert_eq!(status.code(), tonic::Code::Unavailable);
        assert_eq!(
            ledger.watermark().committed_through,
            0,
            "nothing was accepted, so the watermark never moved"
        );
        assert_eq!(receiver.len(), 2, "only the prefill messages remain");
    }

    #[tokio::test]
    async fn request_mapping_to_more_chunks_than_capacity_is_invalid_argument() {
        let ledger = Arc::new(CommitLedger::new());
        let config = Arc::new(IngressConfig {
            durability_mode: DurabilityMode::Commit,
            ..IngressConfig::default()
        });
        // One ingest slot total: no drain can ever fit a two-chunk request.
        let (queue, receiver) = channel(1);
        let ingress = LogsIngress::new(queue, config, Arc::clone(&ledger));

        let group = |severity: &str| ResourceLogs {
            scope_logs: vec![ScopeLogs {
                log_records: vec![ProtoLogRecord {
                    severity_text: severity.to_owned(),
                    ..ProtoLogRecord::default()
                }],
                ..ScopeLogs::default()
            }],
            ..ResourceLogs::default()
        };
        let request = ExportLogsServiceRequest {
            resource_logs: vec![group("A"), group("B")],
        };

        let status =
            tokio::time::timeout(std::time::Duration::from_secs(2), ingress.handle(request))
                .await
                .expect("permanent rejection returns promptly")
                .expect_err("a request that can never fit must be rejected permanently");
        assert_eq!(status.code(), tonic::Code::InvalidArgument);
        assert!(
            status.message().contains("split the request"),
            "the error must tell the client how to proceed: {}",
            status.message()
        );
        assert!(receiver.is_empty(), "nothing may be enqueued");
        assert_eq!(ledger.watermark().committed_through, 0);
    }

    #[tokio::test]
    async fn empty_scope_groups_do_not_count_against_queue_capacity() {
        let ledger = Arc::new(CommitLedger::new());
        let config = Arc::new(IngressConfig {
            durability_mode: DurabilityMode::Enqueue,
            ..IngressConfig::default()
        });
        let (queue, receiver) = channel(1);
        let ingress = LogsIngress::new(queue, config, ledger);

        let request = ExportLogsServiceRequest {
            resource_logs: vec![ResourceLogs {
                scope_logs: vec![
                    ScopeLogs::default(),
                    ScopeLogs {
                        log_records: vec![ProtoLogRecord::default()],
                        ..ScopeLogs::default()
                    },
                ],
                ..ResourceLogs::default()
            }],
        };

        ingress
            .handle(request)
            .await
            .expect("one non-empty scope fits a one-slot queue");
        let message = receiver.recv().expect("record enqueued");
        assert!(matches!(
            message,
            otel_sqlite_core::storage::IngestMessage::Logs(_)
        ));
    }

    #[tokio::test]
    async fn invalid_trace_id_is_accepted_with_zeroed_id() {
        let ledger = Arc::new(CommitLedger::new());
        let config = Arc::new(IngressConfig {
            durability_mode: DurabilityMode::Enqueue,
            ..IngressConfig::default()
        });
        let (queue, receiver) = channel(4);
        let ingress = LogsIngress::new(queue, config, Arc::clone(&ledger));

        let request = ExportLogsServiceRequest {
            resource_logs: vec![ResourceLogs {
                scope_logs: vec![ScopeLogs {
                    log_records: vec![ProtoLogRecord {
                        trace_id: vec![1, 2],
                        span_id: vec![9; 8],
                        ..ProtoLogRecord::default()
                    }],
                    ..ScopeLogs::default()
                }],
                ..ResourceLogs::default()
            }],
        };

        let _response =
            tokio::time::timeout(std::time::Duration::from_secs(2), ingress.handle(request))
                .await
                .expect("invalid ids must not stall the export")
                .expect("invalid ids must not reject the request");
        let message = receiver.recv().expect("record enqueued");
        let otel_sqlite_core::storage::IngestMessage::Logs(chunk) = message else {
            panic!("expected logs chunk");
        };
        assert_eq!(chunk.records[0].trace_id, [0; 16]);
        assert_eq!(chunk.records[0].span_id, [9; 8]);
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
    async fn partial_admission_reports_committed_records_as_partial_success() {
        let ledger = Arc::new(CommitLedger::new());
        let (ingress, _) = ingress_with(8, DurabilityMode::Commit, Arc::clone(&ledger));
        ledger.complete(1);

        let response = ingress
            .finish(outcome(1, 1, &[(1, 1)]))
            .await
            .expect("a request with a committed chunk must not ask for a full retry");
        let partial = response.partial_success.expect("partial success");
        assert_eq!(partial.rejected_log_records, 1);
    }

    #[tokio::test]
    async fn partial_commit_reports_only_uncommitted_records() {
        let ledger = Arc::new(CommitLedger::new());
        let (ingress, _) = ingress_with(8, DurabilityMode::Commit, Arc::clone(&ledger));
        ledger.complete(1);
        ledger.close();

        let response = ingress
            .finish(outcome(2, 0, &[(1, 1), (2, 1)]))
            .await
            .expect("committed records must not be resent");
        let partial = response.partial_success.expect("partial success");
        assert_eq!(partial.rejected_log_records, 1);
    }

    #[tokio::test]
    async fn quarantine_reports_dropped_records_as_partial_success() {
        let ledger = Arc::new(CommitLedger::new());
        let (ingress, _) = ingress_with(8, DurabilityMode::Commit, Arc::clone(&ledger));
        ledger.note_committed(1, 1);
        ledger.note_dropped(1, 1);
        ledger.complete(1);

        let response = ingress
            .finish(outcome(2, 0, &[(1, 2)]))
            .await
            .expect("a quarantined ticket is a completed request, not a retryable failure");
        let partial = response.partial_success.expect("partial success");
        assert_eq!(partial.rejected_log_records, 1);
    }

    #[tokio::test]
    async fn no_durable_records_stays_retryable() {
        let ledger = Arc::new(CommitLedger::new());
        let (ingress, _) = ingress_with(8, DurabilityMode::Commit, Arc::clone(&ledger));
        ledger.close();

        let status = ingress
            .finish(outcome(1, 1, &[(1, 1)]))
            .await
            .expect_err("nothing committed must stay retryable");
        assert_eq!(status.code(), tonic::Code::Unavailable);
    }

    #[tokio::test]
    async fn out_of_order_failure_waits_for_the_earlier_ticket() {
        let ledger = Arc::new(CommitLedger::new());
        let (ingress, _) = ingress_with(8, DurabilityMode::Commit, Arc::clone(&ledger));
        ledger.note_dropped(2, 1);
        ledger.complete(2);

        let handle =
            tokio::spawn(async move { ingress.finish(outcome(2, 0, &[(1, 1), (2, 1)])).await });
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        assert!(
            !handle.is_finished(),
            "the handler must wait for ticket 1 before reporting ticket 2's failure"
        );

        ledger.complete(1);
        let response = tokio::time::timeout(std::time::Duration::from_secs(2), handle)
            .await
            .expect("handler finishes after the gap closes")
            .expect("no panic")
            .expect("partial success");
        let partial = response.partial_success.expect("partial success");
        assert_eq!(partial.rejected_log_records, 1);
    }

    #[tokio::test]
    async fn enqueue_mode_reports_a_rejected_tail_as_partial_success() {
        let ledger = Arc::new(CommitLedger::new());
        let (ingress, _) = ingress_with(8, DurabilityMode::Enqueue, ledger);

        let response = ingress
            .finish(outcome(1, 1, &[(1, 1)]))
            .await
            .expect("queued records must not be resent");
        let partial = response.partial_success.expect("partial success");
        assert_eq!(partial.rejected_log_records, 1);
    }
}
