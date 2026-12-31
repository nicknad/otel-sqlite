//! Fuzz target: the OTLP traces export handler.
//!
//! Exercises the full ingress path for untrusted bytes: protobuf decode
//! (inside prost/tonic), span/event/link validation, proto->model mapping and
//! channel hand-off, exactly as reached via
//! `/opentelemetry.proto.collector.trace.v1.TraceService/Export`.
//!
//! Crash invariants: any input that decodes must never panic; a rejected
//! request surfaces as `Status::invalid_argument`, never as an abort.

#![no_main]

use std::sync::{Arc, LazyLock};

use libfuzzer_sys::fuzz_target;
use otel_sqlite_core::storage::{CommitLedger, DurabilityMode, IngestMessage};
use otel_sqlite_ingress::mapping::pb::collector::trace::v1::{
    ExportTraceServiceRequest, trace_service_server::TraceService,
};
use otel_sqlite_ingress::{IngressConfig, TracesIngress};
use prost::Message as _;

const MAX_RECORDS_PER_REQUEST: usize = 100_000;

static RUNTIME: LazyLock<tokio::runtime::Runtime> = LazyLock::new(|| {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("tokio runtime for fuzz harness")
});

fuzz_target!(|data: &[u8]| {
    let Ok(request) = ExportTraceServiceRequest::decode(data) else {
        return;
    };

    let (sender, receiver) = otel_sqlite_ingress::channel(16);
    let config = Arc::new(IngressConfig {
        max_records_per_request: MAX_RECORDS_PER_REQUEST,
        durability_mode: DurabilityMode::Enqueue,
        ..IngressConfig::default()
    });
    let ingress = TracesIngress::new(sender, config, Arc::new(CommitLedger::new()));

    let response = RUNTIME.block_on(ingress.export(tonic::Request::new(request)));

    let accepted = match response {
        Ok(response) => {
            assert!(
                response.into_inner().partial_success.is_none(),
                "all-or-nothing admission never reports partial success"
            );
            true
        }
        Err(status) => {
            let code = status.code();
            assert!(
                matches!(
                    code,
                    tonic::Code::InvalidArgument | tonic::Code::Unavailable
                ),
                "unexpected rejection status {code:?}: {status}"
            );
            false
        }
    };

    let mut drained_records = 0_usize;
    for command in receiver.try_iter() {
        match command {
            IngestMessage::Traces(chunk) => {
                assert!(!chunk.records.is_empty());
                drained_records += chunk.records.len();
            }
            IngestMessage::Flush => {}
            IngestMessage::Logs(_) => {
                panic!("traces export must not emit a logs message")
            }
        }
    }
    if accepted {
        assert!(
            drained_records <= MAX_RECORDS_PER_REQUEST,
            "accepted {drained_records} spans exceeds max_records_per_request"
        );
    } else {
        assert_eq!(
            drained_records, 0,
            "a rejected export must enqueue nothing (got {drained_records} spans)"
        );
    }
});
