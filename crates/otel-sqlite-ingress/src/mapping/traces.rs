use std::sync::Arc;

use otel_sqlite_core::model::{
    Attribute, InstrumentationScope as DomainScope, SpanEvent, SpanKind, SpanLink, SpanRecord,
    SpanStatus, StatusCode,
};
use otel_sqlite_core::storage::{BatchOrigin, SpanChunk};

use crate::error::IngressError;

use super::common::ParsedId;
use super::pb::common::v1::{InstrumentationScope, KeyValue};
use super::pb::trace::v1::{
    ResourceSpans, ScopeSpans, Span as ProtoSpan, Status as ProtoStatus,
    span::Event as ProtoSpanEvent, span::Link as ProtoSpanLink,
};
use super::{
    Signal, any_value_size, attributes, check_attributes, check_plain_string,
    check_scope_expansion, convert_resource, parse_span_id, parse_trace_id, record_loss,
    scope_metadata_bytes, timestamp,
};
use crate::config::IngressConfig;

/// Converts one OTLP `ResourceSpans` group into one mapped span chunk.
pub fn try_convert_batch(value: ResourceSpans) -> Result<SpanChunk, IngressError> {
    let ResourceSpans {
        resource,
        scope_spans,
        schema_url,
    } = value;
    let capacity: usize = scope_spans.iter().map(|scope| scope.spans.len()).sum();
    if capacity == 0 {
        return Ok(SpanChunk {
            origin: BatchOrigin {
                resource: None,
                schema_url: Arc::from(schema_url),
            },
            records: Vec::new(),
            commit_seq: 0,
        });
    }
    let resource = resource
        .map(|resource| convert_resource(resource, schema_url.clone(), Signal::Traces))
        .transpose()?
        .map(Arc::new);
    let mut records = Vec::with_capacity(capacity);
    for scope in scope_spans {
        records.extend(convert_scope_spans(scope)?);
    }
    Ok(SpanChunk {
        origin: BatchOrigin {
            resource,
            schema_url: Arc::from(schema_url),
        },
        records,
        commit_seq: 0,
    })
}

/// Maps an OTLP trace export request into one chunk per non-empty
/// `ScopeSpans` group, preserving request order.
pub fn map_chunks(resource_spans: Vec<ResourceSpans>) -> Result<Vec<SpanChunk>, IngressError> {
    let mut chunks = Vec::new();
    for item in resource_spans {
        let ResourceSpans {
            resource,
            scope_spans,
            schema_url,
        } = item;
        if !scope_spans.iter().any(|scope| !scope.spans.is_empty()) {
            continue;
        }
        let resource = resource
            .map(|resource| convert_resource(resource, schema_url.clone(), Signal::Traces))
            .transpose()?
            .map(Arc::new);
        let schema_url: Arc<str> = Arc::from(schema_url);
        for scope in scope_spans {
            if scope.spans.is_empty() {
                continue;
            }
            chunks.push(SpanChunk {
                origin: BatchOrigin {
                    resource: resource.clone(),
                    schema_url: schema_url.clone(),
                },
                records: convert_scope_spans(scope)?,
                commit_seq: 0,
            });
        }
    }
    Ok(chunks)
}

fn convert_scope_spans(scope: ScopeSpans) -> Result<Vec<SpanRecord>, IngressError> {
    let ScopeSpans {
        scope,
        spans,
        schema_url: scope_schema_url,
    } = scope;
    if spans.is_empty() {
        return Ok(Vec::new());
    }
    let (scope_name, scope_version, scope_attributes) = scope.map_or_default(
        |InstrumentationScope {
             name,
             version,
             attributes,
             ..
         }| (name, version, attributes),
    );
    let scope_attributes = attributes(scope_attributes, Signal::Traces)?;
    let scope = Arc::new(DomainScope::new(
        scope_name,
        scope_version,
        scope_attributes,
        scope_schema_url,
    ));
    let mut records = Vec::with_capacity(spans.len());
    for span in spans {
        records.push(convert_span(span, &scope)?);
    }
    Ok(records)
}

fn convert_span(value: ProtoSpan, scope: &Arc<DomainScope>) -> Result<SpanRecord, IngressError> {
    let ProtoSpan {
        trace_id,
        span_id,
        trace_state,
        parent_span_id,
        flags,
        name,
        kind,
        start_time_unix_nano,
        end_time_unix_nano,
        attributes: span_attributes,
        dropped_attributes_count,
        events: proto_events,
        dropped_events_count,
        links: proto_links,
        dropped_links_count,
        status,
        ..
    } = value;

    let trace_id = if trace_id.is_empty() {
        [0; 16]
    } else {
        parse_trace_id(trace_id)
            .into_id("invalid_trace_id", Signal::Traces)
            .unwrap_or_default()
    };
    let span_id = if span_id.is_empty() {
        [0; 8]
    } else {
        parse_span_id(span_id)
            .into_id("invalid_span_id", Signal::Traces)
            .unwrap_or_default()
    };
    let parent_span_id = if parent_span_id.is_empty() {
        [0; 8]
    } else {
        match parse_span_id(parent_span_id) {
            ParsedId::Valid(id) => id,
            ParsedId::Absent => [0; 8],
            ParsedId::Invalid => {
                record_loss(Signal::Traces, "invalid_parent_span_id");
                [0; 8]
            }
        }
    };

    let events = proto_events
        .into_iter()
        .map(|event| {
            let ProtoSpanEvent {
                time_unix_nano,
                name,
                attributes: event_attributes,
                dropped_attributes_count,
            } = event;
            Ok(SpanEvent {
                time_unix_nano: timestamp(time_unix_nano, Signal::Traces),
                name,
                attributes: attributes(event_attributes, Signal::Traces)?,
                dropped_attributes_count,
            })
        })
        .collect::<Result<Vec<_>, IngressError>>()?;

    let links = proto_links
        .into_iter()
        .map(|link| {
            let ProtoSpanLink {
                trace_id,
                span_id,
                trace_state,
                attributes: link_attributes,
                dropped_attributes_count,
                flags,
            } = link;
            let trace_id = if trace_id.is_empty() {
                [0; 16]
            } else {
                parse_trace_id(trace_id)
                    .into_id("invalid_trace_id", Signal::Traces)
                    .unwrap_or_default()
            };
            let span_id = if span_id.is_empty() {
                [0; 8]
            } else {
                parse_span_id(span_id)
                    .into_id("invalid_span_id", Signal::Traces)
                    .unwrap_or_default()
            };
            Ok(SpanLink {
                trace_id,
                span_id,
                trace_state,
                attributes: attributes(link_attributes, Signal::Traces)?,
                dropped_attributes_count,
                flags,
            })
        })
        .collect::<Result<Vec<_>, IngressError>>()?;

    let status = status.map_or_default(|ProtoStatus { message, code, .. }| SpanStatus {
        message,
        code: status_code(code),
    });

    Ok(SpanRecord {
        trace_id,
        span_id,
        parent_span_id,
        trace_state,
        flags,
        name,
        kind: span_kind(kind),
        start_time_unix_nano: timestamp(start_time_unix_nano, Signal::Traces),
        end_time_unix_nano: timestamp(end_time_unix_nano, Signal::Traces),
        attributes: attributes(span_attributes, Signal::Traces)?,
        dropped_attributes_count,
        events,
        dropped_events_count,
        links,
        dropped_links_count,
        status,
        scope: Arc::clone(scope),
    })
}

fn span_kind(value: i32) -> SpanKind {
    u8::try_from(value)
        .ok()
        .and_then(SpanKind::from_u8)
        .unwrap_or_else(|| {
            record_loss(Signal::Traces, "unknown_span_kind");
            SpanKind::Unspecified
        })
}

fn status_code(value: i32) -> StatusCode {
    u8::try_from(value)
        .ok()
        .and_then(StatusCode::from_u8)
        .unwrap_or_else(|| {
            record_loss(Signal::Traces, "unknown_status_code");
            StatusCode::Unset
        })
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SpanRequestShape {
    pub spans: usize,
    pub chunks: usize,
}

fn attribute_bytes(attributes: &[KeyValue]) -> usize {
    attributes.iter().fold(0usize, |total, entry| {
        total
            .saturating_add(entry.key.len())
            .saturating_add(std::mem::size_of::<Attribute>())
            .saturating_add(entry.value.as_ref().map_or(0, any_value_size))
    })
}

/// Pre-mapping validation for one trace export request.
pub fn validate_request(
    resource_spans: &[ResourceSpans],
    limits: &IngressConfig,
) -> Result<SpanRequestShape, IngressError> {
    let mut total = 0usize;
    let mut chunks = 0usize;
    let mut subrecord_bytes = 0usize;
    for group in resource_spans {
        check_plain_string(&group.schema_url, limits, "resource.schema_url")?;
        check_attributes(
            group
                .resource
                .as_ref()
                .map_or(&[], |resource| resource.attributes.as_slice()),
            limits,
            "resource.attributes",
        )?;
        for scope in &group.scope_spans {
            total = total.saturating_add(scope.spans.len());
            if total > limits.max_records_per_request {
                return Err(IngressError::Mapping(format!(
                    "request contains {total} spans, limit is {}",
                    limits.max_records_per_request
                )));
            }
            let scope_view = scope.scope.as_ref();
            if let Some(scope) = scope_view {
                check_attributes(&scope.attributes, limits, "scope.attributes")?;
                check_plain_string(&scope.name, limits, "scope.name")?;
                check_plain_string(&scope.version, limits, "scope.version")?;
            }
            check_plain_string(&scope.schema_url, limits, "scope.schema_url")?;
            if !scope.spans.is_empty() {
                chunks = chunks.saturating_add(1);
                check_scope_expansion(
                    scope_metadata_bytes(scope_view, &scope.schema_url),
                    scope.spans.len(),
                    limits,
                    "span",
                )?;
            }
            for span in &scope.spans {
                check_plain_string(&span.name, limits, "span.name")?;
                check_plain_string(&span.trace_state, limits, "span.trace_state")?;
                if span.events.len() > limits.max_span_events_per_span {
                    return Err(IngressError::Mapping(format!(
                        "span holds {} events, limit is {}",
                        span.events.len(),
                        limits.max_span_events_per_span
                    )));
                }
                if span.links.len() > limits.max_span_links_per_span {
                    return Err(IngressError::Mapping(format!(
                        "span holds {} links, limit is {}",
                        span.links.len(),
                        limits.max_span_links_per_span
                    )));
                }
                check_attributes(&span.attributes, limits, "span.attributes")?;
                if let Some(status) = span.status.as_ref() {
                    check_plain_string(&status.message, limits, "span.status.message")?;
                }
                for event in &span.events {
                    check_plain_string(&event.name, limits, "span.event.name")?;
                    check_attributes(&event.attributes, limits, "span.event.attributes")?;
                    subrecord_bytes = subrecord_bytes
                        .saturating_add(std::mem::size_of::<SpanEvent>())
                        .saturating_add(event.name.len())
                        .saturating_add(attribute_bytes(&event.attributes));
                }
                for link in &span.links {
                    check_plain_string(&link.trace_state, limits, "span.link.trace_state")?;
                    check_attributes(&link.attributes, limits, "span.link.attributes")?;
                    subrecord_bytes = subrecord_bytes
                        .saturating_add(std::mem::size_of::<SpanLink>())
                        .saturating_add(link.trace_state.len())
                        .saturating_add(attribute_bytes(&link.attributes));
                }
                if subrecord_bytes > limits.max_scope_metadata_expansion_bytes {
                    return Err(IngressError::Mapping(format!(
                        "request span events and links expand to ~{subrecord_bytes} bytes, \
                         limit is {} bytes; reduce events or links per span or split the request",
                        limits.max_scope_metadata_expansion_bytes
                    )));
                }
            }
        }
    }
    Ok(SpanRequestShape {
        spans: total,
        chunks,
    })
}

#[cfg(test)]
#[allow(clippy::unnecessary_wraps)]
mod tests {
    use super::*;
    use crate::mapping::pb::common::v1::{
        AnyValue, ArrayValue, InstrumentationScope as ProtoScope, KeyValue, KeyValueList,
        any_value::Value,
    };
    use crate::mapping::pb::resource::v1::Resource as ProtoResource;
    use crate::mapping::pb::trace::v1::span::{Event as SpanEventProto, Link as SpanLinkProto};
    use otel_sqlite_core::model::{Attribute, AttributeValue, SpanKind as ModelSpanKind};

    fn any(kind: Value) -> Option<AnyValue> {
        Some(AnyValue { value: Some(kind) })
    }

    fn sample_resource() -> Option<ProtoResource> {
        Some(ProtoResource {
            attributes: vec![KeyValue {
                key: "service.name".to_owned(),
                value: any(Value::StringValue("checkout".to_owned())),
                ..Default::default()
            }],
            ..Default::default()
        })
    }

    fn sample_span(name: &str) -> ProtoSpan {
        ProtoSpan {
            trace_id: vec![7; 16],
            span_id: vec![9; 8],
            trace_state: "vendor=abc".to_owned(),
            parent_span_id: vec![3; 8],
            flags: 0x101,
            name: name.to_owned(),
            kind: 2,
            start_time_unix_nano: 111,
            end_time_unix_nano: 222,
            attributes: vec![KeyValue {
                key: "http.method".to_owned(),
                value: any(Value::StringValue("GET".to_owned())),
                ..Default::default()
            }],
            dropped_attributes_count: 4,
            events: vec![SpanEventProto {
                time_unix_nano: 150,
                name: "cache.miss".to_owned(),
                attributes: vec![KeyValue {
                    key: "layer".to_owned(),
                    value: any(Value::IntValue(2)),
                    ..Default::default()
                }],
                dropped_attributes_count: 1,
            }],
            dropped_events_count: 5,
            links: vec![SpanLinkProto {
                trace_id: vec![8; 16],
                span_id: vec![6; 8],
                trace_state: "other=1".to_owned(),
                attributes: vec![KeyValue {
                    key: "rel".to_owned(),
                    value: any(Value::StringValue("follows".to_owned())),
                    ..Default::default()
                }],
                dropped_attributes_count: 2,
                flags: 1,
            }],
            dropped_links_count: 6,
            status: Some(ProtoStatus {
                message: "boom".to_owned(),
                code: 2,
            }),
        }
    }

    fn sample_request() -> ResourceSpans {
        ResourceSpans {
            resource: sample_resource(),
            scope_spans: vec![ScopeSpans {
                scope: Some(ProtoScope {
                    name: "scope-a".to_owned(),
                    version: "1.2.3".to_owned(),
                    attributes: vec![KeyValue {
                        key: "scope.tag".to_owned(),
                        value: any(Value::StringValue("prod".to_owned())),
                        ..Default::default()
                    }],
                    ..Default::default()
                }),
                spans: vec![sample_span("first"), sample_span("second")],
                schema_url: "https://example.test/schemas/traces/scope".to_owned(),
            }],
            schema_url: "https://example.test/schemas/traces".to_owned(),
        }
    }

    #[test]
    fn converts_resource_spans_into_one_chunk_and_preserves_every_field() {
        let batch = try_convert_batch(sample_request()).expect("valid request converts");

        assert_eq!(batch.records.len(), 2);
        assert_eq!(
            &*batch.origin.schema_url,
            "https://example.test/schemas/traces"
        );
        assert_eq!(
            batch.origin.resource.as_ref().map(|r| r.service_name()),
            Some("checkout")
        );
        let first = &batch.records[0];
        assert_eq!(first.trace_id, [7; 16]);
        assert_eq!(first.span_id, [9; 8]);
        assert_eq!(first.parent_span_id, [3; 8]);
        assert_eq!(first.trace_state, "vendor=abc");
        assert_eq!(first.flags, 0x101);
        assert_eq!(first.name, "first");
        assert_eq!(first.kind, ModelSpanKind::Server);
        assert_eq!(first.start_time_unix_nano, 111);
        assert_eq!(first.end_time_unix_nano, 222);
        assert_eq!(
            first.attributes[0].value,
            AttributeValue::String("GET".to_owned())
        );
        assert_eq!(first.dropped_attributes_count, 4);
        assert_eq!(first.events.len(), 1);
        assert_eq!(first.events[0].name, "cache.miss");
        assert_eq!(first.events[0].time_unix_nano, 150);
        assert_eq!(first.events[0].attributes[0].value, AttributeValue::Int(2));
        assert_eq!(first.events[0].dropped_attributes_count, 1);
        assert_eq!(first.dropped_events_count, 5);
        assert_eq!(first.links.len(), 1);
        assert_eq!(first.links[0].trace_id, [8; 16]);
        assert_eq!(first.links[0].span_id, [6; 8]);
        assert_eq!(first.links[0].trace_state, "other=1");
        assert_eq!(first.links[0].flags, 1);
        assert_eq!(first.links[0].dropped_attributes_count, 2);
        assert_eq!(first.dropped_links_count, 6);
        assert_eq!(first.status.message, "boom");
        assert_eq!(first.status.code, StatusCode::Error);
        assert_eq!(first.scope.name(), "scope-a");
        assert_eq!(first.scope.version(), "1.2.3");
        assert_eq!(first.scope.attributes_json(), r#"{"scope.tag":"prod"}"#);
        assert_eq!(
            first.scope.schema_url(),
            "https://example.test/schemas/traces/scope"
        );
        assert!(Arc::ptr_eq(&first.scope, &batch.records[1].scope));
    }

    #[test]
    fn structured_event_and_link_attributes_preserve_nested_values() {
        let mut span = sample_span("structured");
        span.attributes = vec![KeyValue {
            key: "kv".to_owned(),
            value: any(Value::KvlistValue(KeyValueList {
                values: vec![KeyValue {
                    key: "n".to_owned(),
                    value: any(Value::DoubleValue(1.5)),
                    ..Default::default()
                }],
            })),
            ..Default::default()
        }];
        span.events[0].attributes = vec![KeyValue {
            key: "arr".to_owned(),
            value: any(Value::ArrayValue(ArrayValue {
                values: vec![AnyValue {
                    value: Some(Value::BoolValue(true)),
                }],
            })),
            ..Default::default()
        }];
        let batch = try_convert_batch(ResourceSpans {
            scope_spans: vec![ScopeSpans {
                spans: vec![span],
                ..Default::default()
            }],
            ..Default::default()
        })
        .expect("valid request");
        let record = &batch.records[0];
        assert_eq!(
            record.attributes[0].value,
            AttributeValue::Kvlist(vec![Attribute {
                key: "n".to_owned(),
                value: AttributeValue::Double(1.5),
            }])
        );
        assert_eq!(
            record.events[0].attributes[0].value,
            AttributeValue::Array(vec![AttributeValue::Bool(true)])
        );
    }

    #[test]
    fn missing_ids_timestamps_and_status_use_zero_defaults() {
        let span = ProtoSpan {
            name: "bare".to_owned(),
            ..Default::default()
        };
        let batch = try_convert_batch(ResourceSpans {
            scope_spans: vec![ScopeSpans {
                spans: vec![span],
                ..Default::default()
            }],
            ..Default::default()
        })
        .expect("valid request");
        let record = &batch.records[0];
        assert_eq!(record.trace_id, [0; 16]);
        assert_eq!(record.span_id, [0; 8]);
        assert_eq!(record.parent_span_id, [0; 8]);
        assert_eq!(record.kind, ModelSpanKind::Unspecified);
        assert_eq!(record.start_time_unix_nano, 0);
        assert_eq!(record.end_time_unix_nano, 0);
        assert_eq!(record.status.message, "");
        assert_eq!(record.status.code, StatusCode::Unset);
        assert!(!record.has_trace());
        assert!(!record.has_span());
        assert!(!record.has_parent_span());
    }

    #[test]
    fn invalid_ids_are_zeroed_not_rejected() {
        let span = ProtoSpan {
            trace_id: vec![1, 2],
            span_id: vec![1],
            parent_span_id: vec![0; 8],
            links: vec![SpanLinkProto {
                trace_id: vec![9],
                span_id: vec![9; 8],
                ..Default::default()
            }],
            ..Default::default()
        };
        let batch = try_convert_batch(ResourceSpans {
            scope_spans: vec![ScopeSpans {
                spans: vec![span],
                ..Default::default()
            }],
            ..Default::default()
        })
        .expect("invalid ids must not reject the request");
        let record = &batch.records[0];
        assert_eq!(record.trace_id, [0; 16]);
        assert_eq!(record.span_id, [0; 8]);
        assert_eq!(record.parent_span_id, [0; 8]);
        assert_eq!(record.links[0].trace_id, [0; 16]);
        assert_eq!(record.links[0].span_id, [9; 8]);
    }

    #[test]
    fn timestamps_saturate_and_events_do_too() {
        let mut span = sample_span("overflow");
        span.start_time_unix_nano = u64::MAX;
        span.end_time_unix_nano = u64::MAX;
        span.events[0].time_unix_nano = u64::MAX;
        let batch = try_convert_batch(ResourceSpans {
            scope_spans: vec![ScopeSpans {
                spans: vec![span],
                ..Default::default()
            }],
            ..Default::default()
        })
        .expect("valid request");
        let record = &batch.records[0];
        assert_eq!(record.start_time_unix_nano, i64::MAX);
        assert_eq!(record.end_time_unix_nano, i64::MAX);
        assert_eq!(record.events[0].time_unix_nano, i64::MAX);
    }

    #[test]
    fn unknown_kind_and_status_code_map_to_unspecified() {
        let mut span = sample_span("unknown-enums");
        span.kind = 99;
        span.status = Some(ProtoStatus {
            message: "odd".to_owned(),
            code: 77,
        });
        let batch = try_convert_batch(ResourceSpans {
            scope_spans: vec![ScopeSpans {
                spans: vec![span],
                ..Default::default()
            }],
            ..Default::default()
        })
        .expect("unknown enum values must not reject the request");
        let record = &batch.records[0];
        assert_eq!(record.kind, ModelSpanKind::Unspecified);
        assert_eq!(record.status.code, StatusCode::Unset);
        assert_eq!(record.status.message, "odd");
    }

    #[test]
    fn maps_one_chunk_per_non_empty_scope_and_skips_empty_groups() {
        let empty_scope = ScopeSpans::default();
        let non_empty = ScopeSpans {
            spans: vec![sample_span("one")],
            ..Default::default()
        };
        let multi = ResourceSpans {
            resource: sample_resource(),
            scope_spans: vec![
                non_empty.clone(),
                empty_scope.clone(),
                ScopeSpans {
                    spans: vec![sample_span("two"), sample_span("three")],
                    ..Default::default()
                },
            ],
            schema_url: "https://example.test/schema".to_owned(),
        };
        let chunks = map_chunks(vec![
            multi,
            ResourceSpans {
                scope_spans: vec![empty_scope],
                ..Default::default()
            },
            ResourceSpans {
                scope_spans: vec![non_empty],
                ..Default::default()
            },
        ])
        .expect("valid request");
        assert_eq!(chunks.len(), 3);
        assert_eq!(chunks[0].records.len(), 1);
        assert_eq!(chunks[1].records.len(), 2);
        assert_eq!(chunks[2].records.len(), 1);
        assert_eq!(&*chunks[0].origin.schema_url, "https://example.test/schema");
        assert!(chunks[0].origin.resource.is_some());
        assert!(Arc::ptr_eq(
            chunks[0].origin.resource.as_ref().expect("resource"),
            chunks[1].origin.resource.as_ref().expect("resource"),
        ));
        assert!(Arc::ptr_eq(
            &chunks[0].origin.schema_url,
            &chunks[1].origin.schema_url,
        ));
    }

    #[test]
    fn empty_groups_skip_resource_conversion() {
        let mut deep = AnyValue {
            value: Some(Value::KvlistValue(KeyValueList::default())),
        };
        for _ in 0..40 {
            deep = AnyValue {
                value: Some(Value::ArrayValue(ArrayValue { values: vec![deep] })),
            };
        }
        let deep_attribute = KeyValue {
            key: "deep".to_owned(),
            value: Some(deep),
            ..Default::default()
        };
        let request = ResourceSpans {
            resource: Some(ProtoResource {
                attributes: vec![deep_attribute.clone()],
                ..Default::default()
            }),
            scope_spans: vec![ScopeSpans {
                scope: Some(ProtoScope {
                    name: "scope".to_owned(),
                    attributes: vec![deep_attribute],
                    ..Default::default()
                }),
                spans: Vec::new(),
                ..Default::default()
            }],
            ..Default::default()
        };
        let batch = try_convert_batch(request).expect("empty group is not mapped");
        assert_eq!(batch.records.len(), 0);
        assert!(batch.origin.resource.is_none());
    }

    #[test]
    fn validate_counts_spans_and_chunks_and_enforces_the_request_cap() {
        let request = sample_request();
        assert_eq!(
            validate_request(std::slice::from_ref(&request), &IngressConfig::default())
                .expect("bounded request"),
            SpanRequestShape {
                spans: 2,
                chunks: 1,
            }
        );
        let limits = IngressConfig {
            max_records_per_request: 1,
            ..IngressConfig::default()
        };
        let error = validate_request(&[request], &limits).expect_err("2 spans exceed cap 1");
        assert!(error.to_string().contains("spans, limit is 1"), "{error}");
    }

    #[test]
    fn validate_rejects_event_and_link_caps() {
        let mut request = sample_request();
        request.scope_spans[0].spans[0].events = vec![SpanEventProto::default(); 3];
        let limits = IngressConfig {
            max_span_events_per_span: 2,
            ..IngressConfig::default()
        };
        let error = validate_request(&[request.clone()], &limits).expect_err("3 events exceed 2");
        assert!(error.to_string().contains("events, limit is 2"), "{error}");

        request.scope_spans[0].spans[0].links = vec![SpanLinkProto::default(); 3];
        let limits = IngressConfig {
            max_span_links_per_span: 2,
            ..IngressConfig::default()
        };
        let error = validate_request(&[request], &limits).expect_err("3 links exceed 2");
        assert!(error.to_string().contains("links, limit is 2"), "{error}");
    }

    #[test]
    fn validate_rejects_aggregate_event_link_expansion() {
        let mut request = minimal_request();
        request.scope_spans[0].spans[0].events = vec![SpanEventProto::default(); 128];
        validate_request(&[request.clone()], &IngressConfig::default())
            .expect("128 events fit the default expansion budget");
        let limits = IngressConfig {
            max_scope_metadata_expansion_bytes: 1,
            ..IngressConfig::default()
        };
        let error = validate_request(&[request], &limits).expect_err("aggregate exceeds budget");
        assert!(error.to_string().contains("expand to"), "{error}");

        let mut request = minimal_request();
        request.scope_spans[0].spans[0].links = vec![SpanLinkProto::default(); 128];
        let error = validate_request(&[request], &limits).expect_err("aggregate exceeds budget");
        assert!(error.to_string().contains("expand to"), "{error}");
    }

    fn minimal_request() -> ResourceSpans {
        ResourceSpans {
            scope_spans: vec![ScopeSpans {
                spans: vec![ProtoSpan {
                    name: "s".to_owned(),
                    ..Default::default()
                }],
                ..Default::default()
            }],
            ..Default::default()
        }
    }

    #[test]
    fn validate_rejects_oversized_names_states_and_status_messages() {
        let limits = IngressConfig {
            max_attribute_value_bytes: 8,
            ..IngressConfig::default()
        };
        validate_request(&[minimal_request()], &limits).expect("minimal request fits");

        let mut request = minimal_request();
        request.scope_spans[0].spans[0].name = "x".repeat(9);
        assert!(validate_request(&[request], &limits).is_err());

        let mut request = minimal_request();
        request.scope_spans[0].spans[0].trace_state = "x".repeat(9);
        assert!(validate_request(&[request], &limits).is_err());

        let mut request = minimal_request();
        request.scope_spans[0].spans[0].status = Some(ProtoStatus {
            message: "x".repeat(9),
            code: 0,
        });
        assert!(validate_request(&[request], &limits).is_err());
    }

    #[test]
    fn validate_checks_nested_attributes_and_event_names() {
        let request = with_span_attributes(vec![KeyValue {
            key: "k".to_owned(),
            value: any(Value::StringValue("v".repeat(70))),
            ..Default::default()
        }]);
        let limits = IngressConfig {
            max_attribute_value_bytes: 32,
            ..IngressConfig::default()
        };
        let error = validate_request(&[request], &limits).expect_err("oversized attr");
        assert!(error.to_string().contains("span.attributes"), "{error}");

        let mut request = minimal_request();
        request.scope_spans[0].spans[0].events.push(SpanEventProto {
            name: "e".repeat(9),
            ..Default::default()
        });
        let limits = IngressConfig {
            max_attribute_value_bytes: 8,
            ..IngressConfig::default()
        };
        let error = validate_request(&[request], &limits).expect_err("oversized event name");
        assert!(error.to_string().contains("span.event.name"), "{error}");
    }

    fn with_span_attributes(attrs: Vec<KeyValue>) -> ResourceSpans {
        let mut span = sample_span("attrs");
        span.attributes = attrs;
        ResourceSpans {
            scope_spans: vec![ScopeSpans {
                spans: vec![span],
                ..Default::default()
            }],
            ..Default::default()
        }
    }

    #[test]
    fn validate_rejects_over_deep_attributes_and_scope_expansion() {
        let mut value = AnyValue {
            value: Some(Value::StringValue("leaf".to_owned())),
        };
        for _ in 0..40 {
            value = AnyValue {
                value: Some(Value::ArrayValue(ArrayValue {
                    values: vec![value],
                })),
            };
        }
        let request = with_span_attributes(vec![KeyValue {
            key: "deep".to_owned(),
            value: Some(value),
            ..Default::default()
        }]);
        assert!(validate_request(&[request], &IngressConfig::default()).is_err());

        let mut request = sample_request();
        request.scope_spans[0].scope = Some(ProtoScope {
            name: "scope".to_owned(),
            attributes: vec![KeyValue {
                key: "k".to_owned(),
                value: any(Value::StringValue("v".repeat(900))),
                ..Default::default()
            }],
            ..Default::default()
        });
        request.scope_spans[0].spans = (0..10).map(|_| sample_span("s")).collect();
        let limits = IngressConfig {
            max_scope_metadata_expansion_bytes: 4096,
            ..IngressConfig::default()
        };
        let error =
            validate_request(&[request], &limits).expect_err("scope metadata amplification");
        assert!(error.to_string().contains("expansion budget"), "{error}");
    }
}
