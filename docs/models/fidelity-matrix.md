<!-- GENERATED FILE - do not edit by hand. -->
# OTLP logs and traces: mapping fidelity matrix

What happens to every field of the vendored OTLP protobufs on its way into
the domain model and the SQLite schema. Generated from
[`traceability.tsv`](traceability.tsv), which the test suite checks against the
protos and a migrated database.

```text
UPDATE_MODEL_DOCS=1 cargo test -p otel-sqlite-storage --test model_traceability
```

`re-encoded` keeps the information but changes the representation (JSON, BLOB,
text). `coerced` means the contract normalizes and the original form is gone.
`dropped` means it is not stored at all; `loss_counter` names the
`otlp_mapping_loss_total` reason that records the loss.

## Summary

| classification | rows |
|---|---:|
| `mapped` | 29 |
| `re-encoded` | 27 |
| `coerced` | 4 |
| `dropped` | 4 |
| `structural` | 13 |
| `derived` | 8 |
| **total rows** | **85** |

Rows, not fields: one proto field fans out when persistence denormalizes
it (a scope's name, version and attributes land on every `log_event` or `span` row).

## Message coverage

Every message in the vendored protos is either classified or excluded with a
reason — the test fails on anything unaccounted for.

| message | fields classified |
|---|---:|
| `ExportLogsServiceRequest` | 1 |
| `ResourceLogs` | 3 |
| `ScopeLogs` | 3 |
| `LogRecord` | 11 |
| `ExportTraceServiceRequest` | 1 |
| `ResourceSpans` | 3 |
| `ScopeSpans` | 3 |
| `Span` | 16 |
| `Event` | 4 |
| `Link` | 6 |
| `Status` | 2 |
| `Resource` | 3 |
| `InstrumentationScope` | 4 |
| `KeyValue` | 3 |
| `AnyValue` | 8 |
| `ArrayValue` | 1 |
| `KeyValueList` | 1 |
| `LogsData` | excluded: canonical container for file embeds and non-OTLP transports; the gRPC path delivers ExportLogsServiceRequest, so it is compiled but never instantiated |
| `TracesData` | excluded: canonical container for file embeds and non-OTLP transports; the gRPC path delivers ExportTraceServiceRequest, so it is compiled but never instantiated |
| `EntityRef` | excluded: Development-status entity references; not consumed |
| `ExportLogsServiceResponse` | excluded: wire response envelope; carries no telemetry data to store |
| `ExportLogsPartialSuccess` | excluded: partial-success bookkeeping; carries no telemetry data to store |
| `ExportTraceServiceResponse` | excluded: wire response envelope; carries no span data to store |
| `ExportTracePartialSuccess` | excluded: partial-success bookkeeping; carries no span data to store |

## `ExportLogsServiceRequest`

Full name: `opentelemetry.proto.collector.logs.v1.ExportLogsServiceRequest`

| proto field | domain | column | classification | loss counter | note |
|---|---|---|---|---|---|
| `resource_logs` | `ResourceLogs` | — | `structural` | — | the RPC request body; one element per resource group, each becoming one chunk |

## `ResourceLogs`

Full name: `opentelemetry.proto.logs.v1.ResourceLogs`

| proto field | domain | column | classification | loss counter | note |
|---|---|---|---|---|---|
| `resource` | `Resource` | `resource.id` | `structural` | — | resource group; persisted once per distinct derived id |
| `scope_logs` | `InstrumentationScope` | — | `structural` | — | the scope group vector; one shared InstrumentationScope per element |
| `schema_url` | `Resource::schema_url` | `resource.schema_url` | `mapped` | — | resource-level schema URL; empty stored as NULL |

## `ScopeLogs`

Full name: `opentelemetry.proto.logs.v1.ScopeLogs`

| proto field | domain | column | classification | loss counter | note |
|---|---|---|---|---|---|
| `scope` | `InstrumentationScope::name` | `log_event.scope_name` | `mapped` | — | scope is denormalized onto every log_event row instead of a scope dimension table |
| `scope` | `InstrumentationScope::version` | `log_event.scope_version` | `mapped` | — | empty version stored as NULL |
| `scope` | `InstrumentationScope::attributes_json` | `log_event.scope_attributes_json` | `re-encoded` | — | canonical JSON rendered once per ScopeLogs group and shared by every record through Arc<InstrumentationScope> |
| `log_records` | `LogRecord` | — | `structural` | — | the record vector itself; each element becomes one log_event row |
| `schema_url` | `InstrumentationScope::schema_url` | `log_event.scope_schema_url` | `mapped` | — | per-scope schema URL; never merged with the resource schema URL |

## `LogRecord`

Full name: `opentelemetry.proto.logs.v1.LogRecord`

| proto field | domain | column | classification | loss counter | note |
|---|---|---|---|---|---|
| `time_unix_nano` | `LogRecord::time_unix_nano` | `log_event.timestamp_ns` | `mapped` | `timestamp_overflow` | unset 0 is replaced by the observed timestamp per the proto's recommended fallback; values above i64::MAX saturate instead of wrapping negative |
| `observed_time_unix_nano` | `LogRecord::observed_time_unix_nano` | `log_event.observed_timestamp_ns` | `mapped` | `timestamp_overflow` | same saturation rule as time_unix_nano |
| `severity_number` | `LogRecord::severity_number` | `log_event.severity_number` | `coerced` | `unknown_severity` | stored as the OTLP numeric value 0..=24; anything outside that range becomes UNSPECIFIED (0) |
| `severity_text` | `LogRecord::severity_text` | `log_event.severity_text` | `mapped` | — | kept verbatim; empty string is stored as NULL |
| `body` | `LogRecord::body` | `log_event.body` | `re-encoded` | — | scalar bodies render as text (bytes as lossy UTF-8, int/double/bool as their decimal form); structured bodies persist canonical JSON through LogRecord::body_json into the same column |
| `attributes` | `LogRecord::attributes` | `log_event.attributes_json` | `re-encoded` | — | canonical JSON object: keys sorted ascending, duplicate keys collapse to the last value, bytes hex-encoded |
| `dropped_attributes_count` | `LogRecord::dropped_attributes_count` | `log_event.dropped_attributes_count` | `mapped` | — | kept verbatim; counts names dropped by the producer, not by this sink |
| `flags` | `LogRecord::flags` | `log_event.flags` | `mapped` | — | stored as the full 32-bit bit-field; readers must mask LOG_RECORD_FLAGS_TRACE_FLAGS_MASK before reading trace flags |
| `trace_id` | `LogRecord::trace_id` | `log_event.trace_id` | `re-encoded` | `invalid_trace_id` | 16 bytes to BLOB; absent stores NULL; present but wrong length or all zeroes stores NULL and counts |
| `span_id` | `LogRecord::span_id` | `log_event.span_id` | `re-encoded` | `invalid_span_id` | 8 bytes to BLOB; absent stores NULL; present but wrong length or all zeroes stores NULL and counts |
| `event_name` | `LogRecord::event_name` | `log_event.event_name` | `mapped` | — | identifies the record as an Event when set, per the proto comment; empty string stored as NULL |

## `ExportTraceServiceRequest`

Full name: `opentelemetry.proto.collector.trace.v1.ExportTraceServiceRequest`

| proto field | domain | column | classification | loss counter | note |
|---|---|---|---|---|---|
| `resource_spans` | `SpanChunk` | — | `structural` | — | the RPC request body; one element per resource group, each becoming one chunk |

## `ResourceSpans`

Full name: `opentelemetry.proto.trace.v1.ResourceSpans`

| proto field | domain | column | classification | loss counter | note |
|---|---|---|---|---|---|
| `resource` | `Resource` | `resource.id` | `structural` | — | resource group; persisted once per distinct derived id |
| `scope_spans` | `SpanRecord` | — | `structural` | — | the scope group vector; one shared InstrumentationScope per element |
| `schema_url` | `Resource::schema_url` | `resource.schema_url` | `mapped` | — | resource-level schema URL; empty stored as NULL |

## `ScopeSpans`

Full name: `opentelemetry.proto.trace.v1.ScopeSpans`

| proto field | domain | column | classification | loss counter | note |
|---|---|---|---|---|---|
| `scope` | `InstrumentationScope::name` | `span.scope_name` | `mapped` | — | scope is denormalized onto every span row instead of a scope dimension table |
| `scope` | `InstrumentationScope::version` | `span.scope_version` | `mapped` | — | empty version stored as NULL |
| `scope` | `InstrumentationScope::attributes_json` | `span.scope_attributes_json` | `re-encoded` | — | canonical JSON rendered once per ScopeSpans group and shared by every span through Arc<InstrumentationScope> |
| `spans` | `SpanRecord` | — | `structural` | — | the span vector itself; each element becomes one span row |
| `schema_url` | `InstrumentationScope::schema_url` | `span.scope_schema_url` | `mapped` | — | per-scope schema URL; never merged with the resource schema URL |

## `Span`

Full name: `opentelemetry.proto.trace.v1.Span`

| proto field | domain | column | classification | loss counter | note |
|---|---|---|---|---|---|
| `trace_id` | `SpanRecord::trace_id` | `span.trace_id` | `re-encoded` | `invalid_trace_id` | 16 bytes to BLOB; absent or invalid stores NULL (mapping zero) and invalid counts |
| `span_id` | `SpanRecord::span_id` | `span.span_id` | `re-encoded` | `invalid_span_id` | 8 bytes to BLOB; absent or invalid stores NULL (mapping zero) and invalid counts |
| `trace_state` | `SpanRecord::trace_state` | `span.trace_state` | `mapped` | — | kept verbatim; empty stored as NULL |
| `parent_span_id` | `SpanRecord::parent_span_id` | `span.parent_span_id` | `re-encoded` | `invalid_parent_span_id` | 8 bytes to BLOB; empty means root and stores NULL; present but invalid counts and stores NULL |
| `flags` | `SpanRecord::flags` | `span.flags` | `mapped` | — | stored as the full 32-bit bit-field; readers mask SPAN_FLAGS_TRACE_FLAGS_MASK |
| `name` | `SpanRecord::name` | `span.name` | `mapped` | — | operation name; empty stored as NULL |
| `kind` | `SpanRecord::kind` | `span.kind` | `coerced` | `unknown_span_kind` | stored as the OTLP numeric value 0..=5; anything outside that range becomes UNSPECIFIED (0) |
| `start_time_unix_nano` | `SpanRecord::start_time_unix_nano` | `span.start_time_unix_nano` | `mapped` | `timestamp_overflow` | values above i64::MAX saturate instead of wrapping negative |
| `end_time_unix_nano` | `SpanRecord::end_time_unix_nano` | `span.end_time_unix_nano` | `mapped` | `timestamp_overflow` | same saturation rule as start_time_unix_nano |
| `attributes` | `SpanRecord::attributes` | `span.attributes_json` | `re-encoded` | — | canonical JSON object: keys sorted ascending, duplicate keys collapse to the last value, bytes hex-encoded |
| `dropped_attributes_count` | `SpanRecord::dropped_attributes_count` | `span.dropped_attributes_count` | `mapped` | — | kept verbatim; counts attributes dropped by the producer |
| `events` | `SpanRecord::events` | — | `structural` | — | the event vector becomes the canonical JSON array in span.events_json |
| `dropped_events_count` | `SpanRecord::dropped_events_count` | `span.dropped_events_count` | `mapped` | — | kept verbatim |
| `links` | `SpanRecord::links` | — | `structural` | — | the link vector becomes the canonical JSON array in span.links_json |
| `dropped_links_count` | `SpanRecord::dropped_links_count` | `span.dropped_links_count` | `mapped` | — | kept verbatim |
| `status` | `SpanStatus` | — | `structural` | — | optional span status; absent maps to UNSET with an empty message |

## `Event`

Full name: `opentelemetry.proto.trace.v1.Span.Event`

| proto field | domain | column | classification | loss counter | note |
|---|---|---|---|---|---|
| `time_unix_nano` | `SpanEvent::time_unix_nano` | `span.events_json` | `re-encoded` | `timestamp_overflow` | canonical JSON element; values above i64::MAX saturate |
| `name` | `SpanEvent::name` | `span.events_json` | `re-encoded` | — | canonical JSON element; kept verbatim |
| `attributes` | `SpanEvent::attributes` | `span.events_json` | `re-encoded` | — | canonical JSON object using the shared attribute encoding |
| `dropped_attributes_count` | `SpanEvent::dropped_attributes_count` | `span.events_json` | `re-encoded` | — | kept verbatim inside the JSON element |

## `Link`

Full name: `opentelemetry.proto.trace.v1.Span.Link`

| proto field | domain | column | classification | loss counter | note |
|---|---|---|---|---|---|
| `trace_id` | `SpanLink::trace_id` | `span.links_json` | `re-encoded` | `invalid_trace_id` | hex-encoded inside JSON; absent or invalid becomes null (zero) and invalid counts |
| `span_id` | `SpanLink::span_id` | `span.links_json` | `re-encoded` | `invalid_span_id` | hex-encoded inside JSON; absent or invalid becomes null (zero) and invalid counts |
| `trace_state` | `SpanLink::trace_state` | `span.links_json` | `re-encoded` | — | kept verbatim inside the JSON element |
| `attributes` | `SpanLink::attributes` | `span.links_json` | `re-encoded` | — | canonical JSON object using the shared attribute encoding |
| `dropped_attributes_count` | `SpanLink::dropped_attributes_count` | `span.links_json` | `re-encoded` | — | kept verbatim inside the JSON element |
| `flags` | `SpanLink::flags` | `span.links_json` | `re-encoded` | — | full 32-bit bit-field kept verbatim inside the JSON element |

## `Status`

Full name: `opentelemetry.proto.trace.v1.Status`

| proto field | domain | column | classification | loss counter | note |
|---|---|---|---|---|---|
| `message` | `SpanStatus::message` | `span.status_message` | `mapped` | — | developer-facing status message; empty stored as NULL |
| `code` | `SpanStatus::code` | `span.status_code` | `coerced` | `unknown_status_code` | stored as the OTLP numeric value 0..=2; anything outside that range becomes UNSET (0) |

## `Resource`

Full name: `opentelemetry.proto.resource.v1.Resource`

| proto field | domain | column | classification | loss counter | note |
|---|---|---|---|---|---|
| `attributes` | `Resource::attributes` | `resource.attributes_json` | `re-encoded` | — | canonical JSON using the same encoding rules as every other attribute column |
| `attributes` | `Resource::service_name` | `resource.service_name` | `derived` | — | extracted from the service.name attribute; last duplicate wins; empty string when absent |
| `attributes` | `Resource::host_name` | `resource.host_name` | `derived` | — | extracted from the host.name attribute; NULL when absent or not a string |
| `dropped_attributes_count` | — | — | `dropped` | — | no column and no counter: only the log record's and span's own dropped counts are persisted |
| `entity_refs` | — | — | `dropped` | — | Development-status entity references; not stored |

## `InstrumentationScope`

Full name: `opentelemetry.proto.common.v1.InstrumentationScope`

| proto field | domain | column | classification | loss counter | note |
|---|---|---|---|---|---|
| `name` | `InstrumentationScope::name` | `log_event.scope_name` | `mapped` | — | empty scope name stored as NULL |
| `version` | `InstrumentationScope::version` | `log_event.scope_version` | `mapped` | — | empty scope version stored as NULL |
| `attributes` | `InstrumentationScope::attributes_json` | `log_event.scope_attributes_json` | `re-encoded` | — | scope attributes are never merged into the log record's attributes_json |
| `dropped_attributes_count` | — | — | `dropped` | — | no column and no counter: scope-level drops are invisible to readers |

## `KeyValue`

Full name: `opentelemetry.proto.common.v1.KeyValue`

| proto field | domain | column | classification | loss counter | note |
|---|---|---|---|---|---|
| `key` | `Attribute::key` | `log_event.attributes_json` | `mapped` | — | becomes a JSON object key; duplicates collapse to the last value |
| `value` | `Attribute::value` | `log_event.attributes_json` | `re-encoded` | — | rendered through AttributeValue's canonical encoding, so nested values use the same rules |
| `key_strindex` | — | — | `dropped` | — | Profiling-only dictionary reference: silently ignored by destructuring; unlike string_value_strindex this loss is not counted |

## `AnyValue`

Full name: `opentelemetry.proto.common.v1.AnyValue`

| proto field | domain | column | classification | loss counter | note |
|---|---|---|---|---|---|
| `string_value` | `AttributeValue::String` | `log_event.attributes_json` | `mapped` | — | JSON string |
| `bool_value` | `AttributeValue::Bool` | `log_event.attributes_json` | `mapped` | — | JSON boolean |
| `int_value` | `AttributeValue::Int` | `log_event.attributes_json` | `mapped` | — | JSON number (int64 preserved exactly) |
| `double_value` | `AttributeValue::Double` | `log_event.attributes_json` | `re-encoded` | — | non-finite values (NaN, +Inf, -Inf) become JSON null instead of failing serialization |
| `array_value` | `AttributeValue::Array` | `log_event.attributes_json` | `re-encoded` | — | arrays stay arrays rather than being flattened to a string |
| `kvlist_value` | `AttributeValue::Kvlist` | `log_event.attributes_json` | `re-encoded` | — | keys sorted ascending with duplicate keys collapsed to the last value |
| `bytes_value` | `AttributeValue::Bytes` | `log_event.attributes_json` | `re-encoded` | — | hex-encoded inside JSON columns; lossy UTF-8 when the value is a log body |
| `string_value_strindex` | — | `log_event.attributes_json` | `coerced` | `string_value_strindex` | Profiling-only dictionary reference: the value becomes JSON null and the loss is counted, following the proto note to treat it as absent |

## `ArrayValue`

Full name: `opentelemetry.proto.common.v1.ArrayValue`

| proto field | domain | column | classification | loss counter | note |
|---|---|---|---|---|---|
| `values` | `AttributeValue::Array` | `log_event.attributes_json` | `structural` | — | wrapper that makes a repeated AnyValue legal where `oneof` cannot repeat |

## `KeyValueList`

Full name: `opentelemetry.proto.common.v1.KeyValueList`

| proto field | domain | column | classification | loss counter | note |
|---|---|---|---|---|---|
| `values` | `AttributeValue::Kvlist` | `log_event.attributes_json` | `structural` | — | wrapper that makes a repeated KeyValue legal where `oneof` cannot repeat |

## Columns with no wire field

Computed by the sink; a reader of the database needs these to interpret rows.

| column | domain | note |
|---|---|---|
| `resource.id` | `Resource::id` | SHA-256 over length-prefixed service_name, host_name, schema_url and canonical attributes JSON; insert is ON CONFLICT (id) DO NOTHING, so the first sighting wins |
| `log_event.resource_id` | `Resource::id` | foreign key to the derived resource id; ON DELETE CASCADE |
| `log_event.id` | `LogRecord::id` | INTEGER PRIMARY KEY, i.e. the rowid alias; the FTS index uses it as its rowid |
| `resource.created_at` | — | first-insert timestamp only, because later upserts hit ON CONFLICT DO NOTHING |
| `span.id` | — | INTEGER PRIMARY KEY, i.e. the rowid alias |
| `span.resource_id` | — | foreign key to the shared derived resource id; ON DELETE CASCADE |
