<!-- GENERATED FILE - do not edit by hand. -->
# Data models, rendered

Embedded copies of the `.mmd` sources next to this file, because GitHub
renders `mermaid` fences but not `.mmd` files. The sources are authoritative:
edit and regenerate those, never the fences below.

```text
UPDATE_MODEL_DOCS=1 cargo test -p otel-sqlite-storage --test model_traceability
```

## Wire model: how OTLP logs and traces exports nest

Source: [`wire.mmd`](wire.mmd)

```mermaid
%% HAND-WRITTEN (not generated). The wire model: how OTLP logs and traces exports nest.
%% Source of truth: crates/otel-sqlite-ingress/proto/opentelemetry/proto/**.
%% Field-level fidelity per message is in fidelity-matrix.md; this diagram only
%% shows containment and repetition, which is what explains the row shapes.
classDiagram
    class ExportLogsServiceRequest {
        +ResourceLogs[] resource_logs
    }
    class ExportTraceServiceRequest {
        +ResourceSpans[] resource_spans
    }
    class ResourceLogs {
        +Resource resource
        +ScopeLogs[] scope_logs
        +string schema_url
    }
    class ResourceSpans {
        +Resource resource
        +ScopeSpans[] scope_spans
        +string schema_url
    }
    class ScopeLogs {
        +InstrumentationScope scope
        +LogRecord[] log_records
        +string schema_url
    }
    class ScopeSpans {
        +InstrumentationScope scope
        +Span[] spans
        +string schema_url
    }
    class Resource {
        +KeyValue[] attributes
        +uint32 dropped_attributes_count
        +EntityRef[] entity_refs
    }
    class InstrumentationScope {
        +string name
        +string version
        +KeyValue[] attributes
        +uint32 dropped_attributes_count
    }
    class LogRecord {
        +fixed64 time_unix_nano
        +fixed64 observed_time_unix_nano
        +SeverityNumber severity_number
        +string severity_text
        +AnyValue body
        +KeyValue[] attributes
        +uint32 dropped_attributes_count
        +fixed32 flags
        +bytes trace_id
        +bytes span_id
        +string event_name
    }
    class Span {
        +bytes trace_id
        +bytes span_id
        +string trace_state
        +bytes parent_span_id
        +fixed32 flags
        +string name
        +SpanKind kind
        +fixed64 start_time_unix_nano
        +fixed64 end_time_unix_nano
        +KeyValue[] attributes
        +uint32 dropped_attributes_count
        +SpanEvent[] events
        +uint32 dropped_events_count
        +SpanLink[] links
        +uint32 dropped_links_count
        +Status status
    }
    class SpanEvent {
        +fixed64 time_unix_nano
        +string name
        +KeyValue[] attributes
        +uint32 dropped_attributes_count
    }
    class SpanLink {
        +bytes trace_id
        +bytes span_id
        +string trace_state
        +KeyValue[] attributes
        +uint32 dropped_attributes_count
        +fixed32 flags
    }
    class Status {
        +string message
        +StatusCode code
    }
    class KeyValue {
        +string key
        +AnyValue value
        +int32 key_strindex
    }
    class AnyValue {
        <<union>>
        +string string_value
        +bool bool_value
        +int64 int_value
        +double double_value
        +ArrayValue array_value
        +KeyValueList kvlist_value
        +bytes bytes_value
        +int32 string_value_strindex
    }
    class ArrayValue {
        +AnyValue[] values
    }
    class KeyValueList {
        +KeyValue[] values
    }

    ExportLogsServiceRequest --> ResourceLogs : resource_logs
    ExportTraceServiceRequest --> ResourceSpans : resource_spans
    ResourceLogs --> Resource : resource
    ResourceLogs --> ScopeLogs : scope_logs
    ResourceSpans --> Resource : resource
    ResourceSpans --> ScopeSpans : scope_spans
    ScopeLogs --> InstrumentationScope : scope
    ScopeLogs --> LogRecord : log_records
    ScopeSpans --> InstrumentationScope : scope
    ScopeSpans --> Span : spans
    Resource --> KeyValue : attributes
    InstrumentationScope --> KeyValue : attributes
    LogRecord --> KeyValue : attributes
    LogRecord --> AnyValue : body
    Span --> KeyValue : attributes
    Span --> SpanEvent : events
    Span --> SpanLink : links
    Span --> Status : status
    SpanEvent --> KeyValue : attributes
    SpanLink --> KeyValue : attributes
    KeyValue --> AnyValue : value
    AnyValue --> ArrayValue : array_value
    AnyValue --> KeyValueList : kvlist_value
    ArrayValue --> AnyValue : values
    KeyValueList --> KeyValue : values
```

## Domain model: the in-memory types and the module owning each

Source: [`domain.mmd`](domain.mmd)

```mermaid
%% GENERATED FILE - do not edit by hand. Pure Mermaid: render with any
%% Mermaid viewer or a `mermaid` fenced block.
%% Source: pub struct / pub enum declarations in crates/otel-sqlite-core/src/model/*.rs.
%% Module owning every type: `otel_sqlite_core::model` (re-export); each class
%% names its defining file in the comment above it.
%% Regenerate: UPDATE_MODEL_DOCS=1 cargo test -p otel-sqlite-core --test domain_diagram
%% Arrows are derived from field/variant types: `Vec<T>` means many.
%% Enum variants render as `+payload Variant`; `Vec<u8>` is `Vec_u8` and
%% `Arc<InstrumentationScope>` collapses to `InstrumentationScope` (shared, not copied per record).
%% Self-references (`AttributeValue::Array(Vec<AttributeValue>)`) have no arrow.
classDiagram
    %% Attribute: struct in crates/otel-sqlite-core/src/model/attribute.rs
    class Attribute {
        +String key
        +AttributeValue value
    }
    %% AttributeValue: enum in crates/otel-sqlite-core/src/model/attribute.rs
    class AttributeValue {
        +Null
        +String String
        +i64 Int
        +f64 Double
        +bool Bool
        +Vec_u8 Bytes
        +Vec_AttributeValue Array
        +Vec_Attribute Kvlist
    }
    %% InstrumentationScope: struct in crates/otel-sqlite-core/src/model/scope.rs
    class InstrumentationScope {
        +String name
        +String version
        +String schema_url
        +String attributes_json
    }
    %% LogRecord: struct in crates/otel-sqlite-core/src/model/log.rs
    class LogRecord {
        +i64 time_unix_nano
        +i64 observed_time_unix_nano
        +Severity severity_number
        +String severity_text
        +u8_16 trace_id
        +u8_8 span_id
        +String body
        +Option_String body_json
        +Vec_Attribute attributes
        +u32 dropped_attributes_count
        +u32 flags
        +String event_name
        +InstrumentationScope scope
    }
    %% Resource: struct in crates/otel-sqlite-core/src/model/resource.rs
    class Resource {
        +String id
        +Vec_Attribute attributes
        +String schema_url
    }
    %% Severity: enum in crates/otel-sqlite-core/src/model/severity.rs
    class Severity {
        +Unspecified
        +Trace
        +Trace2
        +Trace3
        +Trace4
        +Debug
        +Debug2
        +Debug3
        +Debug4
        +Info
        +Info2
        +Info3
        +Info4
        +Warn
        +Warn2
        +Warn3
        +Warn4
        +Error
        +Error2
        +Error3
        +Error4
        +Fatal
        +Fatal2
        +Fatal3
        +Fatal4
    }
    %% SpanEvent: struct in crates/otel-sqlite-core/src/model/trace.rs
    class SpanEvent {
        +i64 time_unix_nano
        +String name
        +Vec_Attribute attributes
        +u32 dropped_attributes_count
    }
    %% SpanKind: enum in crates/otel-sqlite-core/src/model/trace.rs
    class SpanKind {
        +Unspecified
        +Internal
        +Server
        +Client
        +Producer
        +Consumer
    }
    %% SpanLink: struct in crates/otel-sqlite-core/src/model/trace.rs
    class SpanLink {
        +u8_16 trace_id
        +u8_8 span_id
        +String trace_state
        +Vec_Attribute attributes
        +u32 dropped_attributes_count
        +u32 flags
    }
    %% SpanRecord: struct in crates/otel-sqlite-core/src/model/trace.rs
    class SpanRecord {
        +u8_16 trace_id
        +u8_8 span_id
        +u8_8 parent_span_id
        +String trace_state
        +u32 flags
        +String name
        +SpanKind kind
        +i64 start_time_unix_nano
        +i64 end_time_unix_nano
        +Vec_Attribute attributes
        +u32 dropped_attributes_count
        +Vec_SpanEvent events
        +u32 dropped_events_count
        +Vec_SpanLink links
        +u32 dropped_links_count
        +SpanStatus status
        +InstrumentationScope scope
    }
    %% SpanStatus: struct in crates/otel-sqlite-core/src/model/trace.rs
    class SpanStatus {
        +String message
        +StatusCode code
    }
    %% StatusCode: enum in crates/otel-sqlite-core/src/model/trace.rs
    class StatusCode {
        +Unset
        +Ok
        +Error
    }
    Attribute --> AttributeValue : value (one)
    AttributeValue --> Attribute : Kvlist (many)
    LogRecord --> Attribute : attributes (many)
    LogRecord --> InstrumentationScope : scope (one)
    LogRecord --> Severity : severity_number (one)
    Resource --> Attribute : attributes (many)
    SpanEvent --> Attribute : attributes (many)
    SpanLink --> Attribute : attributes (many)
    SpanRecord --> Attribute : attributes (many)
    SpanRecord --> InstrumentationScope : scope (one)
    SpanRecord --> SpanEvent : events (many)
    SpanRecord --> SpanKind : kind (one)
    SpanRecord --> SpanLink : links (many)
    SpanRecord --> SpanStatus : status (one)
    SpanStatus --> StatusCode : code (one)
```

## Persisted schema: the current schema only, generated from a migrated database

Source: [`schema.mmd`](schema.mmd)

```mermaid
%% GENERATED FILE - do not edit by hand. Pure Mermaid: render with any
%% Mermaid viewer or a `mermaid` fenced block.
%% Source: the schema of a database migrated through 007 (see migrations/*.sql replay order).
%% Regenerate: UPDATE_MODEL_DOCS=1 cargo test -p otel-sqlite-storage --test schema_diagram
%% Signal scope: logs and spans; migration 005 dropped every metric table.
%% `logs` and `spans` are views, `logs_fts` a contentless FTS5 index kept in sync by triggers;
%% all are dashed because none owns storage of its own.
%% `schema_migrations` is the migration ledger, not telemetry data.
erDiagram
    log_event ||..o{ logs : "read-side projection of log_event + resource"
    log_event ||..o{ logs_fts : "rowid = log_event.id, maintained by AFTER INSERT/DELETE triggers"
    resource ||--o{ log_event : "resource_id (on delete CASCADE)"
    resource ||--o{ span : "resource_id (on delete CASCADE)"
    span ||..o{ spans : "read-side projection of span + resource"
    log_event {
        INTEGER id PK
        TEXT resource_id "not null"
        INTEGER timestamp_ns "not null"
        INTEGER observed_timestamp_ns "not null"
        INTEGER severity_number "not null"
        TEXT severity_text
        BLOB trace_id
        BLOB span_id
        TEXT body
        TEXT event_name
        INTEGER flags "not null; default 0"
        INTEGER dropped_attributes_count "not null; default 0"
        TEXT scope_name
        TEXT scope_version
        TEXT attributes_json "not null; default '{}'"
        TEXT scope_attributes_json "not null; default '{}'"
        TEXT scope_schema_url
    }
    logs {
        INTEGER id
        TEXT resource_id
        INTEGER timestamp_ns
        INTEGER observed_timestamp_ns
        INTEGER severity_number
        TEXT severity_text
        BLOB trace_id
        BLOB span_id
        TEXT body
        TEXT event_name
        INTEGER flags
        INTEGER dropped_attributes_count
        TEXT scope_name
        TEXT scope_version
        TEXT scope_attributes_json
        TEXT scope_schema_url
        TEXT attributes_json
        TEXT service_name
        TEXT host_name
        TEXT resource_schema_url
    }
    %% logs is a view
    logs_fts {
        ANY body
    }
    %% logs_fts is a virtual table
    resource {
        TEXT id PK
        TEXT service_name "not null"
        TEXT host_name
        TEXT schema_url
        TEXT attributes_json "not null; default '{}'"
        TEXT created_at "not null; default CURRENT_TIMESTAMP"
    }
    schema_migrations {
        TEXT version PK
        TEXT applied_at "not null; default CURRENT_TIMESTAMP"
        TEXT description
    }
    search_index_state {
        INTEGER id PK
        TEXT mode "not null"
        TEXT status "not null"
        INTEGER last_rowid "not null; default 0"
        INTEGER rebuild_until
        TEXT updated_at "not null; default CURRENT_TIMESTAMP"
    }
    span {
        INTEGER id PK
        TEXT resource_id "not null"
        BLOB trace_id
        BLOB span_id
        BLOB parent_span_id
        TEXT trace_state
        INTEGER flags "not null; default 0"
        TEXT name
        INTEGER kind "not null; default 0"
        INTEGER start_time_unix_nano "not null"
        INTEGER end_time_unix_nano "not null"
        INTEGER status_code "not null; default 0"
        TEXT status_message
        TEXT attributes_json "not null; default '{}'"
        INTEGER dropped_attributes_count "not null; default 0"
        TEXT events_json "not null; default '[]'"
        INTEGER dropped_events_count "not null; default 0"
        TEXT links_json "not null; default '[]'"
        INTEGER dropped_links_count "not null; default 0"
        TEXT scope_name
        TEXT scope_version
        TEXT scope_attributes_json "not null; default '{}'"
        TEXT scope_schema_url
    }
    spans {
        INTEGER id
        TEXT resource_id
        BLOB trace_id
        BLOB span_id
        BLOB parent_span_id
        TEXT trace_state
        INTEGER flags
        TEXT name
        INTEGER kind
        INTEGER start_time_unix_nano
        INTEGER end_time_unix_nano
        INTEGER status_code
        TEXT status_message
        TEXT attributes_json
        INTEGER dropped_attributes_count
        TEXT events_json
        INTEGER dropped_events_count
        TEXT links_json
        INTEGER dropped_links_count
        TEXT scope_name
        TEXT scope_version
        TEXT scope_attributes_json
        TEXT scope_schema_url
        TEXT service_name
        TEXT host_name
        TEXT resource_schema_url
    }
    %% spans is a view
    %% indexes: idx_log_event_resource_timestamp(log_event: resource_id, timestamp_ns); idx_log_event_timestamp(log_event: timestamp_ns); idx_log_event_trace_timestamp(log_event: timestamp_ns, trace_id); idx_resource_service(resource: service_name); idx_span_resource_start(span: resource_id, start_time_unix_nano); idx_span_start_time(span: start_time_unix_nano); idx_span_trace_start(span: start_time_unix_nano, trace_id)
    %% triggers: logs_fts_ad; logs_fts_ai
```

## Conversion path: which module turns a message into a row

Source: [`pipeline.mmd`](pipeline.mmd)

```mermaid
%% HAND-WRITTEN (not generated). The path a log record or span takes through the
%% application, with the module that owns each conversion. The seams are the
%% interesting part: both signals share the pipeline, resource identity and
%% single SQLite writer.
flowchart TD
    client["OTLP client / SDK / Collector exporter"]

    subgraph ingress_crate["otel-sqlite-ingress"]
        grpc["grpc.rs + logs.rs + traces.rs<br/>LogsService.Export / TraceService.Export"]
        validate["mapping/logs.rs + mapping/traces.rs::validate_request<br/>size + depth bounds"]
        mapping["mapping/logs.rs + mapping/traces.rs + common.rs<br/>proto -> LogRecord / SpanRecord, Resource, InstrumentationScope"]
        grpc --> validate --> mapping
    end

    subgraph core_crate["otel-sqlite-core"]
        model["model/log.rs + model/trace.rs<br/>LogRecord, SpanRecord, InstrumentationScope<br/>model/resource.rs, attribute.rs, severity.rs"]
    end

    subgraph storage_crate["otel-sqlite-storage"]
        ingest_q[("bounded ingest queue<br/>all-or-nothing admission")]
        batcher["batcher.rs<br/>insert batcher"]
        cmd_q[("bounded command queue<br/>single consumer")]
        writer["writer.rs<br/>the only SQLite connection"]
        identity["command/identity.rs<br/>Resource -> resource upsert"]
        insert_logs["command/logs.rs<br/>LogRecord -> log_event insert"]
        insert_spans["command/traces.rs<br/>SpanRecord -> span insert"]
        ingest_q --> batcher --> cmd_q --> writer
        writer --> identity
        writer --> insert_logs
        writer --> insert_spans
    end

    runtime["otel-sqlite-runtime<br/>scheduler.rs / worker.rs<br/>per-signal retention, checkpoint, ANALYZE, VACUUM"]

    client -->|"OTLP/gRPC"| grpc
    mapping -->|"LogChunk / SpanChunk: BatchOrigin + records"| ingest_q
    mapping -.->|"constructs"| model
    insert_logs -.->|"reads"| model
    insert_spans -.->|"reads"| model
    runtime -->|"ordinary write commands"| cmd_q

    identity --> resource_tbl[("resource")]
    insert_logs --> event_tbl[("log_event")]
    insert_spans --> span_tbl[("span")]
    insert_logs -.->|"AFTER INSERT trigger"| fts_tbl[("logs_fts (FTS5)")]
    event_tbl --> logs_view[("logs view")]
    resource_tbl --> logs_view
    span_tbl --> spans_view[("spans view")]
    resource_tbl --> spans_view
```
