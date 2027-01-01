-- ============================================================================
-- 007 · Trace signal and shared resource dimension
--
-- Adds OTLP trace span storage and generalizes the resource dimension:
--   * renames log_resource to resource so logs and spans share one resource row,
--   * recreates the logs view and its resource index against resource,
--   * creates the span table, query/retention indexes and spans read view.
-- ============================================================================

DROP INDEX IF EXISTS idx_log_resource_service;

ALTER TABLE log_resource RENAME TO resource;

CREATE INDEX IF NOT EXISTS idx_resource_service
    ON resource(service_name);

DROP VIEW IF EXISTS logs;

CREATE VIEW logs AS
SELECT
    le.id                       AS id,
    le.resource_id              AS resource_id,
    le.timestamp_ns             AS timestamp_ns,
    le.observed_timestamp_ns    AS observed_timestamp_ns,
    le.severity_number          AS severity_number,
    le.severity_text            AS severity_text,
    le.trace_id                 AS trace_id,
    le.span_id                  AS span_id,
    le.body                     AS body,
    le.event_name               AS event_name,
    le.flags                    AS flags,
    le.dropped_attributes_count AS dropped_attributes_count,
    le.scope_name               AS scope_name,
    le.scope_version            AS scope_version,
    le.scope_attributes_json    AS scope_attributes_json,
    le.scope_schema_url         AS scope_schema_url,
    le.attributes_json          AS attributes_json,
    r.service_name              AS service_name,
    r.host_name                 AS host_name,
    r.schema_url                AS resource_schema_url
FROM log_event AS le
JOIN resource AS r
    ON r.id = le.resource_id;

CREATE TABLE IF NOT EXISTS span (
    id                       INTEGER PRIMARY KEY,

    resource_id              TEXT NOT NULL,

    trace_id                 BLOB,
    span_id                  BLOB,
    parent_span_id           BLOB,
    trace_state              TEXT,
    flags                    INTEGER NOT NULL DEFAULT 0,

    name                     TEXT,
    kind                     INTEGER NOT NULL DEFAULT 0,

    start_time_unix_nano     INTEGER NOT NULL,
    end_time_unix_nano       INTEGER NOT NULL,

    status_code              INTEGER NOT NULL DEFAULT 0,
    status_message           TEXT,

    attributes_json          TEXT NOT NULL DEFAULT '{}',
    dropped_attributes_count INTEGER NOT NULL DEFAULT 0,

    events_json              TEXT NOT NULL DEFAULT '[]',
    dropped_events_count     INTEGER NOT NULL DEFAULT 0,

    links_json               TEXT NOT NULL DEFAULT '[]',
    dropped_links_count      INTEGER NOT NULL DEFAULT 0,

    scope_name               TEXT,
    scope_version            TEXT,
    scope_attributes_json    TEXT NOT NULL DEFAULT '{}',
    scope_schema_url         TEXT,

    FOREIGN KEY (resource_id)
        REFERENCES resource(id)
        ON DELETE CASCADE
);

CREATE INDEX IF NOT EXISTS idx_span_start_time
    ON span(start_time_unix_nano);

CREATE INDEX IF NOT EXISTS idx_span_resource_start
    ON span(resource_id, start_time_unix_nano);

CREATE INDEX IF NOT EXISTS idx_span_trace_start
    ON span(trace_id, start_time_unix_nano)
    WHERE trace_id IS NOT NULL;

CREATE VIEW IF NOT EXISTS spans AS
SELECT
    s.id                       AS id,
    s.resource_id              AS resource_id,
    s.trace_id                 AS trace_id,
    s.span_id                  AS span_id,
    s.parent_span_id           AS parent_span_id,
    s.trace_state              AS trace_state,
    s.flags                    AS flags,
    s.name                     AS name,
    s.kind                     AS kind,
    s.start_time_unix_nano     AS start_time_unix_nano,
    s.end_time_unix_nano       AS end_time_unix_nano,
    s.status_code              AS status_code,
    s.status_message           AS status_message,
    s.attributes_json          AS attributes_json,
    s.dropped_attributes_count AS dropped_attributes_count,
    s.events_json              AS events_json,
    s.dropped_events_count     AS dropped_events_count,
    s.links_json               AS links_json,
    s.dropped_links_count      AS dropped_links_count,
    s.scope_name               AS scope_name,
    s.scope_version            AS scope_version,
    s.scope_attributes_json    AS scope_attributes_json,
    s.scope_schema_url         AS scope_schema_url,
    r.service_name             AS service_name,
    r.host_name                AS host_name,
    r.schema_url               AS resource_schema_url
FROM span AS s
JOIN resource AS r
    ON r.id = s.resource_id;
