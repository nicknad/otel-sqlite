# HTTP MCP server

otel-sqlite can expose a **read-only Model Context Protocol (MCP)** server
over Streamable HTTP. It lets external MCP clients and AI agents inspect and
query ingested OpenTelemetry logs and traces, and run bounded read-only SQL
against the sink database. It is disabled by default and does not change the
OTLP/gRPC ingestion pipeline, trace support, single-writer SQLite ownership,
durability or retention behaviour.

## Architecture and isolation

```text
OTLP/gRPC (logs + traces) -> ingress -> ingest queue -> insert batcher -> command queue -> SQLite writer -> SQLite
                                                                                                  ^
MCP/HTTP (logs + traces, read-only SQL) -> dedicated bounded read-only connection pool ---------+
```

- MCP runs in a dedicated crate (`otel-sqlite-mcp`) and is assembled by the
  production `Pipeline` in `crates/otel-sqlite/src/pipeline.rs`.
- The MCP server never opens a read-write connection, never bypasses the
  ingest/command queues, never executes writes, and never touches writer or
  maintenance internals.
- Storage access goes through `otel_sqlite_storage::read::ReadOnlyStore`:
  - connections use `SQLITE_OPEN_READ_ONLY` and enforce `PRAGMA query_only = ON`;
  - the number of read-only connections and the wait to acquire one are bounded;
  - statements have a deadline enforced with SQLite progress/interrupt hooks;
  - no long-lived read transactions are kept;
  - returned rows and response bytes are capped, and large values are checked
    by length before being materialised;
  - read connections are returned to the pool after each operation and SQLite
    connections are never exposed to HTTP handlers.
- `get_sink_status` reads only storage metadata and uses the existing
  lock-free pipeline health probe for `ingestion_serving`; successful reads do
  not imply that ingestion is healthy.
- MCP exposes log tools, trace tools, sink status and a bounded read-only
  `query_sql` tool. There are no metric tools.
- `query_sql` is restricted by a per-statement SQLite authorizer: only one
  read-only SELECT/WITH/EXPLAIN statement is accepted; writes (INSERT/UPDATE/
  DELETE), DDL, PRAGMA, ATTACH/DETACH, transactions/savepoints, virtual-table
  creation and `randomblob`/`zeroblob`/`load_extension` are denied. Results
  are bounded by rows, response bytes, statement timeout, SQL length and the
  connection pool. A textual `SELECT` prefix check is not the security
  boundary.

## Startup and lifecycle

- `enabled = false` is the default. When disabled, no read pool, token vault,
  listener, or server task is created.
- When enabled, the pipeline builds the MCP runtime at boot (validating config,
  loading the optional bearer-token vault and opening the bounded read-only
  pool). The HTTP listener starts alongside the OTLP listener; a bind or TLS
  failure stops startup.
- On OS signal or watchdog halt both transports stop. The MCP server stops
  accepting requests and waits up to a bounded grace window for active
  requests before the existing bounded pipeline drain runs. The embedded
  end-to-end harness uses the same `Pipeline` ownership.
- The MCP server does not prevent the bounded writer/batcher drain from
  completing. If MCP is not stopped before a synchronous drain, drain reports
  `mcp_error` and continues its bounded storage teardown.

## Configuration

Safe-by-default example:

```toml
[mcp]
enabled = true
listen_address = "127.0.0.1:8080"
default_limit = 100
max_limit = 1000
statement_timeout = "2s"
```

Full `[mcp]` settings:

| Setting | Default | Meaning |
|---|---|---|
| `enabled` | `false` | Enable the HTTP MCP server. |
| `listen_address` | `"127.0.0.1:8080"` | HTTP bind address (`IP:port` or `:port`). Must be non-zero port. |
| `allow_insecure_remote` | `false` | Explicit opt-in for non-loopback cleartext HTTP. |
| `default_limit` | `100` | Default `query_logs` result count. |
| `max_limit` | `1000` | Hard maximum requested result count. |
| `statement_timeout` | `"2s"` | Maximum database statement execution time. |
| `max_connections` | `4` | Maximum read-only connections/concurrent DB queries (1..=16). |
| `request_timeout` | `"5s"` | HTTP request/tool execution budget. |
| `max_response_bytes` | `4194304` | Maximum serialized response/record budget (1 KiB..=64 MiB). |
| `max_text_query_bytes` | `1024` | Maximum `text_query` length (up to 16 KiB). |
| `max_sql_bytes` | `4096` | Maximum `query_sql` SQL text length (up to 64 KiB). |

Optional authentication and TLS:

```toml
[mcp.auth]
mode = "token"                 # "none" (default) or "token"
token_file = "/run/secrets/mcp-tokens"

[mcp.tls]
cert = "/certs/server.pem"
key = "/certs/server.key"
client_ca = "/certs/ca.pem"    # optional, enables mTLS
```

`[mcp.tls]` is independent of the OTLP `[tls]` section; configuring OTLP TLS
does not protect the MCP listener.

### Environment overrides

Every setting has an `OTEL_SQLITE_*` environment form; the environment wins
over the config file (matching all other settings):

| Environment variable | Setting |
|---|---|
| `OTEL_SQLITE_MCP_ENABLED` | `mcp.enabled` |
| `OTEL_SQLITE_MCP_LISTEN_ADDRESS` | `mcp.listen_address` |
| `OTEL_SQLITE_MCP_ALLOW_INSECURE_REMOTE` | `mcp.allow_insecure_remote` |
| `OTEL_SQLITE_MCP_DEFAULT_LIMIT` | `mcp.default_limit` |
| `OTEL_SQLITE_MCP_MAX_LIMIT` | `mcp.max_limit` |
| `OTEL_SQLITE_MCP_STATEMENT_TIMEOUT` | `mcp.statement_timeout` |
| `OTEL_SQLITE_MCP_MAX_CONNECTIONS` | `mcp.max_connections` |
| `OTEL_SQLITE_MCP_REQUEST_TIMEOUT` | `mcp.request_timeout` |
| `OTEL_SQLITE_MCP_MAX_RESPONSE_BYTES` | `mcp.max_response_bytes` |
| `OTEL_SQLITE_MCP_MAX_TEXT_QUERY_BYTES` | `mcp.max_text_query_bytes` |
| `OTEL_SQLITE_MCP_MAX_SQL_BYTES` | `mcp.max_sql_bytes` |
| `OTEL_SQLITE_MCP_AUTH_MODE` | `mcp.auth.mode` |
| `OTEL_SQLITE_MCP_AUTH_TOKEN_FILE` | `mcp.auth.token_file` |
| `OTEL_SQLITE_MCP_TLS_CERT` | `mcp.tls.cert` |
| `OTEL_SQLITE_MCP_TLS_KEY` | `mcp.tls.key` |
| `OTEL_SQLITE_MCP_TLS_CLIENT_CA` | `mcp.tls.client_ca` |

The effective-config JSON startup dump includes the `mcp` section and only
booleans for configured auth/TLS; it never prints tokens or credential paths.
`otel-sqlite check` validates MCP limits, bind address, optional MCP TLS
material and optional token file without binding a listener or touching the
database.

### Network security

- Defaults are loopback-only and disabled.
- Binding a non-loopback address without `[mcp.tls]` fails startup unless
  `allow_insecure_remote = true` is explicitly set. Prefer TLS or a reverse
  proxy; cleartext exposes log contents and bearer tokens to the network.
- Remote exposure requires either `[mcp.tls]` on the MCP listener or a
  **TLS-terminating reverse proxy** that forwards to a loopback-bound MCP
  server. MCP does not trust `X-Forwarded-*` headers and has no proxy-aware
  client-IP logic.
- TLS material supports server certificates and optional client CA (mTLS).
  Invalid/mismatched certificate/key material fails startup.
- `/healthz` is an unauthenticated liveness endpoint. Existing gRPC health
  probes remain unaffected.
- Bearer auth is applied to all `/mcp` requests. It reuses the existing
  token-file vault: one token per line, SHA-256 digests, constant-time
  comparison, bounded file parsing, hot reload, and fail-closed behavior.
  Startup fails if MCP auth is enabled but the token file cannot be loaded.
  Authorization headers/tokens are never logged. Failed auth returns HTTP 401
  with `WWW-Authenticate: Bearer` and a structured JSON error.

## Docker and reverse proxies

The image's default config keeps MCP disabled and leaves OTLP on `:4317`
unchanged. To use MCP in Docker you must explicitly enable it and publish a
port, for example with a mounted config or environment overrides:

```sh
docker run -d --name otel-sqlite \
  -p 4317:4317 -p 8080:8080 \
  -v otel-sqlite-data:/data \
  -v "$PWD/mcp-tls:/certs:ro" \
  -v "$PWD/mcp-tokens.txt:/run/secrets/mcp-tokens:ro" \
  -e OTEL_SQLITE_MCP_ENABLED=true \
  -e OTEL_SQLITE_MCP_LISTEN_ADDRESS=0.0.0.0:8080 \
  -e OTEL_SQLITE_MCP_TLS_CERT=/certs/server.pem \
  -e OTEL_SQLITE_MCP_TLS_KEY=/certs/server.key \
  -e OTEL_SQLITE_MCP_AUTH_MODE=token \
  -e OTEL_SQLITE_MCP_AUTH_TOKEN_FILE=/run/secrets/mcp-tokens \
  ghcr.io/nicknad/otel-sqlite:latest
```

Because the built-in default binds loopback, `-p 8080:8080` alone will not
expose MCP unless the config also sets a non-loopback `mcp.listen_address`
(and TLS/allow-insecure and preferably auth). A safer production topology is
a TLS-terminating reverse proxy (nginx, Envoy, Caddy, or a service mesh)
forwarding to the container's loopback port or a private Docker network, with
the MCP bearer token enforced as well. Reverse proxies must preserve the
`Authorization` header and must not expose `/healthz` with sensitive data.

## MCP endpoint and client configuration

- Streamable HTTP endpoint: `POST/GET/DELETE http://<host>:<port>/mcp`
  (the server supports the standard MCP initialize / protocol negotiation,
  `tools/list`, and `tools/call` flow; it runs statelessly with JSON
  responses).
- Liveness endpoint (no auth): `GET http://<host>:<port>/healthz` returns
  `{"status":"ok"}`.

Example generic MCP client configuration:

```json
{
  "mcpServers": {
    "otel-sqlite": {
      "type": "streamable-http",
      "url": "http://127.0.0.1:8080/mcp",
      "headers": {
        "Authorization": "Bearer <token>"
      }
    }
  }
}
```

(Client configuration syntax varies by MCP host; the URL and optional bearer
header are the contract.)

## Tools

All tools are read-only. Successful results use MCP structured content with
the JSON objects below; tool-level failures set `isError: true` and return
`{"error":{"code":"...","message":"...","field":"..."}}`.

### `list_services`

No arguments (`{}`; unknown properties are rejected).

Returns one entry per distinct `resource` row represented in `log_event`:
`service_name`, `resource_id`, `host_name`, `resource_schema_url`,
`resource_attributes`, `earliest_timestamp_ns`, `latest_timestamp_ns`,
`log_count`, and `scopes` (array of `{name, version, schema_url, attributes}`).
`service_name` is `""` when the OTLP resource had no string `service.name`.
The same service name can appear on multiple resources when their resource
attributes differ. Spans never contribute to counts. Results are bounded;
`truncated` indicates whether the cap was reached.

### `get_sink_status`

No arguments.

Returns:

```json
{
  "database_read_available": true,
  "log_count": 42,
  "log_count_capped": false,
  "earliest_timestamp_ns": 100,
  "latest_timestamp_ns": 200,
  "span_count": 12,
  "span_count_capped": false,
  "earliest_span_start_time_ns": 90,
  "latest_span_start_time_ns": 250,
  "schema_version": "007",
  "latest_known_schema_version": "007",
  "schema_current": true,
  "search": {
    "mode": "body",
    "status": "ready",
    "indexed_through": 42,
    "fts_available": true
  },
  "ingestion_serving": true
}
```

`log_count`/`span_count` are exact up to 100,000 rows; above that they report
100,000 with `*_capped: true` so status polling remains bounded. Earliest and
latest timestamps use separate indexed MIN/MAX queries. `search.status` can be
`"rebuilding"`; search results are partial until the rebuild completes.
`ingestion_serving` comes from the pipeline's safe health probe (or `null` if
unavailable).

### `query_logs`

Arguments (all optional, unknown properties rejected):

| Argument | Schema | Meaning |
|---|---|---|
| `service_name` | string, minLength 1 | Exact resource `service_name`. |
| `severity_text` | string, minLength 1 | Exact stored severity text. |
| `severity_number` | integer 0..=24 | Exact severity number. |
| `trace_id` | string matching `^[0-9a-fA-F]{32}$` | 16-byte trace ID. |
| `span_id` | string matching `^[0-9a-fA-F]{16}$` | 8-byte span ID. |
| `start_time` | RFC 3339 string | Inclusive lower timestamp bound. |
| `end_time` | RFC 3339 string | Exclusive upper timestamp bound; must be after `start_time`. |
| `text_query` | string, non-empty, bounded by `max_text_query_bytes` | FTS5 `MATCH` query. |
| `limit` | integer 1..=`max_limit` | Page size; defaults to `default_limit`. |
| `cursor` | opaque string, <= 512 bytes | Continuation cursor from `next_cursor`. |

Filters are combined with AND; all values are bound as SQL parameters. Absent
trace/span context rows have `NULL` IDs and never match an ID filter. Empty
valid result sets return `logs: []`.

Response:

```json
{
  "logs": [ /* full log record objects */ ],
  "returned": 2,
  "limit": 100,
  "has_more": true,
  "next_cursor": "<opaque>",
  "truncated": true,
  "search": {"mode": "body", "status": "ready"}
}
```

A log record object contains: `id`, `timestamp_ns`, `timestamp` (RFC 3339),
`observed_timestamp_ns`, `observed_timestamp`, `severity_number`,
`severity_text`, `body`, `event_name`, `flags`, `dropped_attributes_count`,
`trace_id`/`span_id` (lowercase hex or `null`), `attributes` (parsed canonical
JSON object; nested values preserved, byte attributes hex-encoded),
`resource` (`service_name`, `host_name`, `schema_url`, `attributes`) and
`scope` (`name`, `version`, `schema_url`, `attributes`).

#### Ordering and pagination

- Deterministic newest-first order: `timestamp_ns DESC, id DESC` (unique
  tie-breaker `id`).
- Keyset pagination uses the opaque cursor; there are no large SQL offsets.
- `has_more` indicates another page; pass `next_cursor` as `cursor` on the
  next call. `truncated` is true when not all matching rows were returned
  (either because of the page size or the response-size budget).
- Pagination is a **live view**, not a snapshot: concurrent inserts may appear
  on later pages, and retention deletes may remove rows. Cursors are bounded,
  versioned and validated.

#### Search modes

The installed `[search] mode` is respected exactly:

- `off`: any `text_query` returns `UNSUPPORTED_OPERATION`; no full-table scan
  fallback is performed.
- `body`: FTS5 index over `log_event.body` only (scalar text and canonical
  JSON body text).
- `full`: legacy six-column FTS index over `body`, `service_name`,
  `host_name`, `severity_text`, `event_name`, `scope_name`; `MATCH` searches
  indexed columns. Attributes JSON is not FTS-indexed.

If the index is rebuilding, `search.status` is `"rebuilding"` and results may
be partial. Invalid FTS5 syntax returns `INVALID_ARGUMENT`.

### `get_log`

Arguments: `{"id": <positive integer>}` (the stable `log_event.id`).

Returns `{"log": <full log record object>}` or an `isError` result with
`NOT_FOUND`. It returns the complete stored record joined to its resource and
scope; it never returns spans.

### `list_trace_services`

No arguments. Returns one entry per distinct `resource` row represented in
`span`: `service_name`, `resource_id`, `host_name`, `resource_schema_url`,
`resource_attributes`, `earliest_start_time_ns`, `latest_end_time_ns`,
`span_count`, and `scopes`. Results are bounded; `truncated` reports the cap.

### `query_spans`

Arguments (all optional, unknown properties rejected):

| Argument | Schema | Meaning |
|---|---|---|
| `service_name` | string, minLength 1 | Exact resource `service_name`. |
| `name` | string, minLength 1 | Exact span name. |
| `trace_id` | 32 hex chars | 16-byte trace ID. |
| `span_id` | 16 hex chars | 8-byte span ID. |
| `status_code` | integer 0..=2 | Exact OTLP status: 0 unset, 1 ok, 2 error. |
| `start_time` | RFC 3339 string | Inclusive lower bound on span start time. |
| `end_time` | RFC 3339 string | Exclusive upper bound on span start time. |
| `order` | `newest`/`oldest`/`asc`/`desc` | Start-time order (default newest). |
| `limit` | integer 1..=`max_limit` | Page size; defaults to `default_limit`. |
| `cursor` | opaque string, <= 512 bytes | Continuation cursor from `next_cursor`. |

Response:

```json
{
  "spans": [ /* full span record objects */ ],
  "returned": 2,
  "limit": 100,
  "has_more": true,
  "next_cursor": "<opaque>",
  "truncated": true
}
```

Span objects contain: `id`, `trace_id`, `span_id`, `parent_span_id`
(lowercase hex or `null`), `trace_state`, `flags`, `name`, `kind`,
`start_time_unix_nano`, `start_time`, `end_time_unix_nano`, `end_time`,
`duration_ns`, `status_code`, `status_message`, `attributes` (nested
canonical JSON; bytes hex-encoded), `dropped_attributes_count`, `events`,
`dropped_events_count`, `links`, `dropped_links_count`, `resource` and
`scope`. Pagination is keyset-based (`start_time_unix_nano`, `id`) and is a
live view, like log pagination.

### `get_span`

Arguments: `{"id": <positive integer>}` (stable `span.id`). Returns
`{"span": <full span record object>}` or `NOT_FOUND`.

### `get_trace`

Arguments: `trace_id` (required, 32 hex chars), optional `limit` and `cursor`.
Returns all spans for that trace in chronological `start_time_unix_nano, id`
order (oldest first), with `trace_id`, `spans`, `returned`, `limit`,
`has_more`, `next_cursor` and `truncated`. Missing trace IDs return an empty
`spans` list.

### `query_sql`

Arguments:

| Argument | Schema | Meaning |
|---|---|---|
| `sql` | string, non-empty, <= `max_sql_bytes` | Exactly one read-only SQL statement. |
| `limit` | integer 1..=`max_limit` | Maximum result rows; defaults to `default_limit`. |

Response:

```json
{
  "columns": ["id", "body"],
  "rows": [[1, "hello"]],
  "row_count": 1,
  "limit": 100,
  "truncated": false
}
```

Rows are positional arrays aligned with `columns` (SQLite `NULL` -> JSON
`null`, integers/reals as JSON numbers, text as strings, blobs as lowercase
hex strings). Security model: the statement runs on a read-only connection
(`SQLITE_OPEN_READ_ONLY` + `query_only = ON`) under a SQLite authorizer that
allows only SELECT/READ/FUNCTION/RECURSIVE actions; INSERT/UPDATE/DELETE, DDL,
PRAGMA, ATTACH/DETACH, transactions/savepoints, virtual-table creation and
the `randomblob`/`zeroblob`/`load_extension` functions are denied. Multiple
statements are rejected, `SQLITE_LIMIT_LENGTH` is temporarily bounded to a
per-column share of the response budget, the row budget is checked before
copying each cell, and results are capped by rows, response bytes, SQL length,
statement timeout and the shared read connection pool. Non-read SQL returns
`INVALID_ARGUMENT`; raw SQL errors are not exposed. Arbitrary SQL is a
deliberately bounded escape hatch for diagnostics, not a replacement for the
structured tools; the same read-only pool isolation as all other MCP tools
applies.

## Limits, timeouts and errors

The MCP boundary enforces:

- maximum concurrent database queries/read-only connections (`max_connections`);
- bounded connection acquisition wait and statement execution deadline
  (`statement_timeout`);
- HTTP request/tool timeout (`request_timeout`);
- maximum page size (`max_limit`), maximum response/record bytes
  (`max_response_bytes`), maximum text-query size, maximum SQL length
  (`max_sql_bytes`) and cursor size;
- cancellation propagation to SQLite via interrupt/progress hooks when a
  request times out or is cancelled.

Stable error categories: `INVALID_ARGUMENT`, `UNSUPPORTED_OPERATION`,
`UNAUTHENTICATED`, `DATABASE_UNAVAILABLE`, `QUERY_TIMEOUT`,
`RESOURCE_LIMIT_EXCEEDED`, `NOT_FOUND`, `INTERNAL_ERROR`. Raw SQL errors, file
paths, tokens and connection details are not returned to clients.

## Troubleshooting

- **Startup fails with remote cleartext error**: configure `[mcp.tls]`, bind
  loopback behind a TLS reverse proxy, or set `allow_insecure_remote = true`
  only on an isolated trusted network.
- **401 from `/mcp` but `/healthz` works**: expected when MCP auth is enabled;
  send `Authorization: Bearer <token>` using a token from the configured file.
- **`UNSUPPORTED_OPERATION` on `text_query`**: `[search] mode = "off"` or the
  search index is absent; change the installed search mode (restart applies
  it) or query without `text_query`.
- **`QUERY_TIMEOUT`**: database work exceeded `statement_timeout` or the HTTP
  budget; narrow filters or raise limits deliberately.
- **`DATABASE_UNAVAILABLE`**: the live database could not be read/opened or
  the schema is not an otel-sqlite database; check the server logs and
  `otel-sqlite check`.
- **`RESOURCE_LIMIT_EXCEEDED`**: concurrency, response size, SQL length or a
  single record exceeded configured bounds; reduce `limit`/filters or raise
  the limit only if intentional.
- **`INVALID_ARGUMENT` from `query_sql`**: the SQL was not a single read-only
  statement (or was otherwise invalid); only SELECT/WITH/EXPLAIN-style reads
  are accepted and all non-read authorizer actions are denied.
- **Docker port succeeds but connection fails**: check that `[mcp] enabled`
  is true and `listen_address` is non-loopback (or proxy to loopback), and
  remember the shipped container default keeps MCP disabled.
