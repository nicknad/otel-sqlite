# OTLP SQLite Sink

Small OpenTelemetry logs-and-traces sink: receives OTLP over gRPC, stores
logs and spans in SQLite. Terminates the pipeline — nothing is forwarded.

Pipeline: `gRPC ingress → bounded ingest queue (all-or-nothing admission) →
insert batcher → bounded command queue → single SQLite writer (WAL)`.

- Benchmarks: [docs/performance.md](docs/performance.md)
  (`cargo run --release -p otel-sqlite-e2e -- --scenario baseline`)
- Architecture & invariants: [docs/architecture.md](docs/architecture.md)
- Statecharts: [docs/statecharts/](docs/statecharts/)
- Data models (wire → domain → schema, plus mapping fidelity):
  [docs/models/](docs/models/)
- Vocabulary: [GLOSSARY.md](GLOSSARY.md)
- Local CI (run `.github/workflows/ci.yml` with `act`):
  [tools/local-ci/](tools/local-ci/)
- Docker operations (env vars, TLS, backups, upgrades, digest pinning):
  [docs/operations/docker.md](docs/operations/docker.md)
- Releasing the image to GHCR (tags, attestations, cosign, CVE gate):
  [docs/operations/release.md](docs/operations/release.md)

## Quickstart

Runs with zero configuration — the image ships a default config that binds
OTLP on all interfaces and puts SQLite on a named volume:

```sh
docker run -d --name otel-sqlite \
  -p 4317:4317 \
  -v otel-sqlite-data:/data \
  ghcr.io/nicknad/otel-sqlite:latest

docker logs otel-sqlite
```

Point any OTLP/gRPC log or trace exporter at `localhost:4317`; logs and spans
land in SQLite in the `otel-sqlite-data` volume. This exact block is
CI-verified verbatim against the published image on both linux/amd64 and
linux/arm64.

> **Cleartext warning:** the container default accepts OTLP from every network
> the container is on. Keep it isolated/trusted, or bring `[tls]` + `[auth]`
> (env vars or a mounted config — see
> [docs/operations/docker.md](docs/operations/docker.md)); pin releases by
digest for reproducible deploys.

## Reading stored data

All read commands open the database read-only and can run against a live
server. `query` stays logs-only; `spans` and `trace` cover traces:

```sh
otel-sqlite query --db otel-logs.db --service checkout --since 15m
otel-sqlite spans --db otel-logs.db --service checkout --status error --format json
otel-sqlite spans --db otel-logs.db --trace-id <32-hex> --attr http.status=500
otel-sqlite trace --db otel-logs.db <32-hex-trace-id>
otel-sqlite trace <32-hex-trace-id> --format ndjson
```

`spans` supports `--since`, `--until`, repeatable `--service`, `--trace-id`,
`--span-id`, `--name`, `--status error|ok|unset`, repeatable `--attr`,
`--limit`, `--offset`, `--order`, and table/json/ndjson output. `trace` lists
one trace's spans chronologically with parent/span ids, service, status,
duration and name. `query` supports the same output formats plus log filters
(including `--trace-id` and `--span-id` to pinpoint one span's logs) and body
full-text `--match`; full-text search is not supported for spans.

### Read-only HTTP MCP server (logs and traces)

An optional Streamable HTTP MCP server lets MCP clients inspect logs and
traces over HTTP. It is disabled by default, binds loopback only by default,
and uses a dedicated read-only SQLite connection pool; the single writer,
OTLP logs and traces paths, and existing CLI commands are unchanged. It
exposes read-only tools for logs (`list_services`, `query_logs`, `get_log`),
traces (`list_trace_services`, `query_spans`, `get_span`, `get_trace`),
sink status (`get_sink_status`) and a bounded `query_sql` tool that executes
only one read-only SQL SELECT under a SQLite authorizer (writes, DDL, PRAGMA,
ATTACH/DETACH, transactions and extension loading are denied). No metric
tools are exposed.

```toml
[mcp]
enabled = true
listen_address = "127.0.0.1:8080"
default_limit = 100
max_limit = 1000
statement_timeout = "2s"
```

Remote binds fail closed unless `[mcp.tls]` is configured or
`allow_insecure_remote = true` is explicitly set. Optional bearer auth uses
`[mcp.auth]` (`mode = "token"`, `token_file = "..."`); `/healthz` remains
unauthenticated. Tools, schemas, environment variables, Docker port
publishing, reverse-proxy and TLS guidance, search-mode semantics, pagination
and troubleshooting are documented in
[docs/operations/mcp.md](docs/operations/mcp.md). `otel-sqlite check` validates
MCP config, TLS and token material without starting listeners.

## Project scope

**Logs and traces** are supported end-to-end (ingest, storage, retention,
durability, query, backup and restore). Metrics are not.

- **Metrics: unsupported.** No metrics service is served; exports return
  `UNIMPLEMENTED`. New databases use the squashed logs-and-traces baseline
  with no metric objects, and legacy databases drop the metric tables at
  migration `005`.

## Mapping fidelity

OTLP values persist with no silent conversion:

- Structured bodies (`ArrayValue` / `KvlistValue`) and nested attributes
  persist as canonical JSON in `body` / `attributes_json`: arrays stay
  arrays, kvlists become sorted-key objects (duplicate keys collapse to
  last), bytes hex-encode, non-finite doubles become `null`.
- Scope attributes and schema URLs persist (denormalized onto `log_event` and
  `span`); group schema URL persists on the shared `resource` row.
- Span events and links persist in order as canonical JSON (`events_json`,
  `links_json`) on the `span` row; they are readable in `spans`/`trace` output
  but not individually indexed.
- Malformed trace/span ids (wrong length or all-zeroes) map to **no trace
  context** and count under `otlp_mapping_loss_total`
  (`invalid_trace_id` / `invalid_span_id`); per OTLP `SHOULD`, the request
  is accepted, not rejected.

Intentional limitations (all rejected visibly or counted in
`otlp_mapping_loss_total`, never silently converted):

- Unknown `SeverityNumber` → counted (`unknown_severity`), mapped to
  `UNSPECIFIED`.
- Profiling-only `AnyValue.string_value_strindex` / `KeyValue.key_strindex`
  carry no non-Profiling content per proto — treated as absent (`null`).
- Bytes log bodies render as lossy UTF-8 text (attribute bytes hex-encode).
- Metrics signal is out of scope; span full-text search is not supported
  (use `spans`/`trace` filters).

## Architecture

Strict **single-writer**:

```text
OTLP/gRPC (logs + traces) ──▶ Ingress ──▶ ingest queue ──▶ insert batcher ─┐
                                                                            ├─▶ command queue ──▶ SQLite Writer ──▶ SQLite
Maintenance Worker ─────────────────────────────────────────────────────────┘
```

Only the SQLite writer (`otel-sqlite-storage`) owns the SQLite connection.
Both OTLP services are served unconditionally on the same listener and share
one ingress core, ingest queue, insert batcher, command queue and writer. The
insert batcher (same crate) and maintenance worker (`otel-sqlite-runtime`) are
**producers** on the shared bounded command queue; ingress reaches the batcher
via the bounded ingest queue. Logs and spans share one `resource` table.

The pipeline is assembled in exactly one place:
`crates/otel-sqlite/src/pipeline.rs` (the package's library target, shared
with the embedded test harnesses). Booting it opens storage — migrations, the
startup checkpoint and file permissions gate the boot — and starts the
maintenance worker and the watchdog; the returned handle owns every piece.
Draining it is one bounded operation: a flush barrier, stopping the watchdog
and maintenance scheduling, dropping the producers, and joining the writer
within the configured shutdown budget — refused with stranded-chunk evidence
when the pipeline is already dead. The embedded e2e harness boots this same
assembly, so its scenarios exercise the real watchdog and maintenance worker
too.

### Maintenance worker

Own thread, scheduling only: evaluates due operations (retention purge,
WAL checkpoint, `ANALYZE`, `VACUUM`, optional FTS rebuild) and enqueues
them as ordinary write commands. No SQL, no DB connection — statements
live in the storage writer.

Defaults: purge every 15 min, checkpoint every 5 min, `ANALYZE` twice
daily, `VACUUM` daily; retention off unless configured:

```toml
[maintenance]
retention = "7d"            # uniform window covers both logs and spans

# Or per signal:
# [maintenance.retention]
# logs = "7d"
# spans = "24h"             # omitted key inherits the other explicit window
# spans = "off"             # "off" disables that signal's purge
```

Purge deletes expired log records and spans using their per-signal windows,
then removes resource rows referenced by neither signal, so nothing grows
unbounded. A scalar `retention` applies to both signals; table-form `logs` and
`spans` are independent and an omitted key inherits the other explicit window.
The search index is log-only and trigger-maintained, so purged log records
leave no stale hits. It is body-only by default (`[search] mode = "body"`);
`full` keeps the legacy six-column index and `off` removes trigger maintenance
entirely. `rebuild_fts_interval` (off by default) restarts the bounded
background rebuild — recovery for a corrupted index only. Size-quota eviction
also evicts the oldest rows across both `log_event` and `span` by their time
columns, keeping the newest telemetry.

The writer coalesces consecutive insert commands into one SQLite transaction
up to `group_commit_max_records` (default 1000, `0` disables). This targets
high resource cardinality, where the per-origin batcher emits many tiny
batches at its age deadline. Collection waits only when
`group_commit_linger` is set (default off): an under-budget group then stays
open for stragglers arriving within one fixed window — the deadline is armed
when the group opens and never reset, so continuous traffic cannot extend it.
The window delays only the commit, so its latency lands on
`durability = "commit"` acknowledgements alone; flush, maintenance and
shutdown barriers close a group immediately.

### Durability & acknowledgement

Default (`durability.mode = "commit"`): the export response waits until the
writer has committed every record it reports as accepted. Each chunk carries
a commit ticket; the writer publishes a contiguous watermark and completes a
ticket only when its last record is durable — a 2xx survives an application
crash, including when a chunk was split across storage batches. Cost: bounded
ack latency (batching + queue drain).

```toml
[durability]
mode = "commit"        # "commit" (default) | "enqueue" (ack at queue entry)
synchronous = "normal" # "normal" | "full" (fsync WAL per commit)
```

- `"enqueue"`: lowest latency, but acked records may be lost on crash.
- `synchronous = "full"`: extends guarantee from app crashes to power loss.
- Writer/batcher death fails pending requests with `UNAVAILABLE` (retryable)
  instead of hanging. If part of the request was already durable, the
  response is instead a 2xx with OTLP `partial_success` and a rejected-record
  count, so the client only retries the uncommitted remainder.

Queue admission is **all-or-nothing**: the ingress admission guard reserves
room for a whole request before enqueueing any chunk; control messages pass
the same gate, so requests never interleave. If the queue can't fit the
request, the server returns `UNAVAILABLE` and accepts **nothing** — safe to
retry, no duplicates. Rejections issue no tickets and never stall later
commits. A storage disconnect after some chunks were already sent cannot be
rolled back, so those chunks are reported via `partial_success` rather than
a retryable error.

### Observability

- **Prometheus `/metrics`** disabled by default; set `metrics_address` to
  `host:port` to enable. Exposes request/record counters, queue depths,
  batcher occupancy, transaction durations, writer errors, drops, and
  `sidecar_health_state`. **Plain HTTP by design** — bind localhost and put
  TLS/auth on a reverse proxy for remote scraping. No built-in auth
  (`[tls]` covers only the OTLP listener).
- **gRPC health** (`grpc.health.v1`) on the OTLP port. Overall, logs and traces
  services report `NOT_SERVING` unless writer *and* batcher are running;
  shutdown flips to `NOT_SERVING` before draining.
- **Startup readiness**: `Storage::open` blocks until the database is opened,
  migrations are applied, the startup WAL checkpoint completes, and file
  permissions are hardened; a broken backend fails startup, not first traffic.
- **Failure policy**: per batch — transient (`BUSY`/`LOCKED`) retries 4×
  with backoff; poisonous rows (constraints, binding failures) salvage:
  healthy rows commit, offenders drop-and-count (`quarantined_records`,
  warn-logged), and the affected export is reported as `partial_success`
  with a rejected-record count; unknown/environmental (disk full, IO,
  corruption) is fatal: writer halts, ledger closes, watchdog/supervisor
  takes over.
  **Page on** `storage_quarantined_records_total` (dropped rows never return)
  **and** `storage_errors_total` growth.

```toml
listen_address = "0.0.0.0:4317"
allow_insecure_remote = true         # isolated/trusted net only; prefer [tls]
# metrics_address = "127.0.0.1:8888" # off by default
max_records_per_request = 100000
# mapping_concurrency = 128       # max mapping jobs; bounds abandoned-work memory
# allow_remote_metrics = true        # explicit opt-in; prefer protected proxy
# group_commit_max_records = 1000    # 0 = one transaction per insert command
# group_commit_linger = "2ms"         # straggler window per transaction; off (default) never waits

[search]
mode = "body"                       # "off" | "body" | "full"
```

Config validates before listeners/workers start — each crate owns its
section's defaults and invariants, and the binary adds only cross-section
gates — and the effective config prints as JSON. Remote metrics need
explicit opt-in.

### Running with Docker

The image runs as non-root `otel-sqlite` with `WORKDIR /data` and ships a
container default config at `/etc/otel-sqlite/otel-sqlite.toml` (selected via
`OTEL_SQLITE_CFG_PATH`): a wildcard bind with cleartext so the quickstart
needs zero flags. The binary's own default stays loopback-only — fails closed
on bare metal.

Override anything per setting with `OTEL_SQLITE_*` environment variables
(environment wins over the file), or mount your own TOML and point
`OTEL_SQLITE_CFG_PATH` at it:

```sh
docker run -d -v otel-sqlite-data:/data \
  -v "$PWD/otel-sqlite.toml:/data/otel-sqlite.toml:ro" \
  -e OTEL_SQLITE_CFG_PATH=/data/otel-sqlite.toml \
  -p 4317:4317 ghcr.io/nicknad/otel-sqlite:latest
```

Built-in `HEALTHCHECK` (`otel-sqlite healthcheck`) probes
`grpc.health.v1.Check` on localhost; override with
`OTEL_SQLITE_HEALTHCHECK_ENDPOINT` for custom ports. The full env-var
reference, the compose example and image-specific operations (TLS via env,
backups, upgrades, arm64, digest pinning):
[docs/operations/docker.md](docs/operations/docker.md).

### Backups, restore and upgrades

Online backups via the SQLite Online Backup API — no external `sqlite3`
needed, ingestion never pauses:

```sh
otel-sqlite backup   --db otel-logs.db --out /backups --keep 30
otel-sqlite backup   --db otel-logs.db --out /backups --key-file /keys/backup.key
otel-sqlite restore  --backup /backups/otel-logs.db.<UTC>.otsb --dir /data/restored --key-file /keys/backup.key
otel-sqlite verify   --db otel-logs.db
otel-sqlite check    --config otel-sqlite.toml
```

`backup` copies a consistent snapshot through the WAL, normalizes to one
self-contained file, verifies integrity/foreign-keys/row counts
(`log_events`, `spans`, `resources`, `fts_rows`), prunes beyond `--keep`.
`restore` refuses non-empty dirs and verifies before/after. `verify` exits
non-zero on corruption and remains read-only tolerant of pre-007 databases
(missing `span` table and legacy `log_resource`). `check` is a non-mutating preflight:
it loads and validates the effective config, parses TLS certificates/keys,
validates the bearer-token file, and inspects the schema read-only (reporting
pending migrations and refusing a database newer than the binary) without
binding a listener or touching the database. Encryption is optional
AES-256-GCM (32-byte key file).

- Runbook: [docs/operations/backup-restore.md](docs/operations/backup-restore.md)
- Setup: [systemd](docs/operations/backup-systemd.md),
  [Kubernetes](docs/operations/backup-kubernetes.md)
- Migrations & rollback (forward-only; rollback = restore):
  [docs/operations/upgrades.md](docs/operations/upgrades.md)
- Examples: [deploy/systemd/](deploy/systemd/),
  [deploy/kubernetes/](deploy/kubernetes/)

### Security: TLS/mTLS and bearer tokens

Private PKI, no external CA:

```sh
otel-sqlite gen-certs --host otel.internal --client collector-a --out ./certs
```

Writes `ca.pem/ca.key` (move `ca.key` offline), a server identity (SANs
plus `localhost`/`127.0.0.1`/`::1`), and one client pair per `--client`:

```toml
[tls]
cert = "./certs/server.pem"
key = "./certs/server.key"
client_ca = "./certs/ca.pem"   # presence enables mandatory mTLS

[auth]
mode = "token"
token_file = "/etc/otel-sqlite/clients.txt"   # one token per line
```

- **mTLS**: clients need a `client_ca`-signed cert. Reissue per-client with
  `gen-certs --client x` (reuses CA); rotating the CA (`--force`)
  invalidates everything.
- **Tokens**: `authorization: Bearer <token>`, stored hashed
  (constant-time compare), reloaded every few seconds — rotate by appending,
  migrating, then removing. Deleting the file revokes all.
- Health stays unauthenticated for probes/LBs; under mTLS the built-in
  healthcheck uses the server's own cert (serverAuth + clientAuth).
- Non-loopback bind without `[tls]` refuses to start (or set
  `allow_insecure_remote = true` on trusted nets). `mode = "token"`
  without a readable token file refuses to start.
