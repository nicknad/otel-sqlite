# Traces share the single-writer pipeline and the resource table

**Date.** 2026-12-30

## Constraints

The product contract keeps one SQLite owner and one bounded queue chain
(`docs/architecture.md`, section 2). Logs are the existing supported signal;
trace ingestion must not regress their durability, admission or retention
behavior. Successive schema changes are forward-only and upgrades replay the
frozen migration ladder (`docs/operations/upgrades.md`). The model drift tests
compare the vendored protos, the domain types and the migrated schema
(`docs/models/README.md`), so schema and domain changes must be reflected
there. Span events and links are optional per span, and trace rows must fit
age-based retention and size-quota eviction alongside logs.

## Assumptions

- SQLite's `ALTER TABLE ... RENAME` plus explicit view and index recreation
  keeps foreign keys, triggers and read views valid on upgraded databases.
  Falsifier: the migration test comparing a fresh baseline database with a
  replayed 000-007 database, including `PRAGMA foreign_key_list(span)` and the
  recreated `logs` view.
- Generalized group commit that accepts both log and span batches preserves
  log durability and throughput behavior. Falsifier: the existing
  storage/pipeline tests plus mixed-signal group tests.
- One shared ingress core keeps configured stream, mapping and admission
  limits process-wide. Falsifier: a test with a limit of one admitting one
  request across logs and traces total.
- The vendored proto snapshot's span field set is complete for the snapshot.
  Falsifier: the traceability test fails on any unclassified trace proto field.
  (Unverified until the trace schema and traceability rows land in unit U2.)

## Evidence

- Logs and spans share OTLP `Resource` and `InstrumentationScope` concepts;
  `Resource` is already signal-neutral in `otel-sqlite-core`, while
  `LogScope` in `crates/otel-sqlite-core/src/model/log.rs` is named for one
  signal.
- The current schema has one signal-prefixed resource table (`log_resource`)
  and the logs view, search rebuild, maintenance prune and backup row counts
  all reference it (`crates/otel-sqlite-storage/src/{maintenance,search,backup}.rs`).
- The insert path is log-typed (`LogWriteBatch`, `WriteCommand::InsertLogs`,
  `transaction_group.rs`), and `LogsIngress::new` creates the process-wide
  stream semaphore and mapping budget; a second independent service would
  duplicate those limits.
- The approved extension plan in the 2026-12-30 session chose the
  recommendations below; the decisions are recorded here before
  implementation.

## Decision

We will add OTLP traces to the existing single-writer logs sink with these
shared shapes:

1. **One shared `resource` table.** Migration 007 renames `log_resource` to
   `resource`; both `log_event` and `span` reference it with
   `ON DELETE CASCADE`, and orphan cleanup retains a resource referenced by
   either signal. A separate `span_resource` table is ruled out.
2. **Span events and links are canonical JSON columns on `span`**
   (`events_json`, `links_json`), preserving order and the existing canonical
   attribute encoding. Child tables are ruled out for v1.
3. **Retention is per signal with inheritance.** A scalar `retention` window
   applies to both signals; `[maintenance.retention]` accepts `logs` and
   `spans`, an omitted key inherits the other explicit window, and `"off"`
   disables that signal's purge.
4. **A minimal read path ships with storage.** `otel-sqlite spans` queries
   spans and `otel-sqlite trace <trace-id>` lists one trace; `otel-sqlite
   query` remains the logs command. Span full-text search is ruled out.
5. **Both signals are served unconditionally on the existing listener.**
   Trace exports stop returning `UNIMPLEMENTED`; no enable flag is added.
6. **Shared domain and ingress seams are generalized, not copied.**
   `LogScope` becomes `InstrumentationScope`; mapping loss metrics take the
   signal label; both services share one ingress core for stream, mapping,
   admission and ledger limits.

## Consequences

Migration 007 is forward-only, so rolling back the schema requires restoring a
backup; existing databases replay 007 on next open. Resource table references
in search rebuild, maintenance, backup counts and docs must change together.
Span events and links are not individually indexed in v1; queries can read
them from JSON but cannot filter on event/link fields without a later derived
schema. The existing `logs` CLI and log storage columns keep their contracts,
while direct SQL against `log_resource` must move to `resource` after the
upgrade. Review this decision if span event/link queries become a first-class
requirement or if mixed-signal write throughput regresses against the log
baseline.

## Considered options

- **Separate `span_resource` table.** Rejected: duplicates resource rows across
  signals and deepens the signal prefix the glossary already treats as a
  historical naming artifact.
- **Normalized `span_event` and `span_link` tables.** Rejected for v1: extra
  rows and ticket/cleanup surface without a query requirement that justifies
  them yet.
- **Separate per-signal retention controls only.** Rejected: existing scalar
  retention would leave new spans unbounded unless operators changed config.
- **Folding spans into `otel-sqlite query` with a signal flag.** Rejected:
  span and log row shapes differ enough that a separate command keeps the
  existing logs output contract stable.
