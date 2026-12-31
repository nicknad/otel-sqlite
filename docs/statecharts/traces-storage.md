# Dual-signal batching, mixed group commit and trace ticket settlement

This statechart models one log chunk and one trace span chunk moving through
the storage pipeline added for traces: independent per-signal origin buffers,
age-deadline and `Flush` handoff, the bounded command queue represented as
stages, the single writer's mixed log/span group commit, and per-ticket
settlement with span quarantine. It follows
`crates/otel-sqlite-storage/src/batcher.rs`,
`crates/otel-sqlite-storage/src/origin_buffers.rs`,
`crates/otel-sqlite-storage/src/writer.rs`,
`crates/otel-sqlite-storage/src/transaction_group.rs`,
`crates/otel-sqlite-storage/src/command/traces.rs`, and
`crates/otel-sqlite-core/src/storage/command.rs`. It complements
[`storage.md`](storage.md), which models one log chunk's record-level split
and durable acknowledgement, and [`core.md`](core.md), which models the
ledger watermark and ticket lifecycle.

The log chunk carries one record (one ticket); the span chunk carries two
spans (one ticket, one of which may be poisonous), with `GroupBudget = 2`.
Logs and spans buffer independently, may flush separately when their age
deadlines fire, or flush together at a `Flush` barrier. The writer collects
all queued batches up to its budget, so a barrier that queues both signals
produces a mixed group; a clean mixed commit increments the transaction count
once, while a poisoned span batch falls back to per-batch salvage and commits
the log batch and the span salvage as two transactions.

## Chart

```mermaid
---
title: "Logs and traces share one batcher, writer and transaction"
---
stateDiagram-v2
  state "Legend" as legend {
    lg0: Batching
    lg1: Queued
    lg2: Writing
    lg3: Settled
    lg4: Quarantined
    lg5: Admitted
  }
  class lg0 orange
  class lg1 yellow
  class lg2 purple
  class lg3 teal
  class lg4 tan
  class lg5 blue
  s0: Neither chunk admitted
  s1: One signal chunk buffered
  s2: Both chunks buffered
  s3: One signal batch queued
  s4: One signal batch writing
  s5: Both batches queued
  s6: Mixed log+span group writing
  s7: One settled, other not admitted
  s8: One settled, other chunk buffered
  s9: Both done: shared mixed transaction
  s10: Span quarantined in mixed fallback
  s11: One settled, other batch queued
  s12: One settled, other batch writing
  s13: Both done: separate transactions
  s14: Span quarantined, ticket failed
  [*] --> s0
  s0 --> s1: a span chunk enters its origin buffer or a log chunk enters its origin buffer
  s1 --> s2: a log chunk enters its origin buffer or a span chunk enters its origin buffer
  s1 --> s3: a span age deadline expires or the Flush barrier hands over both buffers or a log age deadline expires
  s2 --> s3: a log age deadline expires or a span age deadline expires
  s2 --> s5: the Flush barrier hands over both buffers
  s3 --> s4: the writer collects queued batches up to its group budget
  s3 --> s5: a span age deadline expires or the Flush barrier hands over both buffers or a log age deadline expires
  s4 --> s7: one clean transaction commits the group or a poison span forces per-batch salvage
  s5 --> s6: the writer collects queued batches up to its group budget
  s4 --> s8: one clean transaction commits the group or a poison span forces per-batch salvage
  s6 --> s9: one clean transaction commits the group
  s6 --> s10: a poison span forces per-batch salvage
  s7 --> s8: a log chunk enters its origin buffer or a span chunk enters its origin buffer
  s4 --> s11: one clean transaction commits the group or a poison span forces per-batch salvage
  s8 --> s11: a span age deadline expires or a log age deadline expires
  s11 --> s12: the writer collects queued batches up to its group budget
  s12 --> s13: one clean transaction commits the group
  s12 --> s14: one clean transaction commits the group or a poison span forces per-batch salvage
  class s0 blue
  class s1 orange
  class s2 orange
  class s3 yellow
  class s4 purple
  class s5 yellow
  class s6 purple
  class s8 orange
  class s9 teal
  class s10 tan
  class s11 yellow
  class s12 purple
  class s13 teal
  class s14 tan
```

TLC reached **34 states and 56 steps**. The chart draws **15 states and 18
arrows**. It does not draw 6 steps that stay in one chart state; the view
hides the 6 `Done` stutter steps.

## Rules checked

| Rule | Reader's sentence | Result |
| --- | --- | --- |
| `TypeOK` | Every reachable state has well-formed log/span stages, row counts, drop counts and transaction history. | Holds |
| `LogRowsMatchTicket` | A log ticket is completed exactly when its single record committed. | Holds |
| `SpanTicketAllOrDrop` | A completed span ticket committed both spans; a failed span ticket committed one span and dropped one; an unsettled ticket committed none. | Holds |
| `TracePartialSuccessArithmetic` | A failed span ticket has one committed plus one dropped span, so its partial-success rejected count is non-zero. | Holds |
| `MixedCleanGroupSharesOneTransaction` | A clean mixed log+span group commits both signals in one transaction, with both tickets completed and all rows present. | Holds |
| `PoisonMixedGroupFallsBackPerBatch` | A poisoned span in a mixed group falls back to per-batch commits: the log succeeds, the span ticket fails with one dropped span, and two transactions commit. | Holds |
| `GroupWithinBudget` | A writer group never holds more than `GroupBudget` batches. | Holds |
| `TxCountAtMostTwo` | At most two transactions can occur for the modeled two batches. | Holds |
| `NoDeadlock` | Every reachable state has a step; terminal states stutter via `Done`. | Holds |

## How the current code maps to the chart

- `OriginBuffers<LogRecord>` and `OriginBuffers<SpanRecord>` are the two
  independent per-origin buffers; `AgeLog`/`AgeSpan` model each signal's
  deadline firing separately, while `FlushBarrier` flushes both and is a
  barrier before the writer sees either.
- `Collect` in the writer generalizes `transaction_group::collect_group` to
  take consecutive `InsertBatch::Logs` and `InsertBatch::Spans` commands up to
  the group budget; a group containing both is the chart's
  `Mixed log+span group writing` state.
- `CommitClean` is one successful SQLite transaction persisting both
  `command::insert_logs` and `command::insert_spans`, followed by
  `settle_batch` for each ticket.
- `CommitPoisonSpan` models the strict transaction failing on a span
  constraint, then `persist_one` falling back to one transaction per batch:
  the log batch commits, while `insert_spans_tolerant` keeps one healthy span,
  drops one poisonous span, and settles the span ticket as `Failed` with one
  dropped record. The ingress reports that as trace `partial_success` with
  `rejected_spans = 1`.

## What the model intentionally leaves out

- More than two chunks, multiple origins per signal, record-level batch
  capacity/splitting, deadline timing values, and `group_commit_linger`.
- The buffered/queued boundary for multiple origins and per-origin ticket
  segments; split-chunk and out-of-order watermark settlement remain in
  [`core.md`](core.md) and [`storage.md`](storage.md).
- Real SQL, resource fingerprinting, SQLite retry/backoff, quarantine of
  individual rows beyond the modeled one dropped span, and the other poison
  shapes (constraint failures in logs or multiple batches).
- Retention, size quota, maintenance, checkpointing, backup and FTS.
- The actual `Flush` response/barrier ordering relative to ingress waiting
  beyond the queue handoff; `Done` is a modeling stutter for terminal states.
- The chart coarsens some signal-specific distinctions: `One signal ...`
  states cover either log or span, so an arrow label mentioning commit or
  poison summarizes the transitions from those merged states. The rules
  distinguish the underlying cases.

## Regenerate

From the repository root with Docker running and the statechart skill
available at `<skill>`:

```powershell
& "<skill>\docker\run.ps1" -Engine tla `
  docs/statecharts/specs/traces-storage/DualSignalStorage.tla `
  --config docs/statecharts/specs/traces-storage/DualSignalStorage.cfg `
  --view docs/statecharts/specs/traces-storage/DualSignalStorage.view.mjs `
  --out out-traces-storage
```

The TLA+ spec, config, and view module are committed under
`docs/statecharts/specs/traces-storage/`.
