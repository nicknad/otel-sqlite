# Logs and traces share ingress stream and mapping slots

This statechart models one log export and one trace export competing inside
the shared ingress core added for traces. It follows the process-wide stream
semaphore, the shared mapping budget, the enqueue handoff and the durable-ack
outcome seam in `crates/otel-sqlite-ingress/src/service.rs`,
`crates/otel-sqlite-ingress/src/logs.rs`,
`crates/otel-sqlite-ingress/src/traces.rs`, and
`crates/otel-sqlite-ingress/src/enqueue.rs`. It complements
[`ingress.md`](ingress.md), which models a single log export's detailed
validation, admission and chunk-sending path.

The model uses one log request and one trace request, one chunk each, and the
smallest limits that expose cross-signal coupling: `StreamCap = 1` and
`MapCap = 1`. A request acquires the stream slot, maps (holding one mapping
slot), finishes mapping while still holding the stream slot, enqueues (which
releases the stream slot), and then waits for a nondeterministic commit,
quarantine/partial, or retryable failure outcome. The trace outcome carries
`rejected_spans`; the log outcome carries `rejected_log_records`.

## Chart

```mermaid
---
title: "Logs and traces share stream and mapping slots"
---
stateDiagram-v2
  direction LR
  state "Legend" as legend {
    lg0: Rejected
  }
  class lg0 orange
  state "At the same time" as all {
    state "Logs" as r0 {
      s0: Idle
      s1: Stream slot held
      s2: Mapping
      s3: Enqueueing
      s4: Waiting for commit
      s5: Acknowledged
      s6: Partial success
      s7: Unavailable
      [*] --> s0
      s0 --> s1: acquires a shared stream slot [unless Enqueueing or Mapping or Stream slot held]
      s1 --> s2: mapping starts
      s2 --> s3: mapping finishes, stream still held
      s3 --> s4: chunks enqueued, stream released
      s4 --> s5: commit covers every record
      s4 --> s6: records partially accepted
      s4 --> s7: retryable failure
    }
    --
    state "Traces" as r1 {
      s8: Idle
      s9: Stream slot held
      s10: Mapping
      s11: Enqueueing
      s12: Waiting for commit
      s13: Acknowledged
      s14: Unavailable
      s15: Partial success
      [*] --> s8
      s8 --> s9: acquires a shared stream slot [unless Enqueueing or Mapping or Stream slot held]
      s9 --> s10: mapping starts
      s10 --> s11: mapping finishes, stream still held
      s11 --> s12: chunks enqueued, stream released
      s12 --> s13: commit covers every span
      s12 --> s14: retryable failure
      s12 --> s15: span quarantined, 1 span rejected
    }
  }
  class s7 orange
  class s14 orange
```

TLC reached **55 states and 97 steps**. The chart draws **16 states and 14
arrows** across two parallel regions. The chart does not draw 18 steps that
stay in one chart state; the view hides the 9 `Done` stutter steps.

## Rules checked

| Rule | Reader's sentence | Result |
| --- | --- | --- |
| `TypeOK` | Every reachable state has well-formed phases, rejection counts and enqueue-history flags. | Holds |
| `StreamCapRespected` | At most `StreamCap` requests across logs and traces hold the shared stream slot. | Holds |
| `MappingCapRespected` | At most `MapCap` requests across logs and traces hold a shared mapping slot. | Holds |
| `AtMostOneSignalHoldsStream` | With a stream cap of one, logs and traces never hold the stream slot at the same time. | Holds |
| `AtMostOneSignalMaps` | With a mapping cap of one, logs and traces never map at the same time. | Holds |
| `ResponsesOnlyAfterEnqueue` | A terminal log or trace response appears only after that request enqueued and released its stream slot. | Holds |
| `TracePartialReportsRejectedSpans` | A trace partial success reports exactly one rejected span; a trace success or retryable failure reports zero. | Holds |
| `LogPartialReportsRejectedRecords` | A log partial success reports exactly one rejected record; a log success or retryable failure reports zero. | Holds |
| `WaitReleasesStream` | A request waiting for durable commit or already answered no longer holds the stream slot. | Holds |
| `NoDeadlock` | Every reachable state has a step; terminal states stutter via `Done`. | Holds |

## Mapping to the code

- `IngressCore::acquire_stream` owns the process-wide `Semaphore` shared by
  both `LogsIngress` and `TracesIngress`; the `Stream slot held` and
  `Enqueueing` states cover the interval from acquisition through the enqueue
  task, because the owned permit moves into that task and drops when enqueue
  returns.
- `IngressCore::run_mapping` owns the shared `MappingBudget`. The model's
  `Mapping` state is the interval in which one permit is held, and
  `Mapping finishes, stream still held` mirrors the mapping permit being
  released before the enqueue task finishes with the stream permit.
- `enqueue_chunks` stamps both log and trace chunks with tickets from the same
  `CommitLedger`; the waiting states are abstracted as nondeterministic commit,
  partial-success, or retryable-failure outcomes. `TracesIngress::finish`
  formats a quarantined trace ticket as `ExportTracePartialSuccess` with
  `rejected_spans = 1`; the log path formats `rejected_log_records`.

## What the model intentionally leaves out

- Authentication/TLS, metadata capture, the admission-shed estimator,
  request-shape validation, mapping error paths, and the mapping timeout.
- The bounded queue, all-or-nothing reservation failure, partial enqueue
  disconnects, multi-chunk requests, split request chunks, and queue depth.
- Real `grpc-timeout`/deadline cancellation and the shutdown drain deadline.
- The commit ledger's contiguous watermark, out-of-order ticket settlement,
  and split-chunk progress; those are modeled in [`core.md`](core.md) and the
  detailed log path in [`ingress.md`](ingress.md).
- Arbitrary signal counts, queue capacity, or concurrency above the chosen
  conservative caps; the invariants state the general cap formula while the
  configurable model uses one slot each.
- Fairness/liveness beyond deadlock freedom: an arbitrarily delayed request may
  wait indefinitely for a freed slot.
- The `Done` stutter steps hidden from the chart, and steps whose endpoint
  chart state is unchanged because the chart coarsens both signals into two
  regions.

## Regenerate

From the repository root with Docker running and the statechart skill
available at `<skill>`:

```powershell
& "<skill>\docker\run.ps1" -Engine tla `
  docs/statecharts/specs/traces-ingress/TracesIngress.tla `
  --config docs/statecharts/specs/traces-ingress/TracesIngress.cfg `
  --view docs/statecharts/specs/traces-ingress/TracesIngress.view.mjs `
  --out out-traces-ingress
```

The TLA+ spec, config, and view module are committed under
`docs/statecharts/specs/traces-ingress/`.
