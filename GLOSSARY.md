# OTLP SQLite Sink

A logs-only OpenTelemetry sink: it receives exported telemetry and stores it.
It terminates the pipeline and never forwards data, so it is a store, not a
stage in a relay.

## Language

### Signals and role

**Log record**:
A timestamped recording produced by an application, carrying a body and
optionally severity, attributes and trace context.
_Avoid_: log event, log entry, log line

**Event**:
A log record that carries an event name, which identifies it as a known event
type. Every event is a log record; not every log record is an event.
_Avoid_: log, log entry, message

**Signal**:
A category of telemetry: logs, traces or metrics. This sink serves logs only.
_Avoid_: data source, telemetry type, stream

**Sink**:
A component that terminates a telemetry pipeline by storing telemetry instead
of forwarding it.
_Avoid_: exporter, backend, collector, receiver, processor, destination

### Log record content

**Body**:
The main payload of a log record, which may be a single value or a nested
structure.
_Avoid_: message, payload, text, line

**Attribute**:
A key-value pair describing the producer of the telemetry or the event itself.
_Avoid_: tag, label, dimension, metadata, property

**Resource**:
The set of attributes that identify the producer of the telemetry.
_Avoid_: service, host, source, origin, agent

**Instrumentation scope**:
The library that produced the telemetry, identified by a name and a version.
_Avoid_: scope, logger, module, package, library

**Severity number**:
The severity of a log record on the normalized OpenTelemetry numeric scale.
_Avoid_: level, log level, priority, severity

**Severity text**:
The severity as the producer spelled it, kept verbatim rather than derived from
the severity number.
_Avoid_: level, log level, severity label

**Timestamp**:
When the event occurred, as reported by the producer.
_Avoid_: time, created at, event time

**Observed timestamp**:
When the collection system observed the event, as distinct from when it
occurred.
_Avoid_: received at, ingest time, arrival time

**Event name**:
The identifier of the event type a log record describes.
_Avoid_: name, event type, category, kind

**Trace context**:
The trace ID and span ID that link a log record to a trace. Both are needed;
either one alone is not trace context.
_Avoid_: correlation ID, request ID, trace link

**Schema URL**:
The URL identifying the schema that a resource or an instrumentation scope conforms to.
_Avoid_: schema version, schema ID

**Dropped attributes count**:
How many attributes the producer discarded before export.
_Avoid_: dropped count, lost attributes

### Fidelity

**Mapping fidelity**:
The guarantee that a supported field is never silently converted, flattened or
discarded on its way into storage.
_Avoid_: lossless, round-trip

**Mapping loss**:
A field that is deliberately not stored, or normalized until its original form
is gone, and is therefore counted instead of silently dropped.
_Avoid_: dropped field, data loss, gap

**Quarantine**:
Discarding one unusable log record while the rest of its batch still commits.
_Avoid_: skip, drop, dead letter

### Pipeline

**Admission**:
Accepting an export request whole or rejecting it whole; there is no partial
acceptance.
_Avoid_: accept, backpressure, throttle

**Shed**:
Rejecting a request whole at the door because the wait it would face
cannot fit its budget. A shed is an admission decision, never a
mid-flight cancellation: nothing of the request was accepted, so
nothing of it needs recalling.
_Avoid_: throttle, load shedding, rate limit

**Budget**:
The total time a sender is willing to wait for one export request,
stated with the request. The sink may act on it; the transport
always does.
_Avoid_: timeout (a mechanism, not the willingness), deadline (a point in time)

**Deadline-aware admission**:
Choosing to shed from the request's own budget, so the rejection
threshold moves with what its sender can actually afford to wait.
_Avoid_: per-request timeout, dynamic timeout

**Occupancy admission**:
The cheaper rival: shedding from one server-chosen wait threshold
that every request is held to, whatever its sender can afford.
_Avoid_: static shed, fixed limit

**Durable acknowledgement**:
A success reply that is sent only once the data is committed and would survive
a crash.
_Avoid_: ack, confirmation, receipt

**Drain**:
Flushing the assembled pipeline to completion once ingress stopped: a bounded
flush barrier, dropping the producers, and joining the writer within a
configured budget. Refused, with the stranded evidence reported, when the
pipeline is already dead.
_Avoid_: teardown, graceful stop, close, final flush

**Retention**:
The age after which log records are no longer kept.
_Avoid_: TTL, expiry, cleanup

**Purge**:
Deleting log records that are past their retention.
_Avoid_: prune, trim, delete, vacuum

**Backup retention**:
How many backup files are kept before the oldest are removed.
_Avoid_: keep count, retention window

**Prune**:
Deleting backup files that are beyond the backup retention count.
_Avoid_: purge, trim, delete

**Checkpoint**:
Folding committed write-ahead-log frames into the main database file so the WAL
sidecar can be released. It deletes nothing (that is Purge), and a reader that
still holds a snapshot can block it, leaving frames in the WAL.
_Avoid_: flush, sync, fold, compact

### Search

**Search index**:
The derived FTS5 index over stored log records. It is never part of the
canonical data: every entry can be re-derived from `log_event`.
_Avoid_: FTS index, full-text index, search table

**Index mode**:
Which shape the search index is installed in: `off` (present but empty, with no
triggers), `body` (the default, indexing only the body) or `full` (the legacy
six-column index).
_Avoid_: index type, search level, FTS mode

**Reconcile**:
Comparing the configured index mode with the installed shape at startup and
installing a matching shape, without scanning `log_event`.
_Avoid_: sync, synchronize, repair

**Rebuild**:
The bounded, resumable backfill of the search index that follows a mode change
or the asynchronous `006` upgrade; results are partial until it finishes.
_Avoid_: reindex, refresh

### Configuration

**Cross-section gate**:
A validation rule kept by the binary because it compares knobs from more
than one config section, or guards an assembly knob no single crate owns:
cleartext/TLS exposure, remote metrics, listen/metrics address checks, the
watchdog-vs-batch-age rule.
_Avoid_: global check, top-level validation

### Measurement

**Allocation tax**:
The share of a stage's on-CPU time spent in malloc/free pairs, priced with
pair costs measured at that workload's own size distribution.
_Avoid_: allocator overhead, malloc cost

**Phase attribution**:
Labelling each allocation with the pipeline stage whose thread paid for it
(decode, mapping, enqueue, writer transaction), via a counting allocator that
is never compiled into production builds.
_Avoid_: profiling, sampling

**Allocator run**:
A benchmark run whose variant identity is the process allocator and nothing else:
same commit, same harness, same configuration.
_Avoid_: allocator build, allocator variant

**Null run**:
The same binary measured twice, establishing the noise floor that any A/B
claim must exceed before it is believed.
_Avoid_: baseline run (ambiguous with the uninstrumented reference build)

**Offered load**:
The rate at which the load generator attempts to hand records over,
independent of what the sink accepts or stores.
_Avoid_: throughput, input rate

**Goodput**:
Records that actually landed in the database, per second, counted
uniquely. The only throughput number a storing sink can be judged on.
_Avoid_: throughput, accepted rate, requests per second

**Saturation**:
The offered load at which the pipeline stops keeping up; beyond it,
extra offered load turns into waiting or rejection, never into
storage.
_Avoid_: max capacity, bottleneck point

**Closed-loop load**:
Sending the next request only after the previous one settles.
Bounded concurrency: overload slows the sender before it grows the
backlog.
_Avoid_: pacing, feedback load

**Open-loop load**:
Offering at a fixed rate regardless of completions, so overload grows
the backlog instead of slowing the sender.
_Avoid_: fixed rate, injection

**Manufactured overload**:
Overload created on purpose by shrinking a capacity or slowing the
drain, so the condition is deterministic. It must be shown to
resemble the real thing before its numbers decide anything.
_Avoid_: synthetic load, stress test

**Queue age**:
How long an admitted chunk waited from entering the pipeline to
settling at the writer. The quantity every admission budget is
really about.
_Avoid_: wait time, queue latency

**Variant**:
One candidate in a comparison: same commit, same harness, one deliberate
difference. The staged binary is the variant's identity.
_Avoid_: arm (a CPU architecture this project publishes for), build,
configuration, setting, experiment

**Noise band**:
The spread below which a measured difference is not a difference.
Set by the null runs, never by the claim being made.
_Avoid_: margin of error, tolerance

**Amplification**:
Extra wire attempts per stored record that overload and retries
create: the sender's work multiplied by the sink's refusals.
_Avoid_: retry rate, extra load

**Survivor latency**:
Latency measured only over requests that eventually succeeded. It
improves whenever anything is rejected, so it is never the
headline.
_Avoid_: latency (unqualified), p99 (unqualified)

**All-request latency**:
Latency over every request, rejections and timeouts included. The
headline number.
_Avoid_: response time

**Ambiguous outcome**:
An attempt whose fate the client cannot know: the request may or
may not be stored, so validation tolerates either. Timeouts and
transport failures land here.
_Avoid_: error, failure

**False shed**:
A rejection of a request that would have met its budget. The error
of an admission estimator, and its real cost.
_Avoid_: wrong rejection, misclassification

**Stop condition**:
A result, registered before the measurement, that ends the
investigation by itself: when it fires, the feature cannot pay and
the remaining numbers become context, not evidence for shipping.
_Avoid_: failure criterion, kill switch

**Warm-up**:
Traffic run before the measurement window and excluded from it, so
caches and file sizes stop moving underneath the numbers.
_Avoid_: ramp-up, preheat

## Spelling and capitalization

- *OpenTelemetry* is one unhyphenated capitalized word.
- Use *OTel*, never `OTEL`.
- *OTLP* and *OTEP* are written in capitals.
- *Collector* is capitalized when it names the OpenTelemetry Collector — a
  component this project is not.
