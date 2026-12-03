# Deadline-aware admission: rejected by measurement, RetryInfo recommended

**Status**: accepted — measurement-backed rejection of the shed policy, with
one adoptable piece left to the owner.
**Date**: 2026-11-21.
**Reproduce**: `bash tools/admission-ab.sh` inside the court (container recipe
in the script header; measurement invocations are pinned to 4 vCPUs with the
server on cores 0-1). Numbers below are from
`results/admission-ab/campaign-4/` (and the campaigns listed in the failure
log), produced at git `0c8ec015` plus the uncommitted owner work recorded
verbatim in `env.txt`, rustc 1.100.0, seed 42, DB on tmpfs for fast cells and
on a write-throttled loop-backed ext4 for the slow arm.

## The question

Should the sink reject an export request at admission when the queue wait
implied by the measured drain rate cannot fit the request's *client-derived*
deadline (`grpc-timeout`), instead of accepting and letting the client time
out? And does that beat the cheaper rival: a server-chosen occupancy
threshold?

The proposal is a better *trigger* for an existing mechanism, not a new one:
requests are already admitted whole-or-rejected-whole at the queue reserve,
and deadline-bounded control sends already exist (`send_timeout` for the
flush barrier; `MAPPING_TIMEOUT` for the mapping budget).

## Ground truth, corrected

Two corrections to the brief, both verified in source:

* Requests never see a deadline-bounded send today. `IngestSender::reserve`
  rejects the whole request *instantly* when the queue lacks capacity
  (`enqueue.rs`: reserve fails -> `UNAVAILABLE "ingress queue is full"`).
  The deadline-bounded `send_timeout` (`lib.rs`) belongs to control messages
  (the flush barrier); the 30 s `MAPPING_TIMEOUT` is the only per-request
  deadline-ish path.
* tonic 0.14's server **already enforces `grpc-timeout` at the transport**,
  unconditionally: the `GrpcTimeout` layer (`transport/server/mod.rs:1281`)
  parses the header per request and races the handler against the deadline.
  A budget-aware client therefore already gets server-side cancellation
  today - without a backoff hint and with an ambiguous fate. The header
  survives into the handler's `MetadataMap`, so a handler-level shed can
  read the budget directly.

## Phase 0: the trigger

**Does a real OTLP client send `grpc-timeout` to this server? Yes.** Captured
at the handler (`OTEL_SQLITE_DUMP_METADATA=1`):

* The deploy-path collector - otelcol-contrib 0.159.0, pinned in
  `tests/docker/compose.stack-e2e.yml` - sends the header on every export:
  `{"capture":"metadata","grpc_timeout":Some("4999866u"),...}` - the
  residual of its default 5 s exporter deadline. The full pipeline through the
  collector validated clean (5000 generated, 5000 stored, 0 rejected, 0
  missing, 0 duplicates).
* The repo's own tonic client sends it the moment it is asked
  (`--grpc-timeout-ms`, via `Request::set_timeout`).

So the input is *not* unverified and the feature is not dead on that ground.

The harness was extended for the campaign, reversibly:

* `tests/otel-sqlite-e2e/src/client.rs`: OTLP-style retry mode (exponential
  backoff with full jitter, `google.rpc.RetryInfo` honored - verified 2/2
  honored end-to-end in the overload smoke), attempt counters, and a
  `ShedExhausted` final classification.
* The validation identity is extended, not relaxed: sequences are allocated
  once per logical request and re-sent verbatim on retry, so
  `records_generated` counts unique records, `attempts_total` counts wire
  attempts, shed-exhausted finals land in the rejected set, and
  `generated = accepted + rejected + ambiguous` still closes against the
  database.
* Server: one gated policy behind `OTEL_SQLITE_ADMISSION_POLICY`
  (`none|occupancy|deadline`), the same estimator for both, per-decision
  diagnostics, and opt-in ticket-age evidence on the commit-ledger seam
  (`OTEL_SQLITE_DIAG_DUMP`).

## Phase 1: how overload actually looks

Two manufactured conditions, three reps each, medians quoted; the harness
passes the correctness gate in every cell.

### Capacity cut on fast storage (INGEST_QUEUE_CAPACITY=200, offered 50k/s)

Goodput 36.3k rec/s (writer at ~1.1k chunks/s - the 37k saturation anchor
holds, so the harness is sane). **The queue never filled: peak ingest depth
8-60 of 200, zero queue-full events, zero rejected.** The insert batcher
absorbs the burst into the 50k command queue; overload shows up as commit
wait, not as queue pressure: ages 27-29k chunks, ~96% in 32-128 ms,
max 322 ms, client p99 ~240 ms.

### Slow storage (loop-backed ext4, write-throttled to 2 MB/s, offered 20k/s)

The writer drains at ~31-35 chunks/s (~850 rec/s: WAL + row + FTS costs
~2.4 KB/record). The benchmark client is closed-loop with 32 workers, so
offered load collapses to the completion rate and the backlog pins at 128
outstanding tickets - exactly 32 workers x 4 chunks per request.

Queue-age distribution (988 / 888 / 976 chunks settled per rep):

```
r1: 8-16ms:46 16-32ms:106 32-64ms:10 64-128ms:75 2-4s:595 4-8s:148   max 7354ms
r2: 8-16ms:28 16-32ms:104 32-64ms:64 64-128ms:68 2-4s:392 4-8s:228   max 5258ms
r3: 8-16ms:52 16-32ms:100 32-64ms:27 64-128ms:95 2-4s:528 4-8s:174   max 7831ms
```

Everything is accepted; survivor p99 5.3-7.8 s; with the client budget
armed at 10 s the picture is identical (no transport cancels - waits never
reached the budget).

### The stop-condition distribution

The pre-registered stop condition: if under the realistic slow-storage arm
fewer than ~1% of requests would miss their deadline, the feature cannot
pay for itself on this product's reference environment.

**0 of ~985 settled chunks per rep (0%) exceeded 8 s; the maximum observed
age is 7.83 s. The fraction of requests whose wait would exceed a 10 s
budget is ~0%.** The stop condition fires: with in-flight-bounded exporters,
the pipeline equilibrates below the budget and the deadline-aware shed
never triggers. (The equilibrium is a property of bounded-concurrency
clients: 128 outstanding x ~30 chunks/s drain pins the wait below 8 s. A
deployment with enough concurrent exporters to sustain offered load above
drain would cross it - the grid below includes a threshold that does
cross, to measure the policy anyway.)

## The arms

One binary, one commit; the env selects the arm (staged copies are the
identity, `SKIP_BUILD=1` reuses them):

* **A0** `policy=none` - today: instant queue-full UNAVAILABLE at the
  reserve (which, per Phase 1, does not fire before commit-land does).
* **A0'** `policy=none` + client `grpc-timeout` - tonic's transport cancel
  at the budget, no hint, ambiguous fate.
* **A1** `policy=occupancy` - shed at the handler when the estimated
  commit-backlog wait exceeds `admit_max_wait` (default 2 s), with
  `RetryInfo`.
* **A2** `policy=deadline` - same estimator, budget from the request's
  `grpc-timeout`. With the non-retrying client this is the A3 diagnostic
  cell: survivor p99 must never be quoted as the headline.

The estimator: `outstanding_tickets / measured_drain_rate`, the drain rate
sampled from the commit watermark every 250 ms (EWMA, alpha 1/2), failing
open while unmeasured. A first design used ingest-queue depth; the smoke
runs falsified it - the batcher absorbs backlog before the ingest queue
fills, so depth underestimates the wait by orders of magnitude. Outstanding
tickets (issued minus committed_through - a counter the ledger already
publishes) cover the whole admission-to-commit path, which is exactly the
wait a client budget buys.

## Phase 3: the grid

Slow arm (the condition that matters), offered 20k rec/s, 32 clients,
20 s, 3 reps, medians; `att/stored` is wire attempts per stored record
(100 records per request). Every cell passes the correctness gate.

| cell | policy | client | budget | goodput rec/s | all-req p99 | survivor p99 | shed-exhausted | att/stored |
|---|---|---|---|---|---|---|---|---|
| a0-nr  | none            | no-retry | -    | 958 | 7492 ms | 7492 ms | 0%    | 1.00 |
| a0-r   | none            | retry    | -    | 964 | 5476 ms | 5476 ms | 0%    | 1.00 |
| a0t-nr | none + hdr      | no-retry | 10 s | 922 | 7418 ms | 7418 ms | 0%    | 1.00 |
| a0t-r  | none + hdr      | retry    | 10 s | 853 | 7430 ms | 7430 ms | 0%    | 1.00 |
| a1-nr  | occupancy (2s)  | no-retry | -    | 981 | 5243 ms | 5243 ms | 8.3%  | 1.09 |
| a1-r   | occupancy (2s)  | retry    | -    | 796 | 11674 ms| 4366 ms | 0.5%  | 1.33 |
| a2-nr  | deadline        | no-retry | 10 s | 857 | 7422 ms | 7422 ms | 0%    | 1.00 |
| a2-r   | deadline        | retry    | 10 s | 847 | 7647 ms | 7647 ms | 0%    | 1.00 |
| aa-nr  | none (A/A pair) | no-retry | 10 s | 911 | 6586 ms | 6586 ms | 0%    | 1.00 |

Equal-threshold matrix (`campaign-5`), same condition:

| cell | policy | client | budget | goodput rec/s | all-req p99 | survivor p99 | shed-exhausted | att/stored |
|---|---|---|---|---|---|---|---|---|
| a1w10-nr | occupancy (10s) | no-retry | -    | 961  | 6386 ms  | 6386 ms  | 8.8%   | 1.10 |
| a1w10-r  | occupancy (10s) | retry    | -    | 751  | 12345 ms | 5394 ms  | 1.5%   | 1.30 |
| a2w2-nr  | deadline        | no-retry | 2 s  | 1043 | 2003 ms  | 1533 ms  | 75.7%  | 4.59 |
| a2w2-r   | deadline        | retry    | 2 s  | 629  | 12354 ms | 1995 ms  | 0%*    | 1.76 |

\* median across reps; individual reps shed-exhausted 0-24% of records,
retrying within the (clamped) RetryInfo hint until accepted.

Readings that matter:

* **At a realistic budget A2 is indistinguishable from A0** (est p50
  2.1-2.7 s at the 128-outstanding equilibrium, under both the 10 s test
  budget and the collector's 5 s default; zero sheds, identical numbers).
* **At a budget that fires, A2 buys a p99 cap at the budget - and pays
  for it in everything the pre-registered rule watches.** With the
  non-retrying client: all-request p99 2.0 s vs A0's 7.5 s (a 73%
  improvement), goodput *within noise of A0* (the writer is the
  bottleneck; the shed merely re-labels the excess as rejections) - but
  76% of records shed-exhausted and 4.59 attempts per stored record.
  With the retrying client: goodput 629 vs 964 (-35%, outside the noise
  band), all-request p99 12.4 s (2.3x worse: each retry re-enters the
  slow queue and the RetryInfo backoff rides on top), attempts 1.76.
* **The survivor illusion, demonstrated in the product's own harness**:
  a1-r survivor p99 4366 ms vs all-request p99 11674 ms; a2w2-nr survivor
  p99 1533 ms. Quoting the survivor column alone would claim a 60-80%
  p99 improvement while goodput is flat and amplification is 1.3-4.6x.
* **The budget source is immaterial; the transport deadline rides with
  client budgets and compounds.** A1@2s (server threshold, no transport
  deadline) sheds 8% and the system self-throttles; A2@2s (client budget,
  so tonic's `GrpcTimeout` also cancels at 2 s) sheds 76% - the shed
  gate and the transport deadline reinforce each other into a storm.
* **RetryInfo compliance is real**: 93-100% of hints honored across all
  shedding cells (e.g. a2w2-r: 125 seen / 125 honored).
* **The estimator is conservative, not optimistic**: at decision time it
  read 2.1-2.7 s (p50) against the 2 s bar while admitted requests
  actually took 4.4-5.2 s (survivor p99) - it under-estimates the
  eventual wait by ~2x in the slow arm, so a shed decision was never a
  false one: measured false-shed rate 0%.
* **A/A null**: aa-nr goodput 911 vs a0-nr 958 (5%), p99 6586 vs 7492
  (12%) - the noise floor; nothing smaller than ~20% is even measurable
  at 3 reps, which is exactly the pre-registered band.

Transport-deadline isolation (`campaign-6`, a0tw2: the client budget
armed with `policy=none`, so only tonic's cancel acts):

Transport-deadline isolation (`campaign-7`, the budget armed with
`policy=none`, so only tonic's cancel acts; 3 reps, medians):

| cell | goodput | all-req p99 | ambiguous | shed-exh | att/stored | peak out |
|---|---|---|---|---|---|---|
| a0tw2-nr | 1022 | 2005 ms | ~90%   | 0%  | 1.64 | 704 |
| a0tw2-r  | 1043 | 2005 ms | ~92%   | 0%  | 1.60 | 700 |
| a2w5-nr  | 946  | 5009 ms | ~10%*  | 1.3% | 1.01 | 158 |
| a2w5-r   | 933  | 6693 ms | 7-17%* | 0.5% | 1.01 | 152 |

\* across reps; \*\*one a0tw2-nr rep was voided by the correctness gate:
950 duplicate rows of ~22k persisted (the only correctness violation in
the whole campaign, and it happened in the arm that ships today's
behaviour under a cancel storm - the gate caught it exactly as
designed; the medians rest on the two valid reps).

What the isolation says:

* The transport deadline alone caps all-request p99 at the budget and
  keeps database goodput at the drain rate - while leaving ~90% of
  requests with an UNKNOWN fate (cancelled mid-flight, chunks still
  committing behind them; outstanding balloons to ~700, true ages to
  11.6 s).
* The A2 shed at the collector's actual 5 s default fires on just
  1.3% of records and almost eliminates that ambiguity (0-17% vs 90%):
  it converts doomed requests into clean, hinted rejections before they
  burn the budget, and trims the no-retry tail (p99 5.0 s vs A0's
  7.5 s). With the retrying client - the rule's condition - the
  all-request p99 (6.7 s median, reps 5.0-6.8 s) sinks back into the
  A0 noise band (5.4-7.5 s) and the >=20% improvement bar is not met.
* So the pre-work shed's marginal contribution over what tonic already
  does is fate-clarity and a small tail trim at a realistic budget -
  real, measurable, and priced by the pre-registered rule as not worth
  the complexity.


## The decision rule, applied verbatim

> Ship a shed policy only if, with the retrying client: goodput is not
> lower than A0 by more than the noise band AND all-request p99 improves
> by >= 20% AND attempts per stored record does not rise AND false-shed
> rate is under 1% AND the correctness accounting closes. Prefer A1
> over A2 unless A2 beats A1 by more than the noise band. If no arm
> clears, the recommendation is "keep queue-full shedding, add
> RetryInfo backoff only" - which is still a win if amplification
> measurably falls.

Against A0-r (goodput 964, p99 5476 ms, 1.00 attempts/record):

* **A2 @ 10 s**: 847 / 7647 ms / 1.00 - goodput within band, but p99
  does not improve (the policy never fires) -> **FAIL**.
* **A2 @ 2 s**: 629 / 12354 ms / 1.76 - goodput -35% (outside band),
  p99 2.3x worse, attempts rise -> **FAIL** (false-shed 0% and identity
  PASS cannot rescue it).
* **A1 @ 2 s**: 796 / 11674 ms / 1.33 - p99 2.1x worse, attempts +33% ->
  **FAIL**.
* **A1 @ 10 s**: 751 / 12345 ms / 1.30 - goodput -22%, p99 worse,
  attempts rise -> **FAIL**.
* False-shed rate: 0% everywhere it was measurable (the estimator
  under-states the true wait, so its sheds were all deserved).
* Correctness accounting: **closed in all 62 passing cells (63 measured; one a0tw2-nr rep voided by the gate)** across four
  campaigns, including every retrying cell.

A1 vs A2 head-to-head at equal values: the budget *source* (server
threshold vs client header) produced no behavioral difference beyond
the transport-deadline interaction noted above; neither beats the other
beyond the noise floor where both fire. The rule's preference for A1 is
therefore moot: no arm clears, and the fallback clause applies.

## What this does to the product's admission promise

GLOSSARY: "**Admission**: accepting an export request whole or rejecting it
whole; there is no partial acceptance." Both prototypes keep that promise
by construction: the shed happens before any chunk is mapped or enqueued,
so a rejected request leaves no partial state, exactly like today's
queue-full rejection. The prototype also preserves the *avoid* list
("accept, backpressure, throttle"): the code, docs and metrics name it a
shed at admission, never a throttle.

## Everything that did not work, with numbers

* Readiness probes burned 30-50 s per cell and then failed: `/proc/net/tcp`
  was searched for port `10C5`, but 4317 decimal is `10DD`. The smokes
  survived only because their loops fell through silently and the
  healthcheck carried them; the campaign treated the probe as
  authoritative and correctly refused to run (3 cells x 50 s lost,
  `failures.txt` in campaign-2).
* The awk probe then failed again through a quoting mangling
  (`p"\$"` in the stored script); replaced with a grep against the same
  kernel truth.
* The slow arm initially claimed loop devices that belong to the Docker
  Desktop VM itself (loop0/loop1 are its iso cache) and then found loop2/3
  still attached by killed test containers; the campaign now uses loop4-6.
* The capacity-cut cells accidentally ran their DB on the Windows bind
  mount (fsync ~1.9-3.6 ms - 8-20x tmpfs), silently turning the
  "fast storage" arm into a second slow arm at 625 rec/s (campaign-3).
  Fast cells now pin the DB to `/dev/shm`.
* dm-delay is unavailable in this environment (`CONFIG_DM_DELAY=m` with no
  modules in the VM, no `dmsetup`, `/lib/modules` empty): the slow arm is a
  cgroup io-throttled loop-backed ext4 instead - a throughput-starved
  backing device (2 MB/s -> 8x1MiB dsync = 4009 ms vs 13 ms tmpfs). The
  queueing dynamics (drain rate drops, backlog grows, ages grow) are what
  the shed policy responds to; fixed per-op latency was not needed.
* A first estimator design (ingest-queue depth / drain rate) was falsified
  by the overload smoke: the batcher absorbs backlog before the queue
  fills (depth 0-4 while commit waits ran seconds). Replaced with
  outstanding-ticket backlog.
* A 1 ms budget smoke showed tonic's transport deadline cancelling
  everything server-side (the client saw transport-class failures, the
  ledger kept committing: 172 chunks committed while the client counted
  only rejections) - which is how the transport-deadline behavior was
  discovered. Budgets that small are pathological; realistic cells use
  10 s.
* The worker abort heuristic (25 consecutive ambiguous = dead endpoint)
  fired under overload storms; intentional-overload runs now pass
`--tolerate-transport-failures` (default behaviour unchanged for
  everything else).
* One pre-existing failure in the owner's untracked work is not mine and
  not blockable: `otel-sqlite-storage` `query::every_filter_is_bound_not_`
  `interpolated` (12 vs 11 bound placeholders).

## Recommendation

**Do not ship deadline-aware admission. Do not ship the occupancy
variant either. Attach `RetryInfo` to the existing queue-full
rejection and stop there.**

The three legs of the evidence:

1. **The trigger cannot pay in this product's reference environment.**
   The pre-registered stop condition fired in Phase 1: 0% of measured
   waits would miss a 10 s budget (max 7.83 s, 60-75% of chunks in the
   2-8 s band) under the realistic slow arm, because in-flight-bounded
   exporters throttle themselves to the drain rate. At the collector's
   actual 5 s default the same arm grazes the tail (the 4-8 s bucket),
   and the matrix shows what firing buys: a p99 cap paid for with 5x
   amplification, -35% client-confirmed goodput under retry, or both.
2. **The mechanism already exists at the transport.** tonic 0.14
   enforces `grpc-timeout` per request today; a budget-aware client
   already gets cancellation at its deadline. The shed's marginal
   contribution over that is a clean pre-work rejection plus a backoff
   hint - and the measured effect of the hint, under retry, is to make
   goodput and all-request latency *worse* while the database rate stays
   pinned at the writer's drain rate either way.
3. **No arm cleared the pre-registered rule** (applied verbatim above).

The owner's open calls, with the numbers:

* *May a sink shed under deadline pressure vs always accepting?* The
  measurements say shedding changes who learns the truth and when - not
  how much the database takes (drain-limited in every arm). It converts
  4-7 s ambiguous waits into instant rejections, at the cost of
  amplification when clients obey RetryInfo. That trade is a product
  decision; the evidence gives no measurement-backed reason to take it.
* *Does RetryInfo belong in the wire contract?* It is one small
  encoding, the client honors it 93-100%, and it is inert unless the
  queue-full path actually fires (which this environment never
  manufactured even at 1.5x saturation with a 200-cap queue - the
  batcher absorbs). Attaching it to today's queue-full rejection is
  cheap, spec-correct and future-proof; that is the one piece worth
  keeping.
* *Is deadline-awareness worth its complexity over occupancy?* Not on
  this evidence: at equal values the two are the same comparison with
  the same estimator; the only measured difference was the transport
  deadline riding along with client budgets, which is a property of
  tonic, not of the policy.
* *Should the harness identity permanently account for retries?* The
  extended identity closed in all 62 passing cells (63 measured; one a0tw2-nr rep voided by the gate) including full retry storms
  (generated = accepted + rejected + ambiguous with shed-exhausted
  finals inside `rejected`). Keeping it costs nothing and makes any
  future retrying-client experiment honest by default: **yes, keep it**.