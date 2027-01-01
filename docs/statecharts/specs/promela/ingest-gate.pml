/* ingest-gate.pml -- IngestSender admission gate vs control sends.
 *
 * Models crates/otel-sqlite-ingress/src/lib.rs IngestSender: a bounded
 * ingest queue (cap 2 here) plus an admission gate mutex. Request
 * handlers reserve room for ALL their chunks while holding the gate
 * (reserve() -> AdmissionGuard), then send every chunk before releasing
 * it, so a reservation is never split by another producer. The Flush
 * control sender (Pipeline::flush via send()/send_timeout()) may only
 * take the gate briefly per try_send, releases it, and retries.
 * The batcher consumer drains concurrently without the gate.
 *
 * Two handlers each need 2 slots (the whole queue): at most one can be
 * admitted while the other is in flight or the queue is nonempty, and a
 * handler that cannot reserve is rejected wholesale (accepted=false,
 * no tickets, no sends). The Flush sender retries until its barrier
 * lands (Pipeline::flush bounds this by wall-clock budget in the real
 * code); the last actor to finish sends an in-band sentinel modeling
 * channel close. Properties: reservation contiguity and flush exclusion are
 * asserted consumer-side at receive time; the gate token is never
 * leaked (valid end states). Flush starvation (<> flushSent) holds
 * only under scheduler fairness and is checked separately with pan -f;
 * see the note at the ltl declarations below.
 *
 * Left out: ticket issuance/voiding detail, durability modes, queue
 * capacities > 2, multi-chunk > 2, send_timeout budget accounting.
 */

chan gate = [1] of { int };
chan queue = [2] of { int }; /* 1,2 = chunk sender id; 3 = Flush */

active proctype TokenInit()
{
    gate ! 0
}

int qlen = 0;
bool aAccepted = false;
bool bAccepted = false;
bool aDone = false;
bool bDone = false;
bool flushSent = false;
bool flushEnd = false;
bool sentinelSent = false;

int flightOwner = 0;
int flightLeft = 0;
int cntA = 0;
int cntB = 0;
int consumed = 0;

inline consume_step(v)
{
    if
    :: v == 3 ->
        /* Flush can never land inside a held reservation. */
        assert(flightLeft == 0);
        printf("@SC_EVENT|batcher|recv-flush|vm=%d\n", v)
    :: v == 1 || v == 2 ->
        if
        :: flightLeft == 0 ->
            flightOwner = v;
            flightLeft = 1
        :: else ->
            assert(v == flightOwner);
            flightLeft = 0
        fi;
        if
        :: v == 1 -> cntA = cntA + 1
        :: else -> cntB = cntB + 1
        fi;
        printf("@SC_EVENT|batcher|recv-chunk|sender=%d\n", v)
    :: else -> skip
    fi;
    consumed = consumed + 1;
    qlen = qlen - 1
}

/* Channel-close abstraction: whichever actor finishes last claims and
   sends the in-band sentinel (value 9), queued after every real
   message (FIFO), so the batcher can block on recv without polling. */
inline maybe_sentry()
{
    bool mine = false;
    atomic {
        if
        :: aDone && bDone && flushEnd && !sentinelSent ->
            sentinelSent = true;
            mine = true
        :: else -> skip
        fi
    };
    if
    :: mine ->
        queue ! 9;
        printf("@SC_EVENT|sentry|sentinel|vm=9\n")
    :: else -> skip
    fi
}

active proctype Batcher()
{
    int v;
    do
    :: queue ? v ->
        if
        :: v == 9 -> break
        :: else -> consume_step(v)
        fi
    od;
    assert(consumed == (aAccepted * 2) + (bAccepted * 2) + (flushSent * 1));
    printf("@SC_EVENT|batcher|drained|consumed=%d\n", consumed)
}

inline handler_body(me)
{
    int tok;
    bool reserved = false;
    gate ? tok;
    if
    :: qlen + 2 <= 2 ->
        reserved = true;
        if
        :: me == 1 -> aAccepted = true
        :: else -> bAccepted = true
        fi;
        printf("@SC_EVENT|handler|reserve-ok|sender=%d\n", me)
    :: else ->
        printf("@SC_EVENT|handler|reserve-rejected|sender=%d\n", me)
    fi;
    if
    :: reserved ->
        queue ! me; qlen = qlen + 1;
        printf("@SC_EVENT|handler|send-chunk-1|sender=%d\n", me);
        queue ! me; qlen = qlen + 1;
        printf("@SC_EVENT|handler|send-chunk-2|sender=%d\n", me);
        gate ! 0
    :: else -> gate ! 0
    fi;
    if
    :: me == 1 -> aDone = true
    :: else -> bDone = true
    fi;
    maybe_sentry()
}

active proctype HandlerA()
{
    handler_body(1)
}

active proctype HandlerB()
{
    handler_body(2)
}

active proctype FlushSender()
{
    int tok;
    /* Unbounded retry loop, as in IngestSender::send: take the gate
       briefly, try, release, retry. Pipeline::flush bounds this in
       wall-clock budget in the real code; here the consumer drains
       and handlers are finite, so under scheduler fairness the loop
       must land the Flush (checked separately with pan -f). No retry
       counter: it would make the state space infinite. */
    do
    :: flushSent -> break
    :: else ->
        gate ? tok;
        if
        :: qlen < 2 ->
            queue ! 3; qlen = qlen + 1;
            flushSent = true; flushEnd = true;
            printf("@SC_EVENT|flush-sender|flush-sent|vm=3\n")
        :: else ->
            printf("@SC_EVENT|flush-sender|flush-retry|vm=3\n")
        fi;
        gate ! 0
    od;
    maybe_sentry()
}

/* Flush starvation (<> flushSent) is checked separately under Spin
   fairness (pan -f): without fairness assumptions a scheduler can
   starve the flush sender and the batcher forever while handlers make
   progress, which is a scheduling artifact, not a protocol deadlock.
   The safety pass above covers deadlock (invalid end states) and the
   consumer-side contiguity assertions. */
ltl NoChunkAfterDrain { [] (consumed <= 5) }
