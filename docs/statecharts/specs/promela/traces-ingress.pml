/* traces-ingress.pml -- Promela port of ../traces-ingress/TracesIngress.tla
 *
 * One log export and one trace export competing for the shared ingress
 * core's process-wide stream semaphore and mapping budget, both at cap 1
 * (StreamCap = MapCap = 1, as in the TLA spec). Mirrors
 * crates/otel-sqlite-ingress/src/{service,logs,traces,enqueue}.rs:
 * the stream permit is acquired first, held through mapping AND through
 * the detached enqueue task, and drops when enqueue returns; the mapping
 * permit is released when mapping finishes, while the stream permit is
 * still held. The durable-ack wait is a nondeterministic outcome choice
 * (ok / partial / unavailable), as in the TLA model.
 *
 * Mapping (Promela -> code):
 *   streamChan token    IngressCore.stream_limit Semaphore(1)
 *   mapChan token       MappingBudget permit (1 of 1)
 *   LogsReq/TracesReq   LogsIngress/TracesIngress::handle
 *   lPhase/tPhase       the TLA phase variable, encoded:
 *                         1=stream 2=mapping 3=enqueue 4=waiting
 *                         5=ok 6=partial 7=unavailable (0=idle)
 *   lRejected/tRejected partial-success rejected counts (0 or 1)
 *   lSent/tSent         chunks enqueued (set when enqueue returns)
 *
 * Properties: the TLA invariants as assertions on the observed booleans
 * plus inline ltl (mutexes, response-after-enqueue, wait-releases-stream).
 * Departures from the TLA model: request-shape validation, queue
 * capacity/rejection, admission policy, mapping timeout, auth and TLS
 * are left out, exactly as in TracesIngress.tla.
 */

chan streamChan = [1] of { int };
chan mapChan = [1] of { int };

active proctype TokenInit()
{
    streamChan ! 1;
    mapChan ! 1
}

bool lStream = false;
bool tStream = false;
bool lMap = false;
bool tMap = false;
bool lSent = false;
bool tSent = false;
bool lResp = false;
bool tResp = false;
int lRejected = 0;
int tRejected = 0;
byte lPhase = 0;
byte tPhase = 0;

inline run_request(sig)
{
    int tok;
    /* Acquire the shared stream slot; blocks while the other signal holds it. */
    streamChan ? tok;
    if
    :: sig == 1 -> lStream = true; lPhase = 1;
        printf("@SC_EVENT|logs|acquire-stream|held=stream\n")
    :: sig == 2 -> tStream = true; tPhase = 1;
        printf("@SC_EVENT|traces|acquire-stream|held=stream\n")
    fi;
    assert(!(lStream && tStream));
    /* Acquire the shared mapping slot, still holding the stream slot. */
    mapChan ? tok;
    if
    :: sig == 1 -> lMap = true; lPhase = 2;
        printf("@SC_EVENT|logs|start-mapping|held=stream-and-mapping\n")
    :: sig == 2 -> tMap = true; tPhase = 2;
        printf("@SC_EVENT|traces|start-mapping|held=stream-and-mapping\n")
    fi;
    assert(!(lMap && tMap));
    /* Mapping finishes: mapping permit released, stream permit still held. */
    if
    :: sig == 1 -> lMap = false; lPhase = 3;
        printf("@SC_EVENT|logs|finish-mapping|held=stream\n")
    :: sig == 2 -> tMap = false; tPhase = 3;
        printf("@SC_EVENT|traces|finish-mapping|held=stream\n")
    fi;
    mapChan ! 1;
    /* Detached enqueue task: the owned stream permit travels with it and
       drops when enqueue returns (enqueue.rs). */
    if
    :: sig == 1 ->
        printf("@SC_EVENT|logs|start-enqueue|held=stream\n");
        lSent = true; lStream = false; lPhase = 4
    :: sig == 2 ->
        printf("@SC_EVENT|traces|start-enqueue|held=stream\n");
        tSent = true; tStream = false; tPhase = 4
    fi;
    streamChan ! 1;
    if
    :: sig == 1 -> printf("@SC_EVENT|logs|enqueued|held=none\n")
    :: sig == 2 -> printf("@SC_EVENT|traces|enqueued|held=none\n")
    fi;
    /* Nondeterministic durable-ack outcome, as in the TLA model. */
    if
    :: sig == 1 -> lRejected = 0; lPhase = 5
    :: sig == 1 -> lRejected = 1; lPhase = 6
    :: sig == 1 -> lRejected = 0; lPhase = 7
    :: sig == 2 -> tRejected = 0; tPhase = 5
    :: sig == 2 -> tRejected = 1; tPhase = 6
    :: sig == 2 -> tRejected = 0; tPhase = 7
    fi;
    /* Response invariants (ResponsesOnlyAfterEnqueue and the partial
       arithmetic of TracePartialReportsRejectedSpans /
       LogPartialReportsRejectedRecords). */
    if
    :: sig == 1 ->
        assert(lSent);
        if
        :: lPhase == 6 -> assert(lRejected == 1)
        :: else -> assert(lRejected == 0)
        fi;
        lResp = true;
        printf("@SC_EVENT|logs|respond|outcome=%d,rejected=%d\n", lPhase, lRejected)
    :: sig == 2 ->
        assert(tSent);
        if
        :: tPhase == 6 -> assert(tRejected == 1)
        :: else -> assert(tRejected == 0)
        fi;
        tResp = true;
        printf("@SC_EVENT|traces|respond|outcome=%d,rejected=%d\n", tPhase, tRejected)
    fi
}

active proctype LogsReq()
{
    run_request(1)
}

active proctype TracesReq()
{
    run_request(2)
}

ltl StreamMutex { [] !(lStream && tStream) }
ltl MapMutex { [] !(lMap && tMap) }
ltl LogsRespondAfterEnqueue { [] (lResp -> lSent) }
ltl TracesRespondAfterEnqueue { [] (tResp -> tSent) }
ltl WaitReleasesStream {
    [] (((lPhase >= 4) -> !lStream) && ((tPhase >= 4) -> !tStream))
}
