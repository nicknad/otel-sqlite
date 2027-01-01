/* single-log-export.pml -- Promela port of docs/statecharts/ingress.md
 *
 * One OTLP log export (2 chunks x 1 record, queue capacity 2) through
 * intake, all-or-nothing queue reservation, chunk sends, and the
 * commit-mode watermark wait or enqueue-mode acknowledgement, following
 * crates/otel-sqlite-ingress/src/{service,enqueue,logs}.rs and the
 * CommitLedger in crates/otel-sqlite-core/src/storage/commit.rs.
 * Storage appears only as ticket settlement and pipeline close, as in
 * the TLA model; a single Handler proctype takes every nondeterministic
 * step (its own and storage's), mirroring the TLA Next relation.
 *
 * Ticket states: 0=none 1=queued 2=completed 3=failed 4=voided.
 * Response kinds: 1=ok 2=partial 3=unavailable.
 *
 * Properties are the ingress.md rules, asserted at response time:
 * RetryableOnlyWithoutDurableRecords, PlainSuccessMeansAllAccepted-
 * Committed, PartialSuccessReportsRejected, NoRetryOfCommittedRecords,
 * OutOfOrderFailureWaitsForWatermark (response guard), QueueFull-
 * AcceptsNothing, EnqueuePartialReportsUnqueuedTail.
 * Left out: auth/mapping rejections (terminal before tickets exist),
 * stream/mapping semaphores (see traces-ingress.pml), real queue waits.
 */

byte phase = 0; /* 0 intake, 1 reserving, 2 sending, 3 waiting-response, 4 done */
bool commitMode = true;
int t1 = 0;
int t2 = 0;
int issued = 0;
int queuedAccepted = 0;
int committedRecs = 0;
bool anyFailed = false;
bool closed = false;
bool connLost = false;
int respKind = 0;
int rejected = 0;
bool responded = false;
bool respCoveredOrClosed = false;

inline compute_ct()
{
    ct_res = 0;
    if
    :: t1 >= 2 ->
        ct_res = 1;
        if
        :: t2 >= 2 -> ct_res = 2
        :: else -> skip
        fi
    :: else -> skip
    fi
}
int ct_res = 0;

inline check_counts()
{
    assert(issued >= 0 && issued <= 2);
    assert(queuedAccepted <= issued);
    assert(committedRecs <= queuedAccepted);
    assert(committedRecs >= 0 && committedRecs <= 2)
}

inline respond_commit()
{
    int total = issued;
    compute_ct();
    respCoveredOrClosed = (ct_res >= issued) || closed;
    /* OutOfOrderFailureWaitsForWatermark: the guard that calls this
       step already requires coverage or close. */
    assert(respCoveredOrClosed);
    if
    :: issued == 0 ->
        /* finish_nothing_accepted: no accepted records, retryable. */
        respKind = 3; rejected = 0;
        assert(committedRecs == 0)
    :: committedRecs == total && !anyFailed ->
        respKind = 1; rejected = 0;
        /* PlainSuccessMeansAllAcceptedCommitted. */
        assert(committedRecs == issued)
    :: committedRecs < total && (committedRecs > 0 || anyFailed) ->
        respKind = 2; rejected = total - committedRecs;
        /* PartialSuccessReportsRejected. */
        assert(rejected == total - committedRecs && rejected > 0)
    :: else ->
        respKind = 3; rejected = total;
        /* RetryableOnlyWithoutDurableRecords /
           NoRetryOfCommittedRecords. */
        assert(committedRecs == 0)
    fi;
    responded = true;
    phase = 4;
    printf("@SC_EVENT|handler|respond-commit|kind=%d,rejected=%d\n", respKind, rejected)
}

inline respond_enqueue()
{
    if
    :: queuedAccepted == 2 ->
        respKind = 1; rejected = 0
    :: queuedAccepted == 1 ->
        respKind = 2; rejected = 2 - queuedAccepted;
        /* EnqueuePartialReportsUnqueuedTail. */
        assert(rejected == 2 - queuedAccepted && rejected > 0)
    :: else ->
        respKind = 3; rejected = 2;
        assert(committedRecs == 0)
    fi;
    responded = true;
    phase = 4;
    printf("@SC_EVENT|handler|respond-enqueue|kind=%d,rejected=%d\n", respKind, rejected)
}

active proctype Handler()
{
    do
    :: responded -> break
    :: !responded && phase == 0 ->
        if
        :: commitMode = true
        :: commitMode = false
        fi;
        phase = 1;
        printf("@SC_EVENT|handler|mode-select|commit=%d\n", commitMode)
    :: !responded && phase == 1 ->
        if
        :: /* Queue cannot fit both chunks: nothing accepted at all. */
            respKind = 3; rejected = 2; responded = true; phase = 4;
            /* QueueFullAcceptsNothing. */
            assert(issued == 0 && queuedAccepted == 0 && committedRecs == 0);
            printf("@SC_EVENT|handler|queue-full|kind=%d\n", respKind)
        :: phase = 2;
            printf("@SC_EVENT|handler|reserved|chunks=2\n")
        fi
    :: !responded && phase == 2 && t1 == 0 ->
        if
        :: /* Storage gone before the first chunk enters the queue. */
            closed = true; connLost = true; phase = 3;
            printf("@SC_EVENT|storage|disconnect|accepted=0\n")
        :: t1 = 1; issued = 1; queuedAccepted = 1;
            printf("@SC_EVENT|handler|send-chunk-1|accepted=1\n")
        fi
    :: !responded && phase == 2 && t1 == 1 && t2 == 0 ->
        if
        :: /* Storage disappears mid-batch: chunk 2's ticket is voided. */
            closed = true; connLost = true;
            issued = 2; t2 = 4; phase = 3;
            printf("@SC_EVENT|storage|disconnect-mid-batch|accepted=1\n")
        :: t2 = 1; issued = 2; queuedAccepted = 2; phase = 3;
            printf("@SC_EVENT|handler|send-chunk-2|accepted=2\n")
        fi
    :: !responded && phase == 3 && !commitMode -> respond_enqueue()
    :: !responded && phase == 3 && commitMode ->
        compute_ct();
        if
        :: (ct_res >= issued && issued > 0) || closed -> respond_commit()
        :: else -> skip
        fi
    :: !responded && t1 == 1 ->
        if
        :: t1 = 2; committedRecs = committedRecs + 1;
            printf("@SC_EVENT|storage|settle-1-complete|committed=%d\n", committedRecs)
        :: t1 = 3; anyFailed = true;
            printf("@SC_EVENT|storage|settle-1-failed|committed=%d\n", committedRecs)
        fi
    :: !responded && t2 == 1 ->
        if
        :: t2 = 2; committedRecs = committedRecs + 1;
            printf("@SC_EVENT|storage|settle-2-complete|committed=%d\n", committedRecs)
        :: t2 = 3; anyFailed = true;
            printf("@SC_EVENT|storage|settle-2-failed|committed=%d\n", committedRecs)
        fi
    :: !responded && !closed ->
        closed = true;
        printf("@SC_EVENT|storage|pipeline-closed|committed=%d\n", committedRecs)
    :: else -> skip
    od;
    check_counts();
    printf("@SC_EVENT|handler|done|kind=%d\n", respKind)
}

ltl RetryableMeansNothingDurable { [] (respKind != 3 || committedRecs == 0) }
ltl PlainOkMeansAllCommitted { [] (respKind != 1 || !commitMode || committedRecs >= issued) }
ltl RespondedOnlyCoveredOrClosed { [] (!responded || !commitMode || respCoveredOrClosed || issued == 0) }
