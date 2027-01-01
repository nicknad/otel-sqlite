/* storage-pipeline.pml -- Promela port of docs/statecharts/storage.md
 *
 * One accepted log chunk of 3 records with batch capacity 2 through the
 * per-origin buffer, bounded command queue, and single writer: batch 1
 * carries records 1-2 with the incomplete segment, batch 2 carries
 * record 3 with the only complete segment. Mirrors
 * crates/otel-sqlite-storage/src/{batcher,origin_buffers,writer,
 * transaction_group}.rs and the CommitLedger ticket state consumed by
 * the ingress finish path.
 *
 * Batcher admits the chunk (batch 1 queued, last record buffered), then
 * the age deadline flushes batch 2. The writer takes a batch and each
 * take ends in one nondeterministic outcome: commit, salvage (keep one
 * record, quarantine one), BUSY retry of the same batch, or fatal
 * writer failure (ledger closes). Only batch 2's segment settles the
 * ticket. The waiter mirrors LogsIngress::finish reading the ticket.
 *
 * Properties are the storage.md rules: AckWaitsForEveryRecord,
 * AckNeverCoversDroppedRows, FinalSegmentSettlesTicket,
 * FailedTicketReportsRejected, TicketRecordsDoNotGrow,
 * UnsettledLeavesWork, WriterFailureClosesLedger, checked in
 * check_ticket() after every writer step and at waiter release.
 * Left out: ingress intake, other chunks/origins, real SQL and retries
 * timing, maintenance/retention/backup/FTS.
 */

bool b1Queued = false;
bool b2Queued = false;
bool b1Done = false;
bool b2Done = false;
bool bufferedLast = false;
byte writerBatch = 0; /* 0 idle, 1 writing batch 1, 2 writing batch 2 */
bool writerDone = false;
bool writerFailed = false;
bool closed = false;
int progC = 0;
int progD = 0;
int ticket = 0; /* 0 open, 1 completed, 2 failed */

int respOutcome = 0; /* 0 none, 1 completed, 2 failed, 3 closed */
bool respDone = false;

inline check_ticket()
{
    /* TicketRecordsDoNotGrow. */
    assert(progC + progD <= 3);
    /* UnsettledLeavesWork. */
    if
    :: ticket == 0 -> assert(progC + progD < 3)
    :: else -> skip
    fi;
    /* AckWaitsForEveryRecord + AckNeverCoversDroppedRows. */
    if
    :: ticket == 1 -> assert(progC == 3 && progD == 0)
    :: else -> skip
    fi;
    /* FailedTicketReportsRejected. */
    if
    :: ticket == 2 -> assert(progC < 3 && progC + progD == 3)
    :: else -> skip
    fi;
    /* WriterFailureClosesLedger (writer half). */
    assert(!writerFailed || closed)
}

inline settle_after_last()
{
    if
    :: progD > 0 -> ticket = 2
    :: else -> ticket = 1
    fi;
    printf("@SC_EVENT|writer|settle-ticket|state=%d\n", ticket)
}

active proctype Batcher()
{
    b1Queued = true;
    bufferedLast = true;
    printf("@SC_EVENT|batcher|queue-batch-1|buffered=last-record\n");
    if
    :: skip
    :: skip
    fi;
    b2Queued = true;
    bufferedLast = false;
    printf("@SC_EVENT|batcher|age-flush-batch-2|queued=2\n")
}

active proctype Writer()
{
    do
    :: writerDone -> break
    :: else ->
        if
        :: writerBatch == 0 && b1Queued && !b1Done ->
            writerBatch = 1;
            printf("@SC_EVENT|writer|take-batch-1|segment=incomplete\n")
        :: writerBatch == 1 ->
            if
            :: progC = progC + 2; b1Done = true; writerBatch = 0;
                /* FinalSegmentSettlesTicket: batch 1 never settles. */
                assert(ticket == 0);
                printf("@SC_EVENT|writer|commit-batch-1|progress=%d\n", progC)
            :: progC = progC + 1; progD = progD + 1;
                b1Done = true; writerBatch = 0;
                assert(ticket == 0);
                printf("@SC_EVENT|writer|salvage-batch-1|progress=%d\n", progC)
            :: writerBatch = 0;
                printf("@SC_EVENT|writer|busy-retry-batch-1|progress=%d\n", progC)
            :: writerFailed = true; closed = true; writerDone = true;
                writerBatch = 0;
                printf("@SC_EVENT|writer|fatal-ledger-closed|progress=%d\n", progC)
            fi
        :: writerBatch == 0 && b1Done && b2Queued && !b2Done ->
            writerBatch = 2;
            printf("@SC_EVENT|writer|take-batch-2|segment=complete\n")
        :: writerBatch == 2 ->
            if
            :: progC = progC + 1; b2Done = true; writerBatch = 0;
                settle_after_last()
            :: progD = progD + 1; b2Done = true; writerBatch = 0;
                settle_after_last()
            :: writerBatch = 0;
                printf("@SC_EVENT|writer|busy-retry-batch-2|progress=%d\n", progC)
            :: writerFailed = true; closed = true; writerDone = true;
                writerBatch = 0;
                printf("@SC_EVENT|writer|fatal-ledger-closed|progress=%d\n", progC)
            fi
        :: writerBatch == 0 && b2Done && ticket != 0 -> writerDone = true
        :: else -> skip
        fi;
        check_ticket()
    od
}

active proctype Waiter()
{
    do
    :: respDone -> break
    :: ticket == 1 ->
        respOutcome = 1; respDone = true;
        assert(progC == 3 && progD == 0);
        printf("@SC_EVENT|waiter|report-completed|outcome=%d\n", respOutcome)
    :: ticket == 2 ->
        respOutcome = 2; respDone = true;
        assert(progC < 3);
        printf("@SC_EVENT|waiter|report-failed|outcome=%d\n", respOutcome)
    :: closed ->
        respOutcome = 3; respDone = true;
        assert(ticket == 0);
        printf("@SC_EVENT|waiter|report-closed|outcome=%d\n", respOutcome)
    :: else -> skip
    od
}

ltl CompletedMeansThreeCommitted { [] (ticket != 1 || progC == 3) }
ltl FailedMeansDroppedExists { [] (ticket != 2 || progD > 0) }
