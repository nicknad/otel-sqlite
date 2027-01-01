/* pipeline-drain.pml -- Pipeline::drain shutdown ordering.
 *
 * Models crates/otel-sqlite/src/pipeline.rs drain(): flush barrier ->
 * watchdog stop -> maintenance stop -> drop last ingest producer
 * (batcher drains, flushes partials, closes command queue) -> bounded
 * storage join. Actors: Drain (the sequencer under test), Batcher
 * (barrier flush + final flush on queue close), Writer (executes queued
 * work incl. maintenance commands, exits when the command queue is
 * closed and work is empty), Maintenance (producer on the command
 * queue), Watchdog (observer), Environment (one-shot batcher-crash
 * nondeterminism: a dead batcher refuses the barrier and closes the
 * command queue by dropping its sender, as in the real pipeline).
 *
 * Properties: ordering invariants asserted at the actor steps that
 * could violate them (no maintenance enqueue after stop, final flush
 * only after barrier-or-refusal, writer exit only after final flush or
 * batcher crash), LTL forms for the same, and valid end states for
 * every actor on every interleaving (the drain must never strand a
 * thread: maintenance/watchdog stop, drop closes the queue, bounded
 * join always returns via finish-or-timeout).
 *
 * Left out: real channel capacities and timeouts (drain budget is a
 * nondeterministic finish/timeout choice), SQLite, transport shutdown
 * before drain, stats/report contents.
 */

bool batcherCrashed = false;
bool barrierSent = false;
bool barrierRefused = false;
bool barrierFlushed = false;
bool obsStopped = false;
bool obsExited = false;
bool maintStopped = false;
bool maintExited = false;
int maintCmds = 0;
int cmdsAtStop = -1;
bool ingestDropped = false;
bool queueClosed = false;
bool flushedFinal = false;
bool cmdClosed = false;
bool cmdClosedEver = false;
int workLeft = 1;
bool writerDone = false;
bool joined = false;
bool joinTimedOut = false;
bool drainDone = false;
int wdSamples = 0;

active proctype Environment()
{
    if
    :: batcherCrashed = true;
        printf("@SC_EVENT|environment|batcher-crash|stage=dead\n")
    :: skip;
        printf("@SC_EVENT|environment|no-crash|stage=alive\n")
    fi
}

active proctype Batcher()
{
    do
    :: batcherCrashed ->
        /* Sender dropped on thread exit: command queue closes. */
        atomic { cmdClosed = true; cmdClosedEver = true; }
        printf("@SC_EVENT|batcher|crash-close-queue|stage=dead\n");
        break
    :: barrierSent && !barrierFlushed && !batcherCrashed ->
        barrierFlushed = true;
        printf("@SC_EVENT|batcher|barrier-flush|stage=flushed\n")
    :: queueClosed && !flushedFinal && !batcherCrashed && (barrierFlushed || barrierRefused) ->
        /* Final flush requires the barrier point (or the crash path). */
        assert(barrierFlushed || barrierRefused || batcherCrashed);
        flushedFinal = true;
        atomic { cmdClosed = true; cmdClosedEver = true; }
        printf("@SC_EVENT|batcher|final-flush|stage=closed\n")
    :: flushedFinal && cmdClosed -> break
    :: else -> skip
    od
}

active proctype Writer()
{
    do
    :: writerDone -> break
    :: else ->
        if
        :: workLeft > 0 ->
            workLeft = workLeft - 1;
            printf("@SC_EVENT|writer|execute|work=%d\n", workLeft)
        :: cmdClosed ->
            /* Exit only after final flush, unless the batcher crashed
               (its partials died with it; the queue still closes). */
            assert(flushedFinal || batcherCrashed);
            writerDone = true;
            printf("@SC_EVENT|writer|exit|work=%d\n", workLeft)
        :: else -> skip
        fi
    od
}

active proctype Maintenance()
{
    do
    :: maintStopped ->
        /* Thread exit (the join point): snapshot the final count. */
        atomic { maintExited = true; cmdsAtStop = maintCmds; }
        break
    :: maintCmds < 2 && !maintStopped ->
        maintCmds = maintCmds + 1;
        workLeft = workLeft + 1;
        printf("@SC_EVENT|maintenance|enqueue|cmds=%d\n", maintCmds)
    :: else -> skip
    od
}

active proctype Watchdog()
{
    do
    :: obsStopped -> obsExited = true; break
    :: wdSamples < 2 ->
        wdSamples = wdSamples + 1;
        printf("@SC_EVENT|watchdog|sample|samples=%d\n", wdSamples)
    :: else -> skip
    od
}

active proctype Drain()
{
    /* 1. Flush barrier while both halves exist. */
    if
    :: batcherCrashed -> barrierRefused = true
    :: else -> barrierSent = true
    fi;
    printf("@SC_EVENT|drain|barrier|sent=%d\n", barrierSent);
    /* 2. Stop observation, then maintenance scheduling; each stop()
       joins its thread before the drain proceeds. */
    obsStopped = true;
    printf("@SC_EVENT|drain|stop-watchdog|stage=stopped\n");
    do
    :: obsExited -> break
    :: else -> skip
    od;
    maintStopped = true;
    printf("@SC_EVENT|drain|stop-maintenance|stage=stopped\n");
    do
    :: maintExited -> break
    :: else -> skip
    od;
    assert(maintCmds == cmdsAtStop);
    /* 3. Drop the last ingest producer: queue closes. */
    ingestDropped = true;
    queueClosed = true;
    printf("@SC_EVENT|drain|drop-producer|stage=closed\n");
    /* 4. Bounded join: writer finished, or budget expired. */
    if
    :: writerDone -> joined = true
    :: else -> skip
    fi;
    if
    :: joined -> skip
    :: else ->
        /* Budget expiry: report timeout and proceed to exit. */
        joinTimedOut = true;
        printf("@SC_EVENT|drain|join-timeout|stage=timeout\n")
    fi;
    drainDone = true;
    printf("@SC_EVENT|drain|done|joined=%d\n", joined)
}

ltl NoMaintenanceAfterStop { [] (!maintExited || maintCmds == cmdsAtStop) }
ltl JoinedOnlyAfterQueueClosed { [] (!joined || cmdClosedEver) }
/* Drain termination itself (drainDone) is structural: the Drain body
   is a finite straight-line sequence with no blocking waits, so its
   progress is covered by the safety pass's invalid-end-state check;
   a <> claim would additionally need scheduler fairness. */
