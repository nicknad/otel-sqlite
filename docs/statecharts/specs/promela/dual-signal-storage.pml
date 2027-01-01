/* dual-signal-storage.pml -- Promela port of ../traces-storage/DualSignalStorage.tla
 *
 * One log chunk (1 record) and one span chunk (2 spans, one possibly
 * poisonous) through independent per-signal origin buffers, age-deadline
 * and Flush-barrier handoff, and the single writer's mixed group commit
 * with group budget 2. Mirrors the TLA actions AddLog/AddSpan,
 * FlushBarrier, AgeLog/AgeSpan, StartGroup, CommitClean,
 * CommitPoisonSpan; stage encoding: 0=ready 1=buffered 2=queued
 * 3=group 4=completed 5=failed. lastCommit encoding:
 * 0=none 1=clean-log 2=clean-span 3=clean-mixed 4=poison-single
 * 5=poison-mixed. Code mapping: crates/otel-sqlite-storage/src/
 * {batcher,origin_buffers,writer,transaction_group}.rs.
 *
 * Proctypes: producers admit one chunk each; the batcher flushes by age
 * deadline or Flush barrier; the writer collects queued batches into a
 * group (<= 2) and commits clean or falls back per-batch on poison.
 * Shared stage updates go through the lock token so each modeled action
 * is atomic, as one TLA step.
 *
 * Properties: the TLA invariants as assertions (checked after every
 * modeled action) plus LTL forms of the group-budget and mixed-commit
 * rules. Left out, as in the TLA model: multiple origins/chunks,
 * record-level splitting, linger timing, real SQL, retention/quota/FTS.
 */

chan lock = [1] of { int };

active proctype TokenInit()
{
    lock ! 0
}

byte lStage = 0;
byte tStage = 0;
int logRows = 0;
int spanRows = 0;
int spanDropped = 0;
int txCount = 0;
byte lastCommit = 0;
bool batcherDone = false;
bool writerDone = false;

inline check_invariants()
{
    /* GroupWithinBudget and TxCountAtMostTwo. */
    assert(((lStage == 3) * 1 + (tStage == 3) * 1) <= 2);
    assert(txCount <= 2);
    assert(logRows >= 0 && logRows <= 1);
    assert(spanRows >= 0 && spanRows <= 2);
    assert(spanDropped >= 0 && spanDropped <= 1);
    assert(spanRows + spanDropped <= 2);
    /* LogRowsMatchTicket. */
    assert((lStage == 4) == (logRows == 1));
    /* SpanTicketAllOrDrop. */
    if
    :: tStage == 4 -> assert(spanRows == 2 && spanDropped == 0)
    :: tStage == 5 -> assert(spanRows == 1 && spanDropped == 1)
    :: else -> assert(spanRows == 0 && spanDropped == 0)
    fi;
    /* MixedCleanGroupSharesOneTransaction. */
    if
    :: lastCommit == 3 ->
        assert(lStage == 4 && tStage == 4 && logRows == 1 && spanRows == 2
               && spanDropped == 0 && txCount == 1)
    :: else -> skip
    fi;
    /* PoisonMixedGroupFallsBackPerBatch. */
    if
    :: lastCommit == 5 ->
        assert(lStage == 4 && tStage == 5 && logRows == 1 && spanRows == 1
               && spanDropped == 1 && txCount == 2)
    :: else -> skip
    fi
}

inline commit_clean()
{
    if
    :: lStage == 3 && tStage == 3 ->
        lStage = 4; tStage = 4; logRows = logRows + 1; spanRows = spanRows + 2;
        txCount = txCount + 1; lastCommit = 3;
        printf("@SC_EVENT|writer|commit-clean-mixed|tx=%d\n", txCount)
    :: lStage == 3 ->
        lStage = 4; logRows = logRows + 1;
        txCount = txCount + 1; lastCommit = 1;
        printf("@SC_EVENT|writer|commit-clean-log|tx=%d\n", txCount)
    :: tStage == 3 ->
        tStage = 4; spanRows = spanRows + 2;
        txCount = txCount + 1; lastCommit = 2;
        printf("@SC_EVENT|writer|commit-clean-span|tx=%d\n", txCount)
    :: else -> skip
    fi
}

inline commit_poison_span()
{
    /* Only reachable when the span batch is in the group. */
    if
    :: lStage == 3 ->
        lStage = 4; tStage = 5; logRows = logRows + 1;
        spanRows = spanRows + 1; spanDropped = spanDropped + 1;
        txCount = txCount + 2; lastCommit = 5;
        printf("@SC_EVENT|writer|commit-poison-mixed|tx=%d\n", txCount)
    :: tStage == 3 ->
        tStage = 5;
        spanRows = spanRows + 1; spanDropped = spanDropped + 1;
        txCount = txCount + 1; lastCommit = 4;
        printf("@SC_EVENT|writer|commit-poison-span|tx=%d\n", txCount)
    :: else -> skip
    fi
}

active proctype ProducerLog()
{
    int tok;
    lock ? tok;
    lStage = 1;
    printf("@SC_EVENT|producer-log|admit-chunk|stage=buffered\n");
    check_invariants();
    lock ! 0
}

active proctype ProducerSpan()
{
    int tok;
    lock ? tok;
    tStage = 1;
    printf("@SC_EVENT|producer-span|admit-chunk|stage=buffered\n");
    check_invariants();
    lock ! 0
}

active proctype Batcher()
{
    int tok;
    do
    :: batcherDone -> break
    :: else ->
        lock ? tok;
        if
        :: lStage == 1 && tStage == 1 ->
            if
            :: lStage = 2; tStage = 2;
                printf("@SC_EVENT|batcher|flush-barrier|stage=queued\n")
            :: lStage = 2;
                printf("@SC_EVENT|batcher|age-log|stage=queued\n")
            :: tStage = 2;
                printf("@SC_EVENT|batcher|age-span|stage=queued\n")
            fi
        :: lStage == 1 -> lStage = 2;
            printf("@SC_EVENT|batcher|age-log|stage=queued\n")
        :: tStage == 1 -> tStage = 2;
            printf("@SC_EVENT|batcher|age-span|stage=queued\n")
        :: lStage >= 2 && tStage >= 2 -> batcherDone = true
        :: else -> skip
        fi;
        check_invariants();
        lock ! 0
    od
}

active proctype Writer()
{
    int tok;
    do
    :: writerDone -> break
    :: else ->
        lock ? tok;
        if
        :: (lStage == 4 || lStage == 5) && (tStage == 4 || tStage == 5) ->
            writerDone = true
        :: (lStage == 2 || tStage == 2) && lStage != 3 && tStage != 3 ->
            if
            :: lStage == 2 -> lStage = 3
            :: else -> skip
            fi;
            if
            :: tStage == 2 -> tStage = 3
            :: else -> skip
            fi;
            printf("@SC_EVENT|writer|collect-group|budget=2\n")
        :: lStage == 3 || tStage == 3 ->
            if
            :: tStage == 3 ->
                if
                :: commit_clean()
                :: commit_poison_span()
                fi
            :: else -> commit_clean()
            fi
        :: else -> skip
        fi;
        check_invariants();
        lock ! 0
    od
}

ltl GroupWithinBudget { [] (((lStage == 3) * 1 + (tStage == 3) * 1) <= 2) }
ltl CleanMixedOneTx { [] (lastCommit != 3 || txCount == 1) }
ltl PoisonMixedTwoTx { [] (lastCommit != 5 || txCount == 2) }
