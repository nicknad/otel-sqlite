/* ledger-publish-race.pml -- the PRE-FIX CommitLedger publish ordering.
 *
 * Regression model for review finding C4: settle() computed the watermark
 * snapshot under the ledger mutex but published it with send_replace AFTER
 * unlocking (crates/otel-sqlite-core/src/storage/commit.rs, pre-fix shape).
 * Two concurrent settlements can then publish out of order: an older
 * snapshot overwrites a newer one, the published watermark regresses, and
 * a wait_watermark waiter that reads only the current published value can
 * be stranded even though committed_through has covered its ticket.
 *
 * Expected verdict: FAILS. The monotonicity assertion in publish() (and,
 * on schedules where the waiter wakes only after the stale publish, the
 * invalid-end-state check on the blocked waiter) produce the
 * counterexample. Replay it with:
 *   run.ps1 -Engine spin replay --engine spin \
 *     --model docs/statecharts/specs/promela/ledger-publish-race.pml \
 *     --trace out-spin-ledger-race/spin/counterexample.trail
 *
 * Model scope: two tickets (1 and 2), one settler thread each, both clean
 * completions. committed_through / settled-above mirror Inner's contiguous
 * advance with cascade; failed/voided/record-progress/timestamps are left
 * out (they advance the watermark exactly like completed tickets).
 * The watch channel is abstracted as: a published cell any waiter can read
 * at wake time, plus a notify token per publish.
 */

chan lock = [1] of { int };
chan notify = [4] of { int };

active proctype TokenInit()
{
    lock ! 0
}

int committedThrough = 0;
bool parked2 = false; /* settled_above = {2} */
int published = 0;
int lastPublished = 0;

inline publish(ticket, wm)
{
    /* Atomic: send_replace is one call in the real code; the C4 race is
       the ORDER of whole publishes, not torn publish internals. */
    atomic {
    /* The published watermark must never regress. */
    assert(wm >= lastPublished);
    published = wm;
    lastPublished = wm;
    notify ! wm;
    }
    if
    :: ticket == 1 ->
        printf("@SC_EVENT|settler-1|publish-watermark|ticket=%d,wm=%d\n", ticket, wm)
    :: ticket == 2 ->
        printf("@SC_EVENT|settler-2|publish-watermark|ticket=%d,wm=%d\n", ticket, wm)
    fi
}

inline settle(ticket)
{
    int tok;
    int wm;
    lock ? tok;
    if
    :: ticket <= committedThrough || (ticket == 2 && parked2) ->
        /* Already settled: real settle() returns here WITHOUT publishing. */
        if
        :: ticket == 1 ->
            printf("@SC_EVENT|settler-1|already-settled|ticket=%d\n", ticket)
        :: ticket == 2 ->
            printf("@SC_EVENT|settler-2|already-settled|ticket=%d\n", ticket)
        fi;
        lock ! 0
    :: else ->
        if
        :: ticket == committedThrough + 1 ->
            committedThrough = ticket;
            if
            :: ticket == 1 && parked2 ->
                committedThrough = 2;
                parked2 = false
            :: else -> skip
            fi
        :: ticket > committedThrough + 1 ->
            /* Only ticket 2 can park in this two-ticket model. */
            parked2 = true
        :: else -> skip
        fi;
        wm = committedThrough;
        if
        :: ticket == 1 ->
            printf("@SC_EVENT|settler-1|computed-watermark|ticket=%d,wm=%d\n", ticket, wm)
        :: ticket == 2 ->
            printf("@SC_EVENT|settler-2|computed-watermark|ticket=%d,wm=%d\n", ticket, wm)
        fi;
        /* PRE-FIX: unlock first, publish after (the C4 window). */
        lock ! 0;
        publish(ticket, wm)
    fi
}

active proctype SettlerOne()
{
    settle(1)
}

active proctype SettlerTwo()
{
    settle(2)
}

/* wait_watermark(2): wake on each publish notification, then read the
   CURRENT published value (borrow_and_update), exactly like the real loop.
   If the final published value regressed below 2, the waiter blocks on
   notify forever: an invalid end state. */
active proctype Waiter()
{
    int w;
    do
    :: notify ? w ->
        if
        :: published >= 2 -> break
        :: else -> skip
        fi
    od;
    printf("@SC_EVENT|waiter|released|published=%d\n", published)
}

ltl PublishedNeverExceedsLedger { [] (published <= committedThrough) }
