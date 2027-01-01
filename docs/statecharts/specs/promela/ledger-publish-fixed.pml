/* ledger-publish-fixed.pml -- the FIXED CommitLedger publish ordering.
 *
 * Same model as ledger-publish-race.pml, with the C4 fix applied: the
 * watermark publish (send_replace) happens while still holding the ledger
 * lock (crates/otel-sqlite-core/src/storage/commit.rs settle()/close(),
 * post-fix shape), so publication order matches the order in which
 * snapshots were computed and the published watermark can never regress.
 *
 * Expected verdict: PASSES. spin-assertions (monotonic publish),
 * spin-invalid-end-states (the wait_watermark(2) waiter always wakes with
 * published >= 2 and releases) and the LTL bound all hold.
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
        /* FIXED: publish while still holding the lock. */
        publish(ticket, wm);
        lock ! 0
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
   If the final published value regressed below 2, the waiter would block
   on notify forever: an invalid end state. */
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
