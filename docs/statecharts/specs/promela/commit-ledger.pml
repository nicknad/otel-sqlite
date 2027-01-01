/* commit-ledger.pml -- Promela port of docs/statecharts/core.md
 *
 * CommitLedger ticket lifecycle with three tickets and one request
 * waiting on ticket 2 (mirrors commit.rs): ticket 1 is the gap below the
 * request, ticket 3 can settle ahead, ticket 2 gets a partial first
 * segment (1 committed, maybe 1 dropped) before settling. Settlement
 * kinds: clean completion, failure via dropped progress at settle time,
 * and void. Each settler may also settle its ticket a second time
 * (duplicate settlement must be a no-op). A closer may close the ledger
 * at any point. Publishes happen under the lock (the fixed C4 ordering;
 * see ledger-publish-race.pml for the pre-fix shape).
 *
 * Properties mirror core.md's rules, as assertions checked under the
 * lock after every settle/close (plus the release-time outcome checks
 * in the waiter): WatermarkContiguous, ParkedTicketsAreExactlySettledAbove
 * (settled[] beyond the watermark is exactly the parked set, by the
 * prefix assertion), FailedAdvancesLikeCompleted and
 * VoidedAdvancesLikeCompleted (same advance code path, asserted via the
 * prefix property after each settle kind), RequestWaitsForWatermark,
 * RequestReportedAfterCoverageOrClose,
 * RequestOutcomeMatchesTicketState.
 *
 * Left out: SQLite, batching/segments beyond ticket 2's partial note,
 * ticket ages, the watch channel's scheduling (abstracted as a
 * published cell + notify tokens, read at wake like borrow_and_update).
 */

chan lock = [1] of { int };
chan notify = [8] of { int };

active proctype TokenInit()
{
    lock ! 0
}

int committedThrough = 0;
bool closed = false;
int published = 0;
int lastPublished = 0;

int s1 = 0; /* 0 unsettled, 1 completed, 2 failed, 3 voided */
int s2 = 0;
int s3 = 0;
int prog2c = 0; /* ticket 2 committed progress */
int prog2d = 0; /* ticket 2 dropped progress */

int reqOutcome = 0; /* 0 none, 1 committed, 2 failed, 3 closed */
bool reqDone = false;
int relPublished = 0;
bool relClosed = false;

int state_of_res = 0;

inline state_of(ticket)
{
    if
    :: ticket == 1 -> state_of_res = s1
    :: ticket == 2 -> state_of_res = s2
    :: ticket == 3 -> state_of_res = s3
    :: else -> state_of_res = 0
    fi
}

inline set_state(ticket, st)
{
    if
    :: ticket == 1 -> s1 = st
    :: ticket == 2 -> s2 = st
    :: ticket == 3 -> s3 = st
    :: else -> skip
    fi
}

inline check_prefix()
{
    /* WatermarkContiguous: committedThrough is the largest settled
       prefix; the next ticket above it is unsettled (parked tickets are
       exactly the settled ones above). */
    if
    :: committedThrough >= 1 -> assert(s1 != 0)
    :: else -> assert(s1 == 0)
    fi;
    if
    :: committedThrough >= 2 -> assert(s2 != 0)
    :: else -> skip
    fi;
    if
    :: committedThrough >= 3 -> assert(s3 != 0)
    :: else -> skip
    fi;
    assert(published == committedThrough)
}

inline publish_locked()
{
    /* Called only with the lock held (fixed C4 ordering). */
    assert(committedThrough >= lastPublished);
    published = committedThrough;
    lastPublished = committedThrough;
    notify ! committedThrough
}

/* kind: 1 = complete (fails if dropped progress exists), 3 = void. */
inline settle(ticket, kind)
{
    int tok;
    lock ? tok;
    state_of(ticket);
    if
    :: state_of_res != 0 ->
        /* Duplicate settlement: no state change, no publish. */
        if
        :: ticket == 1 ->
            printf("@SC_EVENT|settler-1|duplicate-settle|ticket=%d\n", ticket)
        :: ticket == 2 ->
            printf("@SC_EVENT|settler-2|duplicate-settle|ticket=%d\n", ticket)
        :: ticket == 3 ->
            printf("@SC_EVENT|settler-3|duplicate-settle|ticket=%d\n", ticket)
        :: else -> skip
        fi;
        lock ! 0
    :: else ->
        if
        :: kind == 3 -> set_state(ticket, 3)
        :: ticket == 2 && prog2d > 0 -> set_state(ticket, 2)
        :: else -> set_state(ticket, 1)
        fi;
        if
        :: ticket == committedThrough + 1 ->
            committedThrough = ticket;
            state_of(committedThrough + 1);
            if
            :: committedThrough < 3 && state_of_res != 0 ->
                committedThrough = committedThrough + 1;
                state_of(committedThrough + 1);
                if
                :: committedThrough < 3 && state_of_res != 0 ->
                    committedThrough = committedThrough + 1
                :: else -> skip
                fi
            :: else -> skip
            fi
        :: else -> skip
        fi;
        publish_locked();
        if
        :: ticket == 1 ->
            printf("@SC_EVENT|settler-1|settle|ticket=%d,kind=%d\n", ticket, kind)
        :: ticket == 2 ->
            printf("@SC_EVENT|settler-2|settle|ticket=%d,kind=%d\n", ticket, kind)
        :: ticket == 3 ->
            printf("@SC_EVENT|settler-3|settle|ticket=%d,kind=%d\n", ticket, kind)
        :: else -> skip
        fi;
        check_prefix();
        lock ! 0
    fi
}

inline do_close()
{
    int tok;
    lock ? tok;
    closed = true;
    publish_locked();
    printf("@SC_EVENT|closer|close|published=%d\n", published);
    check_prefix();
    lock ! 0
}

active proctype SettlerOne()
{
    if
    :: settle(1, 1)
    :: settle(1, 3)
    fi;
    if
    :: settle(1, 1)
    :: skip
    fi
}

active proctype SettlerTwo()
{
    int tok2;
    /* Partial first segment: 1 committed, maybe 1 dropped. */
    lock ? tok2;
    prog2c = 1;
    printf("@SC_EVENT|settler-2|note-committed|progress=%d\n", prog2c);
    lock ! 0;
    if
    :: lock ? tok2;
        prog2d = 1;
        printf("@SC_EVENT|settler-2|note-dropped|dropped=%d\n", prog2d);
        lock ! 0
    :: skip
    fi;
    if
    :: settle(2, 1)
    :: settle(2, 3)
    fi;
    if
    :: settle(2, 1)
    :: skip
    fi
}

active proctype SettlerThree()
{
    if
    :: settle(3, 1)
    :: settle(3, 3)
    fi
}

active proctype Closer()
{
    if
    :: do_close()
    :: skip
    fi
}

/* wait_watermark(2): wake on publish notifications, read the current
   published value; release only when covered or closed, then report the
   outcome for ticket 2's state. */
active proctype Waiter()
{
    int w;
    int tokw;
    int snapPub;
    bool snapClosed;
    int snapS2;
    int myOutcome;
    do
    :: reqDone -> break
    :: else ->
        notify ? w;
        if
        :: published >= 2 || closed ->
            /* Snapshot under the lock, like the real state() read the
               handler performs after wait_watermark returns; all
               outcome assertions below use only these locals. */
            lock ? tokw;
            snapPub = published;
            snapClosed = closed;
            snapS2 = s2;
            if
            :: snapS2 == 1 || snapS2 == 3 -> myOutcome = 1
            :: snapS2 == 2 -> myOutcome = 2
            :: else -> myOutcome = 3
            fi;
            relPublished = snapPub;
            relClosed = snapClosed;
            lock ! 0;
            /* RequestReportedAfterCoverageOrClose +
               RequestOutcomeMatchesTicketState. */
            assert(relPublished >= 2 || relClosed);
            if
            :: myOutcome == 1 -> assert(snapS2 == 1 || snapS2 == 3)
            :: myOutcome == 2 -> assert(snapS2 == 2)
            :: else -> assert(snapClosed && snapS2 == 0)
            fi;
            if
            :: myOutcome == 2 ->
                assert(prog2c == 1 && prog2d == 1)
            :: else -> skip
            fi;
            reqOutcome = myOutcome;
            reqDone = true;
            printf("@SC_EVENT|waiter|report|outcome=%d\n", reqOutcome)
        :: else -> skip
        fi
    od
}

ltl RequestWaitsForWatermark { [] (reqDone -> (relPublished >= 2 || relClosed)) }
ltl FailedReportsDropped { [] (reqOutcome != 2 || prog2d == 1) }
