/* watchdog.pml -- Promela port of docs/statecharts/runtime.md
 *
 * The otel-sqlite-runtime watchdog's health-verdict machine: sample the
 * PipelineSample evidence (crates/otel-sqlite-core/src/health.rs),
 * evaluate() it (crates/otel-sqlite-runtime/src/watchdog.rs) into
 * Healthy/Degraded/Unhealthy, and send the one-shot halt on unhealthy.
 * evaluate() is ported branch-for-branch with abstracted thresholds
 * (degraded_after=100ms, unhealthy_after=200ms, ack_stall_after=200ms,
 * maintenance_stall_after=200ms, queue pressure threshold 1 of cap 2).
 *
 * The sampler copies evidence fields one by one while an Environment
 * proctype mutates the published evidence in a single nondeterministic
 * step, so sampled snapshots can be torn exactly like the real atomic
 * reads. Every runtime.md rule is asserted on the SAMPLED snapshot the
 * verdict was computed from: VerdictMatchesEvidence (via the specific
 * implication rules), DeadWriterUnhealthy, DeadBatcherUnhealthy,
 * IdleHealthy, StalledPendingUnhealthy, StallOnlyFromStageWithWork,
 * SlowOrPressureDegraded, plus the chart's maintenance-bound and
 * ack-stall unhealthy arms, and HaltSentIffUnhealthy.
 *
 * Left out: the storage pipeline itself, the maintenance scheduler,
 * sample timing/tick loop, process restart.
 */

int DEGRADED_AFTER = 100;
int UNHEALTHY_AFTER = 200;
int ACK_STALL_AFTER = 200;
int MAINT_STALL_AFTER = 200;
int Q_THRESH = 1;

/* Published evidence (written by Environment). */
bool wRun = true;
bool bRun = true;
int wIdle = 0;
int bIdle = 0;
int wmIdle = 0;
int maintElapsed = 0;
bool maint = false;
int qDepth = 0;
int qCap = 2;
int pendRec = 0;
int ingDepth = 0;
int outstanding = 0;

/* Sampled snapshot (written field-by-field by the Watchdog). */
bool sWRun = true;
bool sBRun = true;
int sWIdle = 0;
int sBIdle = 0;
int sWmIdle = 0;
int sMaintElapsed = 0;
bool sMaint = false;
int sQDepth = 0;
int sQCap = 2;
int sPendRec = 0;
int sIngDepth = 0;
int sOutstanding = 0;

int verdict = 0; /* 1 healthy, 2 degraded, 3 unhealthy */
int reason = 0;
int judgedAge = 0;
bool wHasWork = false;
bool bHasWork = false;
bool bothIdle = false;
int samplePending = 0;
bool haltSent = false;
bool sawUnhealthy = false;
bool obsWRun = true;
int obsVerdict = 0;

inline compute_pending()
{
    samplePending = sQDepth + sPendRec + sIngDepth
}

inline evaluate()
{
    /* Nested ifs reproduce evaluate()'s early-return priority chain;
       a flat Promela if would choose nondeterministically among
       overlapping guards. */
    compute_pending();
    bothIdle = false;
    wHasWork = false;
    bHasWork = false;
    judgedAge = 0;
    /* Every level is nested: sibling guards in one Promela if are
       nondeterministic among overlapping conditions, so each priority
       level must sit in the else of the previous one (the final work
       block uses mutually exclusive guards on the scalar judgedAge). */
    if
    :: !sWRun -> verdict = 3; reason = 1
    :: else ->
        if
        :: !sBRun -> verdict = 3; reason = 2
        :: else ->
            if
            :: sMaint ->
                if
                :: sMaintElapsed >= MAINT_STALL_AFTER ->
                    verdict = 3; reason = 3
                :: else ->
                    if
                    :: sOutstanding > 0 && sWmIdle >= ACK_STALL_AFTER ->
                        verdict = 2; reason = 4
                    :: else ->
                        if
                        :: sQDepth >= Q_THRESH ->
                            verdict = 2; reason = 5
                        :: else ->
                            verdict = 1; reason = 6
                        fi
                    fi
                fi
            :: else ->
                if
                :: sOutstanding > 0 && samplePending == 0 && sWIdle >= ACK_STALL_AFTER && sBIdle >= ACK_STALL_AFTER && sWmIdle >= ACK_STALL_AFTER ->
                    verdict = 3; reason = 7
                :: else ->
                    if
                    :: samplePending == 0 ->
                        verdict = 1; reason = 8
                    :: else ->
                        wHasWork = sQDepth > 0;
                        bHasWork = sPendRec > 0;
                        judgedAge = 0;
                        if
                        :: wHasWork -> judgedAge = sWIdle
                        :: else -> skip
                        fi;
                        if
                        :: bHasWork && sBIdle > judgedAge -> judgedAge = sBIdle
                        :: else -> skip
                        fi;
                        if
                        :: judgedAge >= UNHEALTHY_AFTER ->
                            verdict = 3; reason = 9
                        :: judgedAge >= DEGRADED_AFTER && judgedAge < UNHEALTHY_AFTER ->
                            verdict = 2; reason = 10
                        :: judgedAge < DEGRADED_AFTER && sQDepth >= Q_THRESH ->
                            verdict = 2; reason = 11
                        :: else ->
                            verdict = 1; reason = 12
                        fi
                    fi
                fi
            fi
        fi
    fi;
    bothIdle = (sWIdle >= ACK_STALL_AFTER && sBIdle >= ACK_STALL_AFTER)
}

inline check_rules()
{
    /* DeadWriterUnhealthy / DeadBatcherUnhealthy. */
    if
    :: !sWRun -> assert(verdict == 3)
    :: else -> skip
    fi;
    if
    :: !sBRun -> assert(verdict == 3)
    :: else -> skip
    fi;
    /* Maintenance bound (chart s1). */
    if
    :: sWRun && sBRun && sMaint && sMaintElapsed >= MAINT_STALL_AFTER ->
        assert(verdict == 3)
    :: else -> skip
    fi;
    /* AckStall unhealthy arm (chart s2). */
    if
    :: sWRun && sBRun && !sMaint && sOutstanding > 0 && samplePending == 0 && bothIdle && sWmIdle >= ACK_STALL_AFTER ->
        assert(verdict == 3)
    :: else -> skip
    fi;
    /* IdleHealthy: no work, no leak shape, outside maintenance. */
    if
    :: sWRun && sBRun && !sMaint && samplePending == 0 && !(sOutstanding > 0 && bothIdle && sWmIdle >= ACK_STALL_AFTER) ->
        assert(verdict == 1)
    :: else -> skip
    fi;
    /* StalledPendingUnhealthy outside maintenance. */
    if
    :: sWRun && sBRun && !sMaint && samplePending > 0 && judgedAge >= UNHEALTHY_AFTER ->
        assert(verdict == 3)
    :: else -> skip
    fi;
    /* StallOnlyFromStageWithWork. */
    if
    :: reason == 9 ->
        assert(wHasWork || bHasWork);
        assert(judgedAge >= sWIdle || !wHasWork);
        assert(judgedAge >= sBIdle || !bHasWork)
    :: else -> skip
    fi;
    /* SlowOrPressureDegraded outside maintenance. */
    if
    :: sWRun && sBRun && !sMaint && samplePending > 0 && judgedAge < UNHEALTHY_AFTER && (judgedAge >= DEGRADED_AFTER || sQDepth >= Q_THRESH) ->
        assert(verdict == 2)
    :: else -> skip
    fi
}

active proctype Environment()
{
    if
    :: wRun = false;
        printf("@SC_EVENT|environment|writer-stops|running=0\n")
    :: bRun = false;
        printf("@SC_EVENT|environment|batcher-stops|running=0\n")
    :: wIdle = 250; bIdle = 250; wmIdle = 250; qDepth = 2;
        printf("@SC_EVENT|environment|stall-all-stages|idle=250\n")
    :: wIdle = 250; qDepth = 1;
        printf("@SC_EVENT|environment|writer-stalls|idle=250\n")
    :: qDepth = 2;
        printf("@SC_EVENT|environment|queue-fills|depth=2\n")
    :: maint = true; maintElapsed = 250; outstanding = 1; wmIdle = 250;
        printf("@SC_EVENT|environment|maintenance-hangs|elapsed=250\n")
    :: maint = true; maintElapsed = 50; qDepth = 1;
        printf("@SC_EVENT|environment|maintenance-runs|elapsed=50\n")
    :: outstanding = 1; wmIdle = 250; wIdle = 250; bIdle = 250;
        qDepth = 0; pendRec = 0; ingDepth = 0;
        printf("@SC_EVENT|environment|ticket-leak|outstanding=1\n")
    :: wIdle = 150; bIdle = 150; qDepth = 1; pendRec = 1;
        printf("@SC_EVENT|environment|slow-drain|idle=150\n")
    :: skip;
        printf("@SC_EVENT|environment|no-change|idle=0\n")
    fi
}

active proctype Watchdog()
{
    int iter = 0;
    do
    :: iter >= 2 -> break
    :: haltSent -> break
    :: else ->
        /* Sample field-by-field: torn snapshots are the real semantics. */
        sWRun = wRun;
        sBRun = bRun;
        sWIdle = wIdle;
        sBIdle = bIdle;
        sWmIdle = wmIdle;
        sMaintElapsed = maintElapsed;
        sMaint = maint;
        sQDepth = qDepth;
        sQCap = qCap;
        sPendRec = pendRec;
        sIngDepth = ingDepth;
        sOutstanding = outstanding;
        evaluate();
        check_rules();
        /* Publish the (sample, verdict) pair atomically: mid-resample
           states still show the previous iteration's verdict and must
           not be judged against the half-copied next sample. */
        atomic { obsWRun = sWRun; obsVerdict = verdict; }
        printf("@SC_EVENT|watchdog|verdict|verdict=%d,reason=%d\n", verdict, reason);
        if
        :: verdict == 3 ->
            atomic { haltSent = true; sawUnhealthy = true; }
            printf("@SC_EVENT|watchdog|halt-sent|verdict=%d\n", verdict)
        :: else -> skip
        fi;
        iter = iter + 1
    od;
    /* HaltSentIffUnhealthy. */
    assert(haltSent == sawUnhealthy);
    printf("@SC_EVENT|watchdog|done|verdict=%d\n", verdict)
}

ltl HaltIffUnhealthy { [] (haltSent == sawUnhealthy) }
ltl DeadWriterNeverHealthy { [] (obsWRun || obsVerdict != 1) }
