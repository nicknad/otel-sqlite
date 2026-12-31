---------------------------- MODULE TracesIngress ----------------------------
EXTENDS Naturals, Sequences

StreamCap == 1
MapCap == 1

VARIABLES lphase, tphase, lRejected, tRejected, lSent, tSent

vars == <<lphase, tphase, lRejected, tRejected, lSent, tSent>>

Phases == {"idle", "stream", "mapping", "enqueue", "waiting", "ok", "partial", "unavail"}
Terminal == {"ok", "partial", "unavail"}

StreamHeld(p) == p \in {"stream", "mapping", "enqueue"}
MapHeld(p) == p = "mapping"

StreamCount ==
  (IF StreamHeld(lphase) THEN 1 ELSE 0) +
  (IF StreamHeld(tphase) THEN 1 ELSE 0)

MapCount ==
  (IF MapHeld(lphase) THEN 1 ELSE 0) +
  (IF MapHeld(tphase) THEN 1 ELSE 0)

Init ==
  /\ lphase = "idle"
  /\ tphase = "idle"
  /\ lRejected = 0
  /\ tRejected = 0
  /\ lSent = FALSE
  /\ tSent = FALSE

StartLog ==
  /\ lphase = "idle"
  /\ StreamCount < StreamCap
  /\ lphase' = "stream"
  /\ UNCHANGED <<tphase, lRejected, tRejected, lSent, tSent>>

StartTrace ==
  /\ tphase = "idle"
  /\ StreamCount < StreamCap
  /\ tphase' = "stream"
  /\ UNCHANGED <<lphase, lRejected, tRejected, lSent, tSent>>

MapLog ==
  /\ lphase = "stream"
  /\ MapCount < MapCap
  /\ lphase' = "mapping"
  /\ UNCHANGED <<tphase, lRejected, tRejected, lSent, tSent>>

MapTrace ==
  /\ tphase = "stream"
  /\ MapCount < MapCap
  /\ tphase' = "mapping"
  /\ UNCHANGED <<lphase, lRejected, tRejected, lSent, tSent>>

FinishMapLog ==
  /\ lphase = "mapping"
  /\ lphase' = "enqueue"
  /\ UNCHANGED <<tphase, lRejected, tRejected, lSent, tSent>>

FinishMapTrace ==
  /\ tphase = "mapping"
  /\ tphase' = "enqueue"
  /\ UNCHANGED <<lphase, lRejected, tRejected, lSent, tSent>>

SendLog ==
  /\ lphase = "enqueue"
  /\ lphase' = "waiting"
  /\ lSent' = TRUE
  /\ UNCHANGED <<tphase, lRejected, tRejected, tSent>>

SendTrace ==
  /\ tphase = "enqueue"
  /\ tphase' = "waiting"
  /\ tSent' = TRUE
  /\ UNCHANGED <<lphase, lRejected, tRejected, lSent>>

SettleLogOK ==
  /\ lphase = "waiting"
  /\ lphase' = "ok"
  /\ lRejected' = 0
  /\ UNCHANGED <<tphase, tRejected, lSent, tSent>>

SettleLogPartial ==
  /\ lphase = "waiting"
  /\ lphase' = "partial"
  /\ lRejected' = 1
  /\ UNCHANGED <<tphase, tRejected, lSent, tSent>>

SettleLogUnavailable ==
  /\ lphase = "waiting"
  /\ lphase' = "unavail"
  /\ lRejected' = 0
  /\ UNCHANGED <<tphase, tRejected, lSent, tSent>>

SettleTraceOK ==
  /\ tphase = "waiting"
  /\ tphase' = "ok"
  /\ tRejected' = 0
  /\ UNCHANGED <<lphase, lRejected, lSent, tSent>>

SettleTraceSpanQuarantined ==
  /\ tphase = "waiting"
  /\ tphase' = "partial"
  /\ tRejected' = 1
  /\ UNCHANGED <<lphase, lRejected, lSent, tSent>>

SettleTraceUnavailable ==
  /\ tphase = "waiting"
  /\ tphase' = "unavail"
  /\ tRejected' = 0
  /\ UNCHANGED <<lphase, lRejected, lSent, tSent>>

Finished == lphase \in Terminal /\ tphase \in Terminal

Done ==
  /\ Finished
  /\ UNCHANGED vars

Next ==
  \/ StartLog
  \/ StartTrace
  \/ MapLog
  \/ MapTrace
  \/ FinishMapLog
  \/ FinishMapTrace
  \/ SendLog
  \/ SendTrace
  \/ SettleLogOK
  \/ SettleLogPartial
  \/ SettleLogUnavailable
  \/ SettleTraceOK
  \/ SettleTraceSpanQuarantined
  \/ SettleTraceUnavailable
  \/ Done

Spec == Init /\ [][Next]_vars

TypeOK ==
  /\ lphase \in Phases
  /\ tphase \in Phases
  /\ lRejected \in 0..1
  /\ tRejected \in 0..1
  /\ lSent \in BOOLEAN
  /\ tSent \in BOOLEAN

StreamCapRespected == StreamCount <= StreamCap

MappingCapRespected == MapCount <= MapCap

AtMostOneSignalHoldsStream ==
  ~(StreamHeld(lphase) /\ StreamHeld(tphase))

AtMostOneSignalMaps ==
  ~(MapHeld(lphase) /\ MapHeld(tphase))

ResponsesOnlyAfterEnqueue ==
  /\ (lphase \in Terminal) => lSent
  /\ (tphase \in Terminal) => tSent

TracePartialReportsRejectedSpans ==
  /\ (tphase = "partial") => (tRejected = 1)
  /\ (tphase = "ok" \/ tphase = "unavail") => (tRejected = 0)
  /\ (tphase \in Terminal) => (tRejected <= 1)

LogPartialReportsRejectedRecords ==
  /\ (lphase = "partial") => (lRejected = 1)
  /\ (lphase = "ok" \/ lphase = "unavail") => (lRejected = 0)
  /\ (lphase \in Terminal) => (lRejected <= 1)

WaitReleasesStream ==
  /\ (lphase \in {"waiting", "ok", "partial", "unavail"}) => ~StreamHeld(lphase)
  /\ (tphase \in {"waiting", "ok", "partial", "unavail"}) => ~StreamHeld(tphase)

NoDeadlock == []ENABLED Next
================================================================================
