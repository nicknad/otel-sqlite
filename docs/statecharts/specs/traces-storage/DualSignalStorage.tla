---------------------------- MODULE DualSignalStorage ----------------------------
EXTENDS Naturals, Sequences

GroupBudget == 2

VARIABLES lStage, tStage, logRows, spanRows, spanDropped, txCount, lastCommit

vars == <<lStage, tStage, logRows, spanRows, spanDropped, txCount, lastCommit>>

Stages == {"ready", "buffered", "queued", "group", "completed", "failed"}

Init ==
  /\ lStage = "ready"
  /\ tStage = "ready"
  /\ logRows = 0
  /\ spanRows = 0
  /\ spanDropped = 0
  /\ txCount = 0
  /\ lastCommit = "none"

AddLog ==
  /\ lStage = "ready"
  /\ lStage' = "buffered"
  /\ UNCHANGED <<tStage, logRows, spanRows, spanDropped, txCount, lastCommit>>

AddSpan ==
  /\ tStage = "ready"
  /\ tStage' = "buffered"
  /\ UNCHANGED <<lStage, logRows, spanRows, spanDropped, txCount, lastCommit>>

FlushBarrier ==
  /\ lStage \in {"ready", "buffered", "queued"}
  /\ tStage \in {"ready", "buffered", "queued"}
  /\ (lStage = "buffered" \/ tStage = "buffered")
  /\ lStage' = IF lStage = "buffered" THEN "queued" ELSE lStage
  /\ tStage' = IF tStage = "buffered" THEN "queued" ELSE tStage
  /\ UNCHANGED <<logRows, spanRows, spanDropped, txCount, lastCommit>>

AgeLog ==
  /\ lStage = "buffered"
  /\ lStage' = "queued"
  /\ UNCHANGED <<tStage, logRows, spanRows, spanDropped, txCount, lastCommit>>

AgeSpan ==
  /\ tStage = "buffered"
  /\ tStage' = "queued"
  /\ UNCHANGED <<lStage, logRows, spanRows, spanDropped, txCount, lastCommit>>

StartGroup ==
  /\ lStage /= "group"
  /\ tStage /= "group"
  /\ (lStage = "queued" \/ tStage = "queued")
  /\ ((IF lStage = "queued" THEN 1 ELSE 0) +
      (IF tStage = "queued" THEN 1 ELSE 0)) <= GroupBudget
  /\ lStage' = IF lStage = "queued" THEN "group" ELSE lStage
  /\ tStage' = IF tStage = "queued" THEN "group" ELSE tStage
  /\ UNCHANGED <<logRows, spanRows, spanDropped, txCount, lastCommit>>

CommitClean ==
  /\ (lStage = "group" \/ tStage = "group")
  /\ lStage' = IF lStage = "group" THEN "completed" ELSE lStage
  /\ tStage' = IF tStage = "group" THEN "completed" ELSE tStage
  /\ logRows' = IF lStage = "group" THEN logRows + 1 ELSE logRows
  /\ spanRows' = IF tStage = "group" THEN spanRows + 2 ELSE spanRows
  /\ spanDropped' = spanDropped
  /\ txCount' = txCount + 1
  /\ lastCommit' =
       IF lStage = "group" /\ tStage = "group"
       THEN "clean-mixed"
       ELSE IF lStage = "group" THEN "clean-log" ELSE "clean-span"

CommitPoisonSpan ==
  /\ tStage = "group"
  /\ lStage' = IF lStage = "group" THEN "completed" ELSE lStage
  /\ tStage' = "failed"
  /\ logRows' = IF lStage = "group" THEN logRows + 1 ELSE logRows
  /\ spanRows' = spanRows + 1
  /\ spanDropped' = spanDropped + 1
  /\ txCount' = txCount + (IF lStage = "group" THEN 2 ELSE 1)
  /\ lastCommit' = IF lStage = "group" THEN "poison-mixed" ELSE "poison-single"

Finished ==
  /\ lStage \in {"completed", "failed"}
  /\ tStage \in {"completed", "failed"}

Done ==
  /\ Finished
  /\ UNCHANGED vars

Next ==
  \/ AddLog
  \/ AddSpan
  \/ FlushBarrier
  \/ AgeLog
  \/ AgeSpan
  \/ StartGroup
  \/ CommitClean
  \/ CommitPoisonSpan
  \/ Done

Spec == Init /\ [][Next]_vars

TypeOK ==
  /\ lStage \in Stages
  /\ tStage \in Stages
  /\ logRows \in 0..1
  /\ spanRows \in 0..2
  /\ spanDropped \in 0..1
  /\ spanRows + spanDropped <= 2
  /\ txCount \in 0..2
  /\ lastCommit \in
       {"none", "clean-log", "clean-span", "clean-mixed",
        "poison-single", "poison-mixed"}

LogRowsMatchTicket ==
  (lStage = "completed") <=> (logRows = 1)

SpanTicketAllOrDrop ==
  /\ (tStage = "completed") => (spanRows = 2 /\ spanDropped = 0)
  /\ (tStage = "failed") => (spanRows = 1 /\ spanDropped = 1)
  /\ (tStage /= "completed" /\ tStage /= "failed")
       => (spanRows = 0 /\ spanDropped = 0)

TracePartialSuccessArithmetic ==
  (tStage = "failed") => (spanRows + spanDropped = 2 /\ spanDropped > 0)

MixedCleanGroupSharesOneTransaction ==
  (lastCommit = "clean-mixed") =>
    (lStage = "completed" /\ tStage = "completed"
     /\ logRows = 1 /\ spanRows = 2 /\ spanDropped = 0
     /\ txCount = 1)

PoisonMixedGroupFallsBackPerBatch ==
  (lastCommit = "poison-mixed") =>
    (lStage = "completed" /\ tStage = "failed"
     /\ logRows = 1 /\ spanRows = 1 /\ spanDropped = 1
     /\ txCount = 2)

GroupWithinBudget ==
  ((IF lStage = "group" THEN 1 ELSE 0) +
   (IF tStage = "group" THEN 1 ELSE 0)) <= GroupBudget

TxCountAtMostTwo == txCount <= 2

NoDeadlock == []ENABLED Next
================================================================================
