export const title = "Logs and traces share stream and mapping slots";

const label = (p) => {
  switch (p) {
    case "idle": return "Idle";
    case "stream": return "Stream slot held";
    case "mapping": return "Mapping";
    case "enqueue": return "Enqueueing";
    case "waiting": return "Waiting for commit";
    case "ok": return "Acknowledged";
    case "partial": return "Partial success";
    case "unavail": return "Unavailable";
    default: return p;
  }
};

export const state = (v) => ({
  Logs: label(v.lphase),
  Traces: label(v.tphase),
});

const steps = {
  StartLog: "acquires a shared stream slot",
  StartTrace: "acquires a shared stream slot",
  MapLog: "mapping starts",
  MapTrace: "mapping starts",
  FinishMapLog: "mapping finishes, stream still held",
  FinishMapTrace: "mapping finishes, stream still held",
  SendLog: "chunks enqueued, stream released",
  SendTrace: "chunks enqueued, stream released",
  SettleLogOK: "commit covers every record",
  SettleLogPartial: "records partially accepted",
  SettleLogUnavailable: "retryable failure",
  SettleTraceOK: "commit covers every span",
  SettleTraceSpanQuarantined: "span quarantined, 1 span rejected",
  SettleTraceUnavailable: "retryable failure",
  Done: null,
};

export const step = (action) => (action in steps ? steps[action] : action);

export const group = (v) => {
  const score = (p) =>
    p === "unavail" ? "Rejected"
    : p === "partial" ? "Partial"
    : p === "ok" ? "Acknowledged"
    : p === "waiting" ? "Waiting"
    : p === "idle" ? "Idle"
    : "Admitted";
  const l = score(v.lphase);
  const t = score(v.tphase);
  if (l === "Rejected" || t === "Rejected") return "Rejected";
  if (l === "Partial" || t === "Partial") return "Partial";
  if (l === "Admitted" || t === "Admitted") return "Admitted";
  if (l === "Waiting" || t === "Waiting") return "Waiting";
  if (l === "Acknowledged" && t === "Acknowledged") return "Acknowledged";
  return "Idle";
};

export const colors = {
  Idle: "blue",
  Admitted: "purple",
  Waiting: "yellow",
  Acknowledged: "teal",
  Partial: "tan",
  Rejected: "orange",
};
