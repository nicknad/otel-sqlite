export const title = "Logs and traces share one batcher, writer and transaction";

const terminal = (stage) => stage === "completed" || stage === "failed";

const state = (v) => {
  const { lStage: l, tStage: t, lastCommit } = v;
  if (terminal(l) && terminal(t)) {
    if (lastCommit === "clean-mixed") return "Both done: shared mixed transaction";
    if (lastCommit === "poison-mixed") return "Span quarantined in mixed fallback";
    if (t === "failed") return "Span quarantined, ticket failed";
    return "Both done: separate transactions";
  }
  if (terminal(l) || terminal(t)) {
    const other = terminal(l) ? t : l;
    if (other === "ready") return "One settled, other not admitted";
    if (other === "buffered") return "One settled, other chunk buffered";
    if (other === "queued") return "One settled, other batch queued";
    if (other === "group") return "One settled, other batch writing";
  }
  if (l === "group" && t === "group") return "Mixed log+span group writing";
  if (l === "group" || t === "group") return "One signal batch writing";
  if (l === "queued" && t === "queued") return "Both batches queued";
  if (l === "queued" || t === "queued") return "One signal batch queued";
  if (l === "buffered" && t === "buffered") return "Both chunks buffered";
  if (l === "buffered" || t === "buffered") return "One signal chunk buffered";
  return "Neither chunk admitted";
};

const steps = {
  AddLog: "a log chunk enters its origin buffer",
  AddSpan: "a span chunk enters its origin buffer",
  FlushBarrier: "the Flush barrier hands over both buffers",
  AgeLog: "a log age deadline expires",
  AgeSpan: "a span age deadline expires",
  StartGroup: "the writer collects queued batches up to its group budget",
  CommitClean: "one clean transaction commits the group",
  CommitPoisonSpan: "a poison span forces per-batch salvage",
  Done: null,
};

export const step = (action) => (action in steps ? steps[action] : action);

export const group = (v) => {
  const { lStage: l, tStage: t } = v;
  if (l === "group" || t === "group") return "Writing";
  if (l === "queued" || t === "queued") return "Queued";
  if (l === "buffered" || t === "buffered") return "Batching";
  if (t === "failed") return "Quarantined";
  if (terminal(l) && terminal(t)) return "Settled";
  return "Admitted";
};

export const colors = {
  Batching: "orange",
  Queued: "yellow",
  Writing: "purple",
  Settled: "teal",
  Quarantined: "tan",
  Admitted: "blue",
};

export { state };
