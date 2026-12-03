# The token vault reloads out of band and revokes on its own clock

**Status**: accepted.
**Date**: 2026-11-21.
**Supersedes**: the comments that explained this policy inline in
`crates/otel-sqlite-ingress/src/auth.rs`.

## Context

Bearer-token authentication reads a token file that operators rewrite in place
(SIGHUP-free rotation, Kubernetes secret projection, a config-management push).
The file can be missing, empty, truncated mid-rewrite, unreadable, permissively
readable, or larger than the configured cap, and every one of those states has
to resolve to a decision: keep serving, revoke, or refuse to start.

The naive design reloads on the request path. It is wrong for two reasons: a
hung filesystem would then block a gRPC worker, and every request would pay a
`stat`/read for a file that changes a few times a day.

## Decision

**Verification is read-mostly.** `verify` takes a shared lock and compares the
presented token against the published set, with no I/O. An empty set can never
match, so a revoked vault also skips hashing the presented token. This covers
more than 99% of requests.

**I/O is owned by a background reloader when one is running.** That thread
watches the file and publishes a new snapshot; requests keep serving the
current one. A slow or hung filesystem can therefore never block a request
thread. When no reloader was wired (tests, direct construction), `verify`
reloads inline — the fallback exists so the type stays usable, not as the
production path.

**Publication is double-checked under a short exclusive hold.** Another thread
may have reloaded while the I/O was in flight, in which case the result is
discarded. Logging happens after the lock is released: `tracing` can block and
must not extend the exclusive hold.

**The reloader holds only a weak reference** while it sleeps. A strong
reference would keep the vault alive after its owner dropped it, and the thread
would outlive the thing it is refreshing.

**Each file state has one outcome, and they differ deliberately:**

| Observation | Outcome |
|---|---|
| Readable, non-empty, within the cap | Replace the set. |
| Empty on the first observation | Keep serving the last known set: almost always a botched atomic rewrite caught mid-flight. |
| Empty on the next consecutive reload | Revoke. It is a state, not a race, and it matches the startup refusal of an empty file. |
| File removed | Revoke everything, immediately. Removal is an explicit revoke-all. |
| Unreadable (not `NotFound`), or over the size cap | Keep the last known set **inside a grace period**, then fail closed. Without the deadline, a pinned-bad file would defer revocation forever; without the grace, a transient permission blip would brick the pipeline. |
| File readable again | Restore access without a restart. |

**The reloader is marked responsible before it starts.** `verify` skips inline
reloads only once the flag says a reloader owns the file; flipping it after the
spawn would open a window in which neither path reloads.

**Hashing is bounded before it is trusted.** Past the content cap the reader
keeps counting so the error reports the real size rather than the cap.

## Considered options

- **Reload inline on every verify.** Rejected: a hung volume becomes a stalled
  gRPC worker, and the steady-state cost is a syscall per request.
- **Fail closed on the first unreadable observation.** Rejected: a transient
  permission change during a rewrite would take the sink down for a state it
  can observe itself out of.
- **Honour a stale set forever within the grace window.** Rejected: a file
  pinned to a bad state would defer revocation indefinitely.
- **Treat the first empty read as revoke-all.** Rejected: atomic rewrites are
  observable mid-flight, and a revoke-all on a rewrite race is an outage.
- **Hold the exclusive lock across the log line.** Rejected: `tracing` is
  allowed to block; extending the hold with it serialises request threads
  behind a filesystem concern.
