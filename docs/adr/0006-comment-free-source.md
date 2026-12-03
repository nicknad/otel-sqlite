# Source code carries no implementation comments

**Status**: accepted.
**Date**: 2026-11-21.
**Evidence**: [`docs/comments/inventory.tsv`](../comments/inventory.tsv) — every
comment block in the governed crates with its category and disposition.

## Context

At adoption, `otel-sqlite-ingress` and `otel-sqlite-storage` held **527
implementation-comment lines in 236 blocks across 29 files** — 4.4% of 12,101
lines. Every block was read with its surrounding code and assigned exactly one
of four categories (tautology, stale, excuse, decision record), with a
conservative tie-break: when a block could be read as a decision record, it was.

Measured result:

| Category | Blocks | Lines | Outcome |
|---|---|---|---|
| Tautology — restates the adjacent code | 44 | 55 | deleted |
| Tautology — restates an existing document | 48 | 130 | deleted (reclassified as duplication) |
| Stale — misdescribes the code | 1 | 2 | deleted |
| Excuse — rationalises a defect | 1 | 3 | deleted, [issue #26](https://github.com/nicknad/otel-sqlite/issues/26) filed |
| Decision record | 142 | 337 | kept for the ratchet |

The hypothesis that prompted the audit — that comments mostly hide hacks — was
not borne out. Exactly one block did: `finish_commit` in `logs.rs` asserted
that a `!closed` branch was unreachable, which kept a dead branch and its
client-visible message alive. The real finding was the opposite: comment volume
was dominated by rationale, and most of that rationale was already written down
in `docs/architecture.md`, an ADR, `docs/models/fidelity-matrix.md` or
`docs/operations/upgrades.md`. Two clusters of decisions had no documentation
anywhere: the token vault's reload policy became ADR 0007, and space
reclamation became ADR 0008.

## Decision

1. **No implementation comments.** A `//` comment, or a `/* */` block, is not
   how this repository communicates. Code says what; `docs/adr/` and
   `docs/architecture.md` say why; a doc comment (`///`, `//!`) is the only
   comment-shaped thing a governed crate carries, because it renders as API
   documentation.
2. **Knowledge has a home, and a review path.** A decision goes into the ADR or
   architecture section that owns it, in prose, with the alternatives that were
   rejected. If the code must point at it, the doc comment does.
3. **Two comments survive by contract.** `// SAFETY:` is required by the
   `rust.unsafe-block` semgrep rule for any `unsafe` block;
   `// nosemgrep:` is the documented suppression form. Neither is commentary.
4. **The removal is a ratchet, not a big bang.** `tools/comment-lint` reads a
   monotonic baseline (`tools/comment-lint/baseline.tsv`). A governed file may
   never exceed its allowance; the sum may never exceed the committed budget;
   `--baseline` can only lower an allowance. Growth needs `--allow-raise`, which
   is visible in the diff and must be justified in the pull request.
5. **Enforcement is in CI and in the pre-commit hook**, on the same binary:
   `comment-lint --check` fails growth, and `--check --tight` reports every
   allowance that can be reclaimed.

This change removes 190 of 527 comment lines (36%). The
remaining 337 lines are the ratchet debt: each needs a decision recorded
before its comment can go, which is what the `/delete-comment` skill describes.

## Consequences

- A reviewer who sees a new comment in these crates should read it as a design
  question that was not asked. The lint blocks the merge; the answer belongs in
  an ADR.
- The tool does not detect trailing comments (`code // text`) or comments inside
  macro invocations. Reviewers own those, and the skill calls them out.
- Reading the code without its rationale requires the ADR. That is the intended
  trade: one canonical place per decision instead of N near-duplicates.
- The 527 lines were also a maintenance surface: 48 of the deleted
  blocks had already drifted from the document that owned the same decision,
  which is how a codebase ends up with two versions of its architecture.

## Considered options

- **A Clippy lint.** Rejected: Clippy has no comment lint, and adding one means
  rustc internals. `unused_doc_comments` only checks doc-comment placement.
- **Dylint.** Rejected: it needs a nightly toolchain; the workspace pins MSRV
  1.100.0 and builds on the stable image.
- **A Semgrep rule only.** Rejected: Semgrep can match `//` but cannot express a
  per-file monotonic count, so it would either fail every pull request on the
  existing debt or detect nothing at all. `comment-lint` is the smallest tool
  that expresses the ratchet, and it has no dependencies.
- **Deleting all 527 lines now.** Rejected: 142 blocks carry decisions that no
  document states yet; deleting them without writing the ADRs first would
  destroy the knowledge rather than move it.
- **Banning doc comments too.** Rejected: `///` is rendered documentation and
  the replacement channel, not a comment.
