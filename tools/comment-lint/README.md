# comment-lint

Ratchet gate for implementation comments in `otel-sqlite-ingress` and
`otel-sqlite-storage`.

## Policy

A comment is knowledge that the code cannot express. That knowledge belongs in
`docs/adr/` as a decision record, not in the source. See
[`docs/adr/0006-comment-free-source.md`](../../docs/adr/0006-comment-free-source.md).

Exempt:

- `///` and `//!` doc comments (rendered API documentation, not commentary);
- `// SAFETY:` (required by the `rust.unsafe-block` semgrep rule);
- `// nosemgrep:` (the documented suppression form).

Not detected: a trailing `// ...` after code on the same line. Reviewers own
those; the tool only counts full-line comments.

## Usage

```sh
cargo run --quiet --manifest-path tools/comment-lint/Cargo.toml -- --check
cargo run --quiet --manifest-path tools/comment-lint/Cargo.toml -- --check --tight
cargo run --quiet --manifest-path tools/comment-lint/Cargo.toml -- --baseline
cargo run --quiet --manifest-path tools/comment-lint/Cargo.toml -- --report
```

`--check` fails when a governed file exceeds its allowance in
`baseline.tsv`, or when the allowances sum past the committed `total`.
`--check --tight` additionally fails when an allowance could be lowered; run
it before proposing a change to a governed file.

`--baseline` rewrites `baseline.tsv` from the measured counts and can only
lower an allowance. `--baseline --allow-raise` is the reviewed escape hatch
for recording growth; the diff shows exactly what was exempted, and the reason
must be in the pull request.

## Adding knowledge instead of a comment

1. Write the decision in `docs/adr/` (next free number, prose, "Considered
   options" section).
2. If the code must point at it, put it in the item's doc comment, not in a
   `//` comment: `/// See ADR 0006` is rendered documentation.

## Why not clippy or dylint

Clippy has no "forbid comments" lint. Dylint needs a nightly toolchain this
workspace does not carry. A dependency-free binary that CI already builds is
the cheapest gate that can express a monotonic baseline. ADR 0006 records the
alternatives.
