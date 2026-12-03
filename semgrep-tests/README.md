# semgrep self-tests

Fixture tests for the rules in [`.semgrep.yml`](../.semgrep.yml), using
`semgrep test`'s `ruleid:` / `ok:` annotations. Every annotated line is
asserted in both directions: a missing finding and an unexpected one both fail.

```bash
# from the repository root, against the repository's own pack
mkdir -p /tmp/selftest
cp .semgrep.yml /tmp/selftest/rules.yml
cp semgrep-tests/rules.rs /tmp/selftest/
(cd /tmp/selftest && semgrep test .)

# with Docker (same image tag as CI)
docker run --rm -v "$PWD:/src" -w /src -v /tmp/selftest:/tmp/selftest \
  semgrep/semgrep:1.176.0 sh -c 'cp .semgrep.yml /tmp/selftest/rules.yml && \
  cp semgrep-tests/rules.rs /tmp/selftest/ && cd /tmp/selftest && semgrep test .'
```

`semgrep test` resolves test files by the rule file's name: a `rules.yml`
requires `rules.rs` **at the same level**. It does not walk subdirectories,
which is why `rules.rs` sits next to the assembled config rather than in its
own folder, and why the path-scoped rule below is excluded.

## Coverage

| rule | covered here | how it is verified |
|---|---|---|
| `rust.dbg-macro` | yes | `ruleid` + `ok` |
| `rust.todo-unimplemented` | yes | `ruleid` ×2 |
| `rust.unsafe-block` | yes | `ruleid` + `ok` (the `#[allow(unsafe_code)]` exemption) |
| `security.sql-format-string` | yes | `ruleid` ×6 sinks + `ok` ×2 parameterized calls |
| `generic.hardcoded-secret` | yes | `ruleid` + `ok` (match on the variable name) |
| `rust.std-net-in-pipeline` | **no** | cannot be unit-tested: its `paths.include` is `crates/otel-sqlite-ingress/src/**`, and a fixture that satisfies it must live under that path, where `semgrep test` will not look. Verified instead by a throwaway canary in the real path: it fired on `TcpStream::connect` and `TcpListener::bind` there, and stayed silent on byte-identical code under `crates/otel-sqlite-storage/src/`. |

## The sql fixtures currently fail against `.semgrep.yml`

They are written against the proposed widening (see the audit), which is why
five of them are `ruleid`:

```text
test failed for rule id security.sql-format-string on target ./rules.rs
(missing findings lines 48, 51, 54, 57, 62)
```

Those are `execute_batch`, two-argument `execute`, two-argument `query`,
`query_row`, and `prepare_cached`. Today's pack matches only the inline
one-argument `prepare` (line 45). Until the rule is widened, this suite is a
specification of desired behaviour rather than a passing gate; run it only
after the pack change lands, or flip those five annotations to `todook:`
if the pack stays as it is.

## Known blind spot

The rule is syntactic: it sees `format!` *inside* the call. `let sql =
format!(...); conn.prepare(&sql)` is not matched and is not asserted here.
Closing that gap needs taint mode or a codebase rule that SQL text is only
built by the storage helpers.
