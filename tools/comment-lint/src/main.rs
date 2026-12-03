//! Policy gate for implementation comments in the ingress and storage crates.
//!
//! A comment is knowledge that the code cannot express. This repository keeps
//! that knowledge in `docs/adr/` and keeps the code free of it. This tool
//! enforces the ratchet: a governed file may never gain a comment, and the
//! committed allowance may only shrink.
//!
//! Modes:
//!   --check              fail when any governed file exceeds its allowance
//!   --check --tight      also fail when an allowance could be lowered
//!   --baseline           lower allowances to the measured counts
//!   --baseline --allow-raise
//!                        also record growth (reviewed exception)
//!   --report             print the measured counts
//!
//! Doc comments (`///`, `//!`) are exempt: they are rendered API documentation.
//! `// SAFETY:` and `// nosemgrep:` are exempt: other gates require them.
//! Only full-line comments are counted; a trailing `// ...` after code is not
//! detected, so reviewers still own those.

use std::collections::BTreeMap;
use std::env;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::ExitCode;

const ROOTS: [&str; 2] = [
    "crates/otel-sqlite-ingress/src",
    "crates/otel-sqlite-storage/src",
];
const BASELINE_PATH: &str = "tools/comment-lint/baseline.tsv";
const EXEMPT_STARTS: [&str; 4] = ["///", "//!", "// SAFETY:", "// nosemgrep:"];
const HEADER: &str = "# comment-lint baseline: allowed comment lines per governed file.\n# Regenerate with: cargo run --quiet --manifest-path tools/comment-lint/Cargo.toml -- --baseline\n# Allowances only go down; growth needs --allow-raise and a reviewed reason.\n";

fn main() -> ExitCode {
    match run() {
        Ok(code) => code,
        Err(err) => {
            eprintln!("comment-lint: {err}");
            ExitCode::from(2)
        }
    }
}

fn run() -> Result<ExitCode, String> {
    let args: Vec<String> = env::args().skip(1).collect();
    let mode = args
        .iter()
        .find(|arg| arg.starts_with("--"))
        .cloned()
        .unwrap_or_default();
    match mode.as_str() {
        "--check" => check(args.iter().any(|arg| arg == "--tight")),
        "--report" => report(),
        "--baseline" => write_baseline(args.iter().any(|arg| arg == "--allow-raise")),
        other => Err(format!(
            "unknown mode {other:?}; expected --check, --report or --baseline"
        )),
    }
}

#[derive(Default)]
struct Baseline {
    files: BTreeMap<String, usize>,
    total: usize,
}

fn measure() -> Result<BTreeMap<String, usize>, String> {
    let mut files: Vec<PathBuf> = Vec::new();
    for root in ROOTS {
        collect(Path::new(root), &mut files).map_err(|err| format!("walk {root}: {err}"))?;
    }
    files.sort();
    let mut counts = BTreeMap::new();
    for path in files {
        let text = fs::read_to_string(&path).map_err(|err| format!("read {}: {err}", path.display()))?;
        let count = count_comments(&text);
        if count > 0 {
            counts.insert(normalize(&path), count);
        }
    }
    Ok(counts)
}

fn collect(dir: &Path, out: &mut Vec<PathBuf>) -> std::io::Result<()> {
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        let name = entry.file_name().to_string_lossy().into_owned();
        if name.starts_with('.') {
            continue;
        }
        let path = entry.path();
        if path.is_dir() {
            collect(&path, out)?;
        } else if name.ends_with(".rs") {
            out.push(path);
        }
    }
    Ok(())
}

fn normalize(path: &Path) -> String {
    path.to_string_lossy().replace('\\', "/")
}

fn count_comments(source: &str) -> usize {
    let mut count = 0;
    let mut in_block = false;
    for line in source.lines() {
        let trimmed = line.trim_start();
        if in_block {
            count += 1;
            if trimmed.contains("*/") {
                in_block = false;
            }
            continue;
        }
        if trimmed.starts_with("/*") {
            if trimmed.starts_with("/**") || trimmed.starts_with("/*!") {
                continue;
            }
            count += 1;
            if !trimmed.contains("*/") {
                in_block = true;
            }
            continue;
        }
        if trimmed.starts_with("//") && !EXEMPT_STARTS.iter().any(|prefix| trimmed.starts_with(prefix)) {
            count += 1;
        }
    }
    count
}

fn read_baseline() -> Result<Baseline, String> {
    let mut baseline = Baseline::default();
    let text = match fs::read_to_string(BASELINE_PATH) {
        Ok(text) => text,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(baseline),
        Err(err) => return Err(format!("read {BASELINE_PATH}: {err}")),
    };
    for (index, line) in text.lines().enumerate() {
        let line = line.trim_end();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let Some((path, value)) = line.split_once('\t') else {
            return Err(format!("{BASELINE_PATH}:{}: expected path and count", index + 1));
        };
        let value: usize = value
            .trim()
            .parse()
            .map_err(|_| format!("{BASELINE_PATH}:{}: bad count {value:?}", index + 1))?;
        if path == "total" {
            baseline.total = value;
        } else {
            baseline.files.insert(path.to_owned(), value);
        }
    }
    Ok(baseline)
}

fn store_baseline(files: &BTreeMap<String, usize>, total: usize) -> Result<(), String> {
    let mut out = String::from(HEADER);
    for (path, count) in files {
        out.push_str(path);
        out.push('\t');
        out.push_str(&count.to_string());
        out.push('\n');
    }
    out.push_str("total\t");
    out.push_str(&total.to_string());
    out.push('\n');
    if let Some(parent) = Path::new(BASELINE_PATH).parent() {
        fs::create_dir_all(parent).map_err(|err| format!("create {}: {err}", parent.display()))?;
    }
    fs::write(BASELINE_PATH, out).map_err(|err| format!("write {BASELINE_PATH}: {err}"))
}

fn check(tight: bool) -> Result<ExitCode, String> {
    let baseline = read_baseline()?;
    let found = measure()?;
    let mut paths: Vec<String> = found.keys().cloned().collect();
    paths.extend(baseline.files.keys().cloned());
    paths.sort();
    paths.dedup();

    let mut failed = false;
    let mut reclaimable = 0;
    for path in &paths {
        let count = found.get(path).copied().unwrap_or(0);
        let allowed = baseline.files.get(path).copied().unwrap_or(0);
        if count > allowed {
            println!("GROWTH   {path}: {count} comment line(s), allowance {allowed}");
            failed = true;
        } else if count < allowed {
            reclaimable += allowed - count;
            if tight {
                println!("TIGHTEN  {path}: {count} comment line(s), allowance {allowed}");
                failed = true;
            }
        }
    }

    let sum_allowed: usize = baseline.files.values().sum();
    if sum_allowed > baseline.total {
        println!(
            "BUDGET   allowances sum to {sum_allowed}, committed budget is {}",
            baseline.total
        );
        failed = true;
    }
    let sum_found: usize = found.values().sum();
    if failed {
        println!("comment-lint: FAILED ({sum_found} comment line(s) in governed sources)");
        return Ok(ExitCode::from(1));
    }
    println!(
        "comment-lint: ok ({sum_found} comment line(s); budget {})",
        baseline.total
    );
    if reclaimable > 0 {
        println!("comment-lint: {reclaimable} allowance line(s) reclaimable with --baseline");
    }
    Ok(ExitCode::SUCCESS)
}

fn report() -> Result<ExitCode, String> {
    let found = measure()?;
    for (path, count) in &found {
        println!("{count}\t{path}");
    }
    println!("total\t{}", found.values().sum::<usize>());
    Ok(ExitCode::SUCCESS)
}

fn write_baseline(allow_raise: bool) -> Result<ExitCode, String> {
    let bootstrapping = !Path::new(BASELINE_PATH).exists();
    let allow_raise = allow_raise || bootstrapping;
    let baseline = read_baseline()?;
    let found = measure()?;
    let mut paths: Vec<String> = found.keys().cloned().collect();
    paths.extend(baseline.files.keys().cloned());
    paths.sort();
    paths.dedup();

    let mut next = BTreeMap::new();
    let mut raised = 0;
    for path in paths {
        let count = found.get(&path).copied().unwrap_or(0);
        if count == 0 {
            continue;
        }
        let previous = baseline.files.get(&path).copied().unwrap_or(0);
        let value = if allow_raise { count } else { count.min(previous) };
        if value > previous {
            raised += value - previous;
        }
        next.insert(path, value);
    }
    let total: usize = next.values().sum();
    store_baseline(&next, total)?;
    println!("comment-lint: baseline written, {total} comment line(s) allowed");
    if bootstrapping {
        println!("comment-lint: initial baseline recorded");
    } else if raised > 0 {
        println!("comment-lint: WARNING recorded {raised} new allowance line(s); justify in review");
    }
    Ok(ExitCode::SUCCESS)
}

#[cfg(test)]
mod tests {
    use super::count_comments;

    #[test]
    fn counts_plain_line_comments() {
        assert_eq!(count_comments("// why\nlet x = 1;\n"), 1);
    }

    #[test]
    fn exempts_doc_and_required_markers() {
        let source = "/// doc\n//! inner\n// SAFETY: upheld\n// nosemgrep: rule\n";
        assert_eq!(count_comments(source), 0);
    }

    #[test]
    fn counts_block_comments_by_line() {
        assert_eq!(count_comments("/* one\n two\n three */\nlet x = 1;\n"), 3);
    }

    #[test]
    fn exempts_doc_blocks() {
        assert_eq!(count_comments("/** doc */\n/*! inner */\n"), 0);
    }

    #[test]
    fn ignores_markers_inside_code_and_strings() {
        assert_eq!(count_comments("let url = \"https://example\";\n"), 0);
        assert_eq!(count_comments("let x = 1; // trailing\n"), 0);
    }
}
