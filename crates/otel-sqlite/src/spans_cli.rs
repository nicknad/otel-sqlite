//! `otel-sqlite spans` and `otel-sqlite trace`: read stored spans back with
//! filters and stable output, and inspect one trace chronologically.
//!
//! Both commands are read-only by construction: they open the database through
//! the storage crate's read-only reader, which never migrates, never writes and
//! never takes the writer's connection, so they can run against a live server.
//!
//! Exit codes: 0 success (including an empty result), 1 runtime failure,
//! 2 usage error.

use std::io::{self, BufWriter, ErrorKind, Write};
use std::path::PathBuf;

use anyhow::{Context, Result, bail};
use otel_sqlite_storage::DEFAULT_DB_FILENAME;
use otel_sqlite_storage::query::{
    AttributeFilter, DEFAULT_LIMIT, MAX_LIMIT, SortOrder, SpanQuery, SpanReader, SpanRow,
};

use crate::query_cli::{
    Format, format_rfc3339, format_table_time, one_line, parse_attribute, parse_filter_time,
    parse_format, parse_order, parse_trace_id, set_once, truncate, value,
};

#[derive(Debug)]
pub struct SpansArgs {
    pub db: PathBuf,
    pub since: Option<i64>,
    pub until: Option<i64>,
    pub services: Vec<String>,
    pub trace_id: Option<[u8; 16]>,
    pub span_id: Option<[u8; 8]>,
    pub name: Option<String>,
    pub status_code: Option<u8>,
    pub attributes: Vec<AttributeFilter>,
    pub limit: usize,
    pub offset: usize,
    pub order: SortOrder,
    pub format: Format,
    pub no_header: bool,
    pub help: bool,
}

#[derive(Debug)]
pub struct TraceArgs {
    pub db: PathBuf,
    pub trace_id: Option<[u8; 16]>,
    pub format: Format,
    pub no_header: bool,
    pub help: bool,
}

pub fn print_spans_usage() {
    println!(
        "otel-sqlite spans - read stored spans back (read-only)

Usage:
  otel-sqlite spans [OPTIONS]

Filters (all optional; filters combine with AND):
  --db PATH              database file (default: {DEFAULT_DB_FILENAME})
  --since TIME           inclusive lower bound on start time: RFC 3339 or a span such as 15m
  --until TIME           exclusive upper bound on start time, same forms as --since
  --service NAME         service name; repeat to widen the set
  --trace-id HEX         32 hex characters (16-byte trace id)
  --span-id HEX          16 hex characters (8-byte span id)
  --name NAME            exact span name
  --status STATE         error | ok | unset, or 0..=2 status code
  --attr KEY=VALUE       attribute equality; --attr KEY matches any value; repeatable

Paging and output:
  --limit N              rows per page, 1..={MAX_LIMIT} (default: {DEFAULT_LIMIT})
  --offset N             rows to skip before the first page (default: 0)
  --order asc|desc       chronological order (default: desc, newest first)
  --format table|json|ndjson   output format (default: table)
  --no-header            suppress the table header
  -h, --help             print this help

Full-text search (--match) is logs-only and is not supported for spans.

Examples:
  otel-sqlite spans --db otel-logs.db --service checkout --status error
  otel-sqlite spans --trace-id 0123456789abcdef0123456789abcdef --format json
  otel-sqlite spans --attr http.status=500 --since 15m --order asc"
    );
}

pub fn print_trace_usage() {
    println!(
        "otel-sqlite trace - list one trace's spans in chronological order (read-only)

Usage:
  otel-sqlite trace <trace-id> [OPTIONS]

Arguments:
  <trace-id>             32 hex characters (16-byte trace id)

Options:
  --db PATH              database file (default: {DEFAULT_DB_FILENAME})
  --format table|json|ndjson   output format (default: table)
  --no-header            suppress the table header
  -h, --help             print this help

Examples:
  otel-sqlite trace --db otel-logs.db 0123456789abcdef0123456789abcdef
  otel-sqlite trace 0123456789abcdef0123456789abcdef --format json"
    );
}

pub fn parse_spans_args(args: &[String]) -> Result<SpansArgs> {
    let mut db: Option<PathBuf> = None;
    let mut since: Option<i64> = None;
    let mut until: Option<i64> = None;
    let mut services: Vec<String> = Vec::new();
    let mut trace_id: Option<[u8; 16]> = None;
    let mut span_id: Option<[u8; 8]> = None;
    let mut name: Option<String> = None;
    let mut status_code: Option<u8> = None;
    let mut attributes: Vec<AttributeFilter> = Vec::new();
    let mut limit: Option<usize> = None;
    let mut offset: Option<usize> = None;
    let mut order: Option<SortOrder> = None;
    let mut format: Option<Format> = None;
    let mut no_header = false;
    let mut help = false;

    let mut iter = args.iter().cloned();
    while let Some(flag) = iter.next() {
        let flag = flag.as_str();
        match flag {
            "-h" | "--help" => help = true,
            "--no-header" => {
                if no_header {
                    bail!("flag --no-header was given more than once");
                }
                no_header = true;
            }
            "--db" => set_once(&mut db, PathBuf::from(value(flag, &mut iter)?), "--db")?,
            "--since" => {
                let raw = value(flag, &mut iter)?;
                set_once(&mut since, parse_filter_time(&raw, "--since")?, "--since")?;
            }
            "--until" => {
                let raw = value(flag, &mut iter)?;
                set_once(&mut until, parse_filter_time(&raw, "--until")?, "--until")?;
            }
            "--service" => services.push(value(flag, &mut iter)?),
            "--trace-id" => {
                let raw = value(flag, &mut iter)?;
                set_once(&mut trace_id, parse_trace_id(&raw)?, "--trace-id")?;
            }
            "--span-id" => {
                let raw = value(flag, &mut iter)?;
                set_once(&mut span_id, parse_span_id(&raw)?, "--span-id")?;
            }
            "--name" => {
                let raw = value(flag, &mut iter)?;
                if raw.is_empty() {
                    bail!("--name requires a non-empty span name");
                }
                set_once(&mut name, raw, "--name")?;
            }
            "--status" => {
                let raw = value(flag, &mut iter)?;
                set_once(&mut status_code, parse_status(&raw)?, "--status")?;
            }
            "--attr" => attributes.push(parse_attribute(&value(flag, &mut iter)?)?),
            "--match" => {
                bail!("--match is not supported for spans: full-text search covers log bodies only")
            }
            "--limit" => {
                let raw = value(flag, &mut iter)?;
                let parsed: usize = raw
                    .parse()
                    .with_context(|| format!("--limit must be a positive integer, got {raw}"))?;
                if parsed == 0 || parsed > MAX_LIMIT {
                    bail!("--limit must be in 1..={MAX_LIMIT}, got {parsed}");
                }
                set_once(&mut limit, parsed, "--limit")?;
            }
            "--offset" => {
                let raw = value(flag, &mut iter)?;
                let parsed: usize = raw.parse().with_context(|| {
                    format!("--offset must be a non-negative integer, got {raw}")
                })?;
                set_once(&mut offset, parsed, "--offset")?;
            }
            "--order" => {
                let raw = value(flag, &mut iter)?;
                set_once(&mut order, parse_order(&raw)?, "--order")?;
            }
            "--format" => {
                let raw = value(flag, &mut iter)?;
                set_once(&mut format, parse_format(&raw)?, "--format")?;
            }
            other => bail!(
                "unknown spans flag {other} (expected --db, --since, --until, --service, \
                 --trace-id, --span-id, --name, --status, --attr, --limit, --offset, --order, \
                 --format, --no-header, --help)"
            ),
        }
    }

    if let (Some(from), Some(to)) = (since, until)
        && from >= to
    {
        bail!("--since must be earlier than --until");
    }

    Ok(SpansArgs {
        db: db.unwrap_or_else(|| PathBuf::from(DEFAULT_DB_FILENAME)),
        since,
        until,
        services,
        trace_id,
        span_id,
        name,
        status_code,
        attributes,
        limit: limit.unwrap_or(DEFAULT_LIMIT),
        offset: offset.unwrap_or(0),
        order: order.unwrap_or_default(),
        format: format.unwrap_or(Format::Table),
        no_header,
        help,
    })
}

pub fn parse_trace_args(args: &[String]) -> Result<TraceArgs> {
    let mut db: Option<PathBuf> = None;
    let mut trace_id: Option<[u8; 16]> = None;
    let mut format: Option<Format> = None;
    let mut no_header = false;
    let mut help = false;
    let mut positional: Option<String> = None;

    let mut iter = args.iter().cloned();
    while let Some(flag) = iter.next() {
        let flag = flag.as_str();
        match flag {
            "-h" | "--help" => help = true,
            "--no-header" => {
                if no_header {
                    bail!("flag --no-header was given more than once");
                }
                no_header = true;
            }
            "--db" => set_once(&mut db, PathBuf::from(value(flag, &mut iter)?), "--db")?,
            "--format" => {
                let raw = value(flag, &mut iter)?;
                set_once(&mut format, parse_format(&raw)?, "--format")?;
            }
            other if other.starts_with("--") => {
                bail!("unknown trace flag {other} (expected --db, --format, --no-header, --help)")
            }
            other => {
                if positional.is_some() {
                    bail!("trace accepts exactly one trace id, got an extra argument `{other}`");
                }
                positional = Some(other.to_owned());
            }
        }
    }

    if positional.is_none() && !help {
        bail!("trace requires a trace id (32 hex characters)");
    }
    if let Some(raw) = positional {
        let raw = raw.as_str();
        trace_id = Some(
            parse_trace_id(raw).with_context(|| format!("invalid trace id `{}`", raw.trim()))?,
        );
    }

    Ok(TraceArgs {
        db: db.unwrap_or_else(|| PathBuf::from(DEFAULT_DB_FILENAME)),
        trace_id,
        format: format.unwrap_or(Format::Table),
        no_header,
        help,
    })
}

fn parse_span_id(raw: &str) -> Result<[u8; 8]> {
    let trimmed = raw.trim();
    let bytes = hex::decode(trimmed)
        .with_context(|| format!("--span-id must be 16 hex characters, got {trimmed}"))?;
    let bytes: [u8; 8] = bytes
        .as_slice()
        .try_into()
        .map_err(|_| anyhow::anyhow!("--span-id must be exactly 16 hex characters (8 bytes)"))?;
    Ok(bytes)
}

fn parse_status(raw: &str) -> Result<u8> {
    let trimmed = raw.trim();
    if let Ok(number) = trimmed.parse::<u8>() {
        if number <= 2 {
            return Ok(number);
        }
        bail!("--status code must be in 0..=2, got {number}");
    }
    match trimmed.to_ascii_lowercase().as_str() {
        "unset" | "unspecified" => Ok(0),
        "ok" => Ok(1),
        "error" => Ok(2),
        other => bail!("unknown span status {other} (expected error, ok, unset or 0..=2)"),
    }
}

fn status_label(code: u8) -> &'static str {
    match code {
        0 => "unset",
        1 => "ok",
        2 => "error",
        _ => "?",
    }
}

fn kind_label(kind: u8) -> &'static str {
    match kind {
        0 => "unspecified",
        1 => "internal",
        2 => "server",
        3 => "client",
        4 => "producer",
        5 => "consumer",
        _ => "?",
    }
}

fn format_duration(nanos: i64) -> String {
    let nanos = nanos.max(0);
    if nanos < 1_000 {
        format!("{nanos}ns")
    } else if nanos < 1_000_000 {
        format!("{:.2}us", nanos as f64 / 1_000.0)
    } else if nanos < 1_000_000_000 {
        format!("{:.2}ms", nanos as f64 / 1_000_000.0)
    } else {
        format!("{:.3}s", nanos as f64 / 1_000_000_000.0)
    }
}

fn build_query(args: &SpansArgs) -> SpanQuery {
    let mut query = SpanQuery::new()
        .limit(args.limit)
        .offset(args.offset)
        .order(args.order);
    if let Some(since) = args.since {
        query = query.since_ns(since);
    }
    if let Some(until) = args.until {
        query = query.until_ns(until);
    }
    if let Some(trace_id) = args.trace_id {
        query = query.trace_id(trace_id);
    }
    if let Some(span_id) = args.span_id {
        query = query.span_id(span_id);
    }
    if let Some(name) = &args.name {
        query = query.name(name.clone());
    }
    if let Some(status_code) = args.status_code {
        query = query.status_code(status_code);
    }
    for service in &args.services {
        query = query.service(service.clone());
    }
    for attribute in &args.attributes {
        query = query.attribute(attribute.clone());
    }
    query
}

pub fn run_spans(args: &SpansArgs) -> Result<()> {
    let reader =
        SpanReader::open(&args.db).with_context(|| format!("cannot read {}", args.db.display()))?;
    let rows = reader
        .run(&build_query(args))
        .with_context(|| format!("query against {} failed", args.db.display()))?;
    let stdout = io::stdout();
    let mut out = BufWriter::new(stdout.lock());
    match emit(&mut out, &rows, args.format, !args.no_header) {
        Ok(()) => {}
        Err(error) if error.kind() == ErrorKind::BrokenPipe => return Ok(()),
        Err(error) => return Err(error.into()),
    }
    out.flush()?;
    Ok(())
}

pub fn run_trace(args: &TraceArgs) -> Result<()> {
    let trace_id = args
        .trace_id
        .with_context(|| "trace requires a trace id (32 hex characters)")?;
    let reader =
        SpanReader::open(&args.db).with_context(|| format!("cannot read {}", args.db.display()))?;
    let stdout = io::stdout();
    let mut out = BufWriter::new(stdout.lock());
    let mut state = TraceEmitState::new(!args.no_header);
    let mut cursor = None;
    loop {
        let mut query = SpanQuery::new()
            .trace_id(trace_id)
            .order(SortOrder::OldestFirst)
            .limit(MAX_LIMIT);
        if let Some((start, id)) = cursor {
            query = query.after_cursor(start, id);
        }
        let page = reader
            .run(&query)
            .with_context(|| format!("query against {} failed", args.db.display()))?;
        if page.is_empty() {
            break;
        }
        match emit_trace_page(&mut state, &mut out, &page, args.format) {
            Ok(()) => {}
            Err(error) if error.kind() == ErrorKind::BrokenPipe => return Ok(()),
            Err(error) => return Err(error.into()),
        }
        let complete = page.len() < MAX_LIMIT;
        cursor = page.last().map(|last| (last.start_time_unix_nano, last.id));
        if complete {
            break;
        }
    }
    match finish_trace_emit(&state, &mut out, args.format) {
        Ok(()) => {}
        Err(error) if error.kind() == ErrorKind::BrokenPipe => return Ok(()),
        Err(error) => return Err(error.into()),
    }
    out.flush()?;
    Ok(())
}

struct TraceEmitState {
    header: bool,
    wrote_header: bool,
    wrote_any: bool,
    json_rows: usize,
}

impl TraceEmitState {
    fn new(header: bool) -> Self {
        Self {
            header,
            wrote_header: false,
            wrote_any: false,
            json_rows: 0,
        }
    }
}

fn emit_trace_page(
    state: &mut TraceEmitState,
    writer: &mut impl Write,
    rows: &[SpanRow],
    format: Format,
) -> io::Result<()> {
    match format {
        Format::Table => {
            if state.header && !state.wrote_header {
                write_table_header(writer)?;
                state.wrote_header = true;
            }
            write_table_rows(writer, rows)?;
        }
        Format::Json => {
            if !state.wrote_any {
                writeln!(writer, "[")?;
            }
            for row in rows {
                if state.json_rows > 0 {
                    writeln!(writer, ",")?;
                }
                serde_json::to_writer_pretty(&mut *writer, &row_json(row))
                    .map_err(io::Error::other)?;
                state.json_rows += 1;
            }
        }
        Format::Ndjson => {
            for row in rows {
                serde_json::to_writer(&mut *writer, &row_json(row)).map_err(io::Error::other)?;
                writeln!(writer)?;
            }
        }
    }
    state.wrote_any = true;
    Ok(())
}

fn finish_trace_emit(
    state: &TraceEmitState,
    writer: &mut impl Write,
    format: Format,
) -> io::Result<()> {
    match format {
        Format::Table => {
            if state.header && !state.wrote_any {
                writeln!(writer, "no matching spans")?;
            }
        }
        Format::Json => {
            if state.wrote_any {
                writeln!(writer, "\n]")?;
            } else {
                writeln!(writer, "[]")?;
            }
        }
        Format::Ndjson => {}
    }
    Ok(())
}

fn emit(writer: &mut impl Write, rows: &[SpanRow], format: Format, header: bool) -> io::Result<()> {
    match format {
        Format::Table => write_table(writer, rows, header),
        Format::Json => {
            let values: Vec<serde_json::Value> = rows.iter().map(row_json).collect();
            serde_json::to_writer_pretty(&mut *writer, &values).map_err(io::Error::other)?;
            writeln!(writer)
        }
        Format::Ndjson => {
            for row in rows {
                serde_json::to_writer(&mut *writer, &row_json(row)).map_err(io::Error::other)?;
                writeln!(writer)?;
            }
            Ok(())
        }
    }
}

fn row_json(row: &SpanRow) -> serde_json::Value {
    let Ok(mut value) = serde_json::to_value(row) else {
        return serde_json::Value::Null;
    };
    if let serde_json::Value::Object(map) = &mut value {
        map.insert(
            "start_time".to_owned(),
            serde_json::Value::String(format_rfc3339(row.start_time_unix_nano)),
        );
        map.insert(
            "end_time".to_owned(),
            serde_json::Value::String(format_rfc3339(row.end_time_unix_nano)),
        );
    }
    value
}

fn write_table(writer: &mut impl Write, rows: &[SpanRow], header: bool) -> io::Result<()> {
    if rows.is_empty() {
        if header {
            writeln!(writer, "no matching spans")?;
        }
        return Ok(());
    }
    if header {
        write_table_header(writer)?;
    }
    write_table_rows(writer, rows)
}

fn write_table_header(writer: &mut impl Write) -> io::Result<()> {
    writeln!(
        writer,
        "{:<23}  {:<10}  {:<32}  {:<16}  {:<16}  {:<20}  {:<5}  {:<10}  NAME",
        "TIME (UTC)", "DURATION", "TRACE", "SPAN", "PARENT", "SERVICE", "STATUS", "KIND"
    )
}

fn write_table_rows(writer: &mut impl Write, rows: &[SpanRow]) -> io::Result<()> {
    for row in rows {
        writeln!(
            writer,
            "{}  {:<10}  {:<32}  {:<16}  {:<16}  {:<20}  {:<5}  {:<10}  {}",
            format_table_time(row.start_time_unix_nano),
            format_duration(
                row.end_time_unix_nano
                    .saturating_sub(row.start_time_unix_nano)
            ),
            row.trace_id.as_deref().unwrap_or("-"),
            row.span_id.as_deref().unwrap_or("-"),
            row.parent_span_id.as_deref().unwrap_or("-"),
            truncate(&row.service_name, 20),
            status_label(row.status_code),
            kind_label(row.kind),
            one_line(row.name.as_deref().unwrap_or(""), 120)
        )?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]

    use super::*;

    fn args(values: &[&str]) -> Vec<String> {
        values.iter().map(|value| (*value).to_owned()).collect()
    }

    #[test]
    fn parsing_collects_spans_filters_and_output_options() {
        let parsed = parse_spans_args(&args(&[
            "--service",
            "checkout",
            "--service",
            "gateway",
            "--trace-id",
            "0123456789abcdef0123456789abcdef",
            "--span-id",
            "0123456789abcdef",
            "--name",
            "GET /orders",
            "--status",
            "error",
            "--attr",
            "http.status=500",
            "--attr",
            "retry",
            "--limit",
            "5",
            "--offset",
            "2",
            "--order",
            "asc",
            "--format",
            "ndjson",
            "--no-header",
        ]))
        .unwrap();
        assert_eq!(parsed.services, vec!["checkout", "gateway"]);
        assert_eq!(
            parsed.trace_id,
            Some(
                [0x01, 0x23, 0x45, 0x67, 0x89, 0xab, 0xcd, 0xef]
                    .repeat(2)
                    .try_into()
                    .unwrap()
            )
        );
        assert_eq!(
            parsed.span_id,
            Some([0x01, 0x23, 0x45, 0x67, 0x89, 0xab, 0xcd, 0xef])
        );
        assert_eq!(parsed.name.as_deref(), Some("GET /orders"));
        assert_eq!(parsed.status_code, Some(2));
        assert_eq!(parsed.attributes.len(), 2);
        assert_eq!(parsed.limit, 5);
        assert_eq!(parsed.offset, 2);
        assert_eq!(parsed.order, SortOrder::OldestFirst);
        assert_eq!(parsed.format, Format::Ndjson);
        assert!(parsed.no_header);
    }

    #[test]
    fn spans_parsing_rejects_bad_values_and_full_text_search() {
        assert!(parse_spans_args(&args(&["--span-id", "abcd"])).is_err());
        assert!(parse_spans_args(&args(&["--status", "sideways"])).is_err());
        assert!(parse_spans_args(&args(&["--status", "3"])).is_err());
        assert!(parse_spans_args(&args(&["--limit", "0"])).is_err());
        assert!(parse_spans_args(&args(&["--name", ""])).is_err());
        assert!(parse_spans_args(&args(&["--name", "a", "--name", "b"])).is_err());
        assert!(parse_spans_args(&args(&["--match", "timeout"])).is_err());
        assert!(parse_spans_args(&args(&["--follow"])).is_err());
        assert!(
            parse_spans_args(&args(&["--since", "2026-11-21", "--until", "2026-11-20"])).is_err()
        );
    }

    #[test]
    fn trace_parsing_requires_one_valid_trace_id() {
        let parsed = parse_trace_args(&args(&[
            "0123456789abcdef0123456789abcdef",
            "--format",
            "json",
            "--db",
            "x.db",
        ]))
        .unwrap();
        assert!(parsed.trace_id.is_some());
        assert_eq!(parsed.format, Format::Json);
        assert_eq!(parsed.db, PathBuf::from("x.db"));

        assert!(parse_trace_args(&[]).is_err());
        assert!(parse_trace_args(&args(&["abcd"])).is_err());
        assert!(
            parse_trace_args(&args(&[
                "0123456789abcdef0123456789abcdef",
                "ffffffffffffffffffffffffffffffff"
            ]))
            .is_err()
        );
        assert!(parse_trace_args(&args(&["--nope"])).is_err());
        let help = parse_trace_args(&args(&["--help"])).unwrap();
        assert!(help.help);
    }

    #[test]
    fn status_labels_and_durations_are_human_readable() {
        assert_eq!(parse_status("ERROR").unwrap(), 2);
        assert_eq!(parse_status("unset").unwrap(), 0);
        assert_eq!(parse_status("1").unwrap(), 1);
        assert_eq!(status_label(2), "error");
        assert_eq!(kind_label(2), "server");
        assert_eq!(format_duration(500), "500ns");
        assert_eq!(format_duration(1_500), "1.50us");
        assert_eq!(format_duration(1_500_000), "1.50ms");
        assert_eq!(format_duration(1_500_000_000), "1.500s");
        assert_eq!(format_duration(-5), "0ns");
    }
}
