//! otel-sqlite query: read stored logs back with filters and stable output.
//!
//! The command is read-only by construction: it opens the database through
//! the storage crate's read-only reader, which never migrates, never writes
//! and never takes the writer's connection. It can therefore run against a
//! live server.
//!
//! Examples:
//!
//!     otel-sqlite query --db otel-logs.db --since 15m --severity-min WARN
//!     otel-sqlite query --db otel-logs.db --service checkout --attr http.status=500
//!     otel-sqlite query --db otel-logs.db --match "timeout" --format ndjson --follow
//!
//! Exit codes: 0 success (including an empty result), 1 runtime failure,
//! 2 usage error.

use std::io::{self, BufWriter, ErrorKind, Write};
use std::path::PathBuf;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result, bail};
use otel_sqlite_core::model::Severity;
use otel_sqlite_storage::DEFAULT_DB_FILENAME;
use otel_sqlite_storage::SearchStatus;
use otel_sqlite_storage::query::{
    AttributeFilter, DEFAULT_LIMIT, LogQuery, LogReader, LogRow, MAX_LIMIT, SortOrder,
};

use crate::config::duration::RawDuration;

/// How records are rendered.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Format {
    /// Human-readable one-line table (the default).
    Table,
    /// One JSON array, pretty-printed.
    Json,
    /// One JSON object per line, flushed per page (the streaming format).
    Ndjson,
}

#[derive(Debug)]
pub struct QueryArgs {
    pub db: PathBuf,
    pub since: Option<i64>,
    pub until: Option<i64>,
    pub services: Vec<String>,
    pub severity_min: Option<u8>,
    pub trace_id: Option<[u8; 16]>,
    pub span_id: Option<[u8; 8]>,
    pub attributes: Vec<AttributeFilter>,
    pub text: Option<String>,
    pub limit: usize,
    pub offset: usize,
    pub order: SortOrder,
    pub format: Format,
    pub follow: bool,
    pub no_header: bool,
    pub help: bool,
}

pub fn print_usage() {
    println!(
        "otel-sqlite query - read stored log records back (read-only)

Usage:
  otel-sqlite query [OPTIONS]

Filters (all optional; filters combine with AND):
  --db PATH              database file (default: {DEFAULT_DB_FILENAME})
  --since TIME           inclusive lower bound: RFC 3339 or a span such as 15m, 2h, 7d
  --until TIME           exclusive upper bound, same forms as --since
  --service NAME         service name; repeat to widen the set
  --severity-min LEVEL   trace | debug | info | warn | error | fatal, or 0..=24
  --trace-id HEX         32 hex characters (16-byte trace id)
  --span-id HEX          16 hex characters (8-byte span id); combine with
                         --trace-id to pinpoint one span
  --attr KEY=VALUE       attribute equality; --attr KEY matches any value; repeatable
  --match TEXT           full-text search over the body (requires the search index)

Paging and output:
  --limit N              rows per page, 1..={MAX_LIMIT} (default: {DEFAULT_LIMIT})
  --offset N             rows to skip before the first page (default: 0)
  --order asc|desc       chronological order (default: desc, newest first)
  --format table|json|ndjson   output format (default: table)
  --follow               keep polling for new records (streams NDJSON or table)
  --no-header            suppress the table header
  -h, --help             print this help

Examples:
  otel-sqlite query --db otel-logs.db --since 15m
  otel-sqlite query --service checkout --severity-min error --limit 20
  otel-sqlite query --match \"connection refused\" --format ndjson --follow
  otel-sqlite query --attr http.status=500 --order asc --offset 100
  otel-sqlite query --trace-id 11111111111111111111111111111111 --span-id 0101010101010101"
    );
}

/// Parses query arguments. Repeatable flags accumulate; single-value flags
/// may be given at most once.
pub fn parse_args(args: &[String]) -> Result<QueryArgs> {
    let mut db: Option<PathBuf> = None;
    let mut since: Option<i64> = None;
    let mut until: Option<i64> = None;
    let mut services: Vec<String> = Vec::new();
    let mut severity_min: Option<u8> = None;
    let mut trace_id: Option<[u8; 16]> = None;
    let mut span_id: Option<[u8; 8]> = None;
    let mut attributes: Vec<AttributeFilter> = Vec::new();
    let mut text: Option<String> = None;
    let mut limit: Option<usize> = None;
    let mut offset: Option<usize> = None;
    let mut order: Option<SortOrder> = None;
    let mut format: Option<Format> = None;
    let mut follow = false;
    let mut no_header = false;
    let mut help = false;

    let mut iter = args.iter().cloned();
    while let Some(flag) = iter.next() {
        let flag = flag.as_str();
        match flag {
            "-h" | "--help" => help = true,
            "--follow" => {
                if follow {
                    bail!("flag --follow was given more than once");
                }
                follow = true;
            }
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
            "--severity-min" => {
                let raw = value(flag, &mut iter)?;
                set_once(&mut severity_min, parse_severity(&raw)?, "--severity-min")?;
            }
            "--trace-id" => {
                let raw = value(flag, &mut iter)?;
                set_once(&mut trace_id, parse_trace_id(&raw)?, "--trace-id")?;
            }
            "--span-id" => {
                let raw = value(flag, &mut iter)?;
                set_once(&mut span_id, parse_span_id(&raw)?, "--span-id")?;
            }
            "--attr" => attributes.push(parse_attribute(&value(flag, &mut iter)?)?),
            "--match" => {
                let raw = value(flag, &mut iter)?;
                if raw.trim().is_empty() {
                    bail!("--match requires a non-empty search query");
                }
                set_once(&mut text, raw, "--match")?;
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
                "unknown query flag {other} (expected --db, --since, --until, --service, \
                 --severity-min, --trace-id, --span-id, --attr, --match, --limit, --offset, \
                 --order, --format, --follow, --no-header, --help)"
            ),
        }
    }

    if follow && matches!(format, Some(Format::Json)) {
        bail!("--follow streams records; use --format ndjson (or table) instead of json");
    }
    if let (Some(from), Some(to)) = (since, until)
        && from >= to
    {
        bail!("--since must be earlier than --until");
    }

    Ok(QueryArgs {
        db: db.unwrap_or_else(|| PathBuf::from(DEFAULT_DB_FILENAME)),
        since,
        until,
        services,
        severity_min,
        trace_id,
        span_id,
        attributes,
        text,
        limit: limit.unwrap_or(DEFAULT_LIMIT),
        offset: offset.unwrap_or(0),
        order: order.unwrap_or_default(),
        format: format.unwrap_or(Format::Table),
        follow,
        no_header,
        help,
    })
}

/// Runs the query and writes the result pages to stdout. Broken pipes are a
/// normal way for a pager or head to stop a stream, so they exit cleanly.
pub fn run(args: &QueryArgs) -> Result<()> {
    let reader =
        LogReader::open(&args.db).with_context(|| format!("cannot read {}", args.db.display()))?;

    if let Some(status) = reader.search_status()?
        && args.text.is_some()
        && status.status == SearchStatus::Rebuilding
    {
        eprintln!(
            "warning: the search index is still rebuilding (indexed through id {}); \
             --match results may be incomplete",
            status.indexed_through
        );
    }

    let base = build_query(args);
    let stdout = io::stdout();
    let mut out = BufWriter::new(stdout.lock());
    let mut header = !args.no_header;
    let mut last_id: Option<i64> = None;
    let mut first_page = true;

    loop {
        let query = if first_page {
            base.clone()
        } else {
            base.clone()
                .offset(0)
                .order(SortOrder::OldestFirst)
                .after_id(last_id.unwrap_or(i64::MAX))
        };
        let rows = reader
            .run(&query)
            .with_context(|| format!("query against {} failed", args.db.display()))?;
        let caught_up = rows.len() < args.limit;

        match emit(&mut out, &rows, args.format, header) {
            Ok(()) => {}
            Err(error) if error.kind() == ErrorKind::BrokenPipe => return Ok(()),
            Err(error) => return Err(error.into()),
        }
        if !rows.is_empty() {
            header = false;
            out.flush()?;
            let page_max = rows.iter().map(|row| row.id).max().unwrap_or_default();
            last_id = Some(last_id.map_or(page_max, |current| current.max(page_max)));
        }

        if !args.follow {
            return Ok(());
        }
        first_page = false;
        if caught_up {
            std::thread::sleep(Duration::from_millis(200));
        }
    }
}

fn build_query(args: &QueryArgs) -> LogQuery {
    let mut query = LogQuery::new()
        .limit(args.limit)
        .offset(args.offset)
        .order(args.order);
    if let Some(since) = args.since {
        query = query.since_ns(since);
    }
    if let Some(until) = args.until {
        query = query.until_ns(until);
    }
    if let Some(severity) = args.severity_min {
        query = query.severity_min(severity);
    }
    if let Some(trace_id) = args.trace_id {
        query = query.trace_id(trace_id);
    }
    if let Some(span_id) = args.span_id {
        query = query.span_id(span_id);
    }
    for service in &args.services {
        query = query.service(service.clone());
    }
    for attribute in &args.attributes {
        query = query.attribute(attribute.clone());
    }
    if let Some(text) = &args.text {
        query = query.text(text.clone());
    }
    query
}

fn emit(writer: &mut impl Write, rows: &[LogRow], format: Format, header: bool) -> io::Result<()> {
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

/// Adds the human-readable timestamps to the stored nanosecond fields, so a
/// JSON consumer does not have to reimplement the calendar conversion.
fn row_json(row: &LogRow) -> serde_json::Value {
    let Ok(mut value) = serde_json::to_value(row) else {
        return serde_json::Value::Null;
    };
    if let serde_json::Value::Object(map) = &mut value {
        map.insert(
            "timestamp".to_owned(),
            serde_json::Value::String(format_rfc3339(row.timestamp_ns)),
        );
        map.insert(
            "observed_timestamp".to_owned(),
            serde_json::Value::String(format_rfc3339(row.observed_timestamp_ns)),
        );
    }
    value
}

fn write_table(writer: &mut impl Write, rows: &[LogRow], header: bool) -> io::Result<()> {
    if rows.is_empty() {
        if header {
            writeln!(writer, "no matching log records")?;
        }
        return Ok(());
    }
    if header {
        writeln!(
            writer,
            "{:<23}  {:<5}  {:<20}  BODY",
            "TIME (UTC)", "SEV", "SERVICE"
        )?;
    }
    for row in rows {
        let severity = Severity::from_u8(row.severity_number)
            .filter(|severity| *severity != Severity::Unspecified)
            .map_or("?", Severity::as_str);
        writeln!(
            writer,
            "{}  {:<5}  {:<20}  {}",
            format_table_time(row.timestamp_ns),
            severity,
            truncate(&row.service_name, 20),
            one_line(row.body.as_deref().unwrap_or(""), 160)
        )?;
    }
    Ok(())
}

/// A table row's timestamp: UTC, millisecond precision, fixed width.
pub(crate) fn format_table_time(ns: i64) -> String {
    let parts = civil_parts(ns);
    format!(
        "{:04}-{:02}-{:02} {:02}:{:02}:{:02}.{:03}",
        parts.year,
        parts.month,
        parts.day,
        parts.hour,
        parts.minute,
        parts.second,
        parts.nanos / 1_000_000
    )
}

/// Collapses control characters to spaces and clips the result.
pub(crate) fn one_line(text: &str, max_chars: usize) -> String {
    let flat: String = text
        .chars()
        .map(|character| {
            if character.is_control() {
                ' '
            } else {
                character
            }
        })
        .collect();
    if flat.chars().count() <= max_chars {
        flat
    } else {
        let mut clipped: String = flat.chars().take(max_chars).collect();
        clipped.push_str("...");
        clipped
    }
}

pub(crate) fn truncate(text: &str, max_chars: usize) -> String {
    if text.chars().count() <= max_chars {
        text.to_owned()
    } else {
        text.chars().take(max_chars).collect()
    }
}

#[derive(Debug, Clone, Copy)]
struct CivilParts {
    year: i64,
    month: u32,
    day: u32,
    hour: u32,
    minute: u32,
    second: u32,
    nanos: i64,
}

/// Splits Unix nanoseconds into UTC calendar parts. Uses floor division so
/// pre-epoch timestamps keep a positive fractional part.
fn civil_parts(ns: i64) -> CivilParts {
    let seconds = ns.div_euclid(1_000_000_000);
    let nanos = ns.rem_euclid(1_000_000_000);
    let days = seconds.div_euclid(86_400);
    let second_of_day = seconds.rem_euclid(86_400);
    let (year, month, day) = civil_from_days(days);
    CivilParts {
        year,
        month,
        day,
        hour: (second_of_day / 3_600) as u32,
        minute: ((second_of_day % 3_600) / 60) as u32,
        second: (second_of_day % 60) as u32,
        nanos,
    }
}

/// Formats Unix nanoseconds as RFC 3339 in UTC, trimming trailing zeroes in
/// the fractional part.
pub(crate) fn format_rfc3339(ns: i64) -> String {
    let parts = civil_parts(ns);
    if parts.nanos == 0 {
        return format!(
            "{:04}-{:02}-{:02}T{:02}:{:02}:{:02}Z",
            parts.year, parts.month, parts.day, parts.hour, parts.minute, parts.second
        );
    }
    let fraction = format!("{:09}", parts.nanos);
    let fraction = fraction.trim_end_matches('0');
    format!(
        "{:04}-{:02}-{:02}T{:02}:{:02}:{:02}.{}Z",
        parts.year, parts.month, parts.day, parts.hour, parts.minute, parts.second, fraction
    )
}

pub(crate) fn value(flag: &str, iter: &mut impl Iterator<Item = String>) -> Result<String> {
    match iter.next() {
        Some(value) if !value.starts_with("--") => Ok(value),
        Some(value) => bail!("flag {flag} needs a value, got {value}"),
        None => bail!("flag {flag} needs a value"),
    }
}

pub(crate) fn set_once<T>(slot: &mut Option<T>, value: T, flag: &str) -> Result<()> {
    if slot.is_some() {
        bail!("flag {flag} was given more than once");
    }
    *slot = Some(value);
    Ok(())
}

pub(crate) fn parse_order(raw: &str) -> Result<SortOrder> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "asc" | "oldest" | "oldest-first" => Ok(SortOrder::OldestFirst),
        "desc" | "newest" | "newest-first" => Ok(SortOrder::NewestFirst),
        other => bail!("--order must be asc or desc, got {other}"),
    }
}

pub(crate) fn parse_format(raw: &str) -> Result<Format> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "table" => Ok(Format::Table),
        "json" => Ok(Format::Json),
        "ndjson" | "jsonl" => Ok(Format::Ndjson),
        other => bail!("--format must be table, json or ndjson, got {other}"),
    }
}

fn parse_severity(raw: &str) -> Result<u8> {
    let trimmed = raw.trim();
    if let Ok(number) = trimmed.parse::<u8>() {
        if number <= 24 {
            return Ok(number);
        }
        bail!("severity number must be in 0..=24, got {number}");
    }
    let severity = match trimmed.to_ascii_uppercase().as_str() {
        "TRACE" => Severity::Trace,
        "DEBUG" => Severity::Debug,
        "INFO" => Severity::Info,
        "WARN" | "WARNING" => Severity::Warn,
        "ERROR" => Severity::Error,
        "FATAL" | "CRITICAL" => Severity::Fatal,
        _ => bail!("unknown severity {trimmed} (trace, debug, info, warn, error, fatal or 0..=24)"),
    };
    Ok(severity as u8)
}

pub(crate) fn parse_span_id(raw: &str) -> Result<[u8; 8]> {
    let trimmed = raw.trim();
    let bytes = hex::decode(trimmed)
        .with_context(|| format!("--span-id must be 16 hex characters, got {trimmed}"))?;
    let bytes: [u8; 8] = bytes
        .as_slice()
        .try_into()
        .map_err(|_| anyhow::anyhow!("--span-id must be exactly 16 hex characters (8 bytes)"))?;
    Ok(bytes)
}

pub(crate) fn parse_trace_id(raw: &str) -> Result<[u8; 16]> {
    let trimmed = raw.trim();
    let bytes = hex::decode(trimmed)
        .with_context(|| format!("--trace-id must be 32 hex characters, got {trimmed}"))?;
    let bytes: [u8; 16] = bytes
        .as_slice()
        .try_into()
        .map_err(|_| anyhow::anyhow!("--trace-id must be exactly 32 hex characters (16 bytes)"))?;
    Ok(bytes)
}

pub(crate) fn parse_attribute(raw: &str) -> Result<AttributeFilter> {
    if let Some((key, value)) = raw.split_once('=') {
        if key.is_empty() {
            bail!("--attr requires a key before '='");
        }
        Ok(AttributeFilter::equals(key, value))
    } else {
        if raw.is_empty() {
            bail!("--attr requires a key");
        }
        Ok(AttributeFilter::exists(raw))
    }
}

/// Accepts an RFC 3339 timestamp or a span relative to now (15m, 2h, 7d).
pub(crate) fn parse_filter_time(raw: &str, flag: &str) -> Result<i64> {
    let trimmed = raw.trim();
    if looks_like_timestamp(trimmed) {
        return parse_rfc3339(trimmed)
            .with_context(|| format!("{flag} is not a valid RFC 3339 timestamp"));
    }
    match RawDuration::parse(trimmed) {
        Ok(RawDuration::Enabled(span)) => {
            let now = now_ns()?;
            let span_ns = i64::try_from(span.as_nanos()).unwrap_or(i64::MAX);
            Ok(now.saturating_sub(span_ns))
        }
        Ok(RawDuration::Disabled) | Err(_) => bail!(
            "{flag} must be an RFC 3339 timestamp or a relative span such as 15m, 2h, 7d; got {raw}"
        ),
    }
}

fn looks_like_timestamp(text: &str) -> bool {
    text.len() >= 10 && text.as_bytes().get(4) == Some(&b'-')
}

fn now_ns() -> Result<i64> {
    let elapsed = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .context("the system clock is before the Unix epoch")?;
    i64::try_from(elapsed.as_nanos()).context("the system clock is out of range")
}

/// Parses RFC 3339 into Unix nanoseconds. A bare date means midnight UTC; a
/// missing zone means UTC. Fractional seconds accept up to nine digits.
fn parse_rfc3339(text: &str) -> Result<i64> {
    let text = text.trim();
    if text.eq_ignore_ascii_case("now") {
        return now_ns();
    }
    let (date, rest) = if looks_like_timestamp(text) && text.len() == 10 {
        (text, "00:00:00")
    } else {
        text.split_once(['T', ' '])
            .with_context(|| format!("{text} is not an RFC 3339 timestamp"))?
    };
    let (year, month, day) = parse_date(date)?;
    let (time, offset_seconds) = split_offset(rest)?;
    let (hour, minute, (second, nanos)) = parse_time(time)?;
    let days = days_from_civil(year, month, day);
    let seconds =
        days * 86_400 + i64::from(hour) * 3_600 + i64::from(minute) * 60 + i64::from(second)
            - offset_seconds;
    Ok(seconds * 1_000_000_000 + nanos)
}

fn parse_date(date: &str) -> Result<(i64, u32, u32)> {
    let mut parts = date.split('-');
    let year: i64 = parts
        .next()
        .context("missing year")?
        .parse()
        .with_context(|| format!("{date} has a non-numeric year"))?;
    let month: u32 = parts
        .next()
        .context("missing month")?
        .parse()
        .with_context(|| format!("{date} has a non-numeric month"))?;
    let day: u32 = parts
        .next()
        .context("missing day")?
        .parse()
        .with_context(|| format!("{date} has a non-numeric day"))?;
    if parts.next().is_some() {
        bail!("{date} is not a YYYY-MM-DD date");
    }
    if !(1..=12).contains(&month) {
        bail!("{date} has month {month}; expected 1..=12");
    }
    let last_day = days_in_month(year, month);
    if !(1..=last_day).contains(&day) {
        bail!("{date} has day {day}; expected 1..={last_day}");
    }
    Ok((year, month, day))
}

fn split_offset(rest: &str) -> Result<(&str, i64)> {
    let rest = rest.trim();
    if let Some(stripped) = rest.strip_suffix('Z').or_else(|| rest.strip_suffix('z')) {
        return Ok((stripped, 0));
    }
    if let Some(index) = rest.rfind(['+', '-']) {
        let (time, offset) = rest.split_at(index);
        let sign = if offset.starts_with('-') { -1 } else { 1 };
        let body = &offset[1..];
        let (hours, minutes) = match body.split_once(':') {
            Some((hours, minutes)) => (hours, minutes),
            None if body.len() == 4 => (&body[..2], &body[2..]),
            None => bail!("timezone offset {offset} is not +HH:MM"),
        };
        let hours: i64 = hours
            .parse()
            .with_context(|| format!("timezone offset {offset} has a non-numeric hour"))?;
        let minutes: i64 = minutes
            .parse()
            .with_context(|| format!("timezone offset {offset} has a non-numeric minute"))?;
        if hours > 23 || minutes > 59 {
            bail!("timezone offset {offset} is out of range");
        }
        return Ok((time, sign * (hours * 3_600 + minutes * 60)));
    }
    Ok((rest, 0))
}

fn parse_time(time: &str) -> Result<(u32, u32, (u32, i64))> {
    let mut fields = time.split(':');
    let hour: u32 = fields
        .next()
        .context("missing hour")?
        .parse()
        .with_context(|| format!("{time} has a non-numeric hour"))?;
    let minute: u32 = fields
        .next()
        .context("missing minute")?
        .parse()
        .with_context(|| format!("{time} has a non-numeric minute"))?;
    let seconds_field = fields
        .next()
        .with_context(|| format!("{time} is not HH:MM:SS"))?;
    if fields.next().is_some() {
        bail!("{time} is not HH:MM:SS");
    }
    let (seconds, fraction) = match seconds_field.split_once('.') {
        Some((seconds, fraction)) => (seconds, Some(fraction)),
        None => (seconds_field, None),
    };
    let second: u32 = seconds
        .parse()
        .with_context(|| format!("{time} has a non-numeric second"))?;
    if hour > 23 || minute > 59 || second > 59 {
        bail!("{time} is outside 00:00:00..=23:59:59");
    }
    let nanos = match fraction {
        None | Some("") => 0,
        Some(fraction) => {
            if fraction.len() > 9 || !fraction.bytes().all(|byte| byte.is_ascii_digit()) {
                bail!("{time} has a fraction that is not 1..=9 digits");
            }
            let value: i64 = fraction
                .parse()
                .with_context(|| format!("{time} has a non-numeric fraction"))?;
            value * 10_i64.pow(9 - u32::try_from(fraction.len()).unwrap_or(9))
        }
    };
    Ok((hour, minute, (second, nanos)))
}

fn is_leap_year(year: i64) -> bool {
    (year % 4 == 0 && year % 100 != 0) || year % 400 == 0
}

fn days_in_month(year: i64, month: u32) -> u32 {
    match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 if is_leap_year(year) => 29,
        2 => 28,
        _ => 0,
    }
}

/// Days since 1970-01-01 for a proleptic Gregorian date (Howard Hinnant's
/// days_from_civil algorithm).
fn days_from_civil(year: i64, month: u32, day: u32) -> i64 {
    let year = if month <= 2 { year - 1 } else { year };
    let era = if year >= 0 { year } else { year - 399 } / 400;
    let year_of_era = (year - era * 400) as u64;
    let month_prime = if month > 2 { month - 3 } else { month + 9 } as u64;
    let day_of_year = (153 * month_prime + 2) / 5 + u64::from(day) - 1;
    let day_of_era = year_of_era * 365 + year_of_era / 4 - year_of_era / 100 + day_of_year;
    era * 146_097 + day_of_era as i64 - 719_468
}

/// The inverse of days_from_civil.
fn civil_from_days(days: i64) -> (i64, u32, u32) {
    let days = days + 719_468;
    let era = if days >= 0 { days } else { days - 146_096 } / 146_097;
    let day_of_era = (days - era * 146_097) as u64;
    let year_of_era =
        (day_of_era - day_of_era / 1_460 + day_of_era / 36_524 - day_of_era / 146_096) / 365;
    let year = year_of_era as i64 + era * 400;
    let day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
    let month_prime = (5 * day_of_year + 2) / 153;
    let day = (day_of_year - (153 * month_prime + 2) / 5 + 1) as u32;
    let month = if month_prime < 10 {
        month_prime + 3
    } else {
        month_prime - 9
    } as u32;
    (if month <= 2 { year + 1 } else { year }, month, day)
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]

    use super::*;

    fn args(values: &[&str]) -> Vec<String> {
        values.iter().map(|value| (*value).to_owned()).collect()
    }

    #[test]
    fn rfc3339_round_trips_through_the_formatter() {
        for original in [
            "2026-11-20T10:48:30Z",
            "2026-11-20T10:48:30.5Z",
            "2026-11-20T10:48:30.123456789Z",
            "1969-12-31T23:59:59Z",
            "1970-01-01T00:00:00Z",
            "2026-01-01T00:00:00Z",
        ] {
            assert_eq!(format_rfc3339(parse_rfc3339(original).unwrap()), original);
        }
    }

    #[test]
    fn timestamps_accept_dates_offsets_and_bare_digits() {
        assert_eq!(parse_rfc3339("1970-01-01T00:00:00Z").unwrap(), 0);
        assert_eq!(
            parse_rfc3339("2026-11-20").unwrap(),
            parse_rfc3339("2026-11-20T00:00:00Z").unwrap()
        );
        assert_eq!(
            parse_rfc3339("2026-11-20T10:48:30+02:00").unwrap(),
            parse_rfc3339("2026-11-20T08:48:30Z").unwrap()
        );
        assert_eq!(
            parse_rfc3339("2026-11-20T10:48:30-0530").unwrap(),
            parse_rfc3339("2026-11-20T16:18:30Z").unwrap()
        );
    }

    #[test]
    fn malformed_timestamps_are_rejected() {
        for broken in [
            "2026-02-30T00:00:00Z",
            "2026-13-01T00:00:00Z",
            "2026-11-20T24:00:00Z",
            "2026-11-20T10:60:00Z",
            "2026-11-20T10:48:60Z",
            "2026-11-20T10:48:30.1234567890Z",
            "2026-11-20T10:48:30+25:00",
            "not-a-time",
            "2026-11-20T10:48",
        ] {
            assert!(parse_rfc3339(broken).is_err(), "{broken} should fail");
        }
    }

    #[test]
    fn table_time_is_fixed_width_and_millisecond_precise() {
        let formatted = format_table_time(parse_rfc3339("2026-11-20T10:48:30.123456Z").unwrap());
        assert_eq!(formatted, "2026-11-20 10:48:30.123");
        assert_eq!(formatted.len(), 23);
    }

    #[test]
    fn severity_accepts_names_numbers_and_aliases() {
        assert_eq!(parse_severity("warn").unwrap(), 13);
        assert_eq!(parse_severity("ERROR").unwrap(), 17);
        assert_eq!(parse_severity("17").unwrap(), 17);
        assert_eq!(parse_severity("critical").unwrap(), 21);
        assert!(parse_severity("25").is_err());
        assert!(parse_severity("loud").is_err());
    }

    #[test]
    fn attributes_split_on_the_first_equals() {
        let equals = parse_attribute("http.status=500").unwrap();
        assert_eq!(equals.key, "http.status");
        assert_eq!(equals.value.as_deref(), Some("500"));
        let exists = parse_attribute("retry").unwrap();
        assert_eq!(exists.key, "retry");
        assert!(exists.value.is_none());
        assert!(parse_attribute("=value").is_err());
    }

    #[test]
    fn parsing_accumulates_services_and_attributes() {
        let parsed = parse_args(&args(&[
            "--service",
            "checkout",
            "--service",
            "gateway",
            "--attr",
            "region=eu",
            "--attr",
            "retry",
            "--since",
            "15m",
            "--severity-min",
            "warn",
            "--limit",
            "5",
            "--format",
            "ndjson",
        ]))
        .unwrap();
        assert_eq!(parsed.services, vec!["checkout", "gateway"]);
        assert_eq!(parsed.attributes.len(), 2);
        assert_eq!(parsed.limit, 5);
        assert_eq!(parsed.format, Format::Ndjson);
        assert_eq!(parsed.severity_min, Some(13));
        assert!(parsed.since.is_some());
    }

    #[test]
    fn parsing_rejects_bad_combinations() {
        assert!(parse_args(&args(&["--follow", "--format", "json"])).is_err());
        assert!(parse_args(&args(&["--limit", "0"])).is_err());
        assert!(parse_args(&args(&["--limit", "99999"])).is_err());
        assert!(parse_args(&args(&["--nope"])).is_err());
        assert!(parse_args(&args(&["--db"])).is_err());
        assert!(parse_args(&args(&["--since", "2026-11-21", "--until", "2026-11-20"])).is_err());
        assert!(parse_args(&args(&["--trace-id", "abcd"])).is_err());
        assert!(parse_args(&args(&["--order", "sideways"])).is_err());
    }
}
