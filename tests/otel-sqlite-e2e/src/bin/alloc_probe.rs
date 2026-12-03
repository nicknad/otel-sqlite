//! Allocation and timing probe for the decode and mapping boundaries of
//! the ingest hot path. Part of the alloc-instrument measurement kit:
//! tools/alloc-investigation.sh drives it and docs/adr/0003 records findings.
//!
//! Two modes, one binary:
//!
//! * `decode` renders generator workloads to wire bytes once, then repeatedly
//!   decodes them with `prost::Message::decode` — the exact call tonic's
//!   request codec makes once a body has been framed.
//! * `map` re-decodes the same payloads (untimed, unattributed) and feeds
//!   each request's `ResourceLogs` groups to `try_convert_batch`, the public
//!   mapping entry point the conversion criterion bench also measures.
//!
//! Built WITHOUT the `alloc-instrument` feature this is the uninstrumented
//! timing reference for the same commit; built WITH it (the feature also
//! enables ingress's counting `#[global_allocator]`), the run also reports
//! allocation counts and bytes per record for the phase. The counting
//! allocator adds overhead, so timing claims always come from the
//! uninstrumented build; the instrumented build supplies counts only.

// Probe binary: stdout is the report channel by design.
#![allow(clippy::print_stdout, clippy::print_stderr)]

use std::hint::black_box;
use std::path::PathBuf;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};
use otel_sqlite_e2e::generator::WorkloadSpec;
use otel_sqlite_ingress::mapping::logs::try_convert_batch;
use otel_sqlite_ingress::mapping::pb::collector::logs::v1::ExportLogsServiceRequest;
use prost::Message as _;

#[cfg(feature = "alloc-instrument")]
use otel_sqlite_test_support::alloc_instrument::{
    Phase, PhaseGuard, phase_totals, reset_for_probe, snapshot, write_report,
};

// The counting `#[global_allocator]` for instrumented probe builds comes from
// otel-sqlite-ingress (this crate's feature forwards to it), so the probe
// never declares a second one.

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Mode {
    Decode,
    Map,
}

#[derive(Debug, Clone)]
struct Args {
    mode: Mode,
    body_size: usize,
    attributes: usize,
    resources: usize,
    records_per_request: usize,
    requests: usize,
    iterations: usize,
    warmup: usize,
    output: Option<PathBuf>,
}

fn next_value<I>(raw: &mut I, flag: &str) -> Result<String>
where
    I: Iterator<Item = String>,
{
    raw.next()
        .with_context(|| format!("missing value for {flag}"))
}

fn parse_usize(text: &str) -> Result<usize> {
    text.parse::<usize>()
        .with_context(|| format!("not a number: {text}"))
}

impl Args {
    fn parse() -> Result<Self> {
        let mut mode = Mode::Decode;
        let mut body_size = 120usize;
        let mut attributes = 4usize;
        let mut resources = 4usize;
        let mut records_per_request = 100usize;
        let mut requests = 8usize;
        let mut iterations = 500usize;
        let mut warmup = 50usize;
        let mut output: Option<PathBuf> = None;
        let mut raw = std::env::args().skip(1);
        while let Some(flag) = raw.next() {
            match flag.as_str() {
                "--mode" => {
                    mode = match next_value(&mut raw, &flag)?.as_str() {
                        "decode" => Mode::Decode,
                        "map" => Mode::Map,
                        other => bail!("unknown mode {other:?}; expected decode or map"),
                    };
                }
                "--body-size" => body_size = parse_usize(&next_value(&mut raw, &flag)?)?,
                "--attributes" => attributes = parse_usize(&next_value(&mut raw, &flag)?)?,
                "--resources" => resources = parse_usize(&next_value(&mut raw, &flag)?)?,
                "--records-per-request" => {
                    records_per_request = parse_usize(&next_value(&mut raw, &flag)?)?;
                }
                "--requests" => requests = parse_usize(&next_value(&mut raw, &flag)?)?,
                "--iterations" => iterations = parse_usize(&next_value(&mut raw, &flag)?)?,
                "--warmup" => warmup = parse_usize(&next_value(&mut raw, &flag)?)?,
                "--output" => output = Some(PathBuf::from(next_value(&mut raw, &flag)?)),
                other => bail!("unknown flag {other:?}"),
            }
        }
        if records_per_request == 0 || requests == 0 || iterations == 0 {
            bail!("records-per-request, requests and iterations must be positive");
        }
        Ok(Self {
            mode,
            body_size,
            attributes,
            resources,
            records_per_request,
            requests,
            iterations,
            warmup,
            output,
        })
    }

    fn records_per_iteration(&self) -> u64 {
        (self.requests * self.records_per_request) as u64
    }
}

fn workloads(args: &Args) -> WorkloadSpec {
    WorkloadSpec {
        run_id: "alloc-probe".to_owned(),
        seed: 42,
        body_size: args.body_size,
        attributes_per_record: args.attributes,
        resource_count: args.resources,
    }
}

/// Renders and encodes the distinct request payloads the loops replay.
fn encoded_payloads(spec: &WorkloadSpec, args: &Args) -> Result<Vec<Vec<u8>>> {
    let mut payloads = Vec::with_capacity(args.requests);
    for index in 0..args.requests {
        let start = (index as u64) * (args.records_per_request as u64);
        let request = spec.render_request(start, args.records_per_request);
        let mut buffer = Vec::new();
        request
            .encode(&mut buffer)
            .context("encoding probe request failed")?;
        payloads.push(buffer);
    }
    Ok(payloads)
}

fn decode_payload(payload: &[u8]) -> Result<ExportLogsServiceRequest> {
    let message =
        ExportLogsServiceRequest::decode(payload).context("decoding probe request failed")?;
    Ok(message)
}

/// Replays decode or mapping for `iterations` rounds and returns total time.
fn replay(args: &Args, payloads: &[Vec<u8>], timed: bool) -> Result<Duration> {
    let mut total = Duration::ZERO;
    for _ in 0..args.iterations {
        if args.mode == Mode::Map {
            let messages: Vec<ExportLogsServiceRequest> = payloads
                .iter()
                .map(|payload| decode_payload(payload))
                .collect::<Result<_>>()?;
            let started = Instant::now();
            {
                #[cfg(feature = "alloc-instrument")]
                let _phase = PhaseGuard::enter(Phase::Map);
                for message in messages {
                    for group in message.resource_logs {
                        let chunk = try_convert_batch(group)?;
                        black_box(&chunk);
                    }
                }
            }
            if timed {
                total += started.elapsed();
            }
        } else {
            let started = Instant::now();
            {
                #[cfg(feature = "alloc-instrument")]
                let _phase = PhaseGuard::enter(Phase::Decode);
                for payload in payloads {
                    let message = decode_payload(payload)?;
                    black_box(&message);
                }
            }
            if timed {
                total += started.elapsed();
            }
        }
    }
    Ok(total)
}

fn main() -> Result<()> {
    let args = Args::parse()?;
    let spec = workloads(&args);
    let payloads = encoded_payloads(&spec, &args)?;
    let wire_bytes: usize = payloads.iter().map(Vec::len).sum();

    #[cfg(feature = "alloc-instrument")]
    reset_for_probe();
    replay(&args, &payloads, false)?;

    let started_wall = Instant::now();
    let elapsed = replay(&args, &payloads, true)?;
    let wall = started_wall.elapsed();

    let records = args.records_per_iteration() * (args.iterations as u64);
    let ns_per_record = elapsed.as_secs_f64() * 1e9 / (records as f64);

    println!(
        "probe-summary mode={} body_size={} attributes={} resources={} records_per_request={} requests={} iterations={} warmup={} wire_bytes_total={} ns_per_record={:.1}",
        if args.mode == Mode::Map {
            "map"
        } else {
            "decode"
        },
        args.body_size,
        args.attributes,
        args.resources,
        args.records_per_request,
        args.requests,
        args.iterations,
        args.warmup,
        wire_bytes,
        ns_per_record,
    );

    #[cfg(feature = "alloc-instrument")]
    {
        let snap = snapshot();
        let totals = phase_totals(&snap);
        let index = if args.mode == Mode::Map {
            Phase::Map as usize
        } else {
            Phase::Decode as usize
        };
        let allocs = totals[index][0] as f64 / (records as f64);
        let bytes = totals[index][1] as f64 / (records as f64);
        let reallocs = totals[index][2] as f64 / (records as f64);
        println!(
            "probe-allocs phase={} allocs_per_record={:.2} bytes_per_record={:.1} reallocs_per_record={:.2}",
            if args.mode == Mode::Map {
                "map"
            } else {
                "decode"
            },
            allocs,
            bytes,
            reallocs,
        );
        if let Some(base) = &args.output {
            write_report(base)
                .with_context(|| format!("writing allocation report to {}", base.display()))?;
            println!("probe-report {}", base.display());
        }
    }
    #[cfg(not(feature = "alloc-instrument"))]
    {
        if let Some(base) = &args.output {
            // Uninstrumented reference run: record the shape next to the
            // timing so artifacts pair up unambiguously.
            let shape = format!(
                "uninstrumented timing reference; mode={} body_size={} attributes={} resources={} ns_per_record={:.1}\n",
                if args.mode == Mode::Map {
                    "map"
                } else {
                    "decode"
                },
                args.body_size,
                args.attributes,
                args.resources,
                ns_per_record,
            );
            std::fs::write(base.with_extension("txt"), shape)
                .with_context(|| format!("writing timing note to {}", base.display()))?;
        }
    }

    println!("probe-wall-secs {:.3}", wall.as_secs_f64());
    Ok(())
}
