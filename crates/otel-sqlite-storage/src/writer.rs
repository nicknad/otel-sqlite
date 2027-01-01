//! The single SQLite writer.
//!
//! The writer performs no record accumulation of its own: every insert
//! command it receives already carries a storage-sized [`WriteBatch`] built by
//! the insert batcher. Consecutive insert commands already sitting in the
//! bounded command queue are coalesced into one transaction up to
//! `group_commit_max_records`; collection waits to fill a group only inside
//! the optional `group_commit_linger` window, which is off by default.
//!
//! When the queue is empty the thread blocks inside `recv()` — there is no
//! polling. While a search-index rebuild is pending it uses a short
//! `recv_timeout` instead, so the derived index makes progress without a
//! second writer.
//!
//! After every successful transaction the writer publishes the command's
//! durability tickets on `ledger`; that is the exact moment durable acks in
//! `durability = "commit"` mode may be released. On any exit path the ledger is
//! closed so pending waiters fail instead of hanging.
//!
//! `ready_tx` receives exactly one result once bootstrap finished — open,
//! migrations, search-index reconciliation, the startup checkpoint and
//! permission hardening — `Ok` when storage is usable, otherwise an error
//! message. [`crate::Storage::open`] therefore blocks until storage is
//! genuinely ready and fails fast at boot instead of surfacing a startup
//! failure on first traffic or shutdown.

use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use crossbeam_channel::{Receiver, RecvTimeoutError, Sender, TryRecvError};
use otel_sqlite_core::storage::{CheckpointMode, CommitLedger, MaintenanceOperation, WriteCommand};
use otel_sqlite_core::unix_nano_now;
use rusqlite::Connection;

use crate::StorageConfig;
use crate::close_ledger_on_drop;
use crate::command::InsertScratch;
use crate::error::StorageError;
use crate::fault;
use crate::maintenance::{self, CheckpointReport};
use crate::migration;
use crate::search::{RebuildStep, SearchIndex};
use crate::sqlite;
use crate::stats::WriterStats;
use crate::transaction_group::{self, InsertBatch, LingerWindow, Pull, PullMode, collect_group};

/// Search-index work done while the command queue is idle.
const SEARCH_REBUILD_IDLE_ROWS: usize = 2_000;
/// Search-index work done periodically under sustained ingestion.
const SEARCH_REBUILD_UNDER_LOAD_ROWS: usize = 500;
/// Slowest cadence for an under-load rebuild step.
const SEARCH_REBUILD_UNDER_LOAD_INTERVAL: Duration = Duration::from_secs(1);
/// Wake-up interval while a rebuild is pending and the queue is empty.
const SEARCH_REBUILD_TICK: Duration = Duration::from_millis(10);
/// Log events a single prune must delete before whole-index statistics are
/// worth recomputing in full. Below this the periodic `PRAGMA optimize` tick is
/// enough; above it the planner would limp on statistics describing a table
/// that no longer exists in that shape.
const PRUNE_FULL_ANALYZE_ROWS: usize = 50_000;

/// Decides whether a scheduled checkpoint has anything to do.
///
/// The pragma's answer only arrives after the attempt, so the skip decision
/// needs evidence the writer already holds: it is the only mutator, so an
/// unchanged transaction count proves no frame can have been appended since an
/// attempt that folded everything. A blocked attempt (a reader holding a
/// snapshot) must not be skipped — retrying is how the WAL eventually shrinks
/// once that reader is gone.
#[derive(Debug, Default)]
struct CheckpointTracker {
    commits_at_last_attempt: Option<u64>,
    last_report: Option<CheckpointReport>,
}

impl CheckpointTracker {
    fn should_skip(&self, commits: u64) -> bool {
        matches!(
            (self.commits_at_last_attempt, self.last_report),
            (Some(last_commits), Some(report))
                if last_commits == commits && report.is_complete()
        )
    }

    fn record(&mut self, commits: u64, report: CheckpointReport) {
        self.commits_at_last_attempt = Some(commits);
        self.last_report = Some(report);
    }
}

pub(crate) fn run(
    receiver: Receiver<WriteCommand>,
    config: StorageConfig,
    ledger: &CommitLedger,
    stats: &WriterStats,
    ready_tx: Sender<Result<(), String>>,
) -> Result<(), StorageError> {
    // Closes on every exit path *including unwinding*: a panic must fail
    // durable-ack waiters instead of leaving them hanging on a dead writer.
    // `CommitLedger::close` is idempotent, so the normal path is unaffected.
    let _close_ledger = close_ledger_on_drop(ledger);
    run_inner(receiver, config, ledger, stats, ready_tx)
}

/// Prepares storage for traffic: open, migrate, reconcile the derived search
/// index, fold the initial WAL and harden the files.
fn bootstrap(config: &StorageConfig) -> Result<(Connection, SearchIndex), StorageError> {
    let mut conn = sqlite::open(&config.sqlite_path, config.synchronous)?;
    migration::migrate(&mut conn)?;
    let search = SearchIndex::reconcile(&mut conn, config.fts_mode)?;
    maintenance::checkpoint(&conn, CheckpointMode::Truncate)?;
    // Sidecars materialize on first write, possibly after `sqlite::open`
    // hardened the paths — repeat here now that they are known to exist.
    crate::permissions::harden_database_files(&config.sqlite_path);
    Ok((conn, search))
}

fn run_inner(
    receiver: Receiver<WriteCommand>,
    config: StorageConfig,
    ledger: &CommitLedger,
    stats: &WriterStats,
    ready_tx: Sender<Result<(), String>>,
) -> Result<(), StorageError> {
    // Cleared on every exit path (including panics) so the watchdog can tell
    // a dead writer thread from a merely idle one.
    let _running = stats.running_guard();

    let (mut conn, mut search) = match bootstrap(&config) {
        Ok(ready) => {
            let _ = ready_tx.send(Ok(()));
            ready
        }
        Err(error) => {
            tracing::error!(%error, "storage bootstrap failed");
            let _ = ready_tx.send(Err(error.to_string()));
            return Err(error);
        }
    };
    tracing::info!(
        path = %config.sqlite_path.display(),
        synchronous = config.synchronous.as_str(),
        fts_mode = search.mode().as_str(),
        "storage writer ready (wal mode)"
    );
    stats.mark_progress();

    let fault_after = fault::armed_after(fault::WRITER_AFTER_N);
    // A zero budget makes every group hold exactly the command being executed,
    // so fault injection keeps counting one command at a time.
    let group_budget = if fault_after.is_some() {
        0
    } else {
        config.group_commit_max_records
    };
    let mut commands_processed = 0u64;
    let mut pending: Option<WriteCommand> = None;
    // Reused across transactions: statement lookups, resource fingerprints and
    // JSON/hex buffers are invariant work, not per-group work.
    let mut insert_scratch = InsertScratch::new();
    let mut checkpoints = CheckpointTracker::default();
    let mut last_rebuild_step = Instant::now();

    loop {
        let depth = receiver.len() + usize::from(pending.is_some());
        stats.observe_queue_depth(depth);

        let command = match pending.take() {
            Some(command) => command,
            None if search.is_rebuilding() => match receiver.recv_timeout(SEARCH_REBUILD_TICK) {
                Ok(command) => command,
                Err(RecvTimeoutError::Timeout) => {
                    rebuild_while_idle(&mut conn, &mut search, &receiver, stats)?;
                    continue;
                }
                Err(RecvTimeoutError::Disconnected) => break,
            },
            None => match receiver.recv() {
                Ok(command) => command,
                Err(_) => break,
            },
        };

        // Depth *after* dequeue approximates the backlog that heavy
        // maintenance would stall behind it. The in-flight guard spans group
        // collection, the transaction and settlement, so a wedged group stays
        // visible to the watchdog.
        let backlog = receiver.len() + usize::from(pending.is_some());
        let consumed = {
            let _in_flight = stats.begin_command(backlog);
            execute_next(
                &mut conn,
                command,
                &receiver,
                &mut pending,
                &mut search,
                ledger,
                stats,
                &config,
                group_budget,
                &mut insert_scratch,
                &mut checkpoints,
            )?
        };
        commands_processed = commands_processed.saturating_add(consumed);

        if search.is_rebuilding()
            && last_rebuild_step.elapsed() >= SEARCH_REBUILD_UNDER_LOAD_INTERVAL
        {
            run_rebuild_step(
                &mut conn,
                &mut search,
                SEARCH_REBUILD_UNDER_LOAD_ROWS,
                stats,
            )?;
            last_rebuild_step = Instant::now();
        }

        if let Some(limit) = fault_after
            && commands_processed >= limit
        {
            tracing::error!(
                limit,
                "fault injection: sqlite writer exiting after {limit} commands"
            );
            return Err(StorageError::FaultInjected {
                component: "writer",
            });
        }
    }

    stats.observe_queue_depth(0);
    maintenance::checkpoint(&conn, CheckpointMode::Truncate)?;
    tracing::info!(
        records = stats.records_written.load(Ordering::Relaxed),
        transactions = stats.transactions_committed.load(Ordering::Relaxed),
        "storage writer stopped"
    );

    Ok(())
}

/// Executes one dequeued command. Consecutive insert commands are coalesced
/// into one transaction up to `group_budget`; everything else is a hard group
/// boundary. With `group_commit_linger` armed, a group that drains the queue
/// under budget waits out the fixed window for stragglers — boundaries,
/// budget and a disconnect still close it immediately. Returns the number of
/// queue commands consumed.
#[allow(clippy::too_many_arguments)]
fn execute_next(
    conn: &mut Connection,
    command: WriteCommand,
    receiver: &Receiver<WriteCommand>,
    pending: &mut Option<WriteCommand>,
    search: &mut SearchIndex,
    ledger: &CommitLedger,
    stats: &WriterStats,
    config: &StorageConfig,
    group_budget: usize,
    insert_scratch: &mut InsertScratch,
    checkpoints: &mut CheckpointTracker,
) -> Result<u64, StorageError> {
    match command {
        WriteCommand::InsertLogs(batch) => execute_inserts(
            conn,
            InsertBatch::Logs(batch),
            receiver,
            pending,
            ledger,
            stats,
            config,
            group_budget,
            insert_scratch,
        ),
        WriteCommand::InsertSpans(batch) => execute_inserts(
            conn,
            InsertBatch::Spans(batch),
            receiver,
            pending,
            ledger,
            stats,
            config,
            group_budget,
            insert_scratch,
        ),
        other => {
            ::metrics::counter!("storage_commands_total", "kind" => other.kind()).increment(1);
            execute_non_insert(conn, other, search, stats, checkpoints)?;
            Ok(1)
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn execute_inserts(
    conn: &mut Connection,
    first: InsertBatch,
    receiver: &Receiver<WriteCommand>,
    pending: &mut Option<WriteCommand>,
    ledger: &CommitLedger,
    stats: &WriterStats,
    config: &StorageConfig,
    group_budget: usize,
    insert_scratch: &mut InsertScratch,
) -> Result<u64, StorageError> {
    #[cfg(feature = "alloc-instrument")]
    let _phase = otel_sqlite_test_support::alloc_instrument::PhaseGuard::enter(
        otel_sqlite_test_support::alloc_instrument::Phase::WriterTxn,
    );
    let linger = LingerWindow::armed(config.group_commit_linger);
    let pull_command = |command: WriteCommand| match command {
        WriteCommand::InsertLogs(batch) => Pull::Insert(InsertBatch::Logs(batch)),
        WriteCommand::InsertSpans(batch) => Pull::Insert(InsertBatch::Spans(batch)),
        other => Pull::Boundary(other),
    };
    let (group, boundary) = collect_group(first, group_budget, linger, |mode| match mode {
        PullMode::Drain => match receiver.try_recv() {
            Ok(command) => pull_command(command),
            Err(TryRecvError::Empty) => Pull::Empty,
            Err(TryRecvError::Disconnected) => Pull::Disconnected,
        },
        PullMode::Await(remaining) => match receiver.recv_timeout(remaining) {
            Ok(command) => pull_command(command),
            Err(RecvTimeoutError::Timeout) => Pull::Empty,
            Err(RecvTimeoutError::Disconnected) => Pull::Disconnected,
        },
    });
    *pending = boundary;
    let consumed = group.len() as u64;
    for batch in group.iter() {
        ::metrics::counter!("storage_commands_total", "kind" => batch.kind()).increment(1);
    }
    stats
        .batches_received
        .fetch_add(group.len() as u64, Ordering::Relaxed);
    stats.observe_queue_depth(receiver.len() + usize::from(pending.is_some()));

    if group.records() > 0
        && let Some(quota) = config.max_db_bytes
    {
        enforce_quota(conn, &config.sqlite_path, quota, stats);
    }
    transaction_group::persist_group(conn, stats, ledger, &group, insert_scratch)?;
    Ok(consumed)
}

/// Handles barriers and maintenance commands. They never share an insert
/// transaction and never let collection cross them.
fn execute_non_insert(
    conn: &mut Connection,
    command: WriteCommand,
    search: &mut SearchIndex,
    stats: &WriterStats,
    checkpoints: &mut CheckpointTracker,
) -> Result<(), StorageError> {
    match command {
        WriteCommand::InsertLogs(_) | WriteCommand::InsertSpans(_) => {
            unreachable!("insert commands are handled by execute_next")
        }
        WriteCommand::Flush => {}
        WriteCommand::Maintenance(operation) => {
            let _maintenance = stats.maintenance_guard();
            run_maintenance(conn, operation, search, stats, checkpoints)?;
        }
    }
    Ok(())
}

/// Advances the search-index rebuild while the command queue is idle.
fn rebuild_while_idle(
    conn: &mut Connection,
    search: &mut SearchIndex,
    receiver: &Receiver<WriteCommand>,
    stats: &WriterStats,
) -> Result<(), StorageError> {
    while search.is_rebuilding() && receiver.is_empty() {
        run_rebuild_step(conn, search, SEARCH_REBUILD_IDLE_ROWS, stats)?;
    }
    Ok(())
}

fn run_rebuild_step(
    conn: &mut Connection,
    search: &mut SearchIndex,
    max_rows: usize,
    stats: &WriterStats,
) -> Result<(), StorageError> {
    let _maintenance = stats.maintenance_guard();
    match search.step(conn, max_rows)? {
        RebuildStep::Progress { rows } => {
            ::metrics::counter!("storage_search_index_rebuild_rows_total").increment(rows as u64);
        }
        RebuildStep::Complete => {
            tracing::info!("search index rebuild complete");
            // The rebuild rewrote the whole FTS index, so its statistics are
            // stale by construction: one of the two cases that justify a full
            // `ANALYZE`.
            maintenance::analyze(conn)?;
        }
    }
    stats.mark_progress();
    Ok(())
}

/// Executes one maintenance command. Operations disabled by configuration
/// (e.g. a rebuild while the search index is off) return without counting a
/// run; everything else is real maintenance work.
fn run_maintenance(
    conn: &mut Connection,
    operation: MaintenanceOperation,
    search: &mut SearchIndex,
    stats: &WriterStats,
    checkpoints: &mut CheckpointTracker,
) -> Result<(), StorageError> {
    match operation {
        // The periodic tick is cheap by contract: `PRAGMA optimize` is a no-op
        // when statistics are current, where `ANALYZE` would scan every index.
        MaintenanceOperation::Analyze => maintenance::optimize(conn)?,
        MaintenanceOperation::Checkpoint(mode) => {
            let commits = stats.transactions_committed.load(Ordering::Relaxed);
            if checkpoints.should_skip(commits) {
                ::metrics::counter!("storage_checkpoints_skipped_total").increment(1);
                tracing::debug!(
                    commits,
                    "checkpoint skipped: nothing committed since the last folded attempt"
                );
                // A skipped tick is still progress evidence: the writer
                // executed the command it was handed.
                stats.mark_progress();
                return Ok(());
            }
            let started = Instant::now();
            let report = maintenance::checkpoint(conn, mode)?;
            checkpoints.record(commits, report);
            stats.observe_wal(report);
            ::metrics::histogram!("storage_checkpoint_duration")
                .record(started.elapsed().as_secs_f64());
        }
        MaintenanceOperation::Vacuum => maintenance::vacuum(conn)?,
        MaintenanceOperation::RebuildFts => {
            if !search.restart(conn)? {
                return Ok(());
            }
        }
        MaintenanceOperation::Prune(windows) => {
            let report = maintenance::prune(conn, windows, unix_nano_now())?;
            if report.total() > 0 {
                if report.log_events > 0 {
                    ::metrics::counter!("storage_records_pruned_total", "table" => "log_event")
                        .increment(report.log_events as u64);
                }
                if report.spans > 0 {
                    ::metrics::counter!("storage_records_pruned_total", "table" => "span")
                        .increment(report.spans as u64);
                }
                ::metrics::counter!("storage_dimensions_pruned_total")
                    .increment(report.dimensions_removed() as u64);
                tracing::info!(
                    log_events = report.log_events,
                    spans = report.spans,
                    orphaned_resources = report.resources,
                    "retention prune applied"
                );
            }
            if report.total() >= PRUNE_FULL_ANALYZE_ROWS {
                // A large backlog moved enough rows that per-table statistics
                // no longer describe the table; recompute them now rather than
                // waiting for the next periodic tick.
                tracing::info!(
                    log_events = report.log_events,
                    spans = report.spans,
                    "large prune: refreshing planner statistics"
                );
                maintenance::analyze(conn)?;
            }
        }
    }
    stats.maintenance_runs.fetch_add(1, Ordering::Relaxed);
    stats.mark_progress();
    Ok(())
}

/// Best-effort size-quota enforcement ahead of an insert batch.
///
/// Deliberately non-fatal: a quota-check failure (unreadable file, locked
/// database) must not reject ingestion — the insert itself surfaces real
/// backend trouble through the normal retry/salvage policy. Enforcement
/// evicts oldest-first so newest telemetry survives an over-budget database.
fn enforce_quota(
    conn: &mut Connection,
    db_path: &std::path::Path,
    quota_bytes: u64,
    stats: &WriterStats,
) {
    let size = crate::maintenance::database_bytes(db_path);
    if size <= quota_bytes {
        return;
    }
    // Only a real eviction is maintenance-class work. Taking the guard around
    // the size probe would make every insert look like maintenance to the
    // watchdog, masking saturation and ack-stall verdicts.
    let _maintenance = stats.maintenance_guard();
    match maintenance::enforce_size_quota(conn, db_path, quota_bytes) {
        Ok(report) => {
            ::metrics::counter!("storage_quota_enforcements_total").increment(1);
            stats.mark_progress();
            tracing::warn!(
                quota_bytes,
                bytes_before = report.bytes_before,
                bytes_after = report.bytes_after,
                log_events = report.log_events,
                spans = report.spans,
                "database over size quota; evicted oldest rows",
            );
        }
        Err(error) => {
            tracing::warn!(
                %error,
                "size-quota enforcement failed; proceeding with insert"
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A scheduled checkpoint runs when there is new work, and re-runs after a
    /// blocked attempt: skipping a blocked one is how a pinned WAL would never
    /// shrink again.
    #[test]
    fn checkpoint_skips_only_after_a_folded_attempt_with_no_new_commits() {
        let mut tracker = CheckpointTracker::default();
        assert!(
            !tracker.should_skip(0),
            "the first scheduled attempt always runs"
        );

        tracker.record(
            7,
            CheckpointReport {
                busy: 0,
                log: 12,
                done: 12,
            },
        );
        assert!(
            tracker.should_skip(7),
            "nothing committed since a folded attempt: skip"
        );
        assert!(!tracker.should_skip(8), "new commits: run");

        tracker.record(
            8,
            CheckpointReport {
                busy: 1,
                log: 12,
                done: 12,
            },
        );
        assert!(
            !tracker.should_skip(8),
            "a blocked attempt must be retried until the WAL resets"
        );
    }

    /// The writer's only cleanup guarantee on an unwind is this guard: a
    /// panic must fail durable-ack waiters instead of leaving them hanging.
    #[test]
    fn ledger_guard_closes_the_ledger_on_drop() {
        let ledger = CommitLedger::new();
        {
            let _guard = close_ledger_on_drop(&ledger);
        }
        assert!(ledger.watermark().closed);
    }
}
