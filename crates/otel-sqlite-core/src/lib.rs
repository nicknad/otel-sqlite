// Unit tests assert invariants with `.unwrap()`; production code must not.
#![cfg_attr(test, allow(clippy::unwrap_used))]

pub mod health;
pub mod model;
pub mod storage;
pub mod time;

pub use health::PipelineSample;
pub use model::{
    InstrumentationScope, LogRecord, SpanEvent, SpanKind, SpanLink, SpanRecord, SpanStatus,
    StatusCode,
};
pub use storage::{
    BatchOrigin, CommitLedger, DurabilityMode, IngestMessage, InsertBatcher, InsertBatcherConfig,
    LogChunk, LogWriteBatch, PruneWindows, SignalWriteBatch, SpanChunk, SpanWriteBatch, SyncMode,
    Watermark, WriteBatch, WriteCommand,
};
pub use time::{monotonic_millis, saturating_deadline, unix_nano_now};
