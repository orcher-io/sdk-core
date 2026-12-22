//! Reading streams: the chunks a workflow run's tasks, or an actor
//! instance's operations, write as they run.

use std::time::{Duration, SystemTime};

/// The longest a read waits for a chunk: the engine shortens a longer wait
/// to this.
pub const MAX_STREAM_WAIT: Duration = Duration::from_secs(300);

/// Where a stream read starts and how long it waits.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct StreamReadOpts {
    /// The stream's name. Empty: the stream named `default`.
    pub stream: String,
    /// Offset of the first chunk to return, from 0.
    pub offset: u64,
    /// The most chunks to return; 0 lets the engine choose.
    pub max_chunks: u32,
    /// How long to wait for a chunk when none is at `offset` yet. Zero:
    /// answer at once. At most [`MAX_STREAM_WAIT`].
    pub wait: Duration,
}

impl StreamReadOpts {
    /// Read `stream` from `offset`.
    pub fn new(stream: impl Into<String>, offset: u64) -> Self {
        Self {
            stream: stream.into(),
            offset,
            ..Self::default()
        }
    }

    /// Return at most `max_chunks` chunks.
    pub fn with_max_chunks(mut self, max_chunks: u32) -> Self {
        self.max_chunks = max_chunks;
        self
    }

    /// Wait up to `wait` for a chunk.
    pub fn with_wait(mut self, wait: Duration) -> Self {
        self.wait = wait.min(MAX_STREAM_WAIT);
        self
    }
}

/// What a stream read returned.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct StreamRead {
    /// The chunks, in offset order, from the requested offset or after it.
    pub chunks: Vec<StreamChunk>,
    /// The offset to read from next.
    pub next_offset: u64,
    /// Nothing more will be written where this read looked: the run has
    /// finished, or, on a read narrowed to one actor operation, that
    /// operation has, and every chunk has been returned.
    pub closed: bool,
    /// The run that was read. Empty for an actor stream.
    pub run_id: String,
    /// Set when `closed` and the run was replaced by another run of the same
    /// workflow: the run to read next, from offset 0.
    pub successor_run_id: String,
    /// The lowest offset the stream still holds; above the requested offset,
    /// the chunks between were trimmed.
    pub first_available_offset: u64,
}

/// One chunk of a stream.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct StreamChunk {
    /// The chunk's offset in its stream.
    pub offset: u64,
    /// The chunk's content, as it was written.
    pub data: Vec<u8>,
    /// The attempt of the task or actor operation that wrote it, from 1.
    pub attempt: u32,
    /// The task that wrote it. Empty for an actor stream's chunk.
    pub task_id: String,
    /// The actor operation that wrote it. Empty for a run stream's chunk.
    pub operation_id: String,
    /// When the engine stored it.
    pub written_at: Option<SystemTime>,
}

/// A read's deadline: long enough for its wait on top of `timeout`.
pub(crate) fn read_timeout(timeout: Duration, wait: Duration) -> Duration {
    timeout + wait.min(MAX_STREAM_WAIT)
}
