//! Stream reads: the engine's chunks as this crate's.

use std::time::{Duration, SystemTime};

use orcher_proto::orcher::v1::RunStreamChunk;

use crate::client::stream::{StreamChunk, MAX_STREAM_WAIT};
use crate::error::Result;
use crate::payload::seal::open;
use crate::payload::PayloadSeal;

/// The chunks as a caller reads them: each opened with `seal`.
pub(crate) fn chunks(
    seal: Option<&PayloadSeal>,
    chunks: Vec<RunStreamChunk>,
) -> Result<Vec<StreamChunk>> {
    chunks
        .into_iter()
        .map(|chunk| {
            let mut data = chunk.data.map(|payload| payload.data).unwrap_or_default();
            open(seal, &mut data)?;
            Ok(StreamChunk {
                offset: chunk.offset,
                data,
                attempt: u32::try_from(chunk.attempt).unwrap_or(0),
                task_id: chunk.task_id,
                operation_id: chunk.operation_id,
                written_at: chunk
                    .appended_at
                    .and_then(|at| SystemTime::try_from(at).ok()),
            })
        })
        .collect()
}

/// A read's wait as the engine takes it: unset for none.
pub(crate) fn wait(wait: Duration) -> Option<orcher_proto::prost_types::Duration> {
    let wait = wait.min(MAX_STREAM_WAIT);
    (!wait.is_zero()).then(|| orcher_proto::prost_types::Duration {
        seconds: wait.as_secs() as i64,
        nanos: wait.subsec_nanos() as i32,
    })
}
