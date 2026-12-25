//! The replay corpus: runs recorded by released SDKs against released
//! engines, kept as they were recorded, so that a kernel change that would
//! read an open run's history differently fails before it is released.
//!
//! Each snapshot is one SDK release against one engine release, under
//! `corpus/<sdk>/<sdk version>+engine-<engine version>/`, laid out as
//! `vectors/` is (so `orcher-verify vectors --vectors <snapshot>` runs a
//! runtime against it), with `recorded.json` naming what recorded it.
//! `replay/<sdk>/resolutions.json` holds what the kernel resolved each
//! activation to when the snapshot was added. A snapshot is never changed
//! afterwards: the kernel must keep resolving it the same way, for as long as
//! that SDK release is supported (`docs/compatibility.md`).

use std::collections::BTreeMap;
use std::io;
use std::path::{Path, PathBuf};

use orcher_proto::orcher::v1::{CompleteWorkflowExecutionRequest, FailWorkflowExecutionRequest};
use orcher_proto::prost::Message;
use orcher_sdk_core::kernel::encoded;
use orcher_sdk_core::worker::record::{read_runs, Recorded as Message_};
use serde::{Deserialize, Serialize};

use crate::vectors::{self, NAMESPACE};

/// What recorded a snapshot: `recorded.json`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Recorded {
    /// The SDK whose contract suite ran: rust, python, typescript, go, java.
    pub sdk: String,
    /// Its release, as tagged.
    pub sdk_version: String,
    /// The engine release it ran against, as tagged.
    pub engine_version: String,
    /// The day it was recorded, `YYYY-MM-DD`.
    pub recorded_on: String,
}

impl Recorded {
    /// The snapshot's directory under the corpus.
    pub fn dir(&self, corpus: &Path) -> PathBuf {
        corpus.join(&self.sdk).join(format!(
            "{}+engine-{}",
            self.sdk_version, self.engine_version
        ))
    }
}

/// Every snapshot under `corpus`, sorted.
///
/// # Errors
///
/// The error of a directory that cannot be read.
pub fn snapshots(corpus: &Path) -> io::Result<Vec<PathBuf>> {
    let mut out = Vec::new();
    if !corpus.is_dir() {
        return Ok(out);
    }
    for sdk in sorted_dirs(corpus)? {
        out.extend(sorted_dirs(&sdk)?);
    }
    Ok(out)
}

/// What recorded the snapshot at `dir`.
///
/// # Errors
///
/// The error of a `recorded.json` that cannot be read or parsed.
pub fn recorded(dir: &Path) -> io::Result<Recorded> {
    serde_json::from_slice(&std::fs::read(dir.join("recorded.json"))?)
        .map_err(|e| invalid(format!("{}: recorded.json: {e}", dir.display())))
}

/// Adds the runs recorded under `from` (with `ORCHER_RECORD_ACTIVATIONS`)
/// to `corpus` as a new snapshot, and returns its directory.
///
/// The worker's identity and instance id are replaced, as in `vectors/`.
/// What the kernel resolves each activation to is written beside them.
///
/// # Errors
///
/// Fails, writing nothing, if the snapshot exists already (a snapshot is
/// never changed), `from` holds no run, or an activation does not resolve.
pub fn add(from: &Path, corpus: &Path, recorded: &Recorded) -> io::Result<PathBuf> {
    let dir = recorded.dir(corpus);
    if dir.exists() {
        return Err(io::Error::new(
            io::ErrorKind::AlreadyExists,
            format!("{} exists: a snapshot is never changed", dir.display()),
        ));
    }
    let runs = read_runs(from)?;
    if runs.is_empty() {
        return Err(invalid(format!("{} holds no recorded run", from.display())));
    }
    let identity = format!("{}-worker", recorded.sdk);
    let staging = corpus.join(format!(".staging-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&staging);
    let sdk_dir = staging.join("replay").join(&recorded.sdk);
    let mut resolutions = BTreeMap::new();
    let written = (|| -> io::Result<()> {
        for run in &runs {
            let run_dir = sdk_dir.join(&run.workflow_id).join(&run.run_id);
            std::fs::create_dir_all(&run_dir)?;
            let mut activation = 0;
            for (n, message) in run.messages.iter().enumerate() {
                let (kind, bytes) = match message {
                    Message_::Activation(bytes) => {
                        let resolved = encoded::resolve_recorded(bytes, NAMESPACE)
                            .map_err(|e| invalid(format!("{}: {e}", run.run_id)))?;
                        resolutions.insert(
                            format!("{}/{}/{activation}", run.workflow_id, run.run_id),
                            hex(&resolved),
                        );
                        activation += 1;
                        ("activation", bytes.clone())
                    }
                    Message_::Completion(bytes) => {
                        let mut request =
                            CompleteWorkflowExecutionRequest::decode(bytes.as_slice())
                                .map_err(|e| invalid(format!("{}: {e}", run.run_id)))?;
                        request.identity.clone_from(&identity);
                        request.worker_instance_id.clear();
                        ("completion", request.encode_to_vec())
                    }
                    Message_::Failure(bytes) => {
                        let mut request = FailWorkflowExecutionRequest::decode(bytes.as_slice())
                            .map_err(|e| invalid(format!("{}: {e}", run.run_id)))?;
                        request.identity.clone_from(&identity);
                        ("failure", request.encode_to_vec())
                    }
                    _ => continue,
                };
                std::fs::write(run_dir.join(format!("{n:06}-{kind}.pb")), bytes)?;
            }
        }
        std::fs::write(
            sdk_dir.join("resolutions.json"),
            serde_json::to_string_pretty(&resolutions)? + "\n",
        )?;
        let index = vectors::index_of(&staging)?;
        std::fs::write(
            staging.join("index.json"),
            serde_json::to_string_pretty(&index)? + "\n",
        )?;
        std::fs::write(
            staging.join("recorded.json"),
            serde_json::to_string_pretty(recorded)? + "\n",
        )?;
        std::fs::create_dir_all(dir.parent().expect("a snapshot has a parent"))?;
        std::fs::rename(&staging, &dir)
    })();
    if written.is_err() {
        let _ = std::fs::remove_dir_all(&staging);
    }
    written.map(|()| dir)
}

fn sorted_dirs(dir: &Path) -> io::Result<Vec<PathBuf>> {
    let mut dirs: Vec<PathBuf> = std::fs::read_dir(dir)?
        .filter_map(|entry| entry.ok().map(|entry| entry.path()))
        .filter(|path| path.is_dir())
        .filter(|path| {
            !path
                .file_name()
                .is_some_and(|name| name.to_string_lossy().starts_with('.'))
        })
        .collect();
    dirs.sort();
    Ok(dirs)
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

fn invalid(message: String) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}
