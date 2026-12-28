//! The SDK's contract workers, started by the runner from the command the
//! SDK gives (`--worker-command`), so that the scenarios that need workers
//! of their own run here rather than in each SDK's harness.
//!
//! The command is run by `sh -c`, in the directory and with the environment
//! the runner was started in, plus what tells the worker where to serve:
//!
//! - `ORCHER_SERVER_URL`, `ORCHER_NAMESPACE` and `ORCHER_TASK_QUEUE`: the
//!   engine, namespace and task queue to serve the contract catalog on.
//! - `ORCHER_API_KEY`, when the runner has one.
//! - `ORCHER_CONTRACT_DOOMED_WORKER=1`: the catalog's crash tasks exit the
//!   process, as a worker dying mid-task would.
//! - `ORCHER_CONTRACT_NO_TASKS=1`: the worker serves `cancel_queued_task`
//!   (and may serve the catalog's other workflows and actors) but runs no
//!   tasks.
//!
//! The worker serves until it is stopped: `SIGTERM` to its whole process
//! group, then `SIGKILL` to the group if it has not exited in
//! [`STOP_GRACE`]. Its exit status is not judged.

use std::process::Stdio;
use std::time::Duration;

use tokio::process::{Child, Command};

use super::drive::Options;

/// How long a stopped worker has to exit before it is killed.
pub const STOP_GRACE: Duration = Duration::from_secs(10);

/// What a worker is started as.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Role {
    /// The whole catalog.
    Full,
    /// The whole catalog; the crash tasks exit the process.
    Doomed,
    /// Workflows, no tasks.
    NoTasks,
}

/// A worker process the runner started.
pub struct Worker {
    child: Child,
    /// Its process group, which is its own id.
    group: Option<u32>,
}

impl Worker {
    /// Starts `command` serving `task_queue` as `role`.
    ///
    /// # Errors
    ///
    /// The shell could not be started.
    pub fn start(
        command: &str,
        options: &Options,
        task_queue: &str,
        role: Role,
    ) -> Result<Worker, String> {
        let mut process = Command::new("sh");
        process
            .arg("-c")
            .arg(command)
            .env("ORCHER_SERVER_URL", &options.server_url)
            .env("ORCHER_NAMESPACE", &options.namespace)
            .env("ORCHER_TASK_QUEUE", task_queue)
            .env_remove("ORCHER_CONTRACT_DOOMED_WORKER")
            .env_remove("ORCHER_CONTRACT_NO_TASKS")
            .stdin(Stdio::null())
            // Its logs go where the runner's do; stdout too, so nothing it
            // prints is mixed into the report's lines mid-line.
            .stdout(Stdio::from(std::io::stderr()))
            .kill_on_drop(true);
        // Through the environment, not the command line, where other
        // processes could read it.
        match &options.api_key {
            Some(key) => process.env("ORCHER_API_KEY", key),
            None => process.env_remove("ORCHER_API_KEY"),
        };
        match role {
            Role::Full => {}
            Role::Doomed => {
                process.env("ORCHER_CONTRACT_DOOMED_WORKER", "1");
            }
            Role::NoTasks => {
                process.env("ORCHER_CONTRACT_NO_TASKS", "1");
            }
        }
        // Its own process group, so a stop reaches what the shell started
        // too, whether or not the shell passes signals on.
        #[cfg(unix)]
        process.process_group(0);
        let child = process
            .spawn()
            .map_err(|e| format!("cannot start the worker command: {e}"))?;
        let group = child.id();
        Ok(Worker { child, group })
    }

    /// Whether it has exited, without waiting.
    pub fn exited(&mut self) -> bool {
        !matches!(self.child.try_wait(), Ok(None))
    }

    /// Stops it, and waits until it has exited.
    pub async fn stop(mut self) {
        if self.exited() {
            return;
        }
        if cfg!(not(unix)) {
            let _ = self.child.kill().await;
            return;
        }
        self.signal("TERM");
        if tokio::time::timeout(STOP_GRACE, self.child.wait())
            .await
            .is_err()
        {
            self.signal("KILL");
            let _ = self.child.kill().await;
        }
        // Whatever of its group is left.
        self.signal("KILL");
    }

    #[cfg(unix)]
    fn signal(&self, signal: &str) {
        if let Some(group) = self.group {
            let _ = std::process::Command::new("kill")
                .arg(format!("-{signal}"))
                .arg("--")
                .arg(format!("-{group}"))
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .status();
        }
    }

    #[cfg(not(unix))]
    fn signal(&self, _signal: &str) {}
}
