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
//! group, then `SIGKILL` to the group if any of it is left after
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
    ///
    /// The whole process group is stopped and waited for, not only the
    /// shell: a shell that runs the command as its child (dash does) exits
    /// on `SIGTERM` at once, while the worker it started is still stopping.
    pub async fn stop(mut self) {
        if cfg!(not(unix)) {
            let _ = self.child.kill().await;
            return;
        }
        self.signal("TERM");
        let until = tokio::time::Instant::now() + STOP_GRACE;
        while self.group_alive() {
            if tokio::time::Instant::now() >= until {
                self.signal("KILL");
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        let _ = self.child.kill().await;
        let _ = self.child.wait().await;
    }

    /// Whether any process of its group is left, the shell reaped first so
    /// that it does not count.
    #[cfg(unix)]
    fn group_alive(&mut self) -> bool {
        let _ = self.child.try_wait();
        let Some(group) = self.group else {
            return false;
        };
        std::process::Command::new("kill")
            .arg("-0")
            .arg("--")
            .arg(format!("-{group}"))
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .is_ok_and(|status| status.success())
    }

    #[cfg(not(unix))]
    fn group_alive(&mut self) -> bool {
        false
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

#[cfg(all(test, unix))]
mod tests {
    use super::*;

    fn options() -> Options {
        Options {
            server_url: "http://localhost:1".into(),
            namespace: "contract".into(),
            task_queue: "q".into(),
            sdk: None,
            api_key: None,
            result_timeout: Duration::from_secs(1),
            parallel: 1,
            restart_command: None,
            worker_command: None,
        }
    }

    /// A worker the shell runs as its child, not in its place, still gets
    /// to finish its graceful stop: the stop waits for the whole group, not
    /// only for the shell, which exits on `SIGTERM` at once.
    #[tokio::test]
    async fn a_worker_under_the_shell_finishes_its_stop() {
        let dir = std::env::temp_dir().join(format!("orcher-verify-stop-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let done = dir.join("stopped");
        let ready = dir.join("ready");
        // The trap stands for a worker's shutdown work; the trailing `true`
        // keeps the outer shell from running the inner one in its place.
        let command = format!(
            "sh -c 'trap \"sleep 0.5; touch {done}; exit 0\" TERM; touch {ready}; \
             while :; do sleep 0.1; done'; true",
            done = done.display(),
            ready = ready.display(),
        );
        let worker = Worker::start(&command, &options(), "q", Role::Full).unwrap();
        for _ in 0..100 {
            if ready.exists() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert!(ready.exists(), "the worker never started");
        worker.stop().await;
        assert!(
            done.exists(),
            "the worker was killed before its stop finished"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }
}
