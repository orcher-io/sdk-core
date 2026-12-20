//! Long-polling the engine for work, and reporting how the work went.
//!
//! - [`polling`]: one poller for each kind of work.
//! - `completion`: sends completions and failure reports, retries them, and
//!   hands the tasks the engine returns eagerly to the task driver.
//! - `scope`: which runs a workflow poll may take while every live-run place
//!   is taken.

pub(crate) mod completion;
pub mod polling;
pub mod scaler;
pub(crate) mod scope;

pub use completion::CompletionRetryConfig;
pub use polling::{TaskExecutionTask, WorkflowExecutionTask};
