//! The wire: the only code that converts between the generated protocol
//! types (`orcher-proto`) and this crate's own types.
//!
//! Generated types are the wire format, not this crate's vocabulary. Keeping
//! every conversion here means a change to the protocol is a change in one
//! place, and the rest of the crate speaks its own types. `scripts/
//! check-wire-boundary.sh` keeps generated types from spreading elsewhere.

pub(crate) mod checkpoint;
pub(crate) mod client;
pub(crate) mod client_protocol;
pub(crate) mod engine;
pub(crate) mod history;
pub(crate) mod host;
pub(crate) mod journal_parts;
pub(crate) mod options;
pub(crate) mod registration_warnings;
pub(crate) mod run_check;
pub(crate) mod seal;
pub(crate) mod session;
pub(crate) mod status;
pub(crate) mod stream;
pub(crate) mod task_queue;
