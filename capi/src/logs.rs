//! Core's log events, handed to the language the way work is.
//!
//! A language that loads this library has no tracing subscriber of its own
//! in it, so without this every warning core logs (a payload it cannot
//! open, a connection it lost) would be dropped. The first runtime installs
//! a subscriber that keeps core's own events, at the level the language set
//! ([`orcher_log_level`], warn by default), in a bounded queue. The language
//! takes them one by one with `orcher_log_next` and writes them through its
//! own logging. Nothing calls into the language.
//!
//! Tracing is process-wide, so the queue and the level are too: every
//! runtime's `orcher_log_next` takes from the same queue.

use std::collections::{BTreeMap, VecDeque};
use std::fmt::Write as _;
use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::{Mutex, MutexGuard, Once, OnceLock};
use std::time::SystemTime;

use orcher_proto::host::v1::{LogLevel, LogRecord};
use orcher_proto::prost_types::Timestamp;
use tokio::sync::Notify;
use tracing::field::{Field, Visit};
use tracing::subscriber::Interest;
use tracing::{Event, Level, Metadata, Subscriber};
use tracing_subscriber::layer::{Context, Layer, SubscriberExt};

/// The most records kept for the language; past it the oldest is dropped.
pub(crate) const CAPACITY: usize = 1024;

/// The targets whose events are kept: core's, and this library's.
const TARGETS: [&str; 2] = ["orcher_sdk_core", "orcher_core"];

/// The level until the language sets one.
const DEFAULT_LEVEL: u8 = LogLevel::Warn as u8;

/// The least severe level kept, as a [`LogLevel`] number; 0 keeps none.
static LEVEL: AtomicU8 = AtomicU8::new(DEFAULT_LEVEL);

struct Queue {
    records: VecDeque<LogRecord>,
    /// Records dropped since the language last took one: all of them older
    /// than every record still queued, since the oldest is dropped first.
    dropped: u64,
}

struct Logs {
    queue: Mutex<Queue>,
    ready: Notify,
}

fn logs() -> &'static Logs {
    static LOGS: OnceLock<Logs> = OnceLock::new();
    LOGS.get_or_init(|| Logs {
        queue: Mutex::new(Queue {
            records: VecDeque::new(),
            dropped: 0,
        }),
        ready: Notify::new(),
    })
}

impl Logs {
    fn queue(&self) -> MutexGuard<'_, Queue> {
        self.queue.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn push(&self, record: LogRecord) {
        {
            let mut queue = self.queue();
            if queue.records.len() >= CAPACITY {
                queue.records.pop_front();
                queue.dropped += 1;
            }
            queue.records.push_back(record);
        }
        self.ready.notify_one();
    }

    fn pop(&self) -> Option<LogRecord> {
        let mut queue = self.queue();
        let mut record = queue.records.pop_front()?;
        record.dropped_before = std::mem::take(&mut queue.dropped);
        Some(record)
    }
}

/// The next record, once there is one.
pub(crate) async fn next() -> LogRecord {
    let logs = logs();
    loop {
        // Registered before looking, so a record pushed in between wakes it.
        let ready = logs.ready.notified();
        if let Some(record) = logs.pop() {
            return record;
        }
        ready.await;
    }
}

/// Sets the least severe level kept, returning the one before; `None` for a
/// number that is no level (nothing changes then).
pub(crate) fn set_level(level: i32) -> Option<u8> {
    let level = u8::try_from(level)
        .ok()
        .filter(|level| *level <= LogLevel::Error as u8)?;
    Some(LEVEL.swap(level, Ordering::Relaxed))
}

/// Installs the subscriber, once per process. A process that already has a
/// global subscriber keeps it: then no record is queued.
pub(crate) fn install() {
    static INSTALL: Once = Once::new();
    INSTALL.call_once(|| {
        let subscriber = tracing_subscriber::registry().with(Collect);
        let _ = tracing::subscriber::set_global_default(subscriber);
    });
}

fn number(level: &Level) -> u8 {
    (match *level {
        Level::TRACE => LogLevel::Trace,
        Level::DEBUG => LogLevel::Debug,
        Level::INFO => LogLevel::Info,
        Level::WARN => LogLevel::Warn,
        Level::ERROR => LogLevel::Error,
    }) as u8
}

fn kept(metadata: &Metadata<'_>) -> bool {
    let least = LEVEL.load(Ordering::Relaxed);
    least != 0
        && number(metadata.level()) >= least
        && TARGETS.iter().any(|target| {
            metadata
                .target()
                .strip_prefix(target)
                .is_some_and(|rest| rest.is_empty() || rest.starts_with("::"))
        })
}

/// The layer that queues core's events.
struct Collect;

impl<S: Subscriber> Layer<S> for Collect {
    fn register_callsite(&self, metadata: &'static Metadata<'static>) -> Interest {
        if TARGETS
            .iter()
            .any(|target| metadata.target().starts_with(target))
        {
            // The level can change, so ask again each time.
            Interest::sometimes()
        } else {
            Interest::never()
        }
    }

    fn enabled(&self, metadata: &Metadata<'_>, _: Context<'_, S>) -> bool {
        kept(metadata)
    }

    fn on_event(&self, event: &Event<'_>, _: Context<'_, S>) {
        let metadata = event.metadata();
        if !kept(metadata) {
            return;
        }
        let mut fields = Fields::default();
        event.record(&mut fields);
        let level = number(metadata.level());
        logs().push(LogRecord {
            level: i32::from(level),
            target: metadata.target().to_string(),
            message: fields.message,
            fields: fields.others.into_iter().collect(),
            time: Some(Timestamp::from(SystemTime::now())),
            ..Default::default()
        });
    }
}

#[derive(Default)]
struct Fields {
    message: String,
    others: BTreeMap<String, String>,
}

impl Visit for Fields {
    fn record_str(&mut self, field: &Field, value: &str) {
        if field.name() == "message" {
            self.message = value.to_string();
        } else {
            self.others
                .insert(field.name().to_string(), value.to_string());
        }
    }

    fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
        let mut text = String::new();
        let _ = write!(text, "{value:?}");
        if field.name() == "message" {
            self.message = text;
        } else {
            self.others.insert(field.name().to_string(), text);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn record(message: &str) -> LogRecord {
        LogRecord {
            message: message.to_string(),
            ..Default::default()
        }
    }

    #[test]
    fn a_full_queue_drops_the_oldest_and_says_how_many() {
        let logs = Logs {
            queue: Mutex::new(Queue {
                records: VecDeque::new(),
                dropped: 0,
            }),
            ready: Notify::new(),
        };
        for i in 0..CAPACITY + 3 {
            logs.push(record(&i.to_string()));
        }
        let first = logs.pop().unwrap();
        assert_eq!(first.message, "3");
        assert_eq!(first.dropped_before, 3);
        assert_eq!(logs.pop().unwrap().dropped_before, 0);
    }

    #[test]
    fn only_levels_can_be_set() {
        assert_eq!(set_level(6), None);
        assert_eq!(set_level(-1), None);
        let before = set_level(LogLevel::Error as i32).unwrap();
        assert_eq!(set_level(0), Some(LogLevel::Error as u8));
        assert_eq!(set_level(i32::from(before)), Some(0));
    }
}
