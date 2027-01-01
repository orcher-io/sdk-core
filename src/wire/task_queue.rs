//! The engine's answer on who polls a task queue (`DescribeTaskQueue`), as
//! the warning for a queue no worker polls reads it.

use std::time::Duration;

use orcher_proto::orcher::v1 as proto;

/// The window an engine that names none counts pollers over.
const DEFAULT_WINDOW: Duration = Duration::from_secs(60);

/// What an engine's answer says of a queue's workflow workers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Served {
    /// A workflow worker polled the queue lately, or its workers start on
    /// demand: nothing to warn of.
    Yes,
    /// No workflow worker polled the queue within `within`, nor before it
    /// as far as the engine remembers.
    No { within: Duration },
}

/// The question for `task_queue` in `namespace`.
pub(crate) fn describe(namespace: &str, task_queue: &str) -> proto::DescribeTaskQueueRequest {
    proto::DescribeTaskQueueRequest {
        namespace: namespace.to_string(),
        task_queue: task_queue.to_string(),
        ..Default::default()
    }
}

/// Whether `answer` shows a workflow worker for the queue. A worker whose
/// every slot has been busy has no poll open, so one the engine saw poll
/// before the window (`workflow_last_polled_at`) counts too.
pub(crate) fn served(answer: &proto::DescribeTaskQueueResponse) -> Served {
    let workflow_poller = answer
        .pollers
        .iter()
        .any(|poller| poller.kind == proto::TaskQueuePollerKind::Workflow as i32);
    if answer.scaled_on_demand || workflow_poller || answer.workflow_last_polled_at.is_some() {
        return Served::Yes;
    }
    let within = answer
        .pollers_seen_within
        .and_then(|window| {
            let seconds = u64::try_from(window.seconds).ok()?;
            let nanos = u32::try_from(window.nanos).ok()?;
            Some(Duration::new(seconds, nanos))
        })
        .filter(|window| !window.is_zero())
        .unwrap_or(DEFAULT_WINDOW);
    Served::No { within }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn poller(kind: proto::TaskQueuePollerKind) -> proto::TaskQueuePoller {
        proto::TaskQueuePoller {
            kind: kind as i32,
            ..Default::default()
        }
    }

    #[test]
    fn only_a_workflow_worker_serves_a_start() {
        let mut answer = proto::DescribeTaskQueueResponse::default();
        assert_eq!(
            served(&answer),
            Served::No {
                within: DEFAULT_WINDOW
            }
        );
        answer
            .pollers
            .push(poller(proto::TaskQueuePollerKind::Task));
        assert_eq!(
            served(&answer),
            Served::No {
                within: DEFAULT_WINDOW
            }
        );
        answer
            .pollers
            .push(poller(proto::TaskQueuePollerKind::Workflow));
        assert_eq!(served(&answer), Served::Yes);
    }

    #[test]
    fn a_busy_worker_or_one_started_on_demand_serves_it() {
        let busy = proto::DescribeTaskQueueResponse {
            workflow_last_polled_at: Some(Default::default()),
            ..Default::default()
        };
        assert_eq!(served(&busy), Served::Yes);
        let on_demand = proto::DescribeTaskQueueResponse {
            scaled_on_demand: true,
            ..Default::default()
        };
        assert_eq!(served(&on_demand), Served::Yes);
    }

    #[test]
    fn the_window_is_the_engines() {
        let answer = proto::DescribeTaskQueueResponse {
            pollers_seen_within: Some(orcher_proto::prost_types::Duration {
                seconds: 90,
                nanos: 0,
            }),
            ..Default::default()
        };
        assert_eq!(
            served(&answer),
            Served::No {
                within: Duration::from_secs(90)
            }
        );
    }
}
