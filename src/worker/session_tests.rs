use super::*;
use crate::worker::governor::Credits;
use orcher_proto::orcher::v1::{
    PollTaskExecutionRequest, PollTaskExecutionResponse, PollWorkflowExecutionRequest, SessionHello,
};

/// A credit message, as sent.
#[derive(Debug)]
struct Grant {
    kind: Kind,
    task_queue: String,
    grant: u32,
    withdraw: u32,
    held_runs_only: bool,
    or_journal_up_to: u32,
}

/// Put `session` on a stream of `generation`, and return what it sends.
fn link(session: &Session, generation: u64) -> mpsc::UnboundedReceiver<Outbound> {
    link_resuming(session, generation, generation)
}

/// Put `session` on a stream of `generation`, of the session `lineage`.
fn link_resuming(
    session: &Session,
    generation: u64,
    lineage: u64,
) -> mpsc::UnboundedReceiver<Outbound> {
    let (out, sent) = mpsc::unbounded_channel();
    *session.out.lock().unwrap() = Some(out);
    session.link.send_replace(Link {
        generation,
        up: true,
        lineage,
    });
    sent
}

fn sent_messages(sent: &mut mpsc::UnboundedReceiver<Outbound>) -> Vec<Outbound> {
    std::iter::from_fn(|| sent.try_recv().ok()).collect()
}

fn grants(messages: &[Outbound]) -> Vec<Grant> {
    messages
        .iter()
        .filter_map(|message| match message.clone() {
            Outbound::Credit {
                kind,
                task_queue,
                grant,
                withdraw,
                held_runs_only,
                or_journal_up_to,
            } => Some(Grant {
                kind,
                task_queue,
                grant,
                withdraw,
                held_runs_only,
                or_journal_up_to,
            }),
            _ => None,
        })
        .collect()
}

fn task(id: &str) -> PollTaskExecutionResponse {
    PollTaskExecutionResponse {
        task_id: id.to_string(),
        ..Default::default()
    }
}

fn task_source(
    session: &Arc<Session>,
) -> (StreamSource<PollTaskExecutionResponse>, watch::Sender<bool>) {
    let (stop, shutdown) = watch::channel(false);
    let request = PollTaskExecutionRequest {
        task_queue: "q".to_string(),
        ..Default::default()
    };
    (session.tasks(&request, shutdown).unwrap(), stop)
}

async fn take(credits: &Credits, n: usize) -> Vec<Credit> {
    let mut taken = Vec::new();
    for _ in 0..n {
        taken.push(credits.acquire().await);
    }
    taken
}

const SHORT: Duration = Duration::from_millis(20);

#[tokio::test]
async fn grants_the_engine_the_credits_held_and_no_more() {
    let session = Session::new();
    let mut sent = link(&session, 1);
    let (mut source, _stop) = task_source(&session);
    let credits = Credits::new(4);

    assert!(source
        .next(take(&credits, 2).await, SHORT, Scope::default())
        .await
        .is_empty());
    let granted = grants(&sent_messages(&mut sent));
    assert_eq!(granted.len(), 1);
    assert_eq!(granted[0].grant, 2);
    assert_eq!(granted[0].task_queue, "q");
    assert_eq!(granted[0].kind, Kind::Task);

    // Nothing more held: nothing more granted.
    assert!(source
        .next(Vec::new(), SHORT, Scope::default())
        .await
        .is_empty());
    assert!(sent_messages(&mut sent).is_empty());

    // One pushed: it carries one of the credits held, and one more credit
    // tops the engine's back up to two.
    session.tasks.sender.send((1, task("a"))).unwrap();
    let pushed = source.next(Vec::new(), SHORT, Scope::default()).await;
    assert_eq!(pushed.len(), 1);
    assert_eq!(pushed[0].0.task_id, "a");
    assert!(pushed[0].1.is_some());
    assert_eq!(source.stashed(), 1);
    assert_eq!(credits.available(), 2);

    source
        .next(take(&credits, 1).await, SHORT, Scope::default())
        .await;
    let granted = grants(&sent_messages(&mut sent));
    assert_eq!(granted.iter().map(|grant| grant.grant).sum::<u32>(), 1);
}

#[tokio::test]
async fn drops_items_pushed_on_a_stream_that_ended() {
    let session = Session::new();
    let mut sent = link(&session, 1);
    let (mut source, _stop) = task_source(&session);
    let credits = Credits::new(2);
    source
        .next(take(&credits, 2).await, SHORT, Scope::default())
        .await;
    sent_messages(&mut sent);

    // The stream is opened again: what the old one pushed is stale, and the
    // new one is granted all the credit held.
    session.tasks.sender.send((1, task("old"))).unwrap();
    let mut sent = link(&session, 2);
    let pushed = source.next(Vec::new(), SHORT, Scope::default()).await;
    assert!(pushed.is_empty());
    let granted = grants(&sent_messages(&mut sent));
    assert_eq!(granted.iter().map(|grant| grant.grant).sum::<u32>(), 2);

    session.tasks.sender.send((2, task("new"))).unwrap();
    let pushed = source.next(Vec::new(), SHORT, Scope::default()).await;
    let ids: Vec<_> = pushed
        .iter()
        .map(|(task, _)| task.task_id.as_str())
        .collect();
    assert_eq!(ids, ["new"]);
}

/// A stream that resumed the session before: what that one pushed is still
/// the worker's, and only the credit not used by it is granted again.
#[tokio::test]
async fn keeps_items_pushed_on_a_session_that_resumed() {
    let session = Session::new();
    let mut sent = link(&session, 1);
    let (mut source, _stop) = task_source(&session);
    let credits = Credits::new(2);
    source
        .next(take(&credits, 2).await, SHORT, Scope::default())
        .await;
    sent_messages(&mut sent);

    session.tasks.sender.send((1, task("pushed"))).unwrap();
    let mut sent = link_resuming(&session, 2, 1);
    let pushed = source.next(Vec::new(), SHORT, Scope::default()).await;
    let ids: Vec<_> = pushed
        .iter()
        .map(|(task, credit)| {
            assert!(credit.is_some(), "an item without its credit");
            task.task_id.as_str()
        })
        .collect();
    assert_eq!(ids, ["pushed"]);
    let granted = grants(&sent_messages(&mut sent));
    assert_eq!(granted.iter().map(|grant| grant.grant).sum::<u32>(), 1);
}

/// On every new stream the runs held are restated whole, even when none
/// are, so a resumed session's list is replaced.
#[tokio::test]
async fn restates_the_runs_held_on_each_stream() {
    let session = Session::new();
    let (stop, shutdown) = watch::channel(false);
    let request = PollWorkflowExecutionRequest {
        task_queue: "q".to_string(),
        ..Default::default()
    };
    let mut source = session.activations(&request, shutdown).unwrap();
    for generation in 1..=2 {
        let mut sent = link_resuming(&session, generation, 1);
        source.next(Vec::new(), SHORT, Scope::default()).await;
        let held = sent_messages(&mut sent)
            .into_iter()
            .filter(|message| matches!(message, Outbound::Held { .. }))
            .count();
        assert_eq!(held, 1, "stream {generation}");
    }
    drop(stop);
}

#[tokio::test]
async fn takes_back_the_credit_not_used_when_dropped() {
    let session = Session::new();
    let mut sent = link(&session, 1);
    let (mut source, _stop) = task_source(&session);
    let credits = Credits::new(3);
    source
        .next(take(&credits, 3).await, SHORT, Scope::default())
        .await;
    session.tasks.sender.send((1, task("a"))).unwrap();
    let pushed = source.next(Vec::new(), SHORT, Scope::default()).await;
    sent_messages(&mut sent);

    drop(source);
    let granted = grants(&sent_messages(&mut sent));
    assert_eq!(granted.len(), 1);
    assert_eq!(granted[0].withdraw, 2);
    assert_eq!(granted[0].grant, 0);
    drop(pushed);
    assert_eq!(credits.available(), 3);
}

#[tokio::test]
async fn grants_nothing_while_no_stream_is_open() {
    let session = Session::new();
    let (mut source, _stop) = task_source(&session);
    let credits = Credits::new(1);
    assert!(source
        .next(take(&credits, 1).await, SHORT, Scope::default())
        .await
        .is_empty());
    assert_eq!(source.stashed(), 1);

    // Granted once the stream opens.
    let mut sent = link(&session, 1);
    source.next(Vec::new(), SHORT, Scope::default()).await;
    let granted = grants(&sent_messages(&mut sent));
    assert_eq!(granted.iter().map(|grant| grant.grant).sum::<u32>(), 1);
}

#[tokio::test]
async fn tells_the_engine_the_runs_held_and_the_restriction() {
    let session = Session::new();
    let mut sent = link(&session, 1);
    let (_stop, shutdown) = watch::channel(false);
    let request = PollWorkflowExecutionRequest {
        task_queue: "q".to_string(),
        ..Default::default()
    };
    let mut source = session.activations(&request, shutdown).unwrap();
    let credits = Credits::new(2);
    let scope = Scope {
        held_runs_only: true,
        or_journal_up_to: 7,
        runs: vec!["run-1".to_string()],
    };
    source
        .next(take(&credits, 1).await, SHORT, scope.clone())
        .await;
    let messages = sent_messages(&mut sent);
    let held: Vec<_> = messages
        .iter()
        .filter_map(|message| match message {
            Outbound::Held { runs } => Some(runs),
            _ => None,
        })
        .collect();
    assert_eq!(held, [&["run-1".to_string()]]);
    let granted = grants(&messages);
    assert_eq!(granted.len(), 1);
    assert!(granted[0].held_runs_only);
    assert_eq!(granted[0].or_journal_up_to, 7);
    assert_eq!(granted[0].kind, Kind::Activation);

    // The same again: nothing to tell.
    source.next(Vec::new(), SHORT, scope).await;
    assert!(sent_messages(&mut sent).is_empty());

    // Unrestricted again: the engine is told, with no new credit.
    source.next(Vec::new(), SHORT, Scope::default()).await;
    let messages = sent_messages(&mut sent);
    let granted = grants(&messages);
    assert_eq!(granted.len(), 1);
    assert_eq!(granted[0].grant, 0);
    assert!(!granted[0].held_runs_only);
}

#[test]
fn hello_carries_what_the_drivers_declared() {
    let session = Session::new();
    let (_stop, shutdown) = watch::channel(false);
    let workflows = PollWorkflowExecutionRequest {
        task_queue: "q".to_string(),
        renews_claims: true,
        history_cached: true,
        supported_step_ids: vec![4],
        ..Default::default()
    };
    let _activations = session.activations(&workflows, shutdown.clone()).unwrap();
    let tasks = PollTaskExecutionRequest {
        task_queue: "q".to_string(),
        task_capabilities: Some(Default::default()),
        ..Default::default()
    };
    let _tasks = session.tasks(&tasks, shutdown.clone()).unwrap();
    assert!(session.activations(&workflows, shutdown).is_none());

    let hello = session.hello(SessionHello {
        identity: "worker".to_string(),
        ..Default::default()
    });
    assert_eq!(hello.session_version, 1);
    assert_eq!(hello.identity, "worker");
    assert!(hello.renews_claims);
    assert!(hello.history_cached);
    assert_eq!(hello.supported_step_ids, [4]);
    assert!(hello.task_capabilities.is_some());
}

#[tokio::test]
async fn falling_back_ends_the_stream() {
    let session = Session::new();
    let _sent = link(&session, 1);
    assert!(!session.has_fallen_back());
    session.fall_back();
    assert!(session.has_fallen_back());
    tokio::time::timeout(SHORT, session.fell_back())
        .await
        .unwrap();
    assert!(!session.send(Outbound::Ping { nonce: 1 }));
}

#[tokio::test]
async fn a_worker_that_polls_learns_when_it_is_on_a_stream_again() {
    let session = Session::new();
    session.fall_back();
    let back = tokio::spawn({
        let session = Arc::clone(&session);
        async move { session.back_on_stream().await }
    });
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert!(!back.is_finished());
    session.fallen_back.send_replace(false);
    tokio::time::timeout(SHORT, back).await.unwrap().unwrap();
    assert!(!session.has_fallen_back());
}

#[test]
fn the_first_try_of_the_stream_waits_between_one_second_and_five_minutes() {
    assert_eq!(first_retry(Duration::ZERO), Duration::from_secs(1));
    assert_eq!(
        first_retry(Duration::from_millis(200)),
        Duration::from_secs(1)
    );
    assert_eq!(
        first_retry(Duration::from_secs(30)),
        Duration::from_secs(30)
    );
    assert_eq!(first_retry(Duration::MAX), Duration::from_secs(300));
    // The longest wait, doubled and spread, stays a wait.
    let longest = with_jitter((first_retry(Duration::MAX) * 2).min(RETRY_AT_MOST));
    assert!(longest <= RETRY_AT_MOST + RETRY_AT_MOST / 5);
}

#[test]
fn tries_of_the_stream_are_spread_by_up_to_a_fifth() {
    let wait = Duration::from_secs(30);
    for _ in 0..200 {
        let spread = with_jitter(wait);
        assert!(spread >= wait && spread <= wait + wait / 5, "{spread:?}");
    }
}

/// A session put on a stream, speaking for the `payments` namespace as
/// `worker-1`.
fn linked_session() -> (Arc<Session>, mpsc::UnboundedReceiver<Outbound>) {
    let session = Session::new();
    session.calls.lock().unwrap().caller = Some(("payments".to_string(), "worker-1".to_string()));
    let sent = link(&session, 1);
    (session, sent)
}

fn verdict() -> orcher_proto::orcher::v1::RecordReplayVerdictRequest {
    orcher_proto::orcher::v1::RecordReplayVerdictRequest {
        workflow_id: "order-7".to_string(),
        ..Default::default()
    }
}

/// The request id of the one message sent.
async fn sent_request(sent: &mut mpsc::UnboundedReceiver<Outbound>) -> u64 {
    match sent.recv().await {
        Some(Outbound::Request { request_id, .. }) => request_id,
        other => panic!("sent {other:?}"),
    }
}

fn reply(request_id: u64, refused: Option<(tonic::Code, &str)>) -> Inbound {
    Inbound::Reply(Reply::of(request_id, refused))
}

#[tokio::test]
async fn a_report_on_the_session_is_answered_by_its_request_id() {
    let (session, mut sent) = linked_session();
    let call = {
        let session = Arc::clone(&session);
        tokio::spawn(async move {
            session
                .call("payments", "worker-1", verdict, Duration::from_secs(5))
                .await
        })
    };
    let request_id = sent_request(&mut sent).await;
    assert!(session.route(reply(request_id, None), 1));
    assert!(matches!(call.await.unwrap(), Sent::Answered(_)));
}

#[tokio::test]
async fn a_report_whose_stream_ends_unanswered_fails_as_unavailable() {
    let (session, mut sent) = linked_session();
    let call = {
        let session = Arc::clone(&session);
        tokio::spawn(async move {
            session
                .call("payments", "worker-1", verdict, Duration::from_secs(5))
                .await
        })
    };
    sent_request(&mut sent).await;
    session.ended();
    match call.await.unwrap() {
        Sent::Failed(status) => assert_eq!(status.code(), tonic::Code::Unavailable),
        other => panic!("{other:?}"),
    }
    // With no stream open, the next goes as its own call, unsent here.
    let next = session
        .call("payments", "worker-1", verdict, Duration::from_secs(5))
        .await;
    assert!(matches!(next, Sent::Unary));
    assert!(sent.try_recv().is_err());
}

#[tokio::test]
async fn a_report_the_engine_does_not_serve_goes_as_its_own_call_from_then_on() {
    let (session, mut sent) = linked_session();
    let call = {
        let session = Arc::clone(&session);
        tokio::spawn(async move {
            session
                .call("payments", "worker-1", verdict, Duration::from_secs(5))
                .await
        })
    };
    let request_id = sent_request(&mut sent).await;
    session.route(
        reply(request_id, Some((tonic::Code::Unimplemented, "not yet"))),
        1,
    );
    assert!(matches!(call.await.unwrap(), Sent::Unary));

    let again = session
        .call("payments", "worker-1", verdict, Duration::from_secs(5))
        .await;
    assert!(matches!(again, Sent::Unary));
    assert!(sent.try_recv().is_err(), "sent again on the session");
}

#[tokio::test]
async fn a_refusal_on_the_session_is_the_calls_refusal() {
    let (session, mut sent) = linked_session();
    let call = {
        let session = Arc::clone(&session);
        tokio::spawn(async move {
            session
                .call("payments", "worker-1", verdict, Duration::from_secs(5))
                .await
        })
    };
    let request_id = sent_request(&mut sent).await;
    session.route(
        reply(request_id, Some((tonic::Code::NotFound, "no such run"))),
        1,
    );
    match call.await.unwrap() {
        Sent::Failed(status) => {
            assert_eq!(status.code(), tonic::Code::NotFound);
            assert_eq!(status.message(), "no such run");
        }
        other => panic!("{other:?}"),
    }
}

#[tokio::test]
async fn reports_from_another_namespace_or_identity_go_as_their_own_calls() {
    let (session, mut sent) = linked_session();
    for (namespace, identity) in [("billing", "worker-1"), ("payments", "worker-2")] {
        let call = session
            .call(namespace, identity, verdict, Duration::from_secs(5))
            .await;
        assert!(matches!(call, Sent::Unary));
    }
    assert!(sent.try_recv().is_err());
}

#[tokio::test]
async fn a_cancellation_reaches_the_task_it_names() {
    let session = Session::new();
    let cancelled = Arc::new(Mutex::new(Vec::new()));
    {
        let cancelled = Arc::clone(&cancelled);
        session.on_task_cancel(move |token| {
            cancelled.lock().unwrap().push(token.to_vec());
            true
        });
    }
    assert!(session.route(Inbound::CancelTask(b"token-1".to_vec()), 1));
    assert_eq!(*cancelled.lock().unwrap(), [b"token-1".to_vec()]);
}

/// A task pushed and never taken is handed back when its source goes, and
/// only the credit still unused is withdrawn.
#[tokio::test]
async fn hands_back_tasks_pushed_and_never_taken() {
    let session = Session::new();
    let mut sent = link(&session, 1);
    let (mut source, _stop) = task_source(&session);
    let credits = Credits::new(2);
    source
        .next(take(&credits, 2).await, SHORT, Scope::default())
        .await;
    sent_messages(&mut sent);

    let mut pushed = task("charge_0");
    pushed.task_token = b"token-1".to_vec();
    session.tasks.sender.send((1, pushed)).unwrap();
    drop(source);

    let messages = sent_messages(&mut sent);
    assert!(messages.iter().any(|message| matches!(
        message,
        Outbound::ReleaseTask { task_token, .. } if task_token == b"token-1"
    )));
    let withdrawn: u32 = grants(&messages).iter().map(|grant| grant.withdraw).sum();
    assert_eq!(withdrawn, 1);
}
