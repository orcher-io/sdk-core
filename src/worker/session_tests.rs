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
    let (out, sent) = mpsc::unbounded_channel();
    *session.out.lock().unwrap() = Some(out);
    session.link.send_replace(Link {
        generation,
        up: true,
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
    session.tasks.sender.send((2, task("new"))).unwrap();
    let pushed = source.next(Vec::new(), SHORT, Scope::default()).await;
    let ids: Vec<_> = pushed
        .iter()
        .map(|(task, _)| task.task_id.as_str())
        .collect();
    assert_eq!(ids, ["new"]);
    let granted = grants(&sent_messages(&mut sent));
    assert_eq!(granted.iter().map(|grant| grant.grant).sum::<u32>(), 2);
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
