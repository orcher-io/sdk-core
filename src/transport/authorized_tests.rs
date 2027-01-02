use super::*;

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use crate::ApiKeyToken;

/// A token whose calls wait, and for how many of them.
type Hold = (String, Arc<tokio::sync::Barrier>);

/// What an engine saw of one call.
#[derive(Debug, Clone)]
struct Seen {
    authorization: Option<String>,
    body: Vec<u8>,
}

/// An engine that answers each call with the next gRPC code it is given
/// (OK once they run out), recording what it was sent.
#[derive(Clone, Default)]
struct Engine {
    answers: Arc<Mutex<VecDeque<tonic::Code>>>,
    seen: Arc<Mutex<Vec<Seen>>>,
    /// Refuse every token but this one, when set.
    only: Arc<Mutex<Option<String>>>,
    /// Holds calls with this token until as many have arrived as the
    /// barrier waits for, so they are refused at once.
    hold: Arc<Mutex<Option<Hold>>>,
}

impl Engine {
    fn answering(codes: &[tonic::Code]) -> Self {
        let engine = Self::default();
        engine.answers.lock().unwrap().extend(codes.iter().copied());
        engine
    }

    fn seen(&self) -> Vec<Seen> {
        self.seen.lock().unwrap().clone()
    }
}

async fn read_body(mut body: BoxBody) -> Vec<u8> {
    let mut out = Vec::new();
    while let Some(frame) = futures::future::poll_fn(|cx| Pin::new(&mut body).poll_frame(cx)).await
    {
        if let Ok(data) = frame.unwrap().into_data() {
            out.extend_from_slice(&data);
        }
    }
    out
}

impl Service<http::Request<BoxBody>> for Engine {
    type Response = http::Response<BoxBody>;
    type Error = std::convert::Infallible;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, request: http::Request<BoxBody>) -> Self::Future {
        let engine = self.clone();
        Box::pin(async move {
            let (parts, body) = request.into_parts();
            let authorization = parts
                .headers
                .get(http::header::AUTHORIZATION)
                .map(|value| value.to_str().unwrap().to_string());
            let body = read_body(body).await;
            let held = engine.hold.lock().unwrap().clone();
            if let Some((token, barrier)) = held {
                if authorization.as_deref() == Some(token.as_str()) {
                    barrier.wait().await;
                }
            }
            let refused = engine
                .only
                .lock()
                .unwrap()
                .as_ref()
                .is_some_and(|only| authorization.as_deref() != Some(only.as_str()));
            engine.seen.lock().unwrap().push(Seen {
                authorization,
                body,
            });
            let code = if refused {
                tonic::Code::Unauthenticated
            } else {
                engine
                    .answers
                    .lock()
                    .unwrap()
                    .pop_front()
                    .unwrap_or(tonic::Code::Ok)
            };
            Ok(tonic::Status::new(code, "answer").into_http())
        })
    }
}

fn request(body: &'static [u8]) -> http::Request<BoxBody> {
    http::Request::new(tonic::body::boxed(http_body_util_full(body)))
}

/// A body of `bytes` that is ready at once, as a unary call's is.
fn http_body_util_full(bytes: &'static [u8]) -> Buffered {
    Buffered {
        frames: [Bytes::from_static(bytes)].into(),
        odd: None,
        rest: None,
    }
}

fn code_of(response: &http::Response<BoxBody>) -> Option<i32> {
    refused_code(response.headers())
}

/// A provider that hands out `token-1`, `token-2`, ... and counts its calls.
fn counting_provider() -> (Credentials, Arc<AtomicUsize>) {
    let calls = Arc::new(AtomicUsize::new(0));
    let counted = Arc::clone(&calls);
    let credentials = Credentials::provider(move || {
        let call = counted.fetch_add(1, Ordering::SeqCst) + 1;
        async move { Ok(ApiKeyToken::new(format!("token-{call}"))) }
    });
    (credentials, calls)
}

async fn send(channel: &mut Authorized<Engine>, body: &'static [u8]) -> http::Response<BoxBody> {
    futures::future::poll_fn(|cx| channel.poll_ready(cx))
        .await
        .unwrap();
    channel.call(request(body)).await.unwrap()
}

#[tokio::test]
async fn every_call_carries_the_current_token() {
    let engine = Engine::default();
    let mut channel = Authorized::new(engine.clone(), Some(Credentials::key("fixed")));
    send(&mut channel, b"one").await;
    let mut plain = Authorized::new(engine.clone(), None);
    send(&mut plain, b"two").await;
    let seen = engine.seen();
    assert_eq!(seen[0].authorization.as_deref(), Some("Bearer fixed"));
    assert_eq!(seen[1].authorization, None);
}

#[tokio::test]
async fn a_refused_call_is_sent_once_more_with_a_renewed_token() {
    let engine = Engine::default();
    *engine.only.lock().unwrap() = Some("Bearer token-2".into());
    let (credentials, calls) = counting_provider();
    let mut channel = Authorized::new(engine.clone(), Some(credentials));
    let response = send(&mut channel, b"the request").await;
    assert_eq!(code_of(&response), Some(0));
    let seen = engine.seen();
    assert_eq!(seen.len(), 2);
    assert_eq!(seen[0].authorization.as_deref(), Some("Bearer token-1"));
    assert_eq!(seen[1].authorization.as_deref(), Some("Bearer token-2"));
    assert_eq!(seen[1].body, b"the request", "the same body again");
    assert_eq!(calls.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn a_call_is_not_sent_again_with_the_token_it_was_refused_with() {
    let engine = Engine::answering(&[tonic::Code::Unauthenticated]);
    let credentials = Credentials::provider(|| async { Ok(ApiKeyToken::new("same")) });
    let mut channel = Authorized::new(engine.clone(), Some(credentials));
    let response = send(&mut channel, b"x").await;
    assert_eq!(
        code_of(&response),
        Some(tonic::Code::Unauthenticated as i32)
    );
    assert_eq!(engine.seen().len(), 1);
}

#[tokio::test]
async fn permission_denied_and_other_failures_are_never_resent() {
    for code in [
        tonic::Code::PermissionDenied,
        tonic::Code::Unavailable,
        tonic::Code::InvalidArgument,
    ] {
        let engine = Engine::answering(&[code]);
        let (credentials, calls) = counting_provider();
        let mut channel = Authorized::new(engine.clone(), Some(credentials));
        let response = send(&mut channel, b"x").await;
        assert_eq!(code_of(&response), Some(code as i32));
        assert_eq!(engine.seen().len(), 1, "{code:?}");
        assert_eq!(calls.load(Ordering::SeqCst), 1, "{code:?}: no renewal");
    }
}

#[tokio::test]
async fn a_call_still_streaming_is_not_sent_again() {
    let engine = Engine::default();
    *engine.only.lock().unwrap() = Some("Bearer token-2".into());
    let (credentials, _) = counting_provider();
    let mut channel = Authorized::new(engine.clone(), Some(credentials));
    // A body whose second message is not ready when the call is sent.
    let (sender, receiver) = tokio::sync::oneshot::channel::<()>();
    let stream = futures::stream::unfold((0, Some(receiver)), |(step, receiver)| async move {
        match step {
            0 => Some((
                Ok::<_, tonic::Status>(Frame::data(Bytes::from_static(b"first"))),
                (1, receiver),
            )),
            1 => {
                let _ = receiver?.await;
                None
            }
            _ => None,
        }
    });
    let body = tonic::body::boxed(http_body_stream(stream));
    futures::future::poll_fn(|cx| channel.poll_ready(cx))
        .await
        .unwrap();
    let call = channel.call(http::Request::new(body));
    let ended = tokio::spawn(async move {
        tokio::task::yield_now().await;
        let _ = sender.send(());
    });
    let response = call.await.unwrap();
    ended.await.unwrap();
    assert_eq!(
        code_of(&response),
        Some(tonic::Code::Unauthenticated as i32)
    );
    let seen = engine.seen();
    assert_eq!(seen.len(), 1);
    assert_eq!(seen[0].body, b"first");
}

/// A body made of a stream of frames.
fn http_body_stream<S>(stream: S) -> impl Body<Data = Bytes, Error = tonic::Status> + Send + 'static
where
    S: futures::Stream<Item = Result<Frame<Bytes>, tonic::Status>> + Send + 'static,
{
    struct Streamed<S>(Pin<Box<S>>);
    impl<S> Body for Streamed<S>
    where
        S: futures::Stream<Item = Result<Frame<Bytes>, tonic::Status>>,
    {
        type Data = Bytes;
        type Error = tonic::Status;
        fn poll_frame(
            mut self: Pin<&mut Self>,
            cx: &mut Context<'_>,
        ) -> Poll<Option<Result<Frame<Bytes>, tonic::Status>>> {
            self.0.as_mut().poll_next(cx)
        }
    }
    Streamed(Box::pin(stream))
}

#[tokio::test]
async fn fifty_calls_refused_at_once_share_one_renewal() {
    let engine = Engine::default();
    *engine.only.lock().unwrap() = Some("Bearer token-2".into());
    let (credentials, calls) = counting_provider();
    // Every call first has the first token, and is refused with the rest.
    credentials.header().await.unwrap();
    *engine.hold.lock().unwrap() = Some((
        "Bearer token-1".into(),
        Arc::new(tokio::sync::Barrier::new(50)),
    ));
    let channel = Authorized::new(engine.clone(), Some(credentials));
    let calls_sent = (0..50).map(|_| {
        let mut channel = channel.clone();
        tokio::spawn(async move { send(&mut channel, b"x").await })
    });
    for response in futures::future::join_all(calls_sent).await {
        assert_eq!(code_of(&response.unwrap()), Some(0));
    }
    assert_eq!(
        calls.load(Ordering::SeqCst),
        2,
        "the first token and one renewal"
    );
    assert_eq!(engine.seen().len(), 100);
}

#[tokio::test]
async fn a_source_with_no_token_fails_the_call_instead_of_sending_it_bare() {
    let engine = Engine::default();
    let credentials = Credentials::provider(|| async { Err("down".to_string()) });
    let mut channel = Authorized::new(engine.clone(), Some(credentials));
    let response = send(&mut channel, b"x").await;
    assert_eq!(code_of(&response), Some(tonic::Code::Unavailable as i32));
    assert!(engine.seen().is_empty());
}
