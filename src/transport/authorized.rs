//! A channel that sends every call with the current API key.
//!
//! The key is read from the connection's [`Credentials`] as each call is
//! sent, so a token renewed while a worker runs is on its next call. A call
//! the engine refuses as UNAUTHENTICATED before any answer renews the token
//! and, if that gave a different one, is sent once more with it: the
//! engine's auth layer refuses before a handler runs, so nothing ran the
//! first time. A call whose body is still streaming when it is sent (the
//! worker session, a payload upload) cannot be sent again; its caller opens
//! it again, as after any other end. PERMISSION_DENIED is never resent.

use std::collections::VecDeque;
use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll};

use bytes::Bytes;
use http_body::{Body, Frame, SizeHint};
use tonic::body::BoxBody;
use tonic::codegen::{http, Service};

use super::api_key::Credentials;

/// Sends each call on `inner` with the current token of its credentials; a
/// channel with none sends calls as they are.
#[derive(Debug, Clone)]
pub struct Authorized<S> {
    inner: S,
    credentials: Option<Credentials>,
}

impl<S> Authorized<S> {
    /// Sends calls on `inner` with the token `credentials` holds.
    pub fn new(inner: S, credentials: Option<Credentials>) -> Self {
        Self { inner, credentials }
    }
}

/// The gRPC code in a trailers-only answer: how an error sent before any
/// response message arrives.
fn refused_code(headers: &http::HeaderMap) -> Option<i32> {
    headers
        .get("grpc-status")
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.parse::<i32>().ok())
}

impl<S> Service<http::Request<BoxBody>> for Authorized<S>
where
    S: Service<http::Request<BoxBody>, Response = http::Response<BoxBody>> + Clone + Send + 'static,
    S::Future: Send + 'static,
    S::Error: Send + 'static,
{
    type Response = S::Response;
    type Error = S::Error;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, request: http::Request<BoxBody>) -> Self::Future {
        let Some(credentials) = self.credentials.clone() else {
            return Box::pin(self.inner.call(request));
        };
        // The service that was made ready is the one to call; a clone is
        // readied again for a resend.
        let clone = self.inner.clone();
        let mut inner = std::mem::replace(&mut self.inner, clone);
        Box::pin(async move {
            let (header, generation) = match credentials.header().await {
                Ok(found) => found,
                Err(status) => return Ok(status.into_http()),
            };
            let (mut parts, body) = request.into_parts();
            parts.headers.insert(http::header::AUTHORIZATION, header);
            if !credentials.renews() {
                return inner.call(http::Request::from_parts(parts, body)).await;
            }
            let (body, replay) = Buffered::take(body).await;
            let first = http::Request::from_parts(parts.clone(), body);
            let response = inner.call(first).await?;
            if refused_code(response.headers()) != Some(tonic::Code::Unauthenticated as i32) {
                return Ok(response);
            }
            if !credentials.refused(generation).await {
                return Ok(response);
            }
            let Some(frames) = replay else {
                return Ok(response);
            };
            let Ok((header, _)) = credentials.header().await else {
                return Ok(response);
            };
            parts.headers.insert(http::header::AUTHORIZATION, header);
            futures::future::poll_fn(|cx| inner.poll_ready(cx)).await?;
            inner
                .call(http::Request::from_parts(parts, Buffered::replay(frames)))
                .await
        })
    }
}

/// A request body read ahead as far as it is ready, so a call whose whole
/// body was ready can be sent again.
struct Buffered {
    frames: VecDeque<Bytes>,
    /// A frame read ahead that was not data (trailers, or an error), sent
    /// after the data frames as it came.
    odd: Option<Result<Frame<Bytes>, tonic::Status>>,
    rest: Option<BoxBody>,
}

impl Buffered {
    /// Reads `body` while its frames are ready. A body that ends is kept to
    /// send again (the frames share their bytes, so nothing is copied); one
    /// that waits for more is a stream, sent on as it comes.
    async fn take(mut body: BoxBody) -> (BoxBody, Option<Vec<Bytes>>) {
        let mut frames = Vec::new();
        let mut odd = None;
        let ended = futures::future::poll_fn(|cx| loop {
            match Pin::new(&mut body).poll_frame(cx) {
                Poll::Ready(None) => return Poll::Ready(true),
                Poll::Ready(Some(Ok(frame))) => match frame.into_data() {
                    Ok(data) => frames.push(data),
                    // A gRPC request has no trailers; one that has is sent
                    // on as a stream.
                    Err(frame) => {
                        odd = Some(Ok(frame));
                        return Poll::Ready(false);
                    }
                },
                Poll::Ready(Some(Err(status))) => {
                    odd = Some(Err(status));
                    return Poll::Ready(false);
                }
                Poll::Pending => return Poll::Ready(false),
            }
        })
        .await;
        if ended {
            let replay = frames.clone();
            (Self::replay(frames), Some(replay))
        } else {
            (
                tonic::body::boxed(Self {
                    frames: frames.into(),
                    odd,
                    rest: Some(body),
                }),
                None,
            )
        }
    }

    fn replay(frames: Vec<Bytes>) -> BoxBody {
        tonic::body::boxed(Self {
            frames: frames.into(),
            odd: None,
            rest: None,
        })
    }
}

impl Body for Buffered {
    type Data = Bytes;
    type Error = tonic::Status;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, tonic::Status>>> {
        if let Some(data) = self.frames.pop_front() {
            return Poll::Ready(Some(Ok(Frame::data(data))));
        }
        if let Some(odd) = self.odd.take() {
            return Poll::Ready(Some(odd));
        }
        match self.rest.as_mut() {
            Some(rest) => Pin::new(rest).poll_frame(cx),
            None => Poll::Ready(None),
        }
    }

    fn is_end_stream(&self) -> bool {
        self.frames.is_empty()
            && self.odd.is_none()
            && self.rest.as_ref().is_none_or(Body::is_end_stream)
    }

    fn size_hint(&self) -> SizeHint {
        let held: u64 = self.frames.iter().map(|data| data.len() as u64).sum();
        match &self.rest {
            None => SizeHint::with_exact(held),
            Some(rest) => {
                let rest = rest.size_hint();
                let mut hint = SizeHint::new();
                hint.set_lower(held + rest.lower());
                if let Some(upper) = rest.upper() {
                    hint.set_upper(held + upper);
                }
                hint
            }
        }
    }
}

#[cfg(test)]
#[path = "authorized_tests.rs"]
mod tests;
