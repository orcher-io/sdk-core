//! A call whose HTTP/2 stream or connection was cut before the engine
//! answered.
//!
//! tonic reports a stream reset (RST_STREAM) or a connection torn down
//! (GOAWAY, a broken socket) as `Internal`, as the gRPC specification maps
//! most HTTP/2 errors, for example `h2 protocol error: http2 error` when an
//! engine is killed mid-call. That is no answer from the engine: the call
//! may or may not have reached it, and the engine behind it is going away,
//! not failing. It is restated as `Unavailable`, which is what callers wait
//! out or retry, as a connection that could not be made is.

use std::error::Error as _;

use tonic::{Code, Status};

/// The message for a call cut before the engine answered.
pub(crate) fn message(status: &Status) -> String {
    format!(
        "the connection to the engine was cut before it answered: {}",
        status.message()
    )
}

/// Whether `status` came from the HTTP/2 layer or the connection under it,
/// judged by its source errors, never by its message.
pub(crate) fn is_cut(status: &Status) -> bool {
    if !matches!(status.code(), Code::Internal | Code::Unknown) {
        return false;
    }
    let mut source = status.source();
    while let Some(error) = source {
        if error.downcast_ref::<h2::Error>().is_some()
            || error.downcast_ref::<std::io::Error>().is_some()
        {
            return true;
        }
        source = error.source();
    }
    false
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_reset_stream_or_a_torn_down_connection_is_cut() {
        for reason in [
            h2::Reason::NO_ERROR,
            h2::Reason::INTERNAL_ERROR,
            h2::Reason::PROTOCOL_ERROR,
        ] {
            let status = Status::from_error(Box::new(h2::Error::from(reason)));
            assert_eq!(
                status.code(),
                Code::Internal,
                "{reason:?}: as tonic reports it"
            );
            assert!(is_cut(&status), "{reason:?}");
        }
        let broken = Status::from_error(Box::new(std::io::Error::from(
            std::io::ErrorKind::ConnectionReset,
        )));
        assert!(is_cut(&broken));
    }

    #[test]
    fn an_answer_from_the_engine_is_not() {
        assert!(!is_cut(&Status::internal("h2 protocol error: http2 error")));
        assert!(!is_cut(&Status::invalid_argument("no")));
    }
}
