use super::*;

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

/// A directory of its own, removed when dropped.
struct TempDir(PathBuf);

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// A file with `contents` in a directory of its own.
fn token_file(contents: &str) -> (TempDir, PathBuf) {
    let dir = TempDir(std::env::temp_dir().join(format!("orcher-key-{}", uuid::Uuid::new_v4())));
    std::fs::create_dir_all(&dir.0).unwrap();
    let path = dir.0.join("token");
    std::fs::write(&path, contents).unwrap();
    (dir, path)
}

fn sent(header: &HeaderValue) -> &str {
    header.to_str().unwrap()
}

/// A JWT whose claims are `claims`, unsigned: core reads it only for timing.
fn jwt(claims: serde_json::Value) -> String {
    use base64::Engine;
    let encode = |value: &serde_json::Value| {
        base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(value.to_string())
    };
    format!(
        "{}.{}.signature",
        encode(&serde_json::json!({"alg": "RS256"})),
        encode(&claims)
    )
}

fn unix_now() -> u64 {
    SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .unwrap()
        .as_secs()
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

#[tokio::test]
async fn a_fixed_key_is_sent_as_it_is_and_kept_out_of_header_tables() {
    let credentials = Credentials::key("sk-live");
    credentials.prepare().unwrap();
    let (header, generation) = credentials.header().await.unwrap();
    assert_eq!(sent(&header), "Bearer sk-live");
    assert!(header.is_sensitive());
    assert!(!credentials.renews());
    // A refusal renews nothing and sends nothing again.
    assert!(!credentials.refused(generation).await);
}

#[test]
fn a_key_that_cannot_be_sent_is_a_start_error_that_does_not_show_it() {
    for key in ["bad\nkey-secret", "   "] {
        let error = Credentials::key(key).prepare().unwrap_err();
        assert!(matches!(error, Error::Configuration(_)), "{error}");
        assert!(!error.to_string().contains("secret"), "{error}");
    }
}

#[tokio::test]
async fn a_token_file_is_read_at_start_and_again_when_refused() {
    let (_dir, path) = token_file("first-token\n");
    let credentials = Credentials::file(&path);
    credentials.prepare().unwrap();
    let (header, generation) = credentials.header().await.unwrap();
    assert_eq!(sent(&header), "Bearer first-token");

    // The same contents: no new token, so the refused call is not resent.
    assert!(!credentials.refused(generation).await);

    // Kubernetes swaps the file for a new one.
    std::fs::write(path.with_extension("new"), "  second-token  ").unwrap();
    std::fs::rename(path.with_extension("new"), &path).unwrap();
    // Within five seconds of the last refusal, no renewal.
    assert!(!credentials.refused(generation).await);
    credentials.inner.state.lock().refusal_answered_at = None;
    assert!(credentials.refused(generation).await);
    let (header, newer) = credentials.header().await.unwrap();
    assert_eq!(sent(&header), "Bearer second-token");
    assert_eq!(newer, generation + 1);
}

#[tokio::test]
async fn a_file_that_goes_missing_keeps_the_old_token_and_never_an_empty_one() {
    let (dir, path) = token_file("good-token");
    let credentials = Credentials::file(&path);
    credentials.prepare().unwrap();
    let (_, generation) = credentials.header().await.unwrap();

    for broken in [None, Some(""), Some("one\ntwo")] {
        match broken {
            None => std::fs::remove_file(&path).unwrap(),
            Some(contents) => std::fs::write(&path, contents).unwrap(),
        }
        credentials.inner.state.lock().refusal_answered_at = None;
        assert!(!credentials.refused(generation).await);
        let (header, _) = credentials.header().await.unwrap();
        assert_eq!(sent(&header), "Bearer good-token");
        let failing = credentials.inner.state.lock().failing.clone().unwrap();
        assert!(failing.contains(&path.display().to_string()), "{failing}");
    }
    drop(dir);
}

#[test]
fn a_file_missing_or_unusable_at_start_is_a_start_error_naming_the_path() {
    let (_dir, path) = token_file("");
    let missing = path.with_extension("missing");
    let big = "x".repeat(MAX_API_KEY_BYTES + 1);
    for (contents, expected) in [
        (None, "could not be opened"),
        (Some(""), "is empty"),
        (Some("one\ntwo-secret"), "more than one line"),
        (Some("tab\there-secret"), "control character"),
        (Some(big.as_str()), "larger than"),
    ] {
        let target = match contents {
            None => missing.clone(),
            Some(contents) => {
                std::fs::write(&path, contents).unwrap();
                path.clone()
            }
        };
        let error = Credentials::file(&target).prepare().unwrap_err();
        let text = error.to_string();
        assert!(matches!(error, Error::Configuration(_)), "{text}");
        assert!(text.contains(expected), "{text}");
        assert!(text.contains(&target.display().to_string()), "{text}");
        assert!(!text.contains("secret"), "{text}");
    }
}

#[tokio::test]
async fn a_function_is_asked_on_the_first_call() {
    let (credentials, calls) = counting_provider();
    credentials.prepare().unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    let (header, _) = credentials.header().await.unwrap();
    assert_eq!(sent(&header), "Bearer token-1");
    assert!(header.is_sensitive());
    credentials.header().await.unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn fifty_refused_calls_at_once_cause_one_renewal() {
    let (credentials, calls) = counting_provider();
    let (_, generation) = credentials.header().await.unwrap();
    let refusals = (0..50).map(|_| {
        let credentials = credentials.clone();
        tokio::spawn(async move { credentials.refused(generation).await })
    });
    for resend in futures::future::join_all(refusals).await {
        assert!(resend.unwrap(), "every refused call may be sent again");
    }
    assert_eq!(
        calls.load(Ordering::SeqCst),
        2,
        "the first token and one renewal"
    );
    let (header, _) = credentials.header().await.unwrap();
    assert_eq!(sent(&header), "Bearer token-2");

    // A refusal of the new token within five seconds renews nothing.
    let (_, newer) = credentials.header().await.unwrap();
    assert!(!credentials.refused(newer).await);
    assert_eq!(calls.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn a_failing_function_gives_no_token_and_its_error_hides_the_token() {
    let calls = Arc::new(AtomicUsize::new(0));
    let counted = Arc::clone(&calls);
    let credentials = Credentials::provider(move || {
        let call = counted.fetch_add(1, Ordering::SeqCst);
        async move {
            if call == 0 {
                Ok(ApiKeyToken::new("tok-secret"))
            } else {
                Err("refused tok-secret\nforged line".to_string())
            }
        }
    });
    let (_, generation) = credentials.header().await.unwrap();
    assert!(!credentials.refused(generation).await);
    let failing = credentials.inner.state.lock().failing.clone().unwrap();
    assert!(!failing.contains("tok-secret"), "{failing}");
    assert!(failing.contains("<redacted>"), "{failing}");
    assert!(!failing.contains('\n'), "{failing}");
    // The old token is still sent.
    let (header, _) = credentials.header().await.unwrap();
    assert_eq!(sent(&header), "Bearer tok-secret");

    // With no token at all, a call fails instead of going out without one.
    let never = Credentials::provider(|| async { Err("down".to_string()) });
    let status = never.header().await.unwrap_err();
    assert_eq!(status.code(), tonic::Code::Unavailable);
    assert!(status.message().contains("down"), "{}", status.message());
}

#[tokio::test(start_paused = true)]
async fn a_function_that_does_not_answer_fails_after_ten_seconds() {
    let credentials = Credentials::provider(std::future::pending);
    let started = tokio::time::Instant::now();
    let status = credentials.header().await.unwrap_err();
    assert_eq!(started.elapsed(), API_KEY_PROVIDER_TIMEOUT);
    assert!(
        status.message().contains("did not answer"),
        "{}",
        status.message()
    );
}

/// Sets its flag when dropped: shows a function's call was cancelled.
struct Dropped(Arc<AtomicBool>);

impl Drop for Dropped {
    fn drop(&mut self) {
        self.0.store(true, Ordering::SeqCst);
    }
}

#[tokio::test(start_paused = true)]
async fn a_token_is_renewed_before_it_expires_and_a_hanging_renewal_ends_with_the_credentials() {
    let calls = Arc::new(AtomicUsize::new(0));
    let cancelled = Arc::new(AtomicBool::new(false));
    let (counted, flag) = (Arc::clone(&calls), Arc::clone(&cancelled));
    let credentials = Credentials::provider(move || {
        let call = counted.fetch_add(1, Ordering::SeqCst);
        let guard = (call > 1).then(|| Dropped(Arc::clone(&flag)));
        async move {
            match guard {
                None => Ok(ApiKeyToken::new(format!("token-{call}"))
                    .expiring_at(SystemTime::now() + Duration::from_secs(45))),
                Some(_guard) => std::future::pending().await,
            }
        }
    });
    let (header, _) = credentials.header().await.unwrap();
    assert_eq!(sent(&header), "Bearer token-0");

    // 80% of 45 s, spread by a tenth: between 32.4 and 39.6 s.
    tokio::time::sleep(Duration::from_secs(32)).await;
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    tokio::time::sleep(Duration::from_secs(8)).await;
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    let (header, _) = credentials.header().await.unwrap();
    assert_eq!(sent(&header), "Bearer token-1");

    // The next renewal hangs; dropping the credentials cancels it.
    let asked = tokio::time::Instant::now();
    while calls.load(Ordering::SeqCst) < 3 {
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(asked.elapsed() <= Duration::from_secs(40));
    assert!(!cancelled.load(Ordering::SeqCst));
    drop(credentials);
    tokio::task::yield_now().await;
    tokio::task::yield_now().await;
    assert!(cancelled.load(Ordering::SeqCst));
}

#[tokio::test(start_paused = true)]
async fn a_failed_renewal_is_retried_with_a_growing_wait() {
    let calls = Arc::new(AtomicUsize::new(0));
    let counted = Arc::clone(&calls);
    let credentials = Credentials::provider(move || {
        let call = counted.fetch_add(1, Ordering::SeqCst);
        async move {
            if call == 0 {
                Ok(ApiKeyToken::new("token")
                    .expiring_at(SystemTime::now() + Duration::from_secs(10)))
            } else {
                Err("down".to_string())
            }
        }
    });
    credentials.header().await.unwrap();
    // First renewal near 8 s, then 1, 2, 4, 8 s later: 5 calls by 24 s.
    tokio::time::sleep(Duration::from_secs(24)).await;
    let by_24 = calls.load(Ordering::SeqCst);
    assert!((5..=6).contains(&by_24), "{by_24}");
    // Capped at 60 s.
    assert_eq!(retry_wait(1), Duration::from_secs(1));
    assert_eq!(retry_wait(4), Duration::from_secs(8));
    assert_eq!(retry_wait(30), LAST_RETRY);
}

#[test]
fn a_jwt_expiry_times_renewal_and_an_unlikely_one_is_ignored() {
    let now = unix_now();
    let token = take(
        ApiKeyToken::new(jwt(serde_json::json!({"exp": now + 600}))),
        "file",
    )
    .unwrap();
    let life = token.life.unwrap();
    assert!(
        life <= Duration::from_secs(600) && life > Duration::from_secs(590),
        "{life:?}"
    );

    for claims in [
        serde_json::json!({"exp": now - 10}),
        serde_json::json!({"exp": now + 2 * 366 * 24 * 3600}),
        serde_json::json!({"sub": "no expiry"}),
        serde_json::json!({"exp": "soon"}),
    ] {
        let token = take(ApiKeyToken::new(jwt(claims.clone())), "file").unwrap();
        assert!(token.life.is_none(), "{claims}");
    }
    assert!(take(ApiKeyToken::new("not-a-jwt"), "key")
        .unwrap()
        .life
        .is_none());

    // The function's own expiry wins over the token's claim.
    let token = take(
        ApiKeyToken::new(jwt(serde_json::json!({"exp": now + 600})))
            .expiring_at(SystemTime::now() + Duration::from_secs(60)),
        "provider",
    )
    .unwrap();
    assert!(token.life.unwrap() <= Duration::from_secs(60));
}

#[test]
fn a_token_file_is_checked_at_least_every_ten_seconds() {
    let (_dir, path) = token_file(&jwt(serde_json::json!({"exp": unix_now() + 3600})));
    let credentials = Credentials::file(&path);
    credentials.prepare().unwrap();
    assert_eq!(credentials.next_wait(), Some(FILE_CHECK_INTERVAL));

    // A function's token with no known expiry waits for a refusal.
    let function = Credentials::provider(|| async { Ok(ApiKeyToken::new("t")) });
    function.store(take(ApiKeyToken::new("t"), "provider").unwrap());
    assert_eq!(function.next_wait(), None);
}

#[test]
fn nothing_formatted_shows_a_token() {
    let token = ApiKeyToken::new("tok-secret");
    let key = Credentials::key("tok-secret");
    for shown in [format!("{token:?}"), format!("{key:?}")] {
        assert!(!shown.contains("tok-secret"), "{shown}");
        assert!(shown.contains("<redacted>"), "{shown}");
    }
    let header = key.current().unwrap().0;
    assert!(!format!("{header:?}").contains("tok-secret"));
}

/// A call whose deadline is shorter than the function does not cut the
/// function short: the renewal runs on its own, and the calls after it get
/// its token. The function is asked once.
#[tokio::test(start_paused = true)]
async fn a_call_that_gives_up_does_not_cancel_the_renewal() {
    let calls = Arc::new(AtomicUsize::new(0));
    let counted = Arc::clone(&calls);
    let credentials = Credentials::provider(move || {
        counted.fetch_add(1, Ordering::SeqCst);
        async {
            tokio::time::sleep(Duration::from_secs(2)).await;
            Ok(ApiKeyToken::new("slow"))
        }
    });
    let mut got = 0;
    for _ in 0..100 {
        if tokio::time::timeout(Duration::from_secs(1), credentials.header())
            .await
            .is_ok()
        {
            got += 1;
        }
    }
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(got, 98, "all but the two calls before the token arrived");
}

/// Calls refused while a slow renewal is under way all take its outcome:
/// the function is asked once, and no call waits past that one renewal.
#[tokio::test(start_paused = true)]
async fn calls_refused_together_share_a_slow_failed_renewal() {
    let calls = Arc::new(AtomicUsize::new(0));
    let counted = Arc::clone(&calls);
    let credentials = Credentials::provider(move || {
        let call = counted.fetch_add(1, Ordering::SeqCst);
        async move {
            if call > 0 {
                std::future::pending::<()>().await;
            }
            Ok(ApiKeyToken::new("one"))
        }
    });
    let (_, generation) = credentials.header().await.unwrap();
    let started = tokio::time::Instant::now();
    let refusals: Vec<_> = (0..20)
        .map(|_| {
            let credentials = credentials.clone();
            tokio::spawn(async move { credentials.refused(generation).await })
        })
        .collect();
    for refusal in refusals {
        assert!(!refusal.await.unwrap());
    }
    assert_eq!(calls.load(Ordering::SeqCst), 2, "one renewal for all 20");
    assert!(started.elapsed() <= API_KEY_PROVIDER_TIMEOUT + Duration::from_millis(1));
}

/// A function that panics is a failed renewal: renewing goes on.
#[tokio::test(start_paused = true)]
async fn a_function_that_panics_is_a_failed_renewal() {
    let calls = Arc::new(AtomicUsize::new(0));
    let counted = Arc::clone(&calls);
    let credentials = Credentials::provider(move || {
        let call = counted.fetch_add(1, Ordering::SeqCst);
        if call == 1 {
            panic!("the function panics while it is called");
        }
        async move {
            if call == 2 {
                panic!("the function panics while it runs");
            }
            Ok(ApiKeyToken::new(format!("t{call}"))
                .expiring_at(SystemTime::now() + Duration::from_secs(100)))
        }
    });
    credentials.header().await.unwrap();
    tokio::time::sleep(Duration::from_secs(3600)).await;
    let asked = calls.load(Ordering::SeqCst);
    // About one renewal every 80 s after the two failures.
    assert!(asked > 30, "renewing stopped after {asked} calls");
    let (header, _) = credentials.header().await.unwrap();
    assert_ne!(sent(&header), "Bearer t0");
}

/// An expiry too far ahead to hold in a duration is unknown, not a panic.
#[test]
fn an_expiry_out_of_range_is_unknown() {
    for exp in ["1e30", "1e19", "-1", "1.8e308", "18446744073709551616"] {
        use base64::Engine;
        let claims =
            base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(format!("{{\"exp\":{exp}}}"));
        let token = format!("e30.{claims}.sig");
        let taken = take(ApiKeyToken::new(token), "file").unwrap();
        assert!(taken.life.is_none(), "{exp}");
        let key = Credentials::key(format!("e30.{claims}.sig"));
        key.prepare().unwrap();
    }
}

/// Tokens that look nearly expired, as with a fast local clock, are
/// renewed no more than once every five seconds.
#[tokio::test(start_paused = true)]
async fn renewals_in_the_background_are_at_least_five_seconds_apart() {
    let calls = Arc::new(AtomicUsize::new(0));
    let counted = Arc::clone(&calls);
    let credentials = Credentials::provider(move || {
        let call = counted.fetch_add(1, Ordering::SeqCst);
        async move {
            Ok(ApiKeyToken::new(format!("t{call}"))
                .expiring_at(SystemTime::now() + Duration::from_millis(50)))
        }
    });
    credentials.header().await.unwrap();
    tokio::time::sleep(Duration::from_secs(60)).await;
    let asked = calls.load(Ordering::SeqCst);
    assert!(
        (12..=14).contains(&asked),
        "asked {asked} times in a minute"
    );
}

/// Calls refused steadily, faster than the gap, still renew once every
/// gap: a refusal turned away by the gap does not move it along.
#[tokio::test(start_paused = true)]
async fn steady_refusals_still_renew() {
    for every in [1u64, 4, 6] {
        let calls = Arc::new(AtomicUsize::new(0));
        let counted = Arc::clone(&calls);
        let credentials = Credentials::provider(move || {
            let call = counted.fetch_add(1, Ordering::SeqCst);
            async move { Ok(ApiKeyToken::new(if call < 2 { "old" } else { "new" })) }
        });
        let (_, generation) = credentials.header().await.unwrap();
        let started = tokio::time::Instant::now();
        let mut renewed = None;
        for _ in 0..600 {
            if credentials.refused(generation).await {
                renewed = Some(started.elapsed());
                break;
            }
            tokio::time::sleep(Duration::from_secs(every)).await;
        }
        let renewed = renewed.unwrap_or_else(|| panic!("refused every {every} s: never renewed"));
        assert!(
            renewed <= Duration::from_secs(12),
            "every {every} s: {renewed:?}"
        );
        assert_eq!(calls.load(Ordering::SeqCst), 3, "every {every} s");
    }
}

/// A renewal whose runtime is gone before it ended leaves nothing behind:
/// on a new runtime the function is asked again and the background starts
/// again.
#[test]
fn a_renewal_whose_runtime_is_gone_is_started_again_on_the_next() {
    let calls = Arc::new(AtomicUsize::new(0));
    let counted = Arc::clone(&calls);
    let credentials = Credentials::provider(move || {
        let call = counted.fetch_add(1, Ordering::SeqCst);
        async move {
            if call == 0 {
                std::future::pending::<()>().await;
            }
            Ok(ApiKeyToken::new("one").expiring_at(SystemTime::now() + Duration::from_secs(60)))
        }
    });
    let runtime = || {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
    };
    let first = runtime();
    first.block_on(async {
        let _ = tokio::time::timeout(Duration::from_millis(50), credentials.header()).await;
    });
    drop(first);
    assert!(credentials.under_way().is_none());
    assert!(!credentials.inner.background.load(AtomicOrdering::SeqCst));

    let second = runtime();
    let (header, _) = second.block_on(credentials.header()).unwrap();
    assert_eq!(sent(&header), "Bearer one");
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    assert!(credentials.inner.background.load(AtomicOrdering::SeqCst));
}

/// A runtime that ends before the renewal's task first ran leaves no
/// renewal under way: on the next runtime the token comes.
#[test]
fn a_renewal_whose_runtime_ends_before_it_ran_is_started_again() {
    use futures::FutureExt;
    let credentials = Credentials::provider(|| async { Ok(ApiKeyToken::new("one")) });
    let runtime = || {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
    };
    let first = runtime();
    first.block_on(async {
        assert!(credentials.header().now_or_never().is_none());
    });
    drop(first);
    assert!(credentials.under_way().is_none());
    let (header, _) = runtime().block_on(credentials.header()).unwrap();
    assert_eq!(sent(&header), "Bearer one");
}
