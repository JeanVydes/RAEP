#![cfg(test)]
//! Origin validation tests for `CookieSecurity::LoopbackHttp`.

use raep_http::{CookieSecurity, CookieSessionPolicy, DEFAULT_COOKIE_NAME};
use std::{num::NonZeroUsize, time::Duration};

fn build(origin: &str, security: CookieSecurity) -> Result<CookieSessionPolicy, &'static str> {
    CookieSessionPolicy::new(
        DEFAULT_COOKIE_NAME,
        [origin.to_owned()],
        security,
        NonZeroUsize::MIN,
        Duration::from_secs(30),
    )
}

#[test]
fn loopback_http_accepts_only_loopback_or_https_origins() {
    for allowed in [
        "http://localhost",
        "http://localhost:8000",
        "http://127.0.0.1",
        "http://127.0.0.1:5173",
        "http://[::1]",
        "http://[::1]:3000",
        "https://app.example",
    ] {
        assert!(
            build(allowed, CookieSecurity::LoopbackHttp).is_ok(),
            "expected allowed: {allowed}"
        );
    }
    for rejected in [
        "http://app.example",
        "http://app.example:8080",
        "http://127.0.0.1.evil.example",
        "http://localhost.evil.example:8000",
        "http://127.0.0.2:8000",
        "http://0.0.0.0:8000",
        "http://[::1]evil:8000",
        "http://127.0.0.1:8000/path",
        "http://127.0.0.1:8000?q=1",
    ] {
        assert!(
            build(rejected, CookieSecurity::LoopbackHttp).is_err(),
            "expected rejected: {rejected}"
        );
    }
}
