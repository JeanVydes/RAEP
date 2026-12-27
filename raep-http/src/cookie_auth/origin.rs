//! Exact origin validation for opt-in browser session cookies.
use super::CookieSecurity;

fn is_loopback_origin(origin: &str) -> bool {
    let Some(rest) = origin.strip_prefix("http://") else {
        return origin.starts_with("https://");
    };
    let host = if let Some(after_open) = rest.strip_prefix('[') {
        let Some((v6, tail)) = after_open.split_once(']') else {
            return false;
        };
        if !(tail.is_empty() || tail.starts_with(':')) {
            return false;
        }
        v6
    } else {
        rest.split_once(':').map_or(rest, |(h, _)| h)
    };
    matches!(host, "localhost" | "127.0.0.1" | "::1")
}

pub(super) fn validate_origin(origin: &str, security: CookieSecurity) -> Result<(), &'static str> {
    let Some(authority) = origin
        .strip_prefix("https://")
        .or_else(|| origin.strip_prefix("http://"))
    else {
        return Err("allowed origin must be an exact scheme://host[:port] value");
    };
    if authority.is_empty()
        || authority.contains(char::is_whitespace)
        || authority.contains('/')
        || authority.contains('?')
        || authority.contains('#')
    {
        return Err("allowed origin must be an exact scheme://host[:port] value");
    }
    if security == CookieSecurity::LoopbackHttp && !is_loopback_origin(origin) {
        return Err("LoopbackHttp cookie security only allows loopback origins");
    }
    Ok(())
}
