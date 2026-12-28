//! Zero-allocation HTTP header name classifiers, Chaldea wire header constants,
//! and fail-closed multi-header credential extraction helpers.

use http::{HeaderMap, header, header::HeaderName};

/// Response header reporting the Uplink group that served a request.
pub const HEADER_CHALDEA_GROUP: &str = "x-chaldea-group";
/// Request and response correlation identifier header.
pub const HEADER_CHALDEA_REQUEST_ID: &str = "x-chaldea-request-id";
/// Out-of-band model routing selector header used by gRPC and audio-voice endpoints.
///
/// Not stripped by `chaldea-prism`: Uplink strips it before forwarding to Helios,
/// while Gateway forwards the prefix-stripped value to Uplink.
pub const HEADER_CHALDEA_MODEL: &str = "x-chaldea-model";

const FIXED_HOP_BY_HOP_HEADERS: &[&str] = &[
    "connection",
    "keep-alive",
    "proxy-connection",
    "proxy-authenticate",
    "proxy-authorization",
    "te",
    "trailer",
    "trailers",
    "transfer-encoding",
    "upgrade",
];

/// Return `true` for the fixed RFC 9110 hop-by-hop connection headers (ASCII case-insensitive).
///
/// Includes `te`, so proxies strip incoming `te` and explicitly set `te: trailers` on
/// outgoing HTTP/2 gRPC requests. This single-name predicate cannot inspect `Connection`
/// header values; callers operating on a [`HeaderMap`] should use
/// [`strip_hop_by_hop_headers`] so `Connection`-nominated headers are also removed.
pub fn is_hop_by_hop_header(name: &str) -> bool {
    FIXED_HOP_BY_HOP_HEADERS
        .iter()
        .any(|h| name.eq_ignore_ascii_case(h))
}

/// Remove all RFC 9110 §7.6.1 hop-by-hop headers from `headers`, including every
/// comma-separated header name nominated by any `Connection` header (ASCII
/// case-insensitive) as well as the fixed list matched by [`is_hop_by_hop_header`].
pub fn strip_hop_by_hop_headers(headers: &mut HeaderMap) {
    let mut nominated: Vec<HeaderName> = Vec::new();
    for val in headers.get_all(header::CONNECTION) {
        for raw_token in val.as_bytes().split(|&b| b == b',') {
            let token = raw_token.trim_ascii();
            if token.is_empty() {
                continue;
            }
            if let Ok(name) = HeaderName::from_bytes(token) {
                nominated.push(name);
            }
        }
    }
    for name in nominated {
        headers.remove(&name);
    }
    for &fixed in FIXED_HOP_BY_HOP_HEADERS {
        headers.remove(fixed);
    }
}

/// Return `true` for request framing headers (`host`, `content-length`, `expect`) that
/// proxies must recompute on incoming requests and body-rewritten messages.
///
/// Distinct from `is_hop_by_hop_header` so passthrough responses (such as `206 Partial
/// Content` video `Range` streams) preserve their upstream `Content-Length`.
pub fn is_request_framing_header(name: &str) -> bool {
    name.eq_ignore_ascii_case("host")
        || name.eq_ignore_ascii_case("content-length")
        || name.eq_ignore_ascii_case("expect")
}

/// Return `true` for browser origin and Fetch metadata headers (`origin`, `sec-fetch-*`),
/// matched ASCII case-insensitively without heap allocation.
pub fn is_browser_origin_header(name: &str) -> bool {
    name.eq_ignore_ascii_case("origin")
        || name
            .as_bytes()
            .get(..10)
            .is_some_and(|prefix| prefix.eq_ignore_ascii_case(b"sec-fetch-"))
}

/// Extract a single consistent `Authorization: Bearer <token>` value from `headers`.
///
/// Fails closed (`None`) if any `Authorization` header is non-UTF-8, non-`Bearer`,
/// has an empty token, or disagrees with another `Authorization` header in the same request.
pub fn extract_consistent_bearer_token(headers: &HeaderMap) -> Option<&str> {
    let mut token: Option<&str> = None;
    for auth_val in headers.get_all(header::AUTHORIZATION) {
        let raw = auth_val.to_str().ok()?.trim();
        let (scheme, tok) = raw.split_once(|c: char| c.is_ascii_whitespace())?;
        if !scheme.eq_ignore_ascii_case("bearer") {
            return None;
        }
        let tok = tok.trim();
        if tok.is_empty() {
            return None;
        }
        if let Some(prev) = token {
            if prev != tok {
                return None;
            }
        } else {
            token = Some(tok);
        }
    }
    token
}

/// Extract a single consistent non-empty trimmed UTF-8 value from all occurrences of
/// `header_name`.
///
/// Fails closed (`None`) if any occurrence is non-UTF-8, empty/whitespace-only, or
/// disagrees with another occurrence in the same request.
pub fn extract_consistent_header_value<'a>(
    headers: &'a HeaderMap,
    header_name: &str,
) -> Option<&'a str> {
    let mut value: Option<&'a str> = None;
    for raw_val in headers.get_all(header_name) {
        let trimmed = raw_val.to_str().ok()?.trim();
        if trimmed.is_empty() {
            return None;
        }
        if let Some(prev) = value {
            if prev != trimmed {
                return None;
            }
        } else {
            value = Some(trimmed);
        }
    }
    value
}

/// Extract a single consistent API key credential from `Authorization: Bearer <token>`
/// and/or `x-api-key: <token>` headers (matching HyperFlare v0.8.0 `#1384`).
///
/// Fails closed (`None`) if any presented `Authorization` or `x-api-key` header is
/// malformed/empty, if duplicate headers conflict, or if both headers are present with
/// different values. Callers MUST still compare the returned token against server
/// secrets in constant time.
pub fn extract_consistent_api_key(headers: &HeaderMap) -> Option<&str> {
    let has_auth = headers.contains_key(header::AUTHORIZATION);
    let has_xkey = headers.contains_key("x-api-key");
    if !has_auth && !has_xkey {
        return None;
    }

    let auth_tok = if has_auth {
        Some(extract_consistent_bearer_token(headers)?)
    } else {
        None
    };
    let xkey_tok = if has_xkey {
        Some(extract_consistent_header_value(headers, "x-api-key")?)
    } else {
        None
    };

    match (auth_tok, xkey_tok) {
        (Some(a), Some(x)) => (a == x).then_some(a),
        (Some(a), None) => Some(a),
        (None, Some(x)) => Some(x),
        (None, None) => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hop_by_hop_matches_rfc_headers_case_insensitively() {
        for name in [
            "connection",
            "Connection",
            "KEEP-ALIVE",
            "proxy-connection",
            "Proxy-Authenticate",
            "proxy-authorization",
            "te",
            "TE",
            "trailer",
            "Trailer",
            "trailers",
            "TRAILERS",
            "transfer-encoding",
            "Transfer-Encoding",
            "upgrade",
            "Upgrade",
        ] {
            assert!(
                is_hop_by_hop_header(name),
                "expected hop-by-hop match for {name}"
            );
        }
    }

    #[test]
    fn hop_by_hop_excludes_request_framing_and_chaldea_headers() {
        for name in [
            "host",
            "content-length",
            "expect",
            "content-type",
            "authorization",
            "x-api-key",
            "range",
            "content-range",
            HEADER_CHALDEA_MODEL,
            "X-Chaldea-Model",
            HEADER_CHALDEA_GROUP,
            HEADER_CHALDEA_REQUEST_ID,
            "origin",
            "sec-fetch-site",
        ] {
            assert!(
                !is_hop_by_hop_header(name),
                "expected non-hop-by-hop for {name}"
            );
        }
    }

    #[test]
    fn request_framing_matches_only_host_content_length_and_expect() {
        for name in [
            "host",
            "Host",
            "HOST",
            "content-length",
            "Content-Length",
            "expect",
            "EXPECT",
        ] {
            assert!(
                is_request_framing_header(name),
                "expected framing header for {name}"
            );
        }
        for name in [
            "transfer-encoding",
            "connection",
            "te",
            "content-type",
            "content-range",
            HEADER_CHALDEA_MODEL,
        ] {
            assert!(
                !is_request_framing_header(name),
                "expected non-framing header for {name}"
            );
        }
    }

    #[test]
    fn browser_origin_matches_origin_and_any_sec_fetch_prefix_safely() {
        for name in [
            "origin",
            "Origin",
            "ORIGIN",
            "sec-fetch-site",
            "Sec-Fetch-Site",
            "SEC-FETCH-MODE",
            "sec-fetch-dest",
            "sec-fetch-user",
            "sec-fetch-storage-access",
            "sec-fetch-",
        ] {
            assert!(
                is_browser_origin_header(name),
                "expected browser origin match for {name}"
            );
        }
        for name in [
            "sec-fetch",
            "sec-ch-ua",
            "x-origin",
            HEADER_CHALDEA_MODEL,
            "authorization",
            "🦀-non-ascii-header-name",
        ] {
            assert!(
                !is_browser_origin_header(name),
                "expected non-origin header for {name}"
            );
        }
    }

    #[test]
    fn chaldea_header_constants_have_exact_lowercase_names() {
        assert_eq!(HEADER_CHALDEA_GROUP, "x-chaldea-group");
        assert_eq!(HEADER_CHALDEA_REQUEST_ID, "x-chaldea-request-id");
        assert_eq!(HEADER_CHALDEA_MODEL, "x-chaldea-model");
    }

    #[test]
    fn extract_consistent_bearer_token_handles_valid_duplicate_and_malformed_headers() {
        use http::HeaderValue;

        // Absent -> None.
        let empty = HeaderMap::new();
        assert_eq!(extract_consistent_bearer_token(&empty), None);

        // Single valid Bearer token (case-insensitive scheme, extra whitespace).
        let mut h = HeaderMap::new();
        h.insert(
            header::AUTHORIZATION,
            HeaderValue::from_static("  bEaReR\t  secret-123  "),
        );
        assert_eq!(extract_consistent_bearer_token(&h), Some("secret-123"));

        // Duplicate identical Authorization headers succeed.
        let mut dup_ok = HeaderMap::new();
        dup_ok.append(
            header::AUTHORIZATION,
            HeaderValue::from_static("Bearer same-tok"),
        );
        dup_ok.append(
            header::AUTHORIZATION,
            HeaderValue::from_static("bearer   same-tok "),
        );
        assert_eq!(extract_consistent_bearer_token(&dup_ok), Some("same-tok"));

        // Duplicate conflicting Authorization headers fail closed.
        let mut dup_conflict = HeaderMap::new();
        dup_conflict.append(
            header::AUTHORIZATION,
            HeaderValue::from_static("Bearer tok-1"),
        );
        dup_conflict.append(
            header::AUTHORIZATION,
            HeaderValue::from_static("Bearer tok-2"),
        );
        assert_eq!(extract_consistent_bearer_token(&dup_conflict), None);

        // Valid + malformed duplicate fails closed.
        let mut dup_bad = HeaderMap::new();
        dup_bad.append(
            header::AUTHORIZATION,
            HeaderValue::from_static("Bearer tok-1"),
        );
        dup_bad.append(header::AUTHORIZATION, HeaderValue::from_static("Basic abc"));
        assert_eq!(extract_consistent_bearer_token(&dup_bad), None);

        // Non-Bearer or empty tokens fail closed.
        for bad in ["", "   ", "Basic abc", "Bearer", "Bearer   ", "Token xyz"] {
            let mut m = HeaderMap::new();
            m.insert(header::AUTHORIZATION, HeaderValue::from_static(bad));
            assert_eq!(
                extract_consistent_bearer_token(&m),
                None,
                "expected None for Authorization={bad:?}"
            );
        }

        // Non-UTF-8 header value fails closed.
        let mut non_utf8 = HeaderMap::new();
        non_utf8.insert(
            header::AUTHORIZATION,
            HeaderValue::from_bytes(b"Bearer \xff\xfe").unwrap(),
        );
        assert_eq!(extract_consistent_bearer_token(&non_utf8), None);
    }

    #[test]
    fn extract_consistent_header_value_handles_valid_duplicate_and_malformed_headers() {
        use http::HeaderValue;

        let empty = HeaderMap::new();
        assert_eq!(extract_consistent_header_value(&empty, "x-api-key"), None);

        let mut single = HeaderMap::new();
        single.insert("x-api-key", HeaderValue::from_static("  key-val  "));
        assert_eq!(
            extract_consistent_header_value(&single, "x-api-key"),
            Some("key-val")
        );

        // Duplicate identical values succeed.
        let mut dup_ok = HeaderMap::new();
        dup_ok.append("x-custom-token", HeaderValue::from_static("tok-a"));
        dup_ok.append("x-custom-token", HeaderValue::from_static("  tok-a "));
        assert_eq!(
            extract_consistent_header_value(&dup_ok, "x-custom-token"),
            Some("tok-a")
        );

        // Duplicate conflicting values fail closed.
        let mut dup_conflict = HeaderMap::new();
        dup_conflict.append("x-custom-token", HeaderValue::from_static("tok-a"));
        dup_conflict.append("x-custom-token", HeaderValue::from_static("tok-b"));
        assert_eq!(
            extract_consistent_header_value(&dup_conflict, "x-custom-token"),
            None
        );

        // Valid + empty duplicate fails closed.
        let mut dup_empty = HeaderMap::new();
        dup_empty.append("x-custom-token", HeaderValue::from_static("tok-a"));
        dup_empty.append("x-custom-token", HeaderValue::from_static("   "));
        assert_eq!(
            extract_consistent_header_value(&dup_empty, "x-custom-token"),
            None
        );

        // Whitespace-only or non-UTF-8 fails closed.
        let mut ws = HeaderMap::new();
        ws.insert("x-custom-token", HeaderValue::from_static(" \t "));
        assert_eq!(extract_consistent_header_value(&ws, "x-custom-token"), None);

        let mut non_utf8 = HeaderMap::new();
        non_utf8.insert(
            "x-custom-token",
            HeaderValue::from_bytes(b"tok-\xff").unwrap(),
        );
        assert_eq!(
            extract_consistent_header_value(&non_utf8, "x-custom-token"),
            None
        );
    }

    #[test]
    fn extract_consistent_api_key_enforces_cross_header_and_duplicate_agreement() {
        use http::HeaderValue;

        // Neither header -> None.
        assert_eq!(extract_consistent_api_key(&HeaderMap::new()), None);

        // Bearer alone succeeds.
        let mut auth_only = HeaderMap::new();
        auth_only.insert(
            header::AUTHORIZATION,
            HeaderValue::from_static("Bearer tok-1"),
        );
        assert_eq!(extract_consistent_api_key(&auth_only), Some("tok-1"));

        // x-api-key alone succeeds.
        let mut xkey_only = HeaderMap::new();
        xkey_only.insert("x-api-key", HeaderValue::from_static("tok-2"));
        assert_eq!(extract_consistent_api_key(&xkey_only), Some("tok-2"));

        // Matching Authorization + x-api-key succeeds.
        let mut both_match = HeaderMap::new();
        both_match.insert(
            header::AUTHORIZATION,
            HeaderValue::from_static("Bearer shared"),
        );
        both_match.insert("x-api-key", HeaderValue::from_static(" shared "));
        assert_eq!(extract_consistent_api_key(&both_match), Some("shared"));

        // Mismatched Authorization + x-api-key fails closed.
        let mut both_mismatch = HeaderMap::new();
        both_mismatch.insert(
            header::AUTHORIZATION,
            HeaderValue::from_static("Bearer tok-a"),
        );
        both_mismatch.insert("x-api-key", HeaderValue::from_static("tok-b"));
        assert_eq!(extract_consistent_api_key(&both_mismatch), None);

        // Malformed Authorization with valid x-api-key fails closed (no fallback).
        let mut bad_auth_good_xkey = HeaderMap::new();
        bad_auth_good_xkey.insert(header::AUTHORIZATION, HeaderValue::from_static("Basic abc"));
        bad_auth_good_xkey.insert("x-api-key", HeaderValue::from_static("tok-good"));
        assert_eq!(extract_consistent_api_key(&bad_auth_good_xkey), None);

        // Valid Authorization with empty x-api-key fails closed.
        let mut good_auth_empty_xkey = HeaderMap::new();
        good_auth_empty_xkey.insert(
            header::AUTHORIZATION,
            HeaderValue::from_static("Bearer tok-good"),
        );
        good_auth_empty_xkey.insert("x-api-key", HeaderValue::from_static(""));
        assert_eq!(extract_consistent_api_key(&good_auth_empty_xkey), None);

        // Duplicate conflicting Authorization fails closed even with matching x-api-key.
        let mut dup_auth = HeaderMap::new();
        dup_auth.append(
            header::AUTHORIZATION,
            HeaderValue::from_static("Bearer tok-a"),
        );
        dup_auth.append(
            header::AUTHORIZATION,
            HeaderValue::from_static("Bearer tok-b"),
        );
        dup_auth.insert("x-api-key", HeaderValue::from_static("tok-a"));
        assert_eq!(extract_consistent_api_key(&dup_auth), None);

        // Duplicate conflicting x-api-key fails closed even with matching Authorization.
        let mut dup_xkey = HeaderMap::new();
        dup_xkey.insert(
            header::AUTHORIZATION,
            HeaderValue::from_static("Bearer tok-a"),
        );
        dup_xkey.append("x-api-key", HeaderValue::from_static("tok-a"));
        dup_xkey.append("x-api-key", HeaderValue::from_static("tok-b"));
        assert_eq!(extract_consistent_api_key(&dup_xkey), None);

        // Non-UTF-8 in either header fails closed.
        let mut bad_utf8 = HeaderMap::new();
        bad_utf8.insert(
            header::AUTHORIZATION,
            HeaderValue::from_static("Bearer tok-a"),
        );
        bad_utf8.insert("x-api-key", HeaderValue::from_bytes(b"\xff").unwrap());
        assert_eq!(extract_consistent_api_key(&bad_utf8), None);
    }

    #[test]
    fn strip_hop_by_hop_headers_removes_connection_nominated_and_fixed_headers() {
        use http::HeaderValue;

        let mut h = HeaderMap::new();
        h.append(
            header::CONNECTION,
            HeaderValue::from_static("x-custom-hop, keep-alive"),
        );
        h.append(
            header::CONNECTION,
            HeaderValue::from_static("  X-Second-Hop , , bad token "),
        );
        h.insert("x-custom-hop", HeaderValue::from_static("secret-hop"));
        h.append("x-second-hop", HeaderValue::from_static("v1"));
        h.append("x-second-hop", HeaderValue::from_static("v2"));
        h.insert("keep-alive", HeaderValue::from_static("timeout=5"));
        h.insert(header::TE, HeaderValue::from_static("trailers"));
        h.insert(
            header::TRANSFER_ENCODING,
            HeaderValue::from_static("chunked"),
        );
        h.insert(
            header::CONTENT_TYPE,
            HeaderValue::from_static("application/json"),
        );
        h.insert(header::RANGE, HeaderValue::from_static("bytes=0-1023"));

        strip_hop_by_hop_headers(&mut h);

        assert!(!h.contains_key(header::CONNECTION));
        assert!(!h.contains_key("keep-alive"));
        assert!(!h.contains_key("x-custom-hop"));
        assert!(!h.contains_key("x-second-hop"));
        assert!(!h.contains_key(header::TE));
        assert!(!h.contains_key(header::TRANSFER_ENCODING));
        assert_eq!(
            h.get(header::CONTENT_TYPE).and_then(|v| v.to_str().ok()),
            Some("application/json")
        );
        assert_eq!(
            h.get(header::RANGE).and_then(|v| v.to_str().ok()),
            Some("bytes=0-1023")
        );
    }
}
