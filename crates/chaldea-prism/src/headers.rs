//! Zero-allocation HTTP header and inference path classifiers, Chaldea wire
//! header constants, and fail-closed multi-header credential extraction helpers.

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
/// gRPC message compression header (`grpc-encoding`).
pub const HEADER_GRPC_ENCODING: &str = "grpc-encoding";
/// gRPC accepted compression advertisement header (`grpc-accept-encoding`).
pub const HEADER_GRPC_ACCEPT_ENCODING: &str = "grpc-accept-encoding";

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

/// Return the single trimmed `Content-Type` header value from `headers`, if present.
///
/// Fails closed when more than one `Content-Type` header entry is present (RFC 9110 §8.3)
/// or when the single entry is non-UTF-8 or empty after trimming.
pub fn single_content_type(headers: &HeaderMap) -> Result<Option<&str>, &'static str> {
    let mut iter = headers.get_all(header::CONTENT_TYPE).iter();
    let Some(first) = iter.next() else {
        return Ok(None);
    };
    if iter.next().is_some() {
        return Err("duplicate Content-Type headers are not permitted");
    }
    let trimmed = first
        .to_str()
        .map_err(|_| "malformed Content-Type header")?
        .trim();
    if trimmed.is_empty() {
        return Err("malformed Content-Type header");
    }
    Ok(Some(trimmed))
}

const BLOCKED_INFERENCE_V1_SEGMENTS: &[&[u8]] =
    &[b"sleep", b"wake_up", b"is_sleeping", b"cache", b"worker"];

const MAX_BLOCKED_SEGMENT_LEN: usize = {
    let mut max = 0;
    let mut i = 0;
    while i < BLOCKED_INFERENCE_V1_SEGMENTS.len() {
        let len = BLOCKED_INFERENCE_V1_SEGMENTS[i].len();
        if len > max {
            max = len;
        }
        i += 1;
    }
    max
};

/// Maximum input byte length eligible for multi-pass percent-decoding.
const MAX_MULTIPASS_DECODE_LEN: usize = 8192;
/// Maximum total percent-decode passes performed when checking blocked inference paths.
const MAX_DECODE_PASSES: usize = 3;

struct PercentDecodedBytes<'a> {
    bytes: &'a [u8],
    pos: usize,
    decoded_any: bool,
    emitted_percent: bool,
}

impl<'a> PercentDecodedBytes<'a> {
    fn new(input: &'a [u8]) -> Self {
        Self {
            bytes: input,
            pos: 0,
            decoded_any: false,
            emitted_percent: false,
        }
    }
}

impl Iterator for PercentDecodedBytes<'_> {
    type Item = u8;

    fn next(&mut self) -> Option<u8> {
        let &b = self.bytes.get(self.pos)?;
        let out = if b == b'%'
            && let (Some(&hi), Some(&lo)) =
                (self.bytes.get(self.pos + 1), self.bytes.get(self.pos + 2))
            && let (Some(h), Some(l)) = (decode_hex_nibble(hi), decode_hex_nibble(lo))
        {
            self.pos += 3;
            self.decoded_any = true;
            (h << 4) | l
        } else {
            self.pos += 1;
            b
        };
        if out == b'%' {
            self.emitted_percent = true;
        }
        Some(out)
    }
}

fn decode_hex_nibble(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

fn decode_percent_once(input: &[u8], out: &mut Vec<u8>) -> bool {
    out.clear();
    let mut decoded_any = false;
    let mut pos = 0;
    while pos < input.len() {
        if input[pos] == b'%'
            && let (Some(&hi), Some(&lo)) = (input.get(pos + 1), input.get(pos + 2))
            && let (Some(h), Some(l)) = (decode_hex_nibble(hi), decode_hex_nibble(lo))
        {
            out.push((h << 4) | l);
            pos += 3;
            decoded_any = true;
        } else {
            out.push(input[pos]);
            pos += 1;
        }
    }
    decoded_any
}

fn has_valid_percent_escape(bytes: &[u8]) -> bool {
    let mut i = 0;
    while i + 2 < bytes.len() {
        if bytes[i] == b'%'
            && decode_hex_nibble(bytes[i + 1]).is_some()
            && decode_hex_nibble(bytes[i + 2]).is_some()
        {
            return true;
        }
        i += 1;
    }
    false
}

const INLINE_SEG_STACK_CAP: usize = 16;

#[derive(Clone, Copy, PartialEq, Eq)]
enum SegClass {
    V1,
    Blocked,
    Other,
}

enum SegToken {
    Parent,
    Segment(SegClass),
}

/// Compact normalized path-segment stack (1 byte/segment) that avoids heap
/// allocation for paths up to [`INLINE_SEG_STACK_CAP`] segments deep.
struct SegStack {
    inline: [SegClass; INLINE_SEG_STACK_CAP],
    inline_len: usize,
    overflow: Vec<SegClass>,
}

impl SegStack {
    fn new() -> Self {
        Self {
            inline: [SegClass::Other; INLINE_SEG_STACK_CAP],
            inline_len: 0,
            overflow: Vec::new(),
        }
    }

    fn push(&mut self, seg: SegClass) {
        if self.inline_len < self.inline.len() {
            self.inline[self.inline_len] = seg;
            self.inline_len += 1;
        } else {
            self.overflow.push(seg);
        }
    }

    fn pop(&mut self) {
        if !self.overflow.is_empty() {
            self.overflow.pop();
        } else if self.inline_len > 0 {
            self.inline_len -= 1;
        }
    }

    fn starts_with_v1(&self) -> bool {
        self.inline_len >= 1 && self.inline[0] == SegClass::V1
    }

    fn starts_with_v1_blocked(&self) -> bool {
        self.inline_len >= 2
            && self.inline[0] == SegClass::V1
            && self.inline[1] == SegClass::Blocked
    }
}

fn is_path_sep(b: u8) -> bool {
    matches!(b, b'/' | b'\\')
}

/// Read the next non-empty, non-`.` path segment and classify it.
///
/// Consumes all bytes up to the next `/` or `\` delimiter (or end of input),
/// even when the segment exceeds [`MAX_BLOCKED_SEGMENT_LEN`].
fn read_next_segment_token<I: Iterator<Item = u8>>(iter: &mut I) -> Option<SegToken> {
    let mut buf = [0u8; MAX_BLOCKED_SEGMENT_LEN];
    loop {
        let mut first = iter.next()?;
        while is_path_sep(first) {
            first = iter.next()?;
        }

        let mut len = 0usize;
        let mut overflowed = false;
        let mut cur = Some(first);
        while let Some(b) = cur {
            if is_path_sep(b) {
                break;
            }
            if len < buf.len() {
                buf[len] = b;
                len += 1;
            } else {
                overflowed = true;
            }
            cur = iter.next();
        }

        if overflowed {
            return Some(SegToken::Segment(SegClass::Other));
        }
        let seg = &buf[..len];
        if seg == b"." {
            continue;
        }
        if seg == b".." {
            return Some(SegToken::Parent);
        }
        if seg.eq_ignore_ascii_case(b"v1") {
            return Some(SegToken::Segment(SegClass::V1));
        }
        if BLOCKED_INFERENCE_V1_SEGMENTS
            .iter()
            .any(|blocked| seg.eq_ignore_ascii_case(blocked))
        {
            return Some(SegToken::Segment(SegClass::Blocked));
        }
        return Some(SegToken::Segment(SegClass::Other));
    }
}

#[derive(Clone, Copy)]
struct PathCheck {
    blocked: bool,
    starts_with_v1: bool,
}

fn classify_after_leading_sep<I: Iterator<Item = u8>>(iter: &mut I) -> PathCheck {
    let mut raw0: Option<SegClass> = None;
    let mut raw1: Option<SegClass> = None;
    let mut normalized = SegStack::new();

    while let Some(token) = read_next_segment_token(iter) {
        let raw_class = match token {
            SegToken::Parent => {
                normalized.pop();
                SegClass::Other
            }
            SegToken::Segment(cls) => {
                normalized.push(cls);
                cls
            }
        };
        if raw0.is_none() {
            raw0 = Some(raw_class);
        } else if raw1.is_none() {
            raw1 = Some(raw_class);
        }
    }

    PathCheck {
        blocked: normalized.starts_with_v1_blocked()
            || (raw0 == Some(SegClass::V1) && raw1 == Some(SegClass::Blocked)),
        starts_with_v1: normalized.starts_with_v1() || raw0 == Some(SegClass::V1),
    }
}

fn classify_plain_bytes(bytes: &[u8]) -> PathCheck {
    let mut iter = bytes.iter().copied();
    let Some(first) = iter.next() else {
        return PathCheck {
            blocked: false,
            starts_with_v1: false,
        };
    };
    if !is_path_sep(first) {
        return PathCheck {
            blocked: false,
            starts_with_v1: false,
        };
    }
    classify_after_leading_sep(&mut iter)
}

struct Pass1Result {
    check: PathCheck,
    may_need_more_passes: bool,
}

fn classify_percent_decoded_once(raw_bytes: &[u8]) -> Pass1Result {
    let mut iter = PercentDecodedBytes::new(raw_bytes);
    let Some(first) = iter.next() else {
        return Pass1Result {
            check: PathCheck {
                blocked: false,
                starts_with_v1: false,
            },
            may_need_more_passes: false,
        };
    };
    if !is_path_sep(first) {
        return Pass1Result {
            check: PathCheck {
                blocked: false,
                starts_with_v1: false,
            },
            // Only a leading `%` after pass 1 can decode into `/` or `\` on a later pass.
            may_need_more_passes: first == b'%',
        };
    }
    let check = classify_after_leading_sep(&mut iter);
    Pass1Result {
        check,
        may_need_more_passes: iter.decoded_any && iter.emitted_percent,
    }
}

/// Return `true` when `path` targets a Helios server-control or internal operational
/// endpoint under `/v1/*` that inference listeners must never proxy.
///
/// Strips any query or fragment defensively, treats both `/` and `\` as segment
/// separators, collapses repeated separators and `.` segments, and resolves `..`
/// dot-segments per RFC 3986 §5.2.4 (clamped at root). Matches ASCII
/// case-insensitively on segment boundaries for `/v1/sleep`, `/v1/wake_up`,
/// `/v1/is_sleeping`, `/v1/cache`, and `/v1/worker` (exact path or any subpath).
///
/// Performs a zero-allocation first `%XX` decode pass and, when `%` bytes remain
/// that could form further escapes, runs up to 3 total decode passes (stopping at
/// fixpoint). Fails closed (`true`) if any pass matches a blocked path (normalized
/// or unnormalized leading segments), if an input exceeding 8192 bytes contains `%`
/// under `/v1/*` or requires multi-pass `%XX` decoding, or if valid `%XX` escapes
/// still remain anywhere in the path after 3 decode passes.
pub fn is_blocked_inference_path(path: &str) -> bool {
    let raw_path = path.split(['?', '#']).next().unwrap_or("");
    let raw_bytes = raw_path.as_bytes();

    let pass1 = classify_percent_decoded_once(raw_bytes);
    if pass1.check.blocked {
        return true;
    }
    if !raw_bytes.contains(&b'%') {
        return false;
    }
    if raw_bytes.len() > MAX_MULTIPASS_DECODE_LEN {
        return pass1.check.starts_with_v1 || pass1.may_need_more_passes;
    }
    if !pass1.may_need_more_passes {
        return false;
    }

    let mut current = Vec::with_capacity(raw_bytes.len());
    if !decode_percent_once(raw_bytes, &mut current) {
        return false;
    }

    let mut next = Vec::with_capacity(current.len());
    for _pass in 2..=MAX_DECODE_PASSES {
        if !decode_percent_once(&current, &mut next) {
            return false;
        }
        if classify_plain_bytes(&next).blocked {
            return true;
        }
        std::mem::swap(&mut current, &mut next);
    }

    has_valid_percent_escape(&current)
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
        assert_eq!(HEADER_GRPC_ENCODING, "grpc-encoding");
        assert_eq!(HEADER_GRPC_ACCEPT_ENCODING, "grpc-accept-encoding");
    }

    #[test]
    fn single_content_type_handles_absent_single_duplicate_and_malformed() {
        use http::HeaderValue;

        assert_eq!(single_content_type(&HeaderMap::new()), Ok(None));

        let mut single = HeaderMap::new();
        single.insert(
            header::CONTENT_TYPE,
            HeaderValue::from_static("  application/json; charset=utf-8  "),
        );
        assert_eq!(
            single_content_type(&single),
            Ok(Some("application/json; charset=utf-8"))
        );

        let mut dup_distinct = HeaderMap::new();
        dup_distinct.append(
            header::CONTENT_TYPE,
            HeaderValue::from_static("application/json"),
        );
        dup_distinct.append(
            header::CONTENT_TYPE,
            HeaderValue::from_static("multipart/form-data; boundary=B"),
        );
        assert_eq!(
            single_content_type(&dup_distinct),
            Err("duplicate Content-Type headers are not permitted")
        );

        let mut dup_identical = HeaderMap::new();
        dup_identical.append(
            header::CONTENT_TYPE,
            HeaderValue::from_static("application/grpc"),
        );
        dup_identical.append(
            header::CONTENT_TYPE,
            HeaderValue::from_static("application/grpc"),
        );
        assert_eq!(
            single_content_type(&dup_identical),
            Err("duplicate Content-Type headers are not permitted")
        );

        let mut empty_val = HeaderMap::new();
        empty_val.insert(header::CONTENT_TYPE, HeaderValue::from_static("   \t "));
        assert_eq!(
            single_content_type(&empty_val),
            Err("malformed Content-Type header")
        );

        let mut non_utf8 = HeaderMap::new();
        non_utf8.insert(
            header::CONTENT_TYPE,
            HeaderValue::from_bytes(b"application/\xff").unwrap(),
        );
        assert_eq!(
            single_content_type(&non_utf8),
            Err("malformed Content-Type header")
        );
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

    #[test]
    fn blocked_inference_path_matches_exact_subpaths_trailing_slashes_and_case() {
        for path in [
            "/v1/sleep",
            "/v1/sleep/",
            "/v1/sleep///",
            "/v1/sleep/now",
            "/v1/wake_up",
            "/v1/wake_up/",
            "/v1/wake_up/all",
            "/v1/is_sleeping",
            "/v1/is_sleeping/",
            "/v1/is_sleeping/status",
            "/v1/cache",
            "/v1/cache/",
            "/v1/cache/capacity",
            "/v1/cache/capacity/",
            "/v1/cache/reset",
            "/v1/cache/reset/",
            "/v1/cache/nested/subpath",
            "/v1/worker",
            "/v1/worker/",
            "/v1/worker/stats",
            "/V1/CACHE/CAPACITY",
            "/V1/Cache/Reset/",
            "/v1/SLEEP",
            "/V1/Wake_Up",
            "/v1/IS_SLEEPING",
            "/V1/WORKER/",
            "/v1/sleep?level=2",
            "/v1/cache/capacity?pages=128#top",
            "/v1/worker#metrics",
        ] {
            assert!(
                is_blocked_inference_path(path),
                "expected blocked inference path for {path:?}"
            );
        }
    }

    #[test]
    fn blocked_inference_path_handles_repeated_slashes_dot_segments_and_percent_encoding() {
        for path in [
            "//v1//sleep",
            "///v1///cache///capacity",
            "//v1//worker//",
            "/v1/./sleep",
            "/./v1/cache/reset",
            "/v1/%2e/worker",
            "/v1/%73leep",
            "/v1/%53LEEP/",
            "/v1/cache%2fcapacity",
            "/v1/cache%2Fcapacity/",
            "/v1/cache%2freset?force=1",
            "/v1%2fsleep",
            "/v1/sleep%2f",
            "/%76%31/%77%61%6b%65%5f%75%70",
            "%2fv1%2fworker",
            "/v1/cache/%2",
        ] {
            assert!(
                is_blocked_inference_path(path),
                "expected blocked inference path for {path:?}"
            );
        }
    }

    #[test]
    fn blocked_inference_path_handles_dot_dot_normalization_and_backslashes() {
        for path in [
            // Dot-segment normalization into blocked endpoints.
            "/v1/chat/../sleep",
            "/v1/models/../cache/capacity",
            "/v1/chat/%2e%2e/sleep",
            "/v1/chat/%2E%2E/wake_up",
            "/v1/chat/..%2fsleep",
            "/v1/chat/..%2Fworker/stats",
            "/v1/../v1/sleep",
            "/../v1/sleep",
            "/../../v1/cache/reset",
            "/foo/../v1/sleep",
            "/foo/bar/../../v1/is_sleeping",
            "/v1/a/b/../../worker",
            "/v1/a_segment_longer_than_max_blocked_len/../sleep",
            "/a_very_long_leading_segment_exceeding_max/../v1/cache",
            // Unnormalized leading /v1/<blocked> stays fail-closed even when followed by `..`.
            "/v1/sleep/../chat/completions",
            "/v1/cache/..",
            "/v1/worker/%2e%2e/models",
            // Backslash separators (literal and percent-encoded).
            r"/v1\sleep",
            r"/v1\cache\reset",
            r"\v1\sleep",
            "/v1%5csleep",
            "/v1%5Csleep",
            "/v1/cache%5creset",
            "/v1/cache%5Ccapacity/",
            "%5cv1%5cworker",
            r"/v1/chat\..\sleep",
            "/v1/chat/..%5csleep",
        ] {
            assert!(
                is_blocked_inference_path(path),
                "expected blocked inference path for {path:?}"
            );
        }

        // Deep path (> INLINE_SEG_STACK_CAP) unwinding via `..` back into `/v1/sleep`.
        let deep_blocked = format!("/{}{}/v1/sleep", "seg/".repeat(24), "../".repeat(24));
        assert!(
            is_blocked_inference_path(&deep_blocked),
            "expected deep normalized path to be blocked"
        );

        let deep_v1_blocked = format!("/v1/{}{}worker", "seg/".repeat(20), "../".repeat(20));
        assert!(
            is_blocked_inference_path(&deep_v1_blocked),
            "expected deep /v1 normalized path to be blocked"
        );

        let deep_allowed = format!("/v1/{}{}models", "seg/".repeat(20), "../".repeat(20));
        assert!(
            !is_blocked_inference_path(&deep_allowed),
            "expected deep /v1 normalized models path to be allowed"
        );
    }

    #[test]
    fn blocked_inference_path_allows_inference_endpoints_and_lookalike_segments() {
        for path in [
            "",
            "/",
            "\\",
            "/v1",
            "/v1/",
            "/v1///",
            "/v1/.",
            "/v1/..",
            "/v1/./..",
            "v1/sleep",
            "v1\\sleep",
            "/api/v1/sleep",
            "/v2/sleep",
            "/sleep",
            "/v1/caches",
            "/v1/caches/",
            "/v1/caches/reset",
            "/v1/caches_not_blocked",
            "/v1/workers",
            "/v1/worker_pool",
            "/v1/sleeping",
            "/v1/sleepy",
            "/v1/wake_up_now",
            "/v1/is_sleeping_now",
            "/v1/chat/completions",
            "/v1/chat/completions?redirect=/../sleep",
            "/v1/chat/completions#../../sleep",
            "/v1/completions",
            "/v1/audio/transcriptions",
            "/v1/audio/translations",
            "/v1/audio/speech",
            "/v1/images/generations",
            "/v1/images/edits",
            "/v1/videos",
            "/v1/embeddings",
            "/v1/rerank",
            "/v1/models",
            "/v1/models/sleep",
            "/v1/models/cache",
            "/v1/models/worker",
            "/v1/foo/../models/sleep",
            "/v1/foo/../chat/completions",
            "/v1/%ZZleep",
            "/v1/sleep%",
            "/v1/sleep%2",
            "/v1/🦀",
        ] {
            assert!(
                !is_blocked_inference_path(path),
                "expected allowed inference path for {path:?}"
            );
        }
    }

    #[test]
    fn blocked_inference_path_handles_multipass_percent_encoding_and_bounds() {
        // Double- and triple-encoded blocked endpoints, separators, and dot-segments fail closed.
        for path in [
            "/v1/%2573leep",
            "/v1/%252573leep",
            "/v1/%25%37%33leep",
            "/v1/%25%32%35%37%33leep",
            "/v1/%%373leep",
            "%%32fv1/sleep",
            "%252fv1%252fsleep",
            "%25252fv1%25252fsleep",
            "/v1/chat/%252e%252e/sleep",
            "/v1/chat/%25252e%25252e/worker",
            "/v1/cache%252freset",
            "/v1/cache%255creset",
            "/v1/sleep%252f",
            "/v1/sleep%252f../chat/completions",
            // 4+ layers of encoding anywhere in the path fail closed after 3 decode passes.
            "/v1/%25252573leep",
            "/v1/models/nvidia%2525252FDeepSeek-V4",
            "/foo/../v1/%25252573leep",
            "/%252525761/sleep",
            "/v2/%2525252e%2525252e/v1/sleep",
            "%2525252fv1/sleep",
            "/v2/%25252573leep",
        ] {
            assert!(
                is_blocked_inference_path(path),
                "expected blocked inference path for {path:?}"
            );
        }

        // Legitimate model IDs with encoded slashes (1, 2, or 3 layers reaching fixpoint) remain allowed.
        for path in [
            "/v1/models/nvidia%2FDeepSeek-V4",
            "/v1/models/nvidia%252FDeepSeek-V4",
            "/v1/models/nvidia%25252FDeepSeek-V4",
            "/v1/models/foo%ZZbar",
            "/v1/models/foo%25%ZZbar",
            // Query/fragment percent-encoding is stripped before inspection.
            "/v1/chat/completions?next=%25252573leep",
            "/v1/chat/completions#%25252573leep",
        ] {
            assert!(
                !is_blocked_inference_path(path),
                "expected allowed inference path for {path:?}"
            );
        }

        // Oversized (> 8192 bytes) inputs with `%` under `/v1/*` or multi-pass escapes fail closed without large allocations.
        let huge_v1_percent = format!("/v1/models/{}%2Ftail", "a".repeat(8200));
        assert!(is_blocked_inference_path(&huge_v1_percent));

        let huge_v1_normalized_percent = format!("/foo/../v1/models/{}%2Ftail", "a".repeat(8200));
        assert!(is_blocked_inference_path(&huge_v1_normalized_percent));

        let huge_double_encoded_v1 = format!("/%25761/sleep/{}", "a".repeat(8200));
        assert!(is_blocked_inference_path(&huge_double_encoded_v1));

        let huge_double_encoded_dotdot = format!("/a/%252e%252e/v1/sleep/{}", "a".repeat(8200));
        assert!(is_blocked_inference_path(&huge_double_encoded_dotdot));

        let huge_double_encoded_leading_slash = format!("%252fv1/sleep/{}", "a".repeat(8200));
        assert!(is_blocked_inference_path(
            &huge_double_encoded_leading_slash
        ));

        // Oversized inputs without `%` under `/v1/*` or single-pass `%` outside `/v1/*` remain allowed.
        let huge_v1_plain = format!("/v1/models/{}", "a".repeat(8200));
        assert!(!is_blocked_inference_path(&huge_v1_plain));

        let huge_v2_percent = format!("/v2/models/{}%2Ftail", "a".repeat(8200));
        assert!(!is_blocked_inference_path(&huge_v2_percent));
    }
}
