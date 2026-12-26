//! Zero-allocation HTTP header name classifiers and Chaldea wire header constants.

/// Response header reporting the Uplink group that served a request.
pub const HEADER_CHALDEA_GROUP: &str = "x-chaldea-group";
/// Request and response correlation identifier header.
pub const HEADER_CHALDEA_REQUEST_ID: &str = "x-chaldea-request-id";
/// Out-of-band model routing selector header used by gRPC and audio-voice endpoints.
///
/// Not stripped by `chaldea-prism`: Uplink strips it before forwarding to Helios,
/// while Gateway forwards the prefix-stripped value to Uplink.
pub const HEADER_CHALDEA_MODEL: &str = "x-chaldea-model";

/// Return `true` for RFC 9110 hop-by-hop connection headers (ASCII case-insensitive).
///
/// Includes `te`, so proxies strip incoming `te` and explicitly set `te: trailers` on
/// outgoing HTTP/2 gRPC requests.
pub fn is_hop_by_hop_header(name: &str) -> bool {
    name.eq_ignore_ascii_case("connection")
        || name.eq_ignore_ascii_case("keep-alive")
        || name.eq_ignore_ascii_case("proxy-connection")
        || name.eq_ignore_ascii_case("proxy-authenticate")
        || name.eq_ignore_ascii_case("proxy-authorization")
        || name.eq_ignore_ascii_case("te")
        || name.eq_ignore_ascii_case("trailer")
        || name.eq_ignore_ascii_case("trailers")
        || name.eq_ignore_ascii_case("transfer-encoding")
        || name.eq_ignore_ascii_case("upgrade")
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
}
