//! Hot-path virtual-key extraction, constant-time token verification, and
//! protocol-accurate error response envelopes (OpenAI, Anthropic, gRPC).

use axum::body::Body;
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use chaldea_prism::grpc::{
    GRPC_CONTINUATIONS_PREFIX, GRPC_STATUS_DEADLINE_EXCEEDED, GRPC_STATUS_INTERNAL,
    GRPC_STATUS_INVALID_ARGUMENT, GRPC_STATUS_RESOURCE_EXHAUSTED, GRPC_STATUS_UNAUTHENTICATED,
    GRPC_STATUS_UNAVAILABLE, percent_encode_grpc_message,
};
use chaldea_prism::headers::{
    HEADER_CHALDEA_REQUEST_ID, extract_consistent_api_key, extract_consistent_bearer_token,
    extract_consistent_header_value,
};
use ring::digest::{SHA256, digest};
use serde_json::json;

/// Wire error envelope format matched to the incoming inference route.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ErrorFormat {
    OpenAi,
    Anthropic,
    Grpc,
}

impl ErrorFormat {
    pub fn for_path(path: &str) -> Self {
        if path.starts_with(GRPC_CONTINUATIONS_PREFIX) {
            Self::Grpc
        } else if path == "/v1/messages" || path.starts_with("/v1/messages/") {
            Self::Anthropic
        } else {
            Self::OpenAi
        }
    }
}

/// Extract a virtual-key token from incoming request headers with fail-closed
/// multi-header consistency (matching HyperFlare v0.8.0 `#1384`):
/// - Accepts `Authorization: Bearer <token>` and/or `x-api-key: <token>` across all routes.
/// - Every presented `Authorization` header must be a valid `Bearer <non-empty token>`.
/// - Every presented `x-api-key` header must be non-empty UTF-8.
/// - Duplicate `Authorization` headers, duplicate `x-api-key` headers, or a combined
///   `Authorization` + `x-api-key` pair must agree; any mismatch or malformed header
///   fails closed (`None`).
pub fn extract_virtual_key_token(headers: &HeaderMap) -> Option<&str> {
    extract_consistent_api_key(headers)
}

/// Constant-time equality over fixed 32-byte SHA-256 digests so comparison timing
/// does not reveal token length or prefix matches.
#[allow(deprecated)]
pub fn constant_time_eq(a: &str, b: &str) -> bool {
    let da = digest(&SHA256, a.as_bytes());
    let db = digest(&SHA256, b.as_bytes());
    ring::constant_time::verify_slices_are_equal(da.as_ref(), db.as_ref()).is_ok()
}

/// Verify an `Authorization: Bearer <token>` header against `expected` in constant time,
/// failing closed if duplicate `Authorization` headers disagree or are malformed.
pub fn verify_bearer_token(headers: &HeaderMap, expected: &str) -> bool {
    if expected.is_empty() {
        return false;
    }
    extract_consistent_bearer_token(headers).is_some_and(|token| constant_time_eq(token, expected))
}

/// Verify an `X-Chaldea-Admin-Token` header against `expected` in constant time,
/// failing closed if duplicate `X-Chaldea-Admin-Token` headers disagree or are malformed.
pub fn verify_admin_token(headers: &HeaderMap, expected: &str) -> bool {
    if expected.is_empty() {
        return false;
    }
    extract_consistent_header_value(headers, "x-chaldea-admin-token")
        .is_some_and(|token| constant_time_eq(token, expected))
}

/// Build a gRPC Trailers-Only error response (`200 OK`, `content-type: application/grpc`,
/// `grpc-status`, percent-encoded `grpc-message`).
pub fn grpc_error_response(code: u8, message: &str, request_id: Option<&str>) -> Response {
    let encoded = percent_encode_grpc_message(message);
    let mut builder = Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "application/grpc")
        .header("grpc-status", code.to_string());
    if !encoded.is_empty() {
        builder = builder.header("grpc-message", encoded);
    }
    if let Some(req_id) = request_id
        && let Ok(hv) = HeaderValue::from_str(req_id)
    {
        builder = builder.header(HEADER_CHALDEA_REQUEST_ID, hv);
    }
    builder
        .body(Body::empty())
        .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
}

/// Build a protocol-accurate error response for OpenAI, Anthropic, or gRPC routes.
pub fn error_response(
    fmt: ErrorFormat,
    status: StatusCode,
    error_type: &str,
    code: &str,
    message: &str,
    request_id: Option<&str>,
) -> Response {
    match fmt {
        ErrorFormat::Grpc => {
            let grpc_code = match status {
                StatusCode::UNAUTHORIZED => GRPC_STATUS_UNAUTHENTICATED,
                StatusCode::PAYLOAD_TOO_LARGE => GRPC_STATUS_RESOURCE_EXHAUSTED,
                StatusCode::GATEWAY_TIMEOUT | StatusCode::REQUEST_TIMEOUT => {
                    GRPC_STATUS_DEADLINE_EXCEEDED
                }
                StatusCode::BAD_GATEWAY | StatusCode::SERVICE_UNAVAILABLE => {
                    GRPC_STATUS_UNAVAILABLE
                }
                StatusCode::BAD_REQUEST => GRPC_STATUS_INVALID_ARGUMENT,
                _ => GRPC_STATUS_INTERNAL,
            };
            grpc_error_response(grpc_code, message, request_id)
        }
        ErrorFormat::Anthropic => {
            let body = json!({
                "type": "error",
                "error": {
                    "type": error_type,
                    "message": message,
                }
            })
            .to_string();
            let mut builder = Response::builder()
                .status(status)
                .header(header::CONTENT_TYPE, "application/json");
            if let Some(req_id) = request_id
                && let Ok(hv) = HeaderValue::from_str(req_id)
            {
                builder = builder.header(HEADER_CHALDEA_REQUEST_ID, hv);
            }
            builder
                .body(Body::from(body))
                .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
        }
        ErrorFormat::OpenAi => {
            let body = json!({
                "error": {
                    "message": message,
                    "type": error_type,
                    "code": code,
                }
            })
            .to_string();
            let mut builder = Response::builder()
                .status(status)
                .header(header::CONTENT_TYPE, "application/json");
            if status == StatusCode::UNAUTHORIZED {
                builder = builder.header(header::WWW_AUTHENTICATE, "Bearer");
            }
            if let Some(req_id) = request_id
                && let Ok(hv) = HeaderValue::from_str(req_id)
            {
                builder = builder.header(HEADER_CHALDEA_REQUEST_ID, hv);
            }
            builder
                .body(Body::from(body))
                .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use http_body_util::BodyExt;

    #[test]
    fn enforces_fail_closed_multi_header_virtual_key_extraction() {
        // Bearer alone works.
        let mut h = HeaderMap::new();
        h.insert(
            header::AUTHORIZATION,
            HeaderValue::from_static("Bearer tok1"),
        );
        assert_eq!(extract_virtual_key_token(&h), Some("tok1"));

        // Case-insensitive bearer prefix works.
        let mut h2 = HeaderMap::new();
        h2.insert(
            header::AUTHORIZATION,
            HeaderValue::from_static("bearer   tok2 "),
        );
        assert_eq!(extract_virtual_key_token(&h2), Some("tok2"));

        // x-api-key works alone when Authorization is absent.
        let mut h3 = HeaderMap::new();
        h3.insert("x-api-key", HeaderValue::from_static("tok3"));
        assert_eq!(extract_virtual_key_token(&h3), Some("tok3"));

        // Invalid or empty Authorization must NEVER fall back to x-api-key.
        for bad in ["", "   ", "Basic abc", "Bearer ", "Bearer"] {
            let mut h_bad = HeaderMap::new();
            h_bad.insert(header::AUTHORIZATION, HeaderValue::from_str(bad).unwrap());
            h_bad.insert(
                "x-api-key",
                HeaderValue::from_static("valid-fallback-ignored"),
            );
            assert_eq!(
                extract_virtual_key_token(&h_bad),
                None,
                "must not fall back to x-api-key for Authorization={bad:?}"
            );
        }

        // Matching Authorization + x-api-key pair succeeds.
        let mut h_match = HeaderMap::new();
        h_match.insert(
            header::AUTHORIZATION,
            HeaderValue::from_static("Bearer shared-tok"),
        );
        h_match.insert("x-api-key", HeaderValue::from_static("shared-tok"));
        assert_eq!(extract_virtual_key_token(&h_match), Some("shared-tok"));

        // Mismatched Authorization + x-api-key pair fails closed (#1384).
        let mut h_mismatch = HeaderMap::new();
        h_mismatch.insert(
            header::AUTHORIZATION,
            HeaderValue::from_static("Bearer tok-a"),
        );
        h_mismatch.insert("x-api-key", HeaderValue::from_static("tok-b"));
        assert_eq!(extract_virtual_key_token(&h_mismatch), None);

        // Duplicate conflicting Authorization or x-api-key headers fail closed (#1384).
        let mut h_dup_auth = HeaderMap::new();
        h_dup_auth.append(
            header::AUTHORIZATION,
            HeaderValue::from_static("Bearer tok-a"),
        );
        h_dup_auth.append(
            header::AUTHORIZATION,
            HeaderValue::from_static("Bearer tok-b"),
        );
        assert_eq!(extract_virtual_key_token(&h_dup_auth), None);

        let mut h_dup_xkey = HeaderMap::new();
        h_dup_xkey.append("x-api-key", HeaderValue::from_static("tok-a"));
        h_dup_xkey.append("x-api-key", HeaderValue::from_static("tok-b"));
        assert_eq!(extract_virtual_key_token(&h_dup_xkey), None);

        // Valid Authorization with empty x-api-key fails closed (#1384).
        let mut h_empty_xkey = HeaderMap::new();
        h_empty_xkey.insert(
            header::AUTHORIZATION,
            HeaderValue::from_static("Bearer tok-a"),
        );
        h_empty_xkey.insert("x-api-key", HeaderValue::from_static("   "));
        assert_eq!(extract_virtual_key_token(&h_empty_xkey), None);
    }

    #[test]
    fn constant_time_bearer_and_admin_token_checks() {
        let mut h = HeaderMap::new();
        h.insert(
            header::AUTHORIZATION,
            HeaderValue::from_static("Bearer metrics-secret"),
        );
        h.insert(
            "x-chaldea-admin-token",
            HeaderValue::from_static("admin-secret"),
        );
        assert!(verify_bearer_token(&h, "metrics-secret"));
        assert!(!verify_bearer_token(&h, "wrong"));
        assert!(!verify_bearer_token(&h, ""));
        assert!(verify_admin_token(&h, "admin-secret"));
        assert!(!verify_admin_token(&h, "wrong"));
        assert!(!verify_admin_token(&h, ""));

        // Duplicate identical headers succeed.
        let mut dup_ok = HeaderMap::new();
        dup_ok.append(
            header::AUTHORIZATION,
            HeaderValue::from_static("Bearer metrics-secret"),
        );
        dup_ok.append(
            header::AUTHORIZATION,
            HeaderValue::from_static("bearer metrics-secret"),
        );
        dup_ok.append(
            "x-chaldea-admin-token",
            HeaderValue::from_static("admin-secret"),
        );
        dup_ok.append(
            "x-chaldea-admin-token",
            HeaderValue::from_static(" admin-secret "),
        );
        assert!(verify_bearer_token(&dup_ok, "metrics-secret"));
        assert!(verify_admin_token(&dup_ok, "admin-secret"));

        // Duplicate conflicting headers fail closed even when the first matches.
        let mut dup_conflict = HeaderMap::new();
        dup_conflict.append(
            header::AUTHORIZATION,
            HeaderValue::from_static("Bearer metrics-secret"),
        );
        dup_conflict.append(
            header::AUTHORIZATION,
            HeaderValue::from_static("Bearer other-secret"),
        );
        dup_conflict.append(
            "x-chaldea-admin-token",
            HeaderValue::from_static("admin-secret"),
        );
        dup_conflict.append(
            "x-chaldea-admin-token",
            HeaderValue::from_static("other-admin"),
        );
        assert!(!verify_bearer_token(&dup_conflict, "metrics-secret"));
        assert!(!verify_admin_token(&dup_conflict, "admin-secret"));

        // Duplicate valid + malformed/empty headers fail closed.
        let mut dup_malformed = HeaderMap::new();
        dup_malformed.append(
            header::AUTHORIZATION,
            HeaderValue::from_static("Bearer metrics-secret"),
        );
        dup_malformed.append(header::AUTHORIZATION, HeaderValue::from_static("Basic abc"));
        dup_malformed.append(
            "x-chaldea-admin-token",
            HeaderValue::from_static("admin-secret"),
        );
        dup_malformed.append("x-chaldea-admin-token", HeaderValue::from_static("   "));
        assert!(!verify_bearer_token(&dup_malformed, "metrics-secret"));
        assert!(!verify_admin_token(&dup_malformed, "admin-secret"));
    }

    #[tokio::test]
    async fn renders_protocol_accurate_error_envelopes() {
        assert_eq!(
            ErrorFormat::for_path("/v1/messages"),
            ErrorFormat::Anthropic
        );
        assert_eq!(
            ErrorFormat::for_path("/v1/messages/count_tokens"),
            ErrorFormat::Anthropic
        );
        assert_eq!(
            ErrorFormat::for_path("/flare.continuations.v1.ContinuationService/Session"),
            ErrorFormat::Grpc
        );
        assert_eq!(
            ErrorFormat::for_path("/v1/chat/completions"),
            ErrorFormat::OpenAi
        );

        let openai = error_response(
            ErrorFormat::OpenAi,
            StatusCode::UNAUTHORIZED,
            "authentication_error",
            "invalid_api_key",
            "bad key",
            Some("req_1"),
        );
        assert_eq!(openai.status(), StatusCode::UNAUTHORIZED);
        assert_eq!(
            openai.headers().get(HEADER_CHALDEA_REQUEST_ID).unwrap(),
            "req_1"
        );
        let openai_json: serde_json::Value =
            serde_json::from_slice(&openai.into_body().collect().await.unwrap().to_bytes())
                .unwrap();
        assert_eq!(openai_json["error"]["code"], "invalid_api_key");

        let anthropic = error_response(
            ErrorFormat::Anthropic,
            StatusCode::UNAUTHORIZED,
            "authentication_error",
            "invalid_api_key",
            "bad key",
            Some("req_2"),
        );
        assert_eq!(anthropic.status(), StatusCode::UNAUTHORIZED);
        let anth_json: serde_json::Value =
            serde_json::from_slice(&anthropic.into_body().collect().await.unwrap().to_bytes())
                .unwrap();
        assert_eq!(anth_json["type"], "error");
        assert_eq!(anth_json["error"]["type"], "authentication_error");

        let grpc = error_response(
            ErrorFormat::Grpc,
            StatusCode::UNAUTHORIZED,
            "authentication_error",
            "invalid_api_key",
            "bad key",
            Some("req_3"),
        );
        assert_eq!(grpc.status(), StatusCode::OK);
        assert_eq!(
            grpc.headers().get(header::CONTENT_TYPE).unwrap(),
            "application/grpc"
        );
        assert_eq!(grpc.headers().get("grpc-status").unwrap(), "16");
        assert_eq!(grpc.headers().get("grpc-message").unwrap(), "bad%20key");
        assert_eq!(
            grpc.headers().get(HEADER_CHALDEA_REQUEST_ID).unwrap(),
            "req_3"
        );
    }
}
