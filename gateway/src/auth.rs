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
use chaldea_prism::headers::HEADER_CHALDEA_REQUEST_ID;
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

/// Extract a virtual-key token from incoming request headers with strict `Authorization`
/// precedence:
/// - If an `Authorization` header is present at all (even malformed or empty), authenticate
///   strictly against `Bearer <non-empty token>` and NEVER fall back to `x-api-key`.
/// - Only inspect `x-api-key` when the `Authorization` header is completely absent.
pub fn extract_virtual_key_token(headers: &HeaderMap) -> Option<&str> {
    if let Some(auth_val) = headers.get(header::AUTHORIZATION) {
        let raw = auth_val.to_str().ok()?.trim();
        let (scheme, token) = raw.split_once(|c: char| c.is_ascii_whitespace())?;
        if !scheme.eq_ignore_ascii_case("bearer") {
            return None;
        }
        let token = token.trim();
        return (!token.is_empty()).then_some(token);
    }

    headers
        .get("x-api-key")
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
}

/// Constant-time equality over fixed 32-byte SHA-256 digests so comparison timing
/// does not reveal token length or prefix matches.
#[allow(deprecated)]
pub fn constant_time_eq(a: &str, b: &str) -> bool {
    let da = digest(&SHA256, a.as_bytes());
    let db = digest(&SHA256, b.as_bytes());
    ring::constant_time::verify_slices_are_equal(da.as_ref(), db.as_ref()).is_ok()
}

/// Verify an `Authorization: Bearer <token>` header against `expected` in constant time.
pub fn verify_bearer_token(headers: &HeaderMap, expected: &str) -> bool {
    if expected.is_empty() {
        return false;
    }
    let Some(raw) = headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
    else {
        return false;
    };
    let Some((scheme, token)) = raw.trim().split_once(|c: char| c.is_ascii_whitespace()) else {
        return false;
    };
    if !scheme.eq_ignore_ascii_case("bearer") {
        return false;
    }
    let token = token.trim();
    !token.is_empty() && constant_time_eq(token, expected)
}

/// Verify an `X-Chaldea-Admin-Token` header against `expected` in constant time.
pub fn verify_admin_token(headers: &HeaderMap, expected: &str) -> bool {
    if expected.is_empty() {
        return false;
    }
    let Some(token) = headers
        .get("x-chaldea-admin-token")
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
    else {
        return false;
    };
    constant_time_eq(token, expected)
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
    fn enforces_strict_authorization_precedence_over_x_api_key() {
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

        // x-api-key works ONLY when Authorization is absent.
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

        // Valid Authorization beats x-api-key even if x-api-key is also present.
        let mut h_both = HeaderMap::new();
        h_both.insert(
            header::AUTHORIZATION,
            HeaderValue::from_static("Bearer bad-bearer"),
        );
        h_both.insert("x-api-key", HeaderValue::from_static("good-x-api-key"));
        assert_eq!(extract_virtual_key_token(&h_both), Some("bad-bearer"));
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
