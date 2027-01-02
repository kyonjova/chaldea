//! Complete model-ID prefixing (`CHALDEA_GATEWAY_MODEL_PREFIX`), query/path
//! percent-decoding/re-encoding, Chat Completions `stream_options.include_usage`
//! injection, and outgoing catalog/response prefix rewriting.

use std::borrow::Cow;

use chaldea_prism::multipart::strip_model_prefix;
use serde::Deserialize;
use serde_json::{Map, Value};

/// Prepend `prefix` to `model` unless `prefix` is empty, `model` is empty,
/// or `model` already starts with `prefix` (double-prefix guard).
pub fn apply_model_prefix(model: &str, prefix: &str) -> String {
    if prefix.is_empty() || model.is_empty() || model.starts_with(prefix) {
        model.to_owned()
    } else {
        format!("{prefix}{model}")
    }
}

fn hex_val(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

/// RFC 3986 percent-decode a UTF-8 string (preserving `+` literally so model IDs
/// containing `+` are never corrupted). Returns `None` on invalid hex or non-UTF-8.
pub fn percent_decode_utf8(raw: &str) -> Option<String> {
    let bytes = raw.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0usize;
    while i < bytes.len() {
        if bytes[i] == b'%' {
            if i + 2 >= bytes.len() {
                return None;
            }
            let hi = hex_val(bytes[i + 1])?;
            let lo = hex_val(bytes[i + 2])?;
            out.push((hi << 4) | lo);
            i += 3;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    String::from_utf8(out).ok()
}

fn is_rfc3986_unreserved(b: u8) -> bool {
    b.is_ascii_alphanumeric() || matches!(b, b'-' | b'.' | b'_' | b'~')
}

/// Percent-encode every byte outside RFC 3986 unreserved (`[A-Za-z0-9._~-]`).
pub fn percent_encode_unreserved(raw: &str) -> String {
    const HEX: &[u8; 16] = b"0123456789ABCDEF";
    let mut out = String::with_capacity(raw.len());
    for &b in raw.as_bytes() {
        if is_rfc3986_unreserved(b) {
            out.push(b as char);
        } else {
            out.push('%');
            out.push(HEX[(b >> 4) as usize] as char);
            out.push(HEX[(b & 0x0f) as usize] as char);
        }
    }
    out
}

/// Percent-encode non-unreserved bytes within each `/` path segment while keeping
/// `/` separators intact for building valid upstream `http::Uri` paths.
pub fn percent_encode_path_segments(raw: &str) -> String {
    raw.split('/')
        .map(percent_encode_unreserved)
        .collect::<Vec<_>>()
        .join("/")
}

/// Result of rewriting a model path parameter on `GET /v1/models/{*id}` or `GET /models/{*id}`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ModelPathRewrite {
    pub stripped_model: String,
    pub client_sent_prefix: bool,
    pub encoded_upstream_path_tail: String,
}

fn validate_model_path_segments(model: &str) -> Result<(), String> {
    if model.is_empty() {
        return Err("model id must not be empty".to_owned());
    }
    if model.bytes().any(|b| b == b'\\' || b <= 0x1F || b == 0x7F) {
        return Err("model id contains forbidden backslash or control characters".to_owned());
    }
    for seg in model.split('/') {
        if seg.is_empty() {
            return Err("model id must not contain empty path segments".to_owned());
        }
        if seg == "." || seg == ".." {
            return Err("model id must not contain dot-segment traversal".to_owned());
        }
    }
    Ok(())
}

/// Percent-decode a raw `{*id}` path tail, validate that neither the decoded nor
/// prefix-stripped model ID contains empty segments, `.`/`..` traversal, `\`, or
/// ASCII control characters, strip at most one leading `prefix`, and percent-encode
/// non-unreserved bytes per path segment for the upstream URI.
pub fn rewrite_model_path_id(raw_tail: &str, prefix: &str) -> Result<ModelPathRewrite, String> {
    let decoded = percent_decode_utf8(raw_tail)
        .ok_or_else(|| "invalid percent-encoding in model id".to_owned())?;
    validate_model_path_segments(&decoded)?;
    let (stripped, client_sent_prefix) = strip_model_prefix(&decoded, prefix);
    validate_model_path_segments(&stripped)?;
    let encoded_upstream_path_tail = percent_encode_path_segments(&stripped);
    Ok(ModelPathRewrite {
        stripped_model: stripped,
        client_sent_prefix,
        encoded_upstream_path_tail,
    })
}

/// Result of inspecting and rewriting `?model=` in an HTTP query string.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QueryModelRewrite {
    pub rewritten_query: String,
    pub stripped_model: Option<String>,
    pub client_sent_prefix: bool,
}

/// Inspect a raw URI query string, percent-decode any `model=` parameter before stripping
/// at most one leading `prefix`, and percent-encode the stripped value back into the query.
pub fn rewrite_query_model_param(query: &str, prefix: &str) -> QueryModelRewrite {
    let mut parts = Vec::new();
    let mut stripped_model = None;
    let mut client_sent_prefix = false;

    for pair in query.split('&') {
        if let Some((k, v)) = pair.split_once('=')
            && k == "model"
            && let Some(decoded) = percent_decode_utf8(v)
        {
            let trimmed = decoded.trim();
            if !trimmed.is_empty() {
                let (stripped, did_strip) = strip_model_prefix(trimmed, prefix);
                stripped_model = Some(stripped.clone());
                if did_strip {
                    client_sent_prefix = true;
                }
                parts.push(format!("model={}", percent_encode_unreserved(&stripped)));
                continue;
            }
        }
        parts.push(pair.to_owned());
    }

    QueryModelRewrite {
        rewritten_query: parts.join("&"),
        stripped_model,
        client_sent_prefix,
    }
}

/// Result of inspecting and optionally mutating an incoming JSON inference request body.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JsonRequestRewrite {
    pub stripped_model: Option<String>,
    pub client_sent_prefix: bool,
    pub is_streaming: bool,
    /// `true` iff the client explicitly asked for `stream_options.include_usage: true`.
    pub client_requested_include_usage: bool,
    /// Present only when the JSON body bytes changed and must replace the original payload.
    pub rewritten_body: Option<Vec<u8>>,
}

#[derive(Deserialize)]
#[serde(untagged)]
enum ProbeStr<'a> {
    Str(#[serde(borrow)] Cow<'a, str>),
    Other(serde::de::IgnoredAny),
}

#[derive(Deserialize)]
#[serde(untagged)]
enum ProbeBool {
    Bool(bool),
    Other(serde::de::IgnoredAny),
}

#[derive(Deserialize)]
#[serde(untagged)]
enum ProbeStreamOptions {
    Null(()),
    Obj {
        #[serde(default)]
        include_usage: Option<ProbeBool>,
    },
    Other(serde::de::IgnoredAny),
}

/// Zero-DOM probe for top-level inference request fields; skips large sibling fields
/// (`messages`, `input`, `tools`, image data) via `IgnoredAny`.
#[derive(Deserialize)]
struct JsonRequestProbe<'a> {
    #[serde(default, borrow)]
    model: Option<ProbeStr<'a>>,
    #[serde(default)]
    stream: Option<ProbeBool>,
    #[serde(default)]
    stream_options: Option<ProbeStreamOptions>,
}

/// Inspect a JSON request body:
/// 1. Strip at most one leading `prefix` from top-level `"model"` (recording `client_sent_prefix`).
/// 2. On `POST /v1/chat/completions` with `"stream": true`, ensure
///    `"stream_options": { "include_usage": true, ... }` is set (replacing `"stream_options": null`
///    or overwriting `"include_usage": false` while preserving sibling keys and recording whether
///    the client originally requested `include_usage: true`).
///
/// Runs a zero-DOM probe first so `serde_json::Value` is constructed only when mutation is required.
pub fn rewrite_json_request(
    body: &[u8],
    prefix: &str,
    inject_chat_stream_usage: bool,
) -> Option<JsonRequestRewrite> {
    if !body.trim_ascii_start().starts_with(b"{") {
        return None;
    }
    let probe: JsonRequestProbe<'_> = serde_json::from_slice(body).ok()?;

    let mut stripped_model = None;
    let mut client_sent_prefix = false;
    if let Some(ProbeStr::Str(raw_model)) = probe.model {
        let trimmed = raw_model.trim();
        if !trimmed.is_empty() {
            let (stripped, did_strip) = strip_model_prefix(trimmed, prefix);
            stripped_model = Some(stripped);
            client_sent_prefix = did_strip;
        }
    }

    let is_streaming = matches!(probe.stream, Some(ProbeBool::Bool(true)));
    let mut client_requested_include_usage = false;
    let mut need_stream_options_mutation = false;

    if inject_chat_stream_usage && is_streaming {
        match probe.stream_options {
            Some(ProbeStreamOptions::Obj { include_usage }) => {
                if matches!(include_usage, Some(ProbeBool::Bool(true))) {
                    client_requested_include_usage = true;
                } else {
                    need_stream_options_mutation = true;
                }
            }
            Some(ProbeStreamOptions::Null(())) | None => {
                need_stream_options_mutation = true;
            }
            Some(ProbeStreamOptions::Other(_)) => {}
        }
    }

    if !client_sent_prefix && !need_stream_options_mutation {
        return Some(JsonRequestRewrite {
            stripped_model,
            client_sent_prefix: false,
            is_streaming,
            client_requested_include_usage,
            rewritten_body: None,
        });
    }

    let mut val: Value = serde_json::from_slice(body).ok()?;
    let obj = val.as_object_mut()?;

    if client_sent_prefix && let Some(ref stripped) = stripped_model {
        obj.insert("model".to_owned(), Value::String(stripped.clone()));
    }

    if need_stream_options_mutation {
        match obj.get_mut("stream_options") {
            Some(Value::Object(so)) => {
                so.insert("include_usage".to_owned(), Value::Bool(true));
            }
            Some(Value::Null) | None => {
                let mut so = Map::new();
                so.insert("include_usage".to_owned(), Value::Bool(true));
                obj.insert("stream_options".to_owned(), Value::Object(so));
            }
            _ => {}
        }
    }

    let rewritten_body = serde_json::to_vec(&val).ok();

    Some(JsonRequestRewrite {
        stripped_model,
        client_sent_prefix,
        is_streaming,
        client_requested_include_usage,
        rewritten_body,
    })
}

/// Catalog rewriting mode for `200 OK` JSON catalog endpoints.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CatalogRewriteKind {
    /// `GET /v1/models`, `/models` -> prefix `data[*].id`.
    ModelsList,
    /// `GET /v1/models/{*id}`, `/models/{*id}` -> prefix top-level `id` when `"object" == "model"`.
    ModelRetrieve,
    /// `GET /v1/model/info`, `/model/info` -> prefix `data[*].model_name`.
    ModelInfo,
}

/// Rewrite a `200 OK` catalog JSON response in place with `prefix` (double-prefix guarded).
/// Returns `Some(rewritten_bytes)` only if any field changed.
pub fn rewrite_catalog_json(
    body: &[u8],
    prefix: &str,
    kind: CatalogRewriteKind,
) -> Option<Vec<u8>> {
    if prefix.is_empty() {
        return None;
    }
    let mut val: Value = serde_json::from_slice(body).ok()?;
    let mut mutated = false;

    match kind {
        CatalogRewriteKind::ModelsList => {
            if let Some(items) = val.get_mut("data").and_then(Value::as_array_mut) {
                for item in items {
                    if let Some(obj) = item.as_object_mut()
                        && let Some(id) = obj.get("id").and_then(Value::as_str)
                    {
                        let prefixed = apply_model_prefix(id, prefix);
                        if prefixed != id {
                            obj.insert("id".to_owned(), Value::String(prefixed));
                            mutated = true;
                        }
                    }
                }
            }
        }
        CatalogRewriteKind::ModelRetrieve => {
            if let Some(obj) = val.as_object_mut()
                && obj.get("object").and_then(Value::as_str) == Some("model")
                && let Some(id) = obj.get("id").and_then(Value::as_str)
            {
                let prefixed = apply_model_prefix(id, prefix);
                if prefixed != id {
                    obj.insert("id".to_owned(), Value::String(prefixed));
                    mutated = true;
                }
            }
        }
        CatalogRewriteKind::ModelInfo => {
            if let Some(items) = val.get_mut("data").and_then(Value::as_array_mut) {
                for item in items {
                    if let Some(obj) = item.as_object_mut()
                        && let Some(name) = obj.get("model_name").and_then(Value::as_str)
                    {
                        let prefixed = apply_model_prefix(name, prefix);
                        if prefixed != name {
                            obj.insert("model_name".to_owned(), Value::String(prefixed));
                            mutated = true;
                        }
                    }
                }
            }
        }
    }

    if mutated {
        serde_json::to_vec(&val).ok()
    } else {
        None
    }
}

/// Echo `prefix` onto a non-streaming JSON inference response iff `client_sent_prefix == true`.
/// Mutates `val` in place and returns `true` if any field changed.
pub fn echo_prefix_in_json_response(
    val: &mut Value,
    prefix: &str,
    client_sent_prefix: bool,
) -> bool {
    if !client_sent_prefix || prefix.is_empty() {
        return false;
    }
    let Some(obj) = val.as_object_mut() else {
        return false;
    };
    let mut mutated = false;
    if let Some(model) = obj.get("model").and_then(Value::as_str) {
        let prefixed = apply_model_prefix(model, prefix);
        if prefixed != model {
            obj.insert("model".to_owned(), Value::String(prefixed));
            mutated = true;
        }
    }
    mutated
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn percent_decode_encode_and_model_path_rewriting() {
        let rw = rewrite_model_path_id("spark%2FQwen%2FQwen3-32B", "spark/").unwrap();
        assert_eq!(rw.stripped_model, "Qwen/Qwen3-32B");
        assert!(rw.client_sent_prefix);
        assert_eq!(rw.encoded_upstream_path_tail, "Qwen/Qwen3-32B");

        // Spaces and special characters inside segments are re-encoded cleanly.
        let rw2 = rewrite_model_path_id("spark%2FMy%20Model%2B1", "spark/").unwrap();
        assert_eq!(rw2.stripped_model, "My Model+1");
        assert_eq!(rw2.encoded_upstream_path_tail, "My%20Model%2B1");

        // Bare unprefixed path passes through without marking client_sent_prefix.
        let rw3 = rewrite_model_path_id("Qwen%2FQwen3-32B", "spark/").unwrap();
        assert!(!rw3.client_sent_prefix);
        assert_eq!(rw3.stripped_model, "Qwen/Qwen3-32B");
    }

    #[test]
    fn model_path_rewriting_rejects_traversal_empty_segments_and_control_chars() {
        for bad in [
            "",
            "spark%2F..%2F..%2Fhealth",
            "..%2F..%2Fvideos%2Fvid123%2Fcontent",
            "spark%2F.%2Fmodel",
            ".",
            "..",
            "%2FQwen%2FQwen3-32B",
            "Qwen%2FQwen3-32B%2F",
            "spark%2F%2FQwen3-32B",
            "spark%2Fmodel%5Cevil",
            "spark%2Fmodel%00id",
            "spark%2Fmodel%0Aid",
            "spark%2Fmodel%7Fid",
            "spark%ZZbad",
        ] {
            assert!(
                rewrite_model_path_id(bad, "spark/").is_err(),
                "expected rewrite_model_path_id to reject '{bad}'"
            );
        }
    }

    #[test]
    fn rewrites_percent_encoded_query_model_param() {
        let q = rewrite_query_model_param("foo=1&model=spark%2FQwen3-TTS&bar=2", "spark/");
        assert!(q.client_sent_prefix);
        assert_eq!(q.stripped_model.as_deref(), Some("Qwen3-TTS"));
        assert_eq!(q.rewritten_query, "foo=1&model=Qwen3-TTS&bar=2");

        // Slashes inside stripped model ID stay percent-encoded in query values.
        let q2 = rewrite_query_model_param("model=spark%2FQwen%2FQwen3-TTS", "spark/");
        assert!(q2.client_sent_prefix);
        assert_eq!(q2.rewritten_query, "model=Qwen%2FQwen3-TTS");
    }

    #[test]
    fn rewrites_chat_json_prefix_and_stream_options_edge_cases() {
        // Omitted stream_options -> injects {"include_usage": true}, client_requested = false.
        let body = serde_json::to_vec(&json!({
            "model": "spark/qwen3-32b",
            "stream": true,
            "messages": []
        }))
        .unwrap();
        let rw = rewrite_json_request(&body, "spark/", true).unwrap();
        assert!(rw.client_sent_prefix);
        assert!(rw.is_streaming);
        assert!(!rw.client_requested_include_usage);
        let parsed: Value = serde_json::from_slice(&rw.rewritten_body.unwrap()).unwrap();
        assert_eq!(parsed["model"], "qwen3-32b");
        assert_eq!(parsed["stream_options"]["include_usage"], true);

        // stream_options: null -> replaces with {"include_usage": true}.
        let body_null = serde_json::to_vec(&json!({
            "model": "qwen3-32b",
            "stream": true,
            "stream_options": null
        }))
        .unwrap();
        let rw_null = rewrite_json_request(&body_null, "spark/", true).unwrap();
        assert!(!rw_null.client_sent_prefix);
        assert!(!rw_null.client_requested_include_usage);
        let parsed_null: Value = serde_json::from_slice(&rw_null.rewritten_body.unwrap()).unwrap();
        assert_eq!(parsed_null["stream_options"]["include_usage"], true);

        // stream_options: {"include_usage": false, "continuous_usage_stats": true} -> overwrites true, preserves siblings.
        let body_false = serde_json::to_vec(&json!({
            "model": "qwen3-32b",
            "stream": true,
            "stream_options": {
                "include_usage": false,
                "continuous_usage_stats": true
            }
        }))
        .unwrap();
        let rw_false = rewrite_json_request(&body_false, "spark/", true).unwrap();
        assert!(!rw_false.client_requested_include_usage);
        let parsed_false: Value =
            serde_json::from_slice(&rw_false.rewritten_body.unwrap()).unwrap();
        assert_eq!(parsed_false["stream_options"]["include_usage"], true);
        assert_eq!(
            parsed_false["stream_options"]["continuous_usage_stats"],
            true
        );

        // stream_options: {"include_usage": true} -> keeps client_requested_include_usage = true, no mutation if unprefixed.
        let body_true = serde_json::to_vec(&json!({
            "model": "qwen3-32b",
            "stream": true,
            "stream_options": { "include_usage": true }
        }))
        .unwrap();
        let rw_true = rewrite_json_request(&body_true, "spark/", true).unwrap();
        assert!(rw_true.client_requested_include_usage);
        assert!(rw_true.rewritten_body.is_none());

        // Fast-path probe handles escaped model strings, non-object stream_options, and
        // non-mutating large payloads without mutating bytes.
        let escaped = br#"{"model":"qwen\/3-32b","stream":true,"stream_options":123,"messages":[{"role":"user","content":"hello"}]}"#;
        let rw_esc = rewrite_json_request(escaped, "spark/", true).unwrap();
        assert_eq!(rw_esc.stripped_model.as_deref(), Some("qwen/3-32b"));
        assert!(!rw_esc.client_sent_prefix);
        assert!(rw_esc.is_streaming);
        assert!(!rw_esc.client_requested_include_usage);
        assert!(rw_esc.rewritten_body.is_none());
    }

    #[test]
    fn rewrites_catalog_json_with_double_prefix_guard() {
        let list = serde_json::to_vec(&json!({
            "object": "list",
            "data": [
                { "id": "Qwen/Qwen3-32B", "object": "model" },
                { "id": "spark/already-prefixed", "object": "model" }
            ]
        }))
        .unwrap();
        let rw_list: Value = serde_json::from_slice(
            &rewrite_catalog_json(&list, "spark/", CatalogRewriteKind::ModelsList).unwrap(),
        )
        .unwrap();
        assert_eq!(rw_list["data"][0]["id"], "spark/Qwen/Qwen3-32B");
        assert_eq!(rw_list["data"][1]["id"], "spark/already-prefixed");

        let single = serde_json::to_vec(&json!({
            "id": "Qwen/Qwen3-32B",
            "object": "model"
        }))
        .unwrap();
        let rw_single: Value = serde_json::from_slice(
            &rewrite_catalog_json(&single, "spark/", CatalogRewriteKind::ModelRetrieve).unwrap(),
        )
        .unwrap();
        assert_eq!(rw_single["id"], "spark/Qwen/Qwen3-32B");

        let info = serde_json::to_vec(&json!({
            "data": [
                { "model_name": "Qwen/Qwen3-32B" },
                { "model_name": "spark/already" }
            ]
        }))
        .unwrap();
        let rw_info: Value = serde_json::from_slice(
            &rewrite_catalog_json(&info, "spark/", CatalogRewriteKind::ModelInfo).unwrap(),
        )
        .unwrap();
        assert_eq!(rw_info["data"][0]["model_name"], "spark/Qwen/Qwen3-32B");
        assert_eq!(rw_info["data"][1]["model_name"], "spark/already");
    }

    #[test]
    fn slash_delimited_prefix_prevents_substring_collision_for_sparkle_models() {
        assert_eq!(
            apply_model_prefix("sparkle-7b", "spark/"),
            "spark/sparkle-7b"
        );

        let prefixed_path = rewrite_model_path_id("spark%2Fsparkle-7b", "spark/").unwrap();
        assert!(prefixed_path.client_sent_prefix);
        assert_eq!(prefixed_path.stripped_model, "sparkle-7b");

        let bare_path = rewrite_model_path_id("sparkle-7b", "spark/").unwrap();
        assert!(!bare_path.client_sent_prefix);
        assert_eq!(bare_path.stripped_model, "sparkle-7b");

        let prefixed_req = serde_json::to_vec(&json!({ "model": "spark/sparkle-7b" })).unwrap();
        let rw_prefixed = rewrite_json_request(&prefixed_req, "spark/", false).unwrap();
        assert!(rw_prefixed.client_sent_prefix);
        assert_eq!(rw_prefixed.stripped_model.as_deref(), Some("sparkle-7b"));
        let parsed: Value = serde_json::from_slice(&rw_prefixed.rewritten_body.unwrap()).unwrap();
        assert_eq!(parsed["model"], "sparkle-7b");

        let bare_req = serde_json::to_vec(&json!({ "model": "sparkle-7b" })).unwrap();
        let rw_bare = rewrite_json_request(&bare_req, "spark/", false).unwrap();
        assert!(!rw_bare.client_sent_prefix);
        assert_eq!(rw_bare.stripped_model.as_deref(), Some("sparkle-7b"));
        assert!(rw_bare.rewritten_body.is_none());

        let catalog = serde_json::to_vec(&json!({
            "object": "list",
            "data": [{ "id": "sparkle-7b", "object": "model" }]
        }))
        .unwrap();
        let rw_cat: Value = serde_json::from_slice(
            &rewrite_catalog_json(&catalog, "spark/", CatalogRewriteKind::ModelsList).unwrap(),
        )
        .unwrap();
        assert_eq!(rw_cat["data"][0]["id"], "spark/sparkle-7b");
    }
}
