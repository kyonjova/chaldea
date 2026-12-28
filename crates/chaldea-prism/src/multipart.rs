//! Binary-safe `multipart/form-data` scanner and `"model"` field rewriter.

use std::ops::Range;

use http::{HeaderMap, header};

/// Maximum number of multipart parts scanned to bound per-request CPU work.
pub const MAX_MULTIPART_PARTS: usize = 64;
/// Maximum byte length of a scanned multipart text form field (e.g. `"model"`).
pub const MAX_MULTIPART_TEXT_FIELD_BYTES: usize = 1024;

/// Result of scanning a `multipart/form-data` body for a text form field.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MultipartScan {
    pub model: Option<String>,
    pub model_ranges: Vec<Range<usize>>,
    pub first_boundary_offset: Option<usize>,
}

/// Outcome of prefix-stripping a `"model"` field inside a `multipart/form-data` body.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MultipartPrefixRewrite {
    pub rewritten_model: String,
    pub stripped: bool,
    /// Rewritten body bytes when `stripped == true`; `None` when no bytes changed.
    pub rewritten_body: Option<Vec<u8>>,
}

/// Return `true` when `Content-Type` has media type `multipart/form-data`.
pub fn is_multipart_form_data(headers: &HeaderMap) -> bool {
    headers
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .and_then(|ct| ct.split(';').next())
        .is_some_and(|mime| mime.trim().eq_ignore_ascii_case("multipart/form-data"))
}

/// Extract the `boundary` parameter from a `multipart/form-data` `Content-Type` value.
///
/// Fails closed (`None`) if `boundary` appears more than once, if any parameter has
/// unbalanced quotes, or if the boundary violates RFC 2046 printable ASCII rules
/// (rejecting `"`, `\`, `;`, control/non-ASCII bytes, and trailing spaces).
pub fn extract_multipart_boundary(content_type: &str) -> Option<String> {
    let mut parts = content_type.split(';');
    let mime = parts.next()?.trim();
    if !mime.eq_ignore_ascii_case("multipart/form-data") {
        return None;
    }
    let mut boundary: Option<String> = None;
    for param in parts {
        let Some((k, v)) = param.split_once('=') else {
            continue;
        };
        let raw = v.trim();
        let is_quoted = if raw.starts_with('"') || raw.ends_with('"') {
            if raw.len() < 2 || !raw.starts_with('"') || !raw.ends_with('"') {
                return None;
            }
            true
        } else {
            false
        };
        if !k.trim().eq_ignore_ascii_case("boundary") {
            continue;
        }
        if boundary.is_some() {
            return None;
        }
        let val = if is_quoted {
            &raw[1..raw.len() - 1]
        } else {
            raw
        };
        if val.is_empty() || val.len() > 256 || val.ends_with(' ') {
            return None;
        }
        let valid_bytes = if is_quoted {
            val.bytes()
                .all(|b| (0x20..=0x7E).contains(&b) && !matches!(b, b'"' | b'\\' | b';'))
        } else {
            val.bytes()
                .all(|b| (0x21..=0x7E).contains(&b) && !matches!(b, b'"' | b'\\' | b';'))
        };
        if !valid_bytes {
            return None;
        }
        boundary = Some(val.to_owned());
    }
    boundary
}

fn find_bytes(haystack: &[u8], needle: &[u8], start: usize) -> Option<usize> {
    if needle.is_empty() || start + needle.len() > haystack.len() {
        return None;
    }
    haystack[start..]
        .windows(needle.len())
        .position(|w| w == needle)
        .map(|off| start + off)
}

enum BoundaryKind {
    Part {
        headers_start: usize,
        headers_end: usize,
        body_start: usize,
    },
    Closing,
}

enum PartHeaders {
    Valid {
        headers_end: usize,
        body_start: usize,
    },
    NotHeaders,
    ObsFold,
}

fn is_header_token_byte(b: u8) -> bool {
    b.is_ascii_alphanumeric()
        || matches!(
            b,
            b'!' | b'#'
                | b'$'
                | b'%'
                | b'&'
                | b'\''
                | b'*'
                | b'+'
                | b'-'
                | b'.'
                | b'^'
                | b'_'
                | b'`'
                | b'|'
                | b'~'
        )
}

fn locate_part_headers(body: &[u8], pos: usize) -> PartHeaders {
    const MAX_PART_HEADER_BYTES: usize = 16 * 1024;
    if body[pos..].starts_with(b"\r\n") {
        return PartHeaders::Valid {
            headers_end: pos,
            body_start: pos + 2,
        };
    }
    if body[pos..].starts_with(b"\n") {
        return PartHeaders::Valid {
            headers_end: pos,
            body_start: pos + 1,
        };
    }
    let search_end = (pos + MAX_PART_HEADER_BYTES).min(body.len());
    let slice = &body[..search_end];
    let crlf = find_bytes(slice, b"\r\n\r\n", pos).map(|p| (p, p + 4));
    let lf = find_bytes(slice, b"\n\n", pos).map(|p| (p, p + 2));
    let (headers_end, body_start) = match (crlf, lf) {
        (Some(a), Some(b)) => {
            if a.0 <= b.0 {
                a
            } else {
                b
            }
        }
        (Some(a), None) => a,
        (None, Some(b)) => b,
        (None, None) => return PartHeaders::NotHeaders,
    };
    // Validate that every header line inside this candidate block is plausible MIME header syntax,
    // preventing binary image/video bytes following a `--boundary` lookalike from spoofing a part.
    // RFC 7230/9110 obsolete header folding (`obs-fold`) is rejected so folded `Content-Disposition`
    // parameters cannot split parser views across proxies.
    let header_block = &body[pos..headers_end];
    let mut saw_header = false;
    let mut saw_obs_fold = false;
    for raw_line in header_block.split(|&b| b == b'\n') {
        let line = raw_line.strip_suffix(b"\r").unwrap_or(raw_line);
        if line.is_empty() {
            return PartHeaders::NotHeaders;
        }
        if matches!(line[0], b' ' | b'\t') {
            if !saw_header || line.contains(&0) {
                return PartHeaders::NotHeaders;
            }
            saw_obs_fold = true;
            continue;
        }
        let Some(colon) = line.iter().position(|&b| b == b':') else {
            return PartHeaders::NotHeaders;
        };
        if colon == 0 || !line[..colon].iter().all(|&b| is_header_token_byte(b)) {
            return PartHeaders::NotHeaders;
        }
        if line[colon + 1..].contains(&0) {
            return PartHeaders::NotHeaders;
        }
        saw_header = true;
    }
    if !saw_header {
        return PartHeaders::NotHeaders;
    }
    if saw_obs_fold {
        return PartHeaders::ObsFold;
    }
    PartHeaders::Valid {
        headers_end,
        body_start,
    }
}

fn classify_boundary_after(
    body: &[u8],
    after_delim: usize,
) -> Result<Option<BoundaryKind>, &'static str> {
    let rest = &body[after_delim..];
    if let Some(after_close) = rest.strip_prefix(b"--") {
        let mut i = 0;
        while i < after_close.len() && matches!(after_close[i], b' ' | b'\t') {
            i += 1;
        }
        let tail = &after_close[i..];
        if tail.is_empty() || tail.starts_with(b"\r\n") || tail.starts_with(b"\n") {
            return Ok(Some(BoundaryKind::Closing));
        }
        return Ok(None);
    }
    let mut pos = after_delim;
    while pos < body.len() && matches!(body[pos], b' ' | b'\t') {
        pos += 1;
    }
    if body[pos..].starts_with(b"\r\n") {
        pos += 2;
    } else if body[pos..].starts_with(b"\n") {
        pos += 1;
    } else {
        return Ok(None);
    }
    match locate_part_headers(body, pos) {
        PartHeaders::Valid {
            headers_end,
            body_start,
        } => Ok(Some(BoundaryKind::Part {
            headers_start: pos,
            headers_end,
            body_start,
        })),
        PartHeaders::NotHeaders => Ok(None),
        PartHeaders::ObsFold => Err("Multipart part headers must not use obs-fold continuation"),
    }
}

fn is_nonempty_rfc5987_value(raw: &str) -> bool {
    let trimmed = raw.trim();
    if let Some((_, rest)) = trimmed.split_once('\'')
        && let Some((_, encoded)) = rest.split_once('\'')
    {
        return !encoded.trim().is_empty();
    }
    !trimmed.is_empty()
}

fn parse_disposition_field_name(headers_bytes: &[u8]) -> Result<Option<String>, &'static str> {
    let headers_text = String::from_utf8_lossy(headers_bytes);
    let mut saw_disposition = false;
    let mut resolved: Option<String> = None;
    for line in headers_text.lines() {
        let Some((k, v)) = line.split_once(':') else {
            continue;
        };
        if !k.trim().eq_ignore_ascii_case("content-disposition") {
            continue;
        }
        if saw_disposition {
            return Err("Multipart part contains duplicate Content-Disposition headers");
        }
        saw_disposition = true;
        let mut field_name: Option<String> = None;
        let mut has_nonempty_filename = false;
        for param in v.split(';').skip(1) {
            let Some((pk, pv)) = param.split_once('=') else {
                continue;
            };
            let pk = pk.trim();
            let raw_pv = pv.trim();
            let pv = if raw_pv.starts_with('"') || raw_pv.ends_with('"') {
                if raw_pv.len() < 2 || !raw_pv.starts_with('"') || !raw_pv.ends_with('"') {
                    return Err("Multipart part Content-Disposition contains unbalanced quotes");
                }
                &raw_pv[1..raw_pv.len() - 1]
            } else {
                raw_pv
            };
            if pk.eq_ignore_ascii_case("name") {
                if field_name.is_some() {
                    return Err(
                        "Multipart part Content-Disposition contains duplicate 'name' parameter",
                    );
                }
                field_name = Some(pv.to_owned());
            } else if (pk.eq_ignore_ascii_case("filename") && !pv.trim().is_empty())
                || (pk.eq_ignore_ascii_case("filename*") && is_nonempty_rfc5987_value(pv))
            {
                has_nonempty_filename = true;
            }
        }
        if !has_nonempty_filename {
            resolved = field_name;
        }
    }
    Ok(resolved)
}

fn scan_multipart_field(
    body: &[u8],
    boundary: &str,
    field_name: &str,
) -> Result<MultipartScan, &'static str> {
    let delim = format!("--{boundary}");
    let delim_bytes = delim.as_bytes();

    // Locate the first valid boundary delimiter at start of body or after a line break.
    let first_match = if body.starts_with(delim_bytes) {
        classify_boundary_after(body, delim_bytes.len())?.map(|kind| (0usize, kind))
    } else {
        None
    };
    let first_match = match first_match {
        Some(m) => Some(m),
        None => {
            let mut scan = 0usize;
            let mut found = None;
            while let Some(idx) = find_bytes(body, delim_bytes, scan) {
                let after = idx + delim_bytes.len();
                if idx > 0
                    && body[idx - 1] == b'\n'
                    && let Some(kind) = classify_boundary_after(body, after)?
                {
                    found = Some((idx, kind));
                    break;
                }
                scan = idx + 1;
            }
            found
        }
    };

    let Some((first_boundary_offset, mut current_kind)) = first_match else {
        return Ok(MultipartScan {
            model: None,
            model_ranges: Vec::new(),
            first_boundary_offset: None,
        });
    };

    let mut resolved_model: Option<String> = None;
    let mut model_ranges: Vec<Range<usize>> = Vec::new();
    let mut parts_seen: usize = 0;

    loop {
        let (headers_start, headers_end, body_start) = match current_kind {
            BoundaryKind::Closing => break,
            BoundaryKind::Part {
                headers_start,
                headers_end,
                body_start,
            } => (headers_start, headers_end, body_start),
        };
        parts_seen += 1;
        if parts_seen > MAX_MULTIPART_PARTS {
            return Err("Multipart body exceeds maximum allowed part count (64)");
        }

        // Find the next valid boundary delimiter framing the end of this part,
        // skipping any `--<boundary>` lookalikes inside binary media payloads.
        let mut scan = body_start;
        let next_boundary = loop {
            let Some(idx) = find_bytes(body, delim_bytes, scan) else {
                break None;
            };
            let after = idx + delim_bytes.len();
            let preceded_by_crlf = idx >= body_start + 2 && &body[idx - 2..idx] == b"\r\n";
            let preceded_by_lf = idx > body_start && body[idx - 1] == b'\n';
            if (preceded_by_crlf || preceded_by_lf)
                && let Some(next_kind) = classify_boundary_after(body, after)?
            {
                let end = if preceded_by_crlf { idx - 2 } else { idx - 1 };
                break Some((end, next_kind));
            }
            scan = idx + 1;
        };

        let Some((body_end, next_kind)) = next_boundary else {
            break;
        };

        let headers_bytes = &body[headers_start..headers_end];
        if parse_disposition_field_name(headers_bytes)?.as_deref() == Some(field_name) {
            let raw_slice = &body[body_start..body_end];
            if raw_slice.len() > MAX_MULTIPART_TEXT_FIELD_BYTES {
                return Err("Multipart text field exceeds maximum allowed length (1024 bytes)");
            }
            let raw_val = std::str::from_utf8(raw_slice)
                .map_err(|_| "Multipart 'model' field must be valid UTF-8")?;
            let trimmed = raw_val.trim();
            if !trimmed.is_empty() {
                if let Some(prev) = &resolved_model {
                    if prev != trimmed {
                        return Err("Multipart body contains conflicting 'model' fields");
                    }
                } else {
                    resolved_model = Some(trimmed.to_owned());
                }
                model_ranges.push(body_start..body_end);
            }
        }

        current_kind = next_kind;
    }

    Ok(MultipartScan {
        model: resolved_model,
        model_ranges,
        first_boundary_offset: Some(first_boundary_offset),
    })
}

/// Byte-safe zero-copy scanner for `"model"` form fields in a `multipart/form-data` body.
pub fn scan_multipart_model_fields(
    body: &[u8],
    boundary: &str,
) -> Result<MultipartScan, &'static str> {
    scan_multipart_field(body, boundary, "model")
}

/// Peek a non-file UTF-8 text form field from a `multipart/form-data` body without mutating it.
pub fn extract_multipart_field(
    headers: &HeaderMap,
    body: &[u8],
    field_name: &str,
) -> Option<String> {
    if !is_multipart_form_data(headers) {
        return None;
    }
    let boundary = headers
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .and_then(extract_multipart_boundary)?;
    scan_multipart_field(body, &boundary, field_name)
        .ok()
        .and_then(|scan| scan.model)
}

/// Strip at most one leading `prefix` from `raw` when `prefix` is non-empty and the
/// remaining model ID is non-empty after `.trim()`. Otherwise returns `(raw.to_owned(), false)`.
pub fn strip_model_prefix(raw: &str, prefix: &str) -> (String, bool) {
    if !prefix.is_empty()
        && let Some(rest) = raw.strip_prefix(prefix)
    {
        let trimmed = rest.trim();
        if !trimmed.is_empty() {
            return (trimmed.to_owned(), true);
        }
    }
    (raw.to_owned(), false)
}

/// Rewrite all scanned `"model"` byte ranges in `body` to `replacement_model` (stripping
/// CR/LF), preserving all other parts byte-for-byte. When `scan.model_ranges` is empty and
/// `inject_if_missing` is `true`, injects a `"model"` part before `scan.first_boundary_offset`.
pub fn rewrite_multipart_model_ranges(
    body: &[u8],
    boundary: &str,
    scan: &MultipartScan,
    replacement_model: &str,
    inject_if_missing: bool,
) -> Option<Vec<u8>> {
    let clean_model: String = replacement_model
        .chars()
        .filter(|&c| c != '\r' && c != '\n')
        .collect();
    if !scan.model_ranges.is_empty() {
        let mut rebuilt = Vec::with_capacity(body.len() + clean_model.len());
        let mut cursor = 0usize;
        for range in &scan.model_ranges {
            rebuilt.extend_from_slice(&body[cursor..range.start]);
            rebuilt.extend_from_slice(clean_model.as_bytes());
            cursor = range.end;
        }
        rebuilt.extend_from_slice(&body[cursor..]);
        Some(rebuilt)
    } else if inject_if_missing && let Some(offset) = scan.first_boundary_offset {
        let injected = format!(
            "--{boundary}\r\nContent-Disposition: form-data; name=\"model\"\r\n\r\n{clean_model}\r\n"
        );
        let mut rebuilt = Vec::with_capacity(body.len() + injected.len());
        rebuilt.extend_from_slice(&body[..offset]);
        rebuilt.extend_from_slice(injected.as_bytes());
        rebuilt.extend_from_slice(&body[offset..]);
        Some(rebuilt)
    } else {
        None
    }
}

/// Scan a `multipart/form-data` body for `"model"` fields and strip at most one leading
/// `prefix` in-place when present, preserving binary parts byte-for-byte.
pub fn rewrite_multipart_model_prefix(
    body: &[u8],
    boundary: &str,
    prefix: &str,
) -> Result<Option<MultipartPrefixRewrite>, &'static str> {
    let scan = scan_multipart_model_fields(body, boundary)?;
    let Some(original_model) = scan.model.clone() else {
        return Ok(None);
    };
    let (rewritten_model, stripped) = strip_model_prefix(&original_model, prefix);
    let rewritten_body = if stripped {
        rewrite_multipart_model_ranges(body, boundary, &scan, &rewritten_model, false)
    } else {
        None
    };
    Ok(Some(MultipartPrefixRewrite {
        rewritten_model,
        stripped,
        rewritten_body,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use http::HeaderValue;

    #[test]
    fn detects_multipart_headers_and_extracts_boundary() {
        let mut h = HeaderMap::new();
        h.insert(
            header::CONTENT_TYPE,
            HeaderValue::from_static("multipart/form-data; boundary=\"abc-123\""),
        );
        assert!(is_multipart_form_data(&h));
        assert_eq!(
            extract_multipart_boundary("multipart/form-data; boundary=\"abc-123\"").as_deref(),
            Some("abc-123")
        );
        assert_eq!(
            extract_multipart_boundary("MULTIPART/FORM-DATA; charset=utf-8; Boundary=XYZ")
                .as_deref(),
            Some("XYZ")
        );
        assert_eq!(
            extract_multipart_boundary("application/json; boundary=XYZ"),
            None
        );
        assert_eq!(
            extract_multipart_boundary("multipart/form-data; boundary=\"\""),
            None
        );
    }

    #[test]
    fn strip_model_prefix_handles_edge_cases() {
        assert_eq!(
            strip_model_prefix("cluster/llama-3", "cluster/"),
            ("llama-3".to_owned(), true)
        );
        // Strips at most one leading prefix.
        assert_eq!(
            strip_model_prefix("cluster/cluster/llama-3", "cluster/"),
            ("cluster/llama-3".to_owned(), true)
        );
        // Empty or whitespace-only remainder after strip must not strip.
        assert_eq!(
            strip_model_prefix("cluster/", "cluster/"),
            ("cluster/".to_owned(), false)
        );
        assert_eq!(
            strip_model_prefix("cluster/   ", "cluster/"),
            ("cluster/   ".to_owned(), false)
        );
        // Empty prefix never strips.
        assert_eq!(
            strip_model_prefix("cluster/llama-3", ""),
            ("cluster/llama-3".to_owned(), false)
        );
        // Non-matching prefix never strips.
        assert_eq!(
            strip_model_prefix("other/llama-3", "cluster/"),
            ("other/llama-3".to_owned(), false)
        );
    }

    #[test]
    fn rewrites_and_injects_model_while_preserving_binary_png_and_mp4_parts() {
        let boundary = "BOUND99";
        // Raw non-UTF-8 PNG signature + fake boundary lookalike inside binary payload.
        let mut png_bytes = vec![0x89, b'P', b'N', b'G', 0x0d, 0x0a, 0x1a, 0x0a, 0xff, 0xfe];
        png_bytes.extend_from_slice(b"\r\n--BOUND99\r\nnot-a-header\xff\x00");
        png_bytes.extend_from_slice(&[0x00, 0x01, 0x02, 0xde, 0xad, 0xbe, 0xef]);

        let mut body = Vec::new();
        body.extend_from_slice(
            b"--BOUND99\r\nContent-Disposition: form-data; name=\"model\"\r\n\r\ncluster-a/flux-dev\r\n",
        );
        body.extend_from_slice(
            b"--BOUND99\r\nContent-Disposition: form-data; name=\"image\"; filename=\"in.png\"\r\nContent-Type: image/png\r\n\r\n",
        );
        body.extend_from_slice(&png_bytes);
        body.extend_from_slice(b"\r\n--BOUND99--\r\n");

        // Prefix strip in-place preserves PNG bytes bit-for-bit.
        let rewritten = rewrite_multipart_model_prefix(&body, boundary, "cluster-a/")
            .expect("valid multipart")
            .expect("model present");
        assert!(rewritten.stripped);
        assert_eq!(rewritten.rewritten_model, "flux-dev");
        let new_body = rewritten.rewritten_body.expect("rewritten body");
        assert!(new_body.windows(png_bytes.len()).any(|w| w == png_bytes));
        let rescan = scan_multipart_model_fields(&new_body, boundary).unwrap();
        assert_eq!(rescan.model.as_deref(), Some("flux-dev"));

        // Non-matching prefix avoids copying body bytes.
        let untouched = rewrite_multipart_model_prefix(&body, boundary, "cluster-b/")
            .expect("valid multipart")
            .expect("model present");
        assert!(!untouched.stripped);
        assert_eq!(untouched.rewritten_model, "cluster-a/flux-dev");
        assert!(untouched.rewritten_body.is_none());

        // Inject-if-missing on a model-less multipart upload preserves binary MP4 bytes.
        let mp4_bytes: Vec<u8> = vec![0x00, 0x00, 0x00, 0x18, b'f', b't', b'y', b'p', 0xff, 0xfe];
        let mut no_model = Vec::new();
        no_model.extend_from_slice(
            b"--BOUND99\r\nContent-Disposition: form-data; name=\"input_reference\"; filename=\"ref.mp4\"\r\nContent-Type: video/mp4\r\n\r\n",
        );
        no_model.extend_from_slice(&mp4_bytes);
        no_model.extend_from_slice(b"\r\n--BOUND99--\r\n");

        let scan_none = scan_multipart_model_fields(&no_model, boundary).unwrap();
        assert_eq!(scan_none.model, None);
        assert!(
            rewrite_multipart_model_ranges(&no_model, boundary, &scan_none, "wan-2.1", false)
                .is_none()
        );
        let injected =
            rewrite_multipart_model_ranges(&no_model, boundary, &scan_none, "wan-2.1\r\n", true)
                .expect("injected body");
        assert!(injected.windows(mp4_bytes.len()).any(|w| w == mp4_bytes));
        // Duplicate identical `"model"` fields are all rewritten in place.
        let dup = b"--BOUND99\r\nContent-Disposition: form-data; name=\"model\"\r\n\r\ncluster-a/m1\r\n--BOUND99\r\nContent-Disposition: form-data; name=\"model\"\r\n\r\ncluster-a/m1\r\n--BOUND99--\r\n";
        let dup_res = rewrite_multipart_model_prefix(dup, boundary, "cluster-a/")
            .expect("valid duplicate")
            .expect("model present");
        assert!(dup_res.stripped);
        let dup_body = dup_res.rewritten_body.expect("rewritten");
        let dup_scan = scan_multipart_model_fields(&dup_body, boundary).unwrap();
        assert_eq!(dup_scan.model.as_deref(), Some("m1"));
        assert_eq!(dup_scan.model_ranges.len(), 2);

        // Model-less body returns Ok(None) from prefix rewriter and peeks other fields.
        assert_eq!(
            rewrite_multipart_model_prefix(&no_model, boundary, "cluster-a/").unwrap(),
            None
        );
        let mut headers = HeaderMap::new();
        headers.insert(
            header::CONTENT_TYPE,
            HeaderValue::from_static("multipart/form-data; boundary=BOUND99"),
        );
        let with_name = b"--BOUND99\r\nContent-Disposition: form-data; name=\"voice\"\r\n\r\nnarrator\r\n--BOUND99--\r\n";
        assert_eq!(
            extract_multipart_field(&headers, with_name, "voice").as_deref(),
            Some("narrator")
        );
        assert_eq!(extract_multipart_field(&headers, with_name, "model"), None);
    }

    #[test]
    fn enforces_part_cap_conflicting_models_non_utf8_and_rfc5987_filenames() {
        let rfc_empty = b"--B\r\nContent-Disposition: form-data; name=\"model\"; filename*=UTF-8''\r\n\r\nflux\r\n--B--\r\n";
        assert_eq!(
            scan_multipart_model_fields(rfc_empty, "B")
                .unwrap()
                .model
                .as_deref(),
            Some("flux")
        );

        let rfc_file = b"--B\r\nContent-Disposition: form-data; name=\"model\"; filename*=UTF-8''a.bin\r\n\r\nignored\r\n--B--\r\n";
        assert_eq!(
            scan_multipart_model_fields(rfc_file, "B").unwrap().model,
            None
        );

        let conflict = b"--B\r\nContent-Disposition: form-data; name=\"model\"\r\n\r\na\r\n--B\r\nContent-Disposition: form-data; name=\"model\"\r\n\r\nb\r\n--B--\r\n";
        assert!(scan_multipart_model_fields(conflict, "B").is_err());

        let non_utf8 =
            b"--B\r\nContent-Disposition: form-data; name=\"model\"\r\n\r\n\xff\xfe\r\n--B--\r\n";
        assert!(scan_multipart_model_fields(non_utf8, "B").is_err());

        let mut many = Vec::new();
        for i in 0..=MAX_MULTIPART_PARTS {
            many.extend_from_slice(
                format!("--B\r\nContent-Disposition: form-data; name=\"f{i}\"\r\n\r\nv{i}\r\n")
                    .as_bytes(),
            );
        }
        many.extend_from_slice(b"--B--\r\n");
        assert!(scan_multipart_model_fields(&many, "B").is_err());
    }

    #[test]
    fn rejects_obs_fold_and_duplicate_content_disposition_headers() {
        // Space-folded and tab-folded Content-Disposition headers are rejected.
        let obs_space = b"--B\r\nContent-Disposition: form-data;\r\n name=\"model\"\r\n\r\ncluster-a/flux\r\n--B--\r\n";
        assert!(scan_multipart_model_fields(obs_space, "B").is_err());
        assert!(rewrite_multipart_model_prefix(obs_space, "B", "cluster-a/").is_err());

        let obs_tab = b"--B\r\nContent-Disposition: form-data;\r\n\tname=\"model\"\r\n\r\ncluster-a/flux\r\n--B--\r\n";
        assert!(scan_multipart_model_fields(obs_tab, "B").is_err());

        // Obs-fold on a subsequent part is also rejected.
        let obs_second = b"--B\r\nContent-Disposition: form-data; name=\"prompt\"\r\n\r\nhi\r\n--B\r\nContent-Disposition: form-data;\r\n name=\"model\"\r\n\r\nflux\r\n--B--\r\n";
        assert!(scan_multipart_model_fields(obs_second, "B").is_err());

        // Duplicate Content-Disposition headers on a single part are rejected, even when
        // the first carries a filename or different field name.
        let dup_names = b"--B\r\nContent-Disposition: form-data; name=\"other\"\r\nContent-Disposition: form-data; name=\"model\"\r\n\r\ncluster-a/flux\r\n--B--\r\n";
        assert!(scan_multipart_model_fields(dup_names, "B").is_err());
        assert!(rewrite_multipart_model_prefix(dup_names, "B", "cluster-a/").is_err());

        let dup_file_and_model = b"--B\r\nContent-Disposition: form-data; name=\"file\"; filename=\"a.png\"\r\nContent-Disposition: form-data; name=\"model\"\r\n\r\ncluster-a/flux\r\n--B--\r\n";
        assert!(scan_multipart_model_fields(dup_file_and_model, "B").is_err());
    }

    #[test]
    fn rejects_duplicate_boundary_unbalanced_quotes_invalid_bytes_and_oversized_fields() {
        // Duplicate boundary parameters fail closed (both distinct and identical).
        assert_eq!(
            extract_multipart_boundary("multipart/form-data; boundary=a; boundary=b"),
            None
        );
        assert_eq!(
            extract_multipart_boundary("multipart/form-data; boundary=a; BOUNDARY=a"),
            None
        );

        // Unbalanced quotes on boundary or sibling parameters fail closed.
        for bad in [
            "multipart/form-data; boundary=\"unclosed",
            "multipart/form-data; boundary=unopened\"",
            "multipart/form-data; boundary=\"",
            "multipart/form-data; boundary=\"a\"b\"",
            "multipart/form-data; foo=\"bar; boundary=evil\"",
            "multipart/form-data; boundary=has\\slash",
            "multipart/form-data; boundary=\"has\\slash\"",
            "multipart/form-data; boundary=has\"quote",
            "multipart/form-data; boundary=\"trailing-space \"",
            "multipart/form-data; boundary=space inside",
            "multipart/form-data; boundary=non-ascii-\u{00e9}",
            "multipart/form-data; boundary=ctrl\x07bell",
        ] {
            assert_eq!(
                extract_multipart_boundary(bad),
                None,
                "expected None for Content-Type={bad:?}"
            );
        }

        // Quoted boundary with internal space (no trailing space) is valid per RFC 2046.
        assert_eq!(
            extract_multipart_boundary("multipart/form-data; boundary=\"part 1\"").as_deref(),
            Some("part 1")
        );

        // Duplicate `name=` parameters in Content-Disposition are rejected.
        let dup_name_param = b"--B\r\nContent-Disposition: form-data; name=\"other\"; name=\"model\"\r\n\r\nflux\r\n--B--\r\n";
        assert!(scan_multipart_model_fields(dup_name_param, "B").is_err());
        let dup_same_name = b"--B\r\nContent-Disposition: form-data; name=\"model\"; NAME=\"model\"\r\n\r\nflux\r\n--B--\r\n";
        assert!(scan_multipart_model_fields(dup_same_name, "B").is_err());

        // Unbalanced quotes in Content-Disposition parameters are rejected.
        let unclosed_name =
            b"--B\r\nContent-Disposition: form-data; name=\"model\r\n\r\nflux\r\n--B--\r\n";
        assert!(scan_multipart_model_fields(unclosed_name, "B").is_err());
        let smuggled_filename = b"--B\r\nContent-Disposition: form-data; filename=\"a; name=\"model\"\r\n\r\nflux\r\n--B--\r\n";
        assert!(scan_multipart_model_fields(smuggled_filename, "B").is_err());

        // Oversized text field (> MAX_MULTIPART_TEXT_FIELD_BYTES) is rejected cleanly.
        let exact = "m".repeat(MAX_MULTIPART_TEXT_FIELD_BYTES);
        let exact_body = format!(
            "--B\r\nContent-Disposition: form-data; name=\"model\"\r\n\r\n{exact}\r\n--B--\r\n"
        );
        assert_eq!(
            scan_multipart_model_fields(exact_body.as_bytes(), "B")
                .unwrap()
                .model
                .as_deref(),
            Some(exact.as_str())
        );

        let oversized = "m".repeat(MAX_MULTIPART_TEXT_FIELD_BYTES + 1);
        let oversized_body = format!(
            "--B\r\nContent-Disposition: form-data; name=\"model\"\r\n\r\n{oversized}\r\n--B--\r\n"
        );
        assert!(scan_multipart_model_fields(oversized_body.as_bytes(), "B").is_err());
    }
}
