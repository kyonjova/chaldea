use super::*;

pub(super) fn is_multipart_form_data(headers: &HeaderMap) -> bool {
    headers
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .and_then(|ct| ct.split(';').next())
        .is_some_and(|mime| mime.trim().eq_ignore_ascii_case("multipart/form-data"))
}

pub(super) fn extract_multipart_boundary(content_type: &str) -> Option<String> {
    let mut parts = content_type.split(';');
    let mime = parts.next()?.trim();
    if !mime.eq_ignore_ascii_case("multipart/form-data") {
        return None;
    }
    for param in parts {
        let Some((k, v)) = param.split_once('=') else {
            continue;
        };
        if !k.trim().eq_ignore_ascii_case("boundary") {
            continue;
        }
        let mut val = v.trim();
        if val.len() >= 2 && val.starts_with('"') && val.ends_with('"') {
            val = &val[1..val.len() - 1];
        }
        if val.is_empty() || val.len() > 256 || val.contains('\r') || val.contains('\n') {
            return None;
        }
        return Some(val.to_owned());
    }
    None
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
    Part { headers_start: usize },
    Closing,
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

fn locate_part_headers(body: &[u8], pos: usize) -> Option<(usize, usize)> {
    const MAX_PART_HEADER_BYTES: usize = 16 * 1024;
    if body[pos..].starts_with(b"\r\n") {
        return Some((pos, pos + 2));
    }
    if body[pos..].starts_with(b"\n") {
        return Some((pos, pos + 1));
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
        (None, None) => return None,
    };
    // Validate that every header line inside this candidate block is plausible MIME header syntax,
    // preventing random binary image bytes following a `--boundary` lookalike from spoofing a part.
    let header_block = &body[pos..headers_end];
    let mut saw_header = false;
    for raw_line in header_block.split(|&b| b == b'\n') {
        let line = raw_line.strip_suffix(b"\r").unwrap_or(raw_line);
        if line.is_empty() {
            return None;
        }
        if matches!(line[0], b' ' | b'\t') {
            if !saw_header {
                return None;
            }
            continue;
        }
        let colon = line.iter().position(|&b| b == b':')?;
        if colon == 0 || !line[..colon].iter().all(|&b| is_header_token_byte(b)) {
            return None;
        }
        if line[colon + 1..].contains(&0) {
            return None;
        }
        saw_header = true;
    }
    saw_header.then_some((headers_end, body_start))
}

fn classify_boundary_after(body: &[u8], after_delim: usize) -> Option<BoundaryKind> {
    let rest = &body[after_delim..];
    if let Some(after_close) = rest.strip_prefix(b"--") {
        let mut i = 0;
        while i < after_close.len() && matches!(after_close[i], b' ' | b'\t') {
            i += 1;
        }
        let tail = &after_close[i..];
        if tail.is_empty() || tail.starts_with(b"\r\n") || tail.starts_with(b"\n") {
            return Some(BoundaryKind::Closing);
        }
        return None;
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
        return None;
    }
    locate_part_headers(body, pos)?;
    Some(BoundaryKind::Part { headers_start: pos })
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

fn parse_disposition_field_name(headers_bytes: &[u8]) -> Option<String> {
    let headers_text = String::from_utf8_lossy(headers_bytes);
    for line in headers_text.lines() {
        let Some((k, v)) = line.split_once(':') else {
            continue;
        };
        if !k.trim().eq_ignore_ascii_case("content-disposition") {
            continue;
        }
        let mut field_name: Option<String> = None;
        let mut has_nonempty_filename = false;
        for param in v.split(';').skip(1) {
            let Some((pk, pv)) = param.split_once('=') else {
                continue;
            };
            let pk = pk.trim();
            let mut pv = pv.trim();
            if pv.len() >= 2 && pv.starts_with('"') && pv.ends_with('"') {
                pv = &pv[1..pv.len() - 1];
            }
            if pk.eq_ignore_ascii_case("name") {
                field_name = Some(pv.to_owned());
            } else if (pk.eq_ignore_ascii_case("filename") && !pv.trim().is_empty())
                || (pk.eq_ignore_ascii_case("filename*") && is_nonempty_rfc5987_value(pv))
            {
                has_nonempty_filename = true;
            }
        }
        if !has_nonempty_filename {
            return field_name;
        }
    }
    None
}

pub(super) const MAX_MULTIPART_PARTS: usize = 64;

pub(super) struct MultipartScan {
    pub(super) model: Option<String>,
    pub(super) model_ranges: Vec<std::ops::Range<usize>>,
    pub(super) first_boundary_offset: Option<usize>,
}

/// Byte-safe zero-copy scanner for `"model"` form fields in a `multipart/form-data` body.
///
/// Scans raw bytes without UTF-8 validating binary image parts (`image`, `image[]`, `mask`),
/// ignores `--<boundary>` lookalikes embedded inside image payloads, treats `filename=""`
/// and `filename*=UTF-8''` as absent, caps part count to bound scan work, errors
/// explicitly on non-UTF-8 or conflicting duplicate `"model"` fields, and returns all
/// `"model"` value byte ranges plus the first boundary offset so both alias rewrites and
/// omitted-model injections preserve every uploaded image byte bit-for-bit.
/// Per RFC 2046, a client is responsible for choosing a boundary absent from its payload; a
/// syntactically complete part inside a payload is indistinguishable from a real part, and the
/// router always rewrites the forwarded `"model"` to the selected serving target.
pub(super) fn scan_multipart_model_fields(
    body: &[u8],
    boundary: &str,
) -> Result<MultipartScan, &'static str> {
    scan_multipart_field(body, boundary, "model")
}

/// Peek a non-file UTF-8 text form field from a `multipart/form-data` request body without
/// mutating the body. Returns `None` if the request is not multipart, lacks a valid boundary,
/// or does not contain a valid non-empty value for `field_name`.
pub(super) fn extract_multipart_field(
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

fn scan_multipart_field(
    body: &[u8],
    boundary: &str,
    field_name: &str,
) -> Result<MultipartScan, &'static str> {
    let delim = format!("--{boundary}");
    let delim_bytes = delim.as_bytes();

    // Locate the first valid boundary delimiter at start of body or after a line break.
    let first_match = if body.starts_with(delim_bytes) {
        classify_boundary_after(body, delim_bytes.len()).map(|kind| (0usize, kind))
    } else {
        None
    }
    .or_else(|| {
        let mut scan = 0usize;
        while let Some(idx) = find_bytes(body, delim_bytes, scan) {
            let after = idx + delim_bytes.len();
            if idx > 0
                && body[idx - 1] == b'\n'
                && let Some(kind) = classify_boundary_after(body, after)
            {
                return Some((idx, kind));
            }
            scan = idx + 1;
        }
        None
    });

    let Some((first_boundary_offset, mut current_kind)) = first_match else {
        return Ok(MultipartScan {
            model: None,
            model_ranges: Vec::new(),
            first_boundary_offset: None,
        });
    };

    let mut resolved_model: Option<String> = None;
    let mut model_ranges: Vec<std::ops::Range<usize>> = Vec::new();
    let mut parts_seen: usize = 0;

    loop {
        let headers_start = match current_kind {
            BoundaryKind::Closing => break,
            BoundaryKind::Part { headers_start } => headers_start,
        };
        parts_seen += 1;
        if parts_seen > MAX_MULTIPART_PARTS {
            return Err("Multipart body exceeds maximum allowed part count (64)");
        }
        let Some((headers_end, body_start)) = locate_part_headers(body, headers_start) else {
            break;
        };

        // Find the next valid boundary delimiter framing the end of this part,
        // skipping any `--<boundary>` lookalikes inside binary image payloads.
        let mut scan = body_start;
        let next_boundary = loop {
            let Some(idx) = find_bytes(body, delim_bytes, scan) else {
                break None;
            };
            let after = idx + delim_bytes.len();
            let preceded_by_crlf = idx >= body_start + 2 && &body[idx - 2..idx] == b"\r\n";
            let preceded_by_lf = idx > body_start && body[idx - 1] == b'\n';
            if (preceded_by_crlf || preceded_by_lf)
                && let Some(next_kind) = classify_boundary_after(body, after)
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
        if parse_disposition_field_name(headers_bytes).as_deref() == Some(field_name) {
            let raw_val = std::str::from_utf8(&body[body_start..body_end])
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
