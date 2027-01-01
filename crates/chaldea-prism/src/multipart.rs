//! Binary-safe `multipart/form-data` scanner and `"model"` field rewriter.

use std::fmt;
use std::ops::Range;

use http::HeaderMap;

/// Maximum number of multipart parts scanned to bound per-request CPU work.
pub const MAX_MULTIPART_PARTS: usize = 64;
/// Maximum byte length of a scanned multipart text form field (e.g. `"model"`).
pub const MAX_MULTIPART_TEXT_FIELD_BYTES: usize = 1024;

/// Result of scanning a `multipart/form-data` body for a text form field.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MultipartScan {
    pub model: Option<String>,
    pub model_ranges: Vec<Range<usize>>,
    /// Full part byte ranges (`delim_start..next_delim_start`) for every part
    /// matching the scanned field name, spanning from the start of its
    /// `--<boundary>` delimiter up to the start of the following delimiter.
    pub part_ranges: Vec<Range<usize>>,
    /// Total number of parts scanned before the closing delimiter.
    pub total_parts: usize,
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

/// Return `true` when a single valid `Content-Type` header has media type
/// `multipart/form-data`.
///
/// Fails closed (`false`) when `Content-Type` is absent, malformed, or duplicated.
pub fn is_multipart_form_data(headers: &HeaderMap) -> bool {
    matches!(
        crate::headers::single_content_type(headers),
        Ok(Some(ct)) if is_multipart_content_type_str(ct)
    )
}

fn is_multipart_content_type_str(content_type: &str) -> bool {
    content_type
        .split(';')
        .next()
        .is_some_and(|mime| mime.trim().eq_ignore_ascii_case("multipart/form-data"))
}

#[derive(Debug, PartialEq, Eq)]
struct MimeParam<'a> {
    name: &'a str,
    /// Unescaped parameter value (quoted-pairs `\"` / `\\` decoded).
    value: String,
    /// Raw value slice (inside enclosing quotes when `quoted == true`).
    raw_value: &'a str,
    quoted: bool,
}

/// RFC-aware MIME parameter iterator that splits only on unquoted `;`, treats
/// double-quoted strings (with `\"` / `\\` escapes) as opaque, and fails closed
/// on unbalanced quotes or trailing characters after a closing quote.
struct MimeParamIter<'a> {
    input: &'a str,
    pos: usize,
}

fn split_mime_header(input: &str) -> (&str, MimeParamIter<'_>) {
    match input.split_once(';') {
        Some((head, rest)) => (
            head.trim(),
            MimeParamIter {
                input: rest,
                pos: 0,
            },
        ),
        None => (input.trim(), MimeParamIter { input: "", pos: 0 }),
    }
}

impl<'a> Iterator for MimeParamIter<'a> {
    type Item = Result<MimeParam<'a>, MultipartError>;

    fn next(&mut self) -> Option<Self::Item> {
        let bytes = self.input.as_bytes();
        loop {
            while self.pos < bytes.len() && matches!(bytes[self.pos], b' ' | b'\t') {
                self.pos += 1;
            }
            if self.pos >= bytes.len() {
                return None;
            }
            if bytes[self.pos] == b';' {
                self.pos += 1;
                continue;
            }

            // Scan parameter name up to `=` or `;`.
            let name_start = self.pos;
            let mut eq_pos = None;
            while self.pos < bytes.len() {
                match bytes[self.pos] {
                    b'=' => {
                        eq_pos = Some(self.pos);
                        self.pos += 1;
                        break;
                    }
                    b';' => {
                        let seg = &self.input[name_start..self.pos];
                        self.pos += 1;
                        if seg.contains('"') {
                            return Some(Err(MultipartError::UnbalancedQuotes));
                        }
                        break;
                    }
                    b'"' => {
                        self.pos = bytes.len();
                        return Some(Err(MultipartError::UnbalancedQuotes));
                    }
                    _ => self.pos += 1,
                }
            }
            let Some(eq_idx) = eq_pos else {
                // Valueless parameter segment without quotes (e.g. trailing bare token).
                continue;
            };

            let name = self.input[name_start..eq_idx].trim();
            while self.pos < bytes.len() && matches!(bytes[self.pos], b' ' | b'\t') {
                self.pos += 1;
            }

            if self.pos < bytes.len() && bytes[self.pos] == b'"' {
                self.pos += 1; // consume opening `"`
                let raw_start = self.pos;
                let mut value = String::new();
                let mut raw_end = None;
                while self.pos < bytes.len() {
                    match bytes[self.pos] {
                        b'\\' => {
                            self.pos += 1;
                            if self.pos >= bytes.len() {
                                return Some(Err(MultipartError::UnbalancedQuotes));
                            }
                            let ch = self.input[self.pos..].chars().next().unwrap();
                            value.push(ch);
                            self.pos += ch.len_utf8();
                        }
                        b'"' => {
                            raw_end = Some(self.pos);
                            self.pos += 1; // consume closing `"`
                            break;
                        }
                        _ => {
                            let ch = self.input[self.pos..].chars().next().unwrap();
                            value.push(ch);
                            self.pos += ch.len_utf8();
                        }
                    }
                }
                let Some(raw_end) = raw_end else {
                    return Some(Err(MultipartError::UnbalancedQuotes));
                };
                // Only optional whitespace may follow the closing quote before `;` or end.
                while self.pos < bytes.len() && matches!(bytes[self.pos], b' ' | b'\t') {
                    self.pos += 1;
                }
                if self.pos < bytes.len() {
                    if bytes[self.pos] == b';' {
                        self.pos += 1;
                    } else {
                        self.pos = bytes.len();
                        return Some(Err(MultipartError::UnbalancedQuotes));
                    }
                }
                return Some(Ok(MimeParam {
                    name,
                    value,
                    raw_value: &self.input[raw_start..raw_end],
                    quoted: true,
                }));
            }

            // Unquoted parameter value up to next `;` or end.
            let val_start = self.pos;
            while self.pos < bytes.len() && bytes[self.pos] != b';' {
                if bytes[self.pos] == b'"' {
                    self.pos = bytes.len();
                    return Some(Err(MultipartError::UnbalancedQuotes));
                }
                self.pos += 1;
            }
            let val_end = self.pos;
            if self.pos < bytes.len() && bytes[self.pos] == b';' {
                self.pos += 1;
            }
            let raw = self.input[val_start..val_end].trim();
            return Some(Ok(MimeParam {
                name,
                value: raw.to_owned(),
                raw_value: raw,
                quoted: false,
            }));
        }
    }
}

/// Maximum length of a multipart boundary per RFC 2046 §5.1.1.
const MAX_MULTIPART_BOUNDARY_LEN: usize = 70;

fn is_rfc2046_bcharsnospace(b: u8) -> bool {
    b.is_ascii_alphanumeric()
        || matches!(
            b,
            b'\'' | b'(' | b')' | b'+' | b'_' | b',' | b'-' | b'.' | b'/' | b':' | b'=' | b'?'
        )
}

/// Extract the `boundary` parameter from a `multipart/form-data` `Content-Type` value.
///
/// Fails closed (`None`) if `boundary` appears more than once, if any parameter has
/// unbalanced quotes, or if the boundary violates RFC 2046 §5.1.1 rules
/// (length `1..=70`, characters in `bchars`, no trailing space, and no unquoted spaces).
pub fn extract_multipart_boundary(content_type: &str) -> Option<String> {
    let (mime, params) = split_mime_header(content_type);
    if !mime.eq_ignore_ascii_case("multipart/form-data") {
        return None;
    }
    let mut boundary: Option<String> = None;
    for param_res in params {
        let param = param_res.ok()?;
        if !param.name.eq_ignore_ascii_case("boundary") {
            continue;
        }
        if boundary.is_some() {
            return None;
        }
        let val = param.raw_value;
        if val.is_empty() || val.len() > MAX_MULTIPART_BOUNDARY_LEN || val.ends_with(' ') {
            return None;
        }
        let valid_bytes = if param.quoted {
            val.bytes()
                .all(|b| is_rfc2046_bcharsnospace(b) || b == b' ')
        } else {
            val.bytes().all(is_rfc2046_bcharsnospace)
        };
        if !valid_bytes {
            return None;
        }
        boundary = Some(val.to_owned());
    }
    boundary
}

/// Extract the `boundary` parameter from a single `multipart/form-data`
/// `Content-Type` header in `headers`.
///
/// Fails closed (`None`) when `Content-Type` is absent, malformed, or duplicated,
/// or when the `boundary` parameter fails [`extract_multipart_boundary`] validation.
pub fn extract_multipart_boundary_from_headers(headers: &HeaderMap) -> Option<String> {
    let ct = crate::headers::single_content_type(headers).ok()??;
    extract_multipart_boundary(ct)
}

/// Failure returned while scanning or rewriting a `multipart/form-data` body.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MultipartError {
    MissingOpeningBoundary,
    MissingClosingBoundary,
    ObsFoldHeaders,
    DuplicateContentDisposition,
    InvalidContentDispositionType,
    UnbalancedQuotes,
    DuplicateNameParam,
    TooManyParts,
    FieldTooLong,
    FieldNotUtf8,
    ConflictingFields,
    EmptyMultipart,
    InvalidPartRange,
}

impl MultipartError {
    /// Return a static error message parameterized for `"model"` field scanning.
    pub const fn as_model_static_str(self) -> &'static str {
        match self {
            Self::MissingOpeningBoundary => "malformed multipart: missing opening boundary",
            Self::MissingClosingBoundary => "malformed multipart: missing closing boundary",
            Self::ObsFoldHeaders => "Multipart part headers must not use obs-fold continuation",
            Self::DuplicateContentDisposition => {
                "Multipart part contains duplicate Content-Disposition headers"
            }
            Self::InvalidContentDispositionType => {
                "Multipart part Content-Disposition type must be 'form-data'"
            }
            Self::UnbalancedQuotes => {
                "Multipart part Content-Disposition contains unbalanced quotes"
            }
            Self::DuplicateNameParam => {
                "Multipart part Content-Disposition contains duplicate 'name' parameter"
            }
            Self::TooManyParts => "Multipart body exceeds maximum allowed part count (64)",
            Self::FieldTooLong => {
                "Multipart 'model' field exceeds maximum allowed length (1024 bytes)"
            }
            Self::FieldNotUtf8 => "Multipart 'model' field must be valid UTF-8",
            Self::ConflictingFields => "Multipart body contains conflicting 'model' fields",
            Self::EmptyMultipart => "malformed multipart: body has no remaining parts",
            Self::InvalidPartRange => "malformed multipart: invalid part range",
        }
    }

    /// Format an error message referencing `field_name` for field-specific failures.
    pub fn into_field_message(self, field_name: &str) -> String {
        match self {
            Self::FieldTooLong => format!(
                "Multipart '{field_name}' field exceeds maximum allowed length ({MAX_MULTIPART_TEXT_FIELD_BYTES} bytes)"
            ),
            Self::FieldNotUtf8 => format!("Multipart '{field_name}' field must be valid UTF-8"),
            Self::ConflictingFields => {
                format!("Multipart body contains conflicting '{field_name}' fields")
            }
            other => other.as_model_static_str().to_owned(),
        }
    }
}

impl fmt::Display for MultipartError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_model_static_str())
    }
}

impl std::error::Error for MultipartError {}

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

/// Tri-state result of inspecting bytes immediately following a `--<boundary>` candidate.
enum BoundaryClassification {
    /// Bytes following the candidate do not form a valid multipart delimiter or part headers.
    NotBoundary,
    /// Established closing or part delimiter.
    Boundary(BoundaryKind),
    /// Candidate delimiter followed by malformed MIME headers (e.g. obs-fold continuation).
    ///
    /// Fatal on established framing boundaries (offset 0) or folded `Content-Disposition`
    /// headers, and treated as `NotBoundary` during lookalike scans inside binary part bodies.
    MalformedHeaders {
        err: MultipartError,
        has_disposition: bool,
    },
}

enum PartHeaders {
    Valid {
        headers_end: usize,
        body_start: usize,
    },
    NotHeaders,
    ObsFold {
        has_disposition: bool,
    },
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

/// Monotonic forward cursor for a blank-line terminator (`\r\n\r\n` or `\n\n`),
/// ensuring each byte of the body is scanned at most once across all boundary candidates.
struct BlankLineCursor {
    needle: &'static [u8],
    searched_from: usize,
    next_match: Option<usize>,
}

impl BlankLineCursor {
    const fn new(needle: &'static [u8]) -> Self {
        Self {
            needle,
            searched_from: usize::MAX,
            next_match: None,
        }
    }

    fn find_within(&mut self, body: &[u8], pos: usize, max_bytes: usize) -> Option<(usize, usize)> {
        let found = if pos >= self.searched_from {
            match self.next_match {
                Some(p) if p >= pos => Some(p),
                None => None,
                Some(_) => {
                    let res = find_bytes(body, self.needle, pos);
                    self.searched_from = pos;
                    self.next_match = res;
                    res
                }
            }
        } else {
            let res = find_bytes(body, self.needle, pos);
            self.searched_from = pos;
            self.next_match = res;
            res
        };
        found
            .filter(|&p| p + self.needle.len() <= pos.saturating_add(max_bytes))
            .map(|p| (p, p + self.needle.len()))
    }
}

#[derive(Clone, Copy)]
enum CachedHeaderReject {
    NotHeaders {
        headers_end: usize,
        bad_line_start: usize,
    },
    NonDispositionObsFold {
        headers_end: usize,
        last_fold_start: usize,
    },
}

/// Shared scan cache keeping blank-line lookahead and header-block validation strictly `O(body.len())`.
struct HeaderScanCache {
    crlf: BlankLineCursor,
    lf: BlankLineCursor,
    cached_reject: Option<CachedHeaderReject>,
}

impl HeaderScanCache {
    const fn new() -> Self {
        Self {
            crlf: BlankLineCursor::new(b"\r\n\r\n"),
            lf: BlankLineCursor::new(b"\n\n"),
            cached_reject: None,
        }
    }

    fn check_rejected(&self, headers_end: usize, pos: usize) -> Option<PartHeaders> {
        match self.cached_reject {
            Some(CachedHeaderReject::NotHeaders {
                headers_end: end,
                bad_line_start,
            }) if end == headers_end && pos <= bad_line_start => Some(PartHeaders::NotHeaders),
            Some(CachedHeaderReject::NonDispositionObsFold {
                headers_end: end,
                last_fold_start,
            }) if end == headers_end && pos <= last_fold_start => {
                if pos == last_fold_start {
                    Some(PartHeaders::NotHeaders)
                } else {
                    Some(PartHeaders::ObsFold {
                        has_disposition: false,
                    })
                }
            }
            _ => None,
        }
    }

    fn record_not_headers(&mut self, headers_end: usize, bad_line_start: usize) {
        self.cached_reject = Some(CachedHeaderReject::NotHeaders {
            headers_end,
            bad_line_start,
        });
    }

    fn record_non_disposition_obs_fold(&mut self, headers_end: usize, last_fold_start: usize) {
        self.cached_reject = Some(CachedHeaderReject::NonDispositionObsFold {
            headers_end,
            last_fold_start,
        });
    }
}

fn locate_part_headers(body: &[u8], pos: usize, cache: &mut HeaderScanCache) -> PartHeaders {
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
    let crlf = cache.crlf.find_within(body, pos, MAX_PART_HEADER_BYTES);
    let lf = cache.lf.find_within(body, pos, MAX_PART_HEADER_BYTES);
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
    if let Some(cached) = cache.check_rejected(headers_end, pos) {
        return cached;
    }
    // Validate that every header line inside this candidate block is plausible MIME header syntax,
    // preventing binary image/video bytes following a `--boundary` lookalike from spoofing a part.
    // RFC 7230/9110 obsolete header folding (`obs-fold`) is rejected so folded `Content-Disposition`
    // parameters cannot split parser views across proxies.
    let header_block = &body[pos..headers_end];
    let mut saw_header = false;
    let mut saw_obs_fold = false;
    let mut has_disposition = false;
    let mut last_obs_fold_start: Option<usize> = None;
    let mut line_start = pos;
    for raw_line in header_block.split(|&b| b == b'\n') {
        let cur_line_start = line_start;
        line_start += raw_line.len() + 1;
        let line = raw_line.strip_suffix(b"\r").unwrap_or(raw_line);
        if line.is_empty() {
            cache.record_not_headers(headers_end, cur_line_start);
            return PartHeaders::NotHeaders;
        }
        if matches!(line[0], b' ' | b'\t') {
            if !saw_header {
                return PartHeaders::NotHeaders;
            }
            if line.contains(&0) {
                cache.record_not_headers(headers_end, cur_line_start);
                return PartHeaders::NotHeaders;
            }
            saw_obs_fold = true;
            last_obs_fold_start = Some(cur_line_start);
            continue;
        }
        let Some(colon) = line.iter().position(|&b| b == b':') else {
            cache.record_not_headers(headers_end, cur_line_start);
            return PartHeaders::NotHeaders;
        };
        if colon == 0 || !line[..colon].iter().all(|&b| is_header_token_byte(b)) {
            cache.record_not_headers(headers_end, cur_line_start);
            return PartHeaders::NotHeaders;
        }
        if line[colon + 1..].contains(&0) {
            cache.record_not_headers(headers_end, cur_line_start);
            return PartHeaders::NotHeaders;
        }
        if line[..colon].eq_ignore_ascii_case(b"content-disposition") {
            has_disposition = true;
        }
        saw_header = true;
    }
    if !saw_header {
        return PartHeaders::NotHeaders;
    }
    if saw_obs_fold {
        if !has_disposition && let Some(fold_start) = last_obs_fold_start {
            cache.record_non_disposition_obs_fold(headers_end, fold_start);
        }
        return PartHeaders::ObsFold { has_disposition };
    }
    PartHeaders::Valid {
        headers_end,
        body_start,
    }
}

fn classify_boundary_after(
    body: &[u8],
    after_delim: usize,
    cache: &mut HeaderScanCache,
) -> BoundaryClassification {
    let rest = &body[after_delim..];
    if let Some(after_close) = rest.strip_prefix(b"--") {
        let mut i = 0;
        while i < after_close.len() && matches!(after_close[i], b' ' | b'\t') {
            i += 1;
        }
        let tail = &after_close[i..];
        if tail.is_empty() || tail.starts_with(b"\r\n") || tail.starts_with(b"\n") {
            return BoundaryClassification::Boundary(BoundaryKind::Closing);
        }
        return BoundaryClassification::NotBoundary;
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
        return BoundaryClassification::NotBoundary;
    }
    match locate_part_headers(body, pos, cache) {
        PartHeaders::Valid {
            headers_end,
            body_start,
        } => BoundaryClassification::Boundary(BoundaryKind::Part {
            headers_start: pos,
            headers_end,
            body_start,
        }),
        PartHeaders::NotHeaders => BoundaryClassification::NotBoundary,
        PartHeaders::ObsFold { has_disposition } => BoundaryClassification::MalformedHeaders {
            err: MultipartError::ObsFoldHeaders,
            has_disposition,
        },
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

fn parse_disposition_field_name(headers_bytes: &[u8]) -> Result<Option<String>, MultipartError> {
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
            return Err(MultipartError::DuplicateContentDisposition);
        }
        saw_disposition = true;
        let (disp_type, params) = split_mime_header(v);
        if disp_type.contains('"') {
            return Err(MultipartError::UnbalancedQuotes);
        }
        if !disp_type.eq_ignore_ascii_case("form-data") {
            return Err(MultipartError::InvalidContentDispositionType);
        }
        let mut field_name: Option<String> = None;
        let mut has_nonempty_filename = false;
        for param_res in params {
            let param = param_res?;
            if param.name.eq_ignore_ascii_case("name") {
                if field_name.is_some() {
                    return Err(MultipartError::DuplicateNameParam);
                }
                field_name = Some(param.value);
            } else if (param.name.eq_ignore_ascii_case("filename")
                && !param.value.trim().is_empty())
                || (param.name.eq_ignore_ascii_case("filename*")
                    && is_nonempty_rfc5987_value(&param.value))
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

/// Byte-safe zero-copy scanner for non-file UTF-8 text parts matching `field_name`
/// in a `multipart/form-data` body.
///
/// Records both the value byte spans (`model_ranges`) and full part spans
/// (`part_ranges`, from each part's `--<boundary>` delimiter to the start of the
/// next delimiter) so callers can either rewrite values in place or excise whole
/// parts via [`strip_multipart_field_parts`]. Rejects empty bodies with
/// [`MultipartError::MissingOpeningBoundary`].
pub fn scan_multipart_field(
    body: &[u8],
    boundary: &str,
    field_name: &str,
) -> Result<MultipartScan, MultipartError> {
    let delim = format!("--{boundary}");
    let delim_bytes = delim.as_bytes();
    let mut header_cache = HeaderScanCache::new();

    // Locate the first valid boundary delimiter at start of body (established framing)
    // or after a line break in an optional preamble.
    let first_match = if body.starts_with(delim_bytes) {
        match classify_boundary_after(body, delim_bytes.len(), &mut header_cache) {
            BoundaryClassification::Boundary(kind) => Some((0usize, kind)),
            BoundaryClassification::MalformedHeaders { err, .. } => return Err(err),
            BoundaryClassification::NotBoundary => None,
        }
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
                if idx > 0 && body[idx - 1] == b'\n' {
                    match classify_boundary_after(body, after, &mut header_cache) {
                        BoundaryClassification::Boundary(kind) => {
                            found = Some((idx, kind));
                            break;
                        }
                        BoundaryClassification::MalformedHeaders {
                            err,
                            has_disposition: true,
                        } => return Err(err),
                        BoundaryClassification::MalformedHeaders {
                            has_disposition: false,
                            ..
                        }
                        | BoundaryClassification::NotBoundary => {}
                    }
                }
                scan = idx + 1;
            }
            found
        }
    };

    let Some((first_boundary_offset, mut current_kind)) = first_match else {
        return Err(MultipartError::MissingOpeningBoundary);
    };

    let mut current_delim_start = first_boundary_offset;
    let mut resolved_model: Option<String> = None;
    let mut model_ranges: Vec<Range<usize>> = Vec::new();
    let mut part_ranges: Vec<Range<usize>> = Vec::new();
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
            return Err(MultipartError::TooManyParts);
        }

        // Find the next valid boundary delimiter framing the end of this part,
        // skipping any `--<boundary>` lookalikes (including arbitrary non-disposition
        // obs-fold byte sequences) inside binary media payloads.
        let mut scan = body_start;
        let next_boundary = loop {
            let Some(idx) = find_bytes(body, delim_bytes, scan) else {
                break None;
            };
            let after = idx + delim_bytes.len();
            let preceded_by_crlf = idx >= body_start + 2 && &body[idx - 2..idx] == b"\r\n";
            let preceded_by_lf = idx > body_start && body[idx - 1] == b'\n';
            if preceded_by_crlf || preceded_by_lf {
                match classify_boundary_after(body, after, &mut header_cache) {
                    BoundaryClassification::Boundary(next_kind) => {
                        let end = if preceded_by_crlf { idx - 2 } else { idx - 1 };
                        break Some((end, idx, next_kind));
                    }
                    BoundaryClassification::MalformedHeaders {
                        err,
                        has_disposition: true,
                    } => return Err(err),
                    BoundaryClassification::MalformedHeaders {
                        has_disposition: false,
                        ..
                    }
                    | BoundaryClassification::NotBoundary => {}
                }
            }
            scan = idx + 1;
        };

        let Some((body_end, next_delim_start, next_kind)) = next_boundary else {
            return Err(MultipartError::MissingClosingBoundary);
        };

        let headers_bytes = &body[headers_start..headers_end];
        if parse_disposition_field_name(headers_bytes)?.as_deref() == Some(field_name) {
            let raw_slice = &body[body_start..body_end];
            if raw_slice.len() > MAX_MULTIPART_TEXT_FIELD_BYTES {
                return Err(MultipartError::FieldTooLong);
            }
            let raw_val =
                std::str::from_utf8(raw_slice).map_err(|_| MultipartError::FieldNotUtf8)?;
            let trimmed = raw_val.trim();
            part_ranges.push(current_delim_start..next_delim_start);
            if !trimmed.is_empty() {
                if let Some(prev) = &resolved_model {
                    if prev != trimmed {
                        return Err(MultipartError::ConflictingFields);
                    }
                } else {
                    resolved_model = Some(trimmed.to_owned());
                }
                model_ranges.push(body_start..body_end);
            }
        }

        current_delim_start = next_delim_start;
        current_kind = next_kind;
    }

    Ok(MultipartScan {
        model: resolved_model,
        model_ranges,
        part_ranges,
        total_parts: parts_seen,
        first_boundary_offset: Some(first_boundary_offset),
    })
}

/// Remove every matched part recorded in `scan.part_ranges` from `body`, preserving
/// preamble, remaining parts, closing delimiter, and epilogue byte-for-byte.
///
/// Fails closed with [`MultipartError::EmptyMultipart`] when stripping leaves zero
/// parts in the multipart body, or [`MultipartError::InvalidPartRange`] if any range
/// in `scan.part_ranges` is out of bounds or unsorted/overlapping.
pub fn strip_multipart_field_parts(
    body: &[u8],
    scan: &MultipartScan,
) -> Result<Vec<u8>, MultipartError> {
    if scan.total_parts <= scan.part_ranges.len() {
        return Err(MultipartError::EmptyMultipart);
    }
    if scan.part_ranges.is_empty() {
        return Ok(body.to_vec());
    }
    let mut removed_bytes = 0usize;
    let mut prev_end = 0usize;
    for range in &scan.part_ranges {
        if range.start < prev_end || range.start > range.end || range.end > body.len() {
            return Err(MultipartError::InvalidPartRange);
        }
        removed_bytes += range.end - range.start;
        prev_end = range.end;
    }
    let mut rebuilt = Vec::with_capacity(body.len() - removed_bytes);
    let mut cursor = 0usize;
    for range in &scan.part_ranges {
        rebuilt.extend_from_slice(&body[cursor..range.start]);
        cursor = range.end;
    }
    rebuilt.extend_from_slice(&body[cursor..]);
    Ok(rebuilt)
}

/// Byte-safe zero-copy scanner for `"model"` form fields in a `multipart/form-data` body.
pub fn scan_multipart_model_fields(
    body: &[u8],
    boundary: &str,
) -> Result<MultipartScan, &'static str> {
    scan_multipart_field(body, boundary, "model").map_err(MultipartError::as_model_static_str)
}

/// Extract a non-file UTF-8 text form field from a `multipart/form-data` body,
/// returning `Err` on malformed `Content-Type` boundaries, malformed multipart
/// framing/headers, conflicting duplicate values, non-UTF-8 text, or oversized fields.
///
/// Returns `Ok(None)` when `content_type` is not `multipart/form-data` or when
/// `field_name` is absent.
pub fn try_extract_multipart_field(
    body: &[u8],
    content_type: &str,
    field_name: &str,
) -> Result<Option<String>, String> {
    if !is_multipart_content_type_str(content_type) {
        return Ok(None);
    }
    let Some(boundary) = extract_multipart_boundary(content_type) else {
        return Err(
            "multipart/form-data Content-Type must include a valid boundary parameter".to_owned(),
        );
    };
    scan_multipart_field(body, &boundary, field_name)
        .map(|scan| scan.model)
        .map_err(|err| err.into_field_message(field_name))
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
    use http::{HeaderValue, header};

    #[test]
    fn detects_multipart_headers_and_extracts_boundary() {
        let mut h = HeaderMap::new();
        h.insert(
            header::CONTENT_TYPE,
            HeaderValue::from_static("multipart/form-data; boundary=\"abc-123\""),
        );
        assert!(is_multipart_form_data(&h));
        assert_eq!(
            extract_multipart_boundary_from_headers(&h).as_deref(),
            Some("abc-123")
        );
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

        // Duplicate Content-Type headers fail closed across HeaderMap helpers.
        let mut dup_same = HeaderMap::new();
        dup_same.append(
            header::CONTENT_TYPE,
            HeaderValue::from_static("multipart/form-data; boundary=abc"),
        );
        dup_same.append(
            header::CONTENT_TYPE,
            HeaderValue::from_static("multipart/form-data; boundary=abc"),
        );
        assert!(!is_multipart_form_data(&dup_same));
        assert_eq!(extract_multipart_boundary_from_headers(&dup_same), None);

        let mut dup_mixed = HeaderMap::new();
        dup_mixed.append(
            header::CONTENT_TYPE,
            HeaderValue::from_static("multipart/form-data; boundary=abc"),
        );
        dup_mixed.append(
            header::CONTENT_TYPE,
            HeaderValue::from_static("application/json"),
        );
        assert!(!is_multipart_form_data(&dup_mixed));
        assert_eq!(extract_multipart_boundary_from_headers(&dup_mixed), None);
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
        let ct = "multipart/form-data; boundary=BOUND99";
        let with_name = b"--BOUND99\r\nContent-Disposition: form-data; name=\"voice\"\r\n\r\nnarrator\r\n--BOUND99--\r\n";
        assert_eq!(
            try_extract_multipart_field(with_name, ct, "voice")
                .unwrap()
                .as_deref(),
            Some("narrator")
        );
        assert_eq!(
            try_extract_multipart_field(with_name, ct, "model").unwrap(),
            None
        );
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

    #[test]
    fn accepts_quoted_semicolons_and_escapes_in_content_type_and_disposition() {
        // Quoted semicolons and escaped quotes/backslashes in sibling Content-Type params.
        assert_eq!(
            extract_multipart_boundary("multipart/form-data; foo=\"a;b\"; boundary=X").as_deref(),
            Some("X")
        );
        assert_eq!(
            extract_multipart_boundary(
                "multipart/form-data; foo=\"a\\\";b=c\"; bar=\"x\\\\\"; boundary=\"B-1\""
            )
            .as_deref(),
            Some("B-1")
        );
        // Unbalanced escaped quote still fails closed.
        assert_eq!(
            extract_multipart_boundary("multipart/form-data; foo=\"a\\\"; boundary=X"),
            None
        );

        // Quoted semicolons and escaped quotes in Content-Disposition filename/sibling params.
        let body = concat!(
            "--X\r\n",
            "Content-Disposition: form-data; name=\"file\"; filename=\"semi;colon.png\"\r\n",
            "Content-Type: image/png\r\n\r\n",
            "PNGDATA\r\n",
            "--X\r\n",
            "Content-Disposition: form-data; filename=\"quote\\\";semi.png\"; name=\"model\"\r\n\r\n",
            "ignored-because-file\r\n",
            "--X\r\n",
            "Content-Disposition: form-data; note=\"a;b=c\"; name=\"model\"\r\n\r\n",
            "cluster/flux-dev\r\n",
            "--X--\r\n",
        );
        let scan = scan_multipart_model_fields(body.as_bytes(), "X").expect("valid multipart");
        assert_eq!(scan.model.as_deref(), Some("cluster/flux-dev"));
        assert_eq!(scan.model_ranges.len(), 1);
    }

    #[test]
    fn skips_obs_fold_lookalike_bytes_inside_binary_png_and_mp4_payloads() {
        let boundary = "BOUND_BIN";
        let mut png_bytes = vec![0x89, b'P', b'N', b'G', 0x0d, 0x0a, 0x1a, 0x0a, 0xff, 0xfe];
        // Arbitrary binary sequence matching `\r\n--<boundary>\r\nX: y\r\n folded\r\n\r\n`
        // (and without trailing blank line).
        png_bytes.extend_from_slice(b"\r\n--BOUND_BIN\r\nX: y\r\n folded\r\n\r\n");
        png_bytes.extend_from_slice(b"\r\n--BOUND_BIN\r\nX: y\r\n folded");
        png_bytes.extend_from_slice(&[0x00, 0xde, 0xad, 0xbe, 0xef]);

        let mut mp4_bytes = vec![0x00, 0x00, 0x00, 0x18, b'f', b't', b'y', b'p', 0x80, 0x90];
        mp4_bytes
            .extend_from_slice(b"\r\n--BOUND_BIN\r\nCustom-Hdr: val\r\n\tcontinuation\r\n\r\n");
        mp4_bytes.extend_from_slice(&[0xfe, 0xed, 0xfa, 0xce]);

        let mut body = Vec::new();
        // Preamble with non-disposition obs-fold lookalike before first real part.
        body.extend_from_slice(b"preamble\r\n--BOUND_BIN\r\nX: y\r\n folded\r\n\r\n");
        body.extend_from_slice(
            b"--BOUND_BIN\r\nContent-Disposition: form-data; name=\"image\"; filename=\"a;b.png\"\r\nContent-Type: image/png\r\n\r\n",
        );
        body.extend_from_slice(&png_bytes);
        body.extend_from_slice(
            b"\r\n--BOUND_BIN\r\nContent-Disposition: form-data; name=\"video\"; filename=\"clip.mp4\"\r\nContent-Type: video/mp4\r\n\r\n",
        );
        body.extend_from_slice(&mp4_bytes);
        body.extend_from_slice(
            b"\r\n--BOUND_BIN\r\nContent-Disposition: form-data; name=\"model\"\r\n\r\nspark/wan-2.1\r\n--BOUND_BIN--\r\n",
        );

        let rewritten = rewrite_multipart_model_prefix(&body, boundary, "spark/")
            .expect("binary lookalikes must not fail multipart scan")
            .expect("model present");
        assert!(rewritten.stripped);
        assert_eq!(rewritten.rewritten_model, "wan-2.1");
        let new_body = rewritten.rewritten_body.expect("rewritten body");
        assert!(new_body.windows(png_bytes.len()).any(|w| w == png_bytes));
        assert!(new_body.windows(mp4_bytes.len()).any(|w| w == mp4_bytes));

        // Opening boundary at offset 0 with obs-fold headers is still rejected.
        let bad_opening = b"--BOUND_BIN\r\nX: y\r\n folded\r\n\r\nbody\r\n--BOUND_BIN--\r\n";
        assert!(scan_multipart_model_fields(bad_opening, boundary).is_err());
    }

    #[test]
    fn try_extract_multipart_field_reports_parameterized_errors_and_absent_fields() {
        let ct = "multipart/form-data; foo=\"a;b\"; boundary=BND";
        let valid = b"--BND\r\nContent-Disposition: form-data; name=\"voice\"\r\n\r\nnarrator\r\n--BND--\r\n";
        assert_eq!(
            try_extract_multipart_field(valid, ct, "voice")
                .unwrap()
                .as_deref(),
            Some("narrator")
        );
        assert_eq!(
            try_extract_multipart_field(valid, ct, "model").unwrap(),
            None
        );
        assert_eq!(
            try_extract_multipart_field(valid, "application/json", "voice").unwrap(),
            None
        );

        // Missing or invalid boundary on multipart/form-data returns Err.
        assert!(try_extract_multipart_field(valid, "multipart/form-data", "voice").is_err());
        assert!(
            try_extract_multipart_field(
                valid,
                "multipart/form-data; boundary=a; boundary=b",
                "voice"
            )
            .is_err()
        );

        // Oversized, non-UTF-8, and conflicting custom fields include the actual field name.
        let oversized = "v".repeat(MAX_MULTIPART_TEXT_FIELD_BYTES + 1);
        let oversized_body = format!(
            "--BND\r\nContent-Disposition: form-data; name=\"voice\"\r\n\r\n{oversized}\r\n--BND--\r\n"
        );
        let err = try_extract_multipart_field(oversized_body.as_bytes(), ct, "voice").unwrap_err();
        assert!(err.contains("'voice'"), "unexpected error: {err}");

        let bad_utf8 =
            b"--BND\r\nContent-Disposition: form-data; name=\"voice\"\r\n\r\n\xff\xfe\r\n--BND--\r\n";
        let err = try_extract_multipart_field(bad_utf8, ct, "voice").unwrap_err();
        assert!(err.contains("'voice'"), "unexpected error: {err}");

        let conflict = b"--BND\r\nContent-Disposition: form-data; name=\"voice\"\r\n\r\na\r\n--BND\r\nContent-Disposition: form-data; name=\"voice\"\r\n\r\nb\r\n--BND--\r\n";
        let err = try_extract_multipart_field(conflict, ct, "voice").unwrap_err();
        assert!(err.contains("'voice'"), "unexpected error: {err}");

        // Malformed headers (unbalanced quotes / duplicate name) surface as Err.
        let bad_hdr =
            b"--BND\r\nContent-Disposition: form-data; name=\"voice\r\n\r\nnarrator\r\n--BND--\r\n";
        assert!(try_extract_multipart_field(bad_hdr, ct, "voice").is_err());
    }

    #[test]
    fn enforces_rfc2046_boundary_length_and_charset() {
        // Exactly 70 bchars is valid; 71 is rejected.
        let b70 = "a".repeat(70);
        assert_eq!(
            extract_multipart_boundary(&format!("multipart/form-data; boundary={b70}")).as_deref(),
            Some(b70.as_str())
        );
        let b71 = "a".repeat(71);
        assert_eq!(
            extract_multipart_boundary(&format!("multipart/form-data; boundary={b71}")),
            None
        );

        // Full RFC 2046 bcharsnospace punctuation set (quoted because of `/`, `:`, `=`, `?`, etc.).
        let punct = "A0'()+_,-./:=?";
        assert_eq!(
            extract_multipart_boundary(&format!("multipart/form-data; boundary=\"{punct}\""))
                .as_deref(),
            Some(punct)
        );

        // Illegal characters outside RFC 2046 bchars and trailing spaces are rejected.
        for bad in [
            "multipart/form-data; boundary=bad@boundary",
            "multipart/form-data; boundary=\"bad@boundary\"",
            "multipart/form-data; boundary=bad$boundary",
            "multipart/form-data; boundary=\"bad$boundary\"",
            "multipart/form-data; boundary=\"bad!boundary\"",
            "multipart/form-data; boundary=\"trailing \"",
            "multipart/form-data; boundary=\" \"",
        ] {
            assert_eq!(
                extract_multipart_boundary(bad),
                None,
                "expected None for Content-Type={bad:?}"
            );
        }
    }

    #[test]
    fn requires_form_data_content_disposition_type() {
        let attachment =
            b"--B\r\nContent-Disposition: attachment; name=\"model\"\r\n\r\nflux\r\n--B--\r\n";
        assert!(scan_multipart_model_fields(attachment, "B").is_err());

        let inline = b"--B\r\nContent-Disposition: inline; name=\"model\"\r\n\r\nflux\r\n--B--\r\n";
        assert!(scan_multipart_model_fields(inline, "B").is_err());

        let empty_type = b"--B\r\nContent-Disposition: ; name=\"model\"\r\n\r\nflux\r\n--B--\r\n";
        assert!(scan_multipart_model_fields(empty_type, "B").is_err());

        // Case-insensitive `form-data` is accepted.
        let upper =
            b"--B\r\nContent-Disposition: FORM-DATA; name=\"model\"\r\n\r\nflux\r\n--B--\r\n";
        assert_eq!(
            scan_multipart_model_fields(upper, "B")
                .unwrap()
                .model
                .as_deref(),
            Some("flux")
        );
    }

    #[test]
    fn rejects_unterminated_and_boundaryless_multipart_bodies() {
        // Single unterminated `model` part is rejected.
        let unterminated_single =
            b"--B\r\nContent-Disposition: form-data; name=\"model\"\r\n\r\nflux-a";
        let err = scan_multipart_model_fields(unterminated_single, "B").unwrap_err();
        assert!(err.contains("missing closing boundary"), "got: {err}");

        // Complete first `model` part followed by an unterminated conflicting second `model` part is rejected.
        let unterminated_conflict = b"--B\r\nContent-Disposition: form-data; name=\"model\"\r\n\r\nflux-a\r\n--B\r\nContent-Disposition: form-data; name=\"model\"\r\n\r\nflux-b";
        let err = scan_multipart_model_fields(unterminated_conflict, "B").unwrap_err();
        assert!(err.contains("missing closing boundary"), "got: {err}");

        // Non-empty body with no boundary at all is rejected.
        let err =
            scan_multipart_model_fields(b"just plain text without boundaries", "B").unwrap_err();
        assert!(err.contains("missing opening boundary"), "got: {err}");

        // Empty 0-byte body fails closed with MissingOpeningBoundary.
        assert_eq!(
            scan_multipart_field(b"", "B", "model"),
            Err(MultipartError::MissingOpeningBoundary)
        );
        let err = scan_multipart_model_fields(b"", "B").unwrap_err();
        assert!(err.contains("missing opening boundary"), "got: {err}");

        // Properly closed 0-part multipart body scans with total_parts = 0 and fails closed on strip.
        let closed_zero = scan_multipart_field(b"--B--\r\n", "B", "model").unwrap();
        assert_eq!(closed_zero.model, None);
        assert_eq!(closed_zero.total_parts, 0);
        assert!(closed_zero.part_ranges.is_empty());
        assert_eq!(closed_zero.first_boundary_offset, Some(0));
        assert_eq!(
            strip_multipart_field_parts(b"--B--\r\n", &closed_zero),
            Err(MultipartError::EmptyMultipart)
        );
    }

    #[test]
    fn strip_multipart_field_parts_excises_first_middle_last_multiple_and_lf_parts() {
        let boundary = "VOICEB";
        let audio_bytes: Vec<u8> = vec![
            b'R', b'I', b'F', b'F', 0x00, 0xff, 0xfe, b'\r', b'\n', b'-', b'-', b'V', b'O', b'I',
            b'C', b'E', b'B', b'\r', b'\n', b'n', b'o', b't', 0x00, 0xde, 0xad,
        ];

        // Helper building a multipart body from `(is_model, raw_part_headers_and_body)` using `eol`.
        let build_body = |parts: &[(&str, &[u8])], preamble: &[u8], epilogue: &[u8], eol: &[u8]| {
            let mut out = Vec::new();
            out.extend_from_slice(preamble);
            for (hdrs, payload) in parts {
                out.extend_from_slice(b"--");
                out.extend_from_slice(boundary.as_bytes());
                out.extend_from_slice(eol);
                out.extend_from_slice(hdrs.as_bytes());
                out.extend_from_slice(eol);
                out.extend_from_slice(eol);
                out.extend_from_slice(payload);
                out.extend_from_slice(eol);
            }
            out.extend_from_slice(b"--");
            out.extend_from_slice(boundary.as_bytes());
            out.extend_from_slice(b"--");
            out.extend_from_slice(epilogue);
            out
        };

        let model_hdr = "Content-Disposition: form-data; name=\"model\"";
        let name_hdr = "Content-Disposition: form-data; name=\"name\"";
        let audio_hdr_crlf = "Content-Disposition: form-data; name=\"audio\"; filename=\"ref.wav\"\r\nContent-Type: audio/wav";
        let audio_hdr_lf = "Content-Disposition: form-data; name=\"audio\"; filename=\"ref.wav\"\nContent-Type: audio/wav";

        // 1. Strip first part (CRLF, with preamble and epilogue).
        let first_body = build_body(
            &[
                (model_hdr, b"Qwen3-TTS"),
                (name_hdr, b"narrator"),
                (audio_hdr_crlf, &audio_bytes),
            ],
            b"preamble text\r\n",
            b"\r\nepilogue text",
            b"\r\n",
        );
        let scan_first = scan_multipart_field(&first_body, boundary, "model").unwrap();
        assert_eq!(scan_first.model.as_deref(), Some("Qwen3-TTS"));
        assert_eq!(scan_first.total_parts, 3);
        assert_eq!(scan_first.part_ranges.len(), 1);
        let stripped_first = strip_multipart_field_parts(&first_body, &scan_first).unwrap();
        let expected_first = build_body(
            &[(name_hdr, b"narrator"), (audio_hdr_crlf, &audio_bytes)],
            b"preamble text\r\n",
            b"\r\nepilogue text",
            b"\r\n",
        );
        assert_eq!(stripped_first, expected_first);
        let rescan_first = scan_multipart_field(&stripped_first, boundary, "model").unwrap();
        assert_eq!(rescan_first.model, None);
        assert_eq!(rescan_first.total_parts, 2);
        assert_eq!(
            scan_multipart_field(&stripped_first, boundary, "name")
                .unwrap()
                .model
                .as_deref(),
            Some("narrator")
        );

        // 2. Strip middle part (CRLF).
        let mid_body = build_body(
            &[
                (name_hdr, b"narrator"),
                (model_hdr, b"Qwen3-TTS"),
                (audio_hdr_crlf, &audio_bytes),
            ],
            b"",
            b"\r\n",
            b"\r\n",
        );
        let scan_mid = scan_multipart_field(&mid_body, boundary, "model").unwrap();
        let stripped_mid = strip_multipart_field_parts(&mid_body, &scan_mid).unwrap();
        let expected_mid = build_body(
            &[(name_hdr, b"narrator"), (audio_hdr_crlf, &audio_bytes)],
            b"",
            b"\r\n",
            b"\r\n",
        );
        assert_eq!(stripped_mid, expected_mid);

        // 3. Strip last part (CRLF, no trailing newline after closing delimiter).
        let last_body = build_body(
            &[
                (name_hdr, b"narrator"),
                (audio_hdr_crlf, &audio_bytes),
                (model_hdr, b"Qwen3-TTS"),
            ],
            b"",
            b"",
            b"\r\n",
        );
        let scan_last = scan_multipart_field(&last_body, boundary, "model").unwrap();
        let stripped_last = strip_multipart_field_parts(&last_body, &scan_last).unwrap();
        let expected_last = build_body(
            &[(name_hdr, b"narrator"), (audio_hdr_crlf, &audio_bytes)],
            b"",
            b"",
            b"\r\n",
        );
        assert_eq!(stripped_last, expected_last);

        // 4. Strip multiple matched parts (including an empty `model` part) with bare LF line endings.
        let multi_lf = build_body(
            &[
                (model_hdr, b"Qwen3-TTS"),
                (name_hdr, b"narrator"),
                (model_hdr, b""),
                (audio_hdr_lf, &audio_bytes),
                (model_hdr, b"Qwen3-TTS"),
            ],
            b"",
            b"\n",
            b"\n",
        );
        let scan_multi = scan_multipart_field(&multi_lf, boundary, "model").unwrap();
        assert_eq!(scan_multi.model.as_deref(), Some("Qwen3-TTS"));
        assert_eq!(scan_multi.total_parts, 5);
        assert_eq!(scan_multi.part_ranges.len(), 3);
        let stripped_multi = strip_multipart_field_parts(&multi_lf, &scan_multi).unwrap();
        let expected_multi = build_body(
            &[(name_hdr, b"narrator"), (audio_hdr_lf, &audio_bytes)],
            b"",
            b"\n",
            b"\n",
        );
        assert_eq!(stripped_multi, expected_multi);
        assert!(
            stripped_multi
                .windows(audio_bytes.len())
                .any(|w| w == audio_bytes)
        );

        // 5. Stripping when no matched parts exist preserves the body unchanged.
        let no_model_scan = scan_multipart_field(&expected_mid, boundary, "model").unwrap();
        assert!(no_model_scan.part_ranges.is_empty());
        assert_eq!(
            strip_multipart_field_parts(&expected_mid, &no_model_scan).unwrap(),
            expected_mid
        );

        // 6. Stripping all parts leaves zero parts and fails closed with EmptyMultipart.
        let model_only = build_body(&[(model_hdr, b"Qwen3-TTS")], b"", b"\r\n", b"\r\n");
        let scan_only = scan_multipart_field(&model_only, boundary, "model").unwrap();
        assert_eq!(scan_only.total_parts, 1);
        assert_eq!(scan_only.part_ranges.len(), 1);
        assert_eq!(
            strip_multipart_field_parts(&model_only, &scan_only),
            Err(MultipartError::EmptyMultipart)
        );

        // Duplicate model parts only -> also EmptyMultipart.
        let dup_model_only = build_body(
            &[(model_hdr, b"Qwen3-TTS"), (model_hdr, b"Qwen3-TTS")],
            b"",
            b"\r\n",
            b"\r\n",
        );
        let scan_dup_only = scan_multipart_field(&dup_model_only, boundary, "model").unwrap();
        assert_eq!(
            strip_multipart_field_parts(&dup_model_only, &scan_dup_only),
            Err(MultipartError::EmptyMultipart)
        );

        // 7. Out-of-bounds or overlapping ranges fail closed with InvalidPartRange.
        let bad_oob = MultipartScan {
            model: Some("x".to_owned()),
            model_ranges: Vec::new(),
            part_ranges: std::iter::once(0..first_body.len() + 1).collect(),
            total_parts: 2,
            first_boundary_offset: Some(0),
        };
        assert_eq!(
            strip_multipart_field_parts(&first_body, &bad_oob),
            Err(MultipartError::InvalidPartRange)
        );
        let bad_overlap = MultipartScan {
            model: Some("x".to_owned()),
            model_ranges: Vec::new(),
            part_ranges: vec![0..10, 5..15],
            total_parts: 3,
            first_boundary_offset: Some(0),
        };
        assert_eq!(
            strip_multipart_field_parts(&first_body, &bad_overlap),
            Err(MultipartError::InvalidPartRange)
        );
    }

    #[test]
    fn adversarial_repeated_boundary_lookalikes_scan_in_linear_time() {
        // 1.2 MiB body packed with 200,000 rejected boundary candidates and no blank line.
        let body = "\n--B\nQ".repeat(200_000);
        let started = std::time::Instant::now();
        let res = scan_multipart_model_fields(body.as_bytes(), "B");
        let elapsed = started.elapsed();
        assert!(
            res.is_err(),
            "body with no valid boundary framing must fail closed"
        );
        assert!(
            elapsed < std::time::Duration::from_secs(2),
            "multipart scan took {elapsed:?} on 1.2 MiB adversarial lookalike payload"
        );

        // Adversarial colon-containing boundary followed by a failing header line before `\n\n`,
        // verifying header validation also stays linear rather than re-scanning each 16 KiB window.
        let mut colon_chunk = "\n--B:x".repeat(2_000);
        colon_chunk.push_str("\nNOT_A_HEADER\n\n");
        let colon_body = colon_chunk.repeat(20);
        let started = std::time::Instant::now();
        let res = scan_multipart_model_fields(colon_body.as_bytes(), "B:x");
        let elapsed = started.elapsed();
        assert!(res.is_err());
        assert!(
            elapsed < std::time::Duration::from_secs(2),
            "colon-boundary header-validation scan took {elapsed:?}"
        );
    }
}
