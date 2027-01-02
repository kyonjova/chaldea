//! gRPC 5-byte length-prefixed framing helpers, `ContinuationService` RPC taxonomy,
//! and incremental zero-copy-header `GrpcFrameTap`.

use http::HeaderMap;

pub use crate::headers::{HEADER_GRPC_ACCEPT_ENCODING, HEADER_GRPC_ENCODING};

/// HTTP/2 path prefix for `flare.continuations.v1.ContinuationService`.
pub const GRPC_CONTINUATIONS_PREFIX: &str = "/flare.continuations.v1.ContinuationService/";

/// Bounded per-frame tap limit when buffering uncompressed gRPC frames (16 MiB).
pub const MAX_TAP_FRAME_BYTES: usize = 16 * 1024 * 1024;

// Standard gRPC status codes (gRPC over HTTP/2 PROTOCOL-HTTP2).
pub const GRPC_STATUS_OK: u8 = 0;
pub const GRPC_STATUS_INVALID_ARGUMENT: u8 = 3;
pub const GRPC_STATUS_DEADLINE_EXCEEDED: u8 = 4;
pub const GRPC_STATUS_NOT_FOUND: u8 = 5;
pub const GRPC_STATUS_RESOURCE_EXHAUSTED: u8 = 8;
pub const GRPC_STATUS_FAILED_PRECONDITION: u8 = 9;
pub const GRPC_STATUS_UNIMPLEMENTED: u8 = 12;
pub const GRPC_STATUS_INTERNAL: u8 = 13;
pub const GRPC_STATUS_UNAVAILABLE: u8 = 14;
pub const GRPC_STATUS_UNAUTHENTICATED: u8 = 16;

/// Known RPC methods on `flare.continuations.v1.ContinuationService`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum ContinuationRpc {
    GetCapabilities,
    CreateContinuation,
    GetContinuation,
    DeleteContinuation,
    Append,
    Session,
}

impl ContinuationRpc {
    /// Parse a method name (without the service prefix).
    pub fn from_method(method: &str) -> Option<Self> {
        match method {
            "GetCapabilities" => Some(Self::GetCapabilities),
            "CreateContinuation" => Some(Self::CreateContinuation),
            "GetContinuation" => Some(Self::GetContinuation),
            "DeleteContinuation" => Some(Self::DeleteContinuation),
            "Append" => Some(Self::Append),
            "Session" => Some(Self::Session),
            _ => None,
        }
    }

    /// Parse a full HTTP/2 request path under `GRPC_CONTINUATIONS_PREFIX`.
    pub fn from_path(path: &str) -> Option<Self> {
        path.strip_prefix(GRPC_CONTINUATIONS_PREFIX)
            .and_then(Self::from_method)
    }

    /// Return the wire method name (without the service prefix).
    pub fn method_name(self) -> &'static str {
        match self {
            Self::GetCapabilities => "GetCapabilities",
            Self::CreateContinuation => "CreateContinuation",
            Self::GetContinuation => "GetContinuation",
            Self::DeleteContinuation => "DeleteContinuation",
            Self::Append => "Append",
            Self::Session => "Session",
        }
    }

    /// Return the full HTTP/2 request path for this RPC method.
    pub fn full_path(self) -> &'static str {
        match self {
            Self::GetCapabilities => "/flare.continuations.v1.ContinuationService/GetCapabilities",
            Self::CreateContinuation => {
                "/flare.continuations.v1.ContinuationService/CreateContinuation"
            }
            Self::GetContinuation => "/flare.continuations.v1.ContinuationService/GetContinuation",
            Self::DeleteContinuation => {
                "/flare.continuations.v1.ContinuationService/DeleteContinuation"
            }
            Self::Append => "/flare.continuations.v1.ContinuationService/Append",
            Self::Session => "/flare.continuations.v1.ContinuationService/Session",
        }
    }

    /// Return `true` for client-streaming or bidirectional-streaming RPCs.
    pub fn is_streaming(self) -> bool {
        matches!(self, Self::Append | Self::Session)
    }
}

fn is_http_tchar(b: u8) -> bool {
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

const GRPC_IDENTITY_REQUIRED_ERR: &str =
    "compressed gRPC frames are not supported; use identity encoding";

/// Return `true` if a single valid `Content-Type` header has media type
/// `application/grpc` or `application/grpc+<token>` (ASCII case-insensitive,
/// allowing RFC 9110 OWS around the media type and optional `;` parameters).
///
/// Fails closed (`false`) when `Content-Type` is absent, malformed, or duplicated.
pub fn is_grpc_content_type(headers: &HeaderMap) -> bool {
    let Ok(Some(ct)) = crate::headers::single_content_type(headers) else {
        return false;
    };
    let media_type = ct
        .split(';')
        .next()
        .unwrap_or("")
        .trim_matches(|c| c == ' ' || c == '\t');
    let bytes = media_type.as_bytes();
    if bytes.len() < 16 || !bytes[..16].eq_ignore_ascii_case(b"application/grpc") {
        return false;
    }
    match bytes.get(16) {
        None => true,
        Some(&b'+') => {
            let suffix = &bytes[17..];
            !suffix.is_empty() && suffix.iter().all(|&b| is_http_tchar(b))
        }
        Some(_) => false,
    }
}

/// Validate that any `grpc-encoding` header values specify only `identity` encoding.
///
/// Permits an absent `grpc-encoding` header or header entries whose comma-separated
/// trimmed tokens are all non-empty and ASCII case-insensitively equal to `"identity"`.
/// Rejects non-UTF-8 values, empty values, empty list items, or any other codec.
pub fn validate_grpc_identity_encoding(headers: &HeaderMap) -> Result<(), &'static str> {
    for raw in headers.get_all(HEADER_GRPC_ENCODING) {
        let Ok(text) = raw.to_str() else {
            return Err(GRPC_IDENTITY_REQUIRED_ERR);
        };
        for part in text.split(',') {
            let token = part.trim();
            if token.is_empty() || !token.eq_ignore_ascii_case("identity") {
                return Err(GRPC_IDENTITY_REQUIRED_ERR);
            }
        }
    }
    Ok(())
}

/// Percent-encode a `grpc-message` header/trailer value per gRPC over HTTP/2
/// (`PROTOCOL-HTTP2`). Escapes `%`, spaces, control characters, and non-ASCII
/// bytes as uppercase `%XX`.
pub fn percent_encode_grpc_message(msg: &str) -> String {
    const HEX: &[u8; 16] = b"0123456789ABCDEF";
    let mut out = String::with_capacity(msg.len());
    for &b in msg.as_bytes() {
        if (0x21..=0x7E).contains(&b) && b != b'%' {
            out.push(b as char);
        } else {
            out.push('%');
            out.push(HEX[(b >> 4) as usize] as char);
            out.push(HEX[(b & 0x0f) as usize] as char);
        }
    }
    out
}

/// Borrowed view of the first 5-byte length-prefixed gRPC frame in a buffer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum GrpcFramePeek<'a> {
    Uncompressed(&'a [u8]),
    Compressed,
}

/// Inspect the first gRPC 5-byte length-prefixed frame in `frame` without copying.
/// Returns `None` if the header or payload is truncated or the compression flag is invalid.
pub fn peek_grpc_frame(frame: &[u8]) -> Option<GrpcFramePeek<'_>> {
    if frame.len() < 5 {
        return None;
    }
    let compressed = frame[0];
    let len = u32::from_be_bytes([frame[1], frame[2], frame[3], frame[4]]) as usize;
    let end = 5usize.checked_add(len)?;
    if frame.len() < end {
        return None;
    }
    match compressed {
        0 => Some(GrpcFramePeek::Uncompressed(&frame[5..end])),
        1 => Some(GrpcFramePeek::Compressed),
        _ => None,
    }
}

/// Event emitted by [`GrpcFrameTap::feed`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TapFrameEvent<'a> {
    /// Complete uncompressed protobuf frame payload (`compressed == 0`, `len <= max_frame_bytes`).
    Uncompressed(&'a [u8]),
    /// Frame with `compressed == 1`; its `len` payload bytes are skipped without buffering.
    SkippedCompressed { len: usize },
    /// Uncompressed frame with `len > max_frame_bytes`; its `len` payload bytes are skipped without buffering.
    SkippedOversized { len: usize },
    /// Frame with invalid compression flag (`> 1`); the tap transitions permanently to poisoned state.
    MalformedCompressionFlag(u8),
}

#[derive(Debug)]
enum TapState {
    Header { buf: [u8; 5], len: usize },
    Payload { buf: Vec<u8>, remaining: usize },
    Skip { remaining: usize },
    Poisoned,
}

/// Incremental gRPC 5-byte frame tap that handles arbitrary HTTP/2 chunk boundaries
/// without delaying pass-through streaming.
#[derive(Debug)]
pub struct GrpcFrameTap {
    state: TapState,
    max_frame_bytes: usize,
}

impl Default for GrpcFrameTap {
    fn default() -> Self {
        Self::new()
    }
}

impl GrpcFrameTap {
    /// Create a fresh gRPC frame tap positioned at the start of a stream using
    /// [`MAX_TAP_FRAME_BYTES`] as the per-frame buffering cap.
    pub fn new() -> Self {
        Self::with_max_frame_bytes(MAX_TAP_FRAME_BYTES)
    }

    /// Create a fresh gRPC frame tap with a caller-configured per-frame buffering cap.
    ///
    /// Uncompressed frames with `len <= max_frame_bytes` are buffered lazily (starting at
    /// most 4 KiB) and emitted via [`TapFrameEvent::Uncompressed`]; larger frames emit
    /// [`TapFrameEvent::SkippedOversized`] and skip payload bytes without buffering.
    pub fn with_max_frame_bytes(max_frame_bytes: usize) -> Self {
        Self {
            state: TapState::Header {
                buf: [0u8; 5],
                len: 0,
            },
            max_frame_bytes,
        }
    }

    /// Return the configured maximum uncompressed frame size buffered by this tap.
    pub fn max_frame_bytes(&self) -> usize {
        self.max_frame_bytes
    }

    /// Return `true` after a malformed compression flag (`> 1`) permanently poisoned the tap.
    pub fn is_poisoned(&self) -> bool {
        matches!(self.state, TapState::Poisoned)
    }

    /// Feed an incoming HTTP/2 DATA chunk into the tap, invoking `on_event` for each
    /// completed or skipped frame.
    pub fn feed<F>(&mut self, mut chunk: &[u8], mut on_event: F)
    where
        F: FnMut(TapFrameEvent<'_>),
    {
        while !chunk.is_empty() {
            match &mut self.state {
                TapState::Poisoned => return,
                TapState::Header { buf, len } => {
                    let take = (5 - *len).min(chunk.len());
                    buf[*len..*len + take].copy_from_slice(&chunk[..take]);
                    *len += take;
                    chunk = &chunk[take..];
                    if *len == 5 {
                        let compressed = buf[0];
                        let msg_len = u32::from_be_bytes([buf[1], buf[2], buf[3], buf[4]]) as usize;
                        match compressed {
                            0 => {
                                if msg_len == 0 {
                                    on_event(TapFrameEvent::Uncompressed(&[]));
                                    self.state = TapState::Header {
                                        buf: [0u8; 5],
                                        len: 0,
                                    };
                                } else if msg_len <= self.max_frame_bytes {
                                    self.state = TapState::Payload {
                                        buf: Vec::with_capacity(msg_len.min(4096)),
                                        remaining: msg_len,
                                    };
                                } else {
                                    on_event(TapFrameEvent::SkippedOversized { len: msg_len });
                                    self.state = TapState::Skip { remaining: msg_len };
                                }
                            }
                            1 => {
                                on_event(TapFrameEvent::SkippedCompressed { len: msg_len });
                                if msg_len == 0 {
                                    self.state = TapState::Header {
                                        buf: [0u8; 5],
                                        len: 0,
                                    };
                                } else {
                                    self.state = TapState::Skip { remaining: msg_len };
                                }
                            }
                            flag => {
                                self.state = TapState::Poisoned;
                                on_event(TapFrameEvent::MalformedCompressionFlag(flag));
                                return;
                            }
                        }
                    }
                }
                TapState::Payload { buf, remaining } => {
                    let take = (*remaining).min(chunk.len());
                    buf.extend_from_slice(&chunk[..take]);
                    *remaining -= take;
                    chunk = &chunk[take..];
                    if *remaining == 0 {
                        on_event(TapFrameEvent::Uncompressed(buf));
                        self.state = TapState::Header {
                            buf: [0u8; 5],
                            len: 0,
                        };
                    }
                }
                TapState::Skip { remaining } => {
                    let take = (*remaining).min(chunk.len());
                    *remaining -= take;
                    chunk = &chunk[take..];
                    if *remaining == 0 {
                        self.state = TapState::Header {
                            buf: [0u8; 5],
                            len: 0,
                        };
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use http::{HeaderValue, header};

    fn frame(compressed: u8, payload: &[u8]) -> Vec<u8> {
        let mut out = Vec::with_capacity(5 + payload.len());
        out.push(compressed);
        out.extend_from_slice(&(payload.len() as u32).to_be_bytes());
        out.extend_from_slice(payload);
        out
    }

    #[test]
    fn continuation_rpc_classification_and_paths() {
        assert_eq!(
            ContinuationRpc::from_path(
                "/flare.continuations.v1.ContinuationService/GetCapabilities"
            ),
            Some(ContinuationRpc::GetCapabilities)
        );
        assert_eq!(
            ContinuationRpc::from_method("CreateContinuation"),
            Some(ContinuationRpc::CreateContinuation)
        );
        assert_eq!(
            ContinuationRpc::from_method("Append"),
            Some(ContinuationRpc::Append)
        );
        assert_eq!(
            ContinuationRpc::from_method("Session"),
            Some(ContinuationRpc::Session)
        );
        assert_eq!(ContinuationRpc::from_method("Unknown"), None);
        assert_eq!(ContinuationRpc::from_path("/other/Session"), None);

        assert!(!ContinuationRpc::GetCapabilities.is_streaming());
        assert!(!ContinuationRpc::CreateContinuation.is_streaming());
        assert!(!ContinuationRpc::GetContinuation.is_streaming());
        assert!(!ContinuationRpc::DeleteContinuation.is_streaming());
        assert!(ContinuationRpc::Append.is_streaming());
        assert!(ContinuationRpc::Session.is_streaming());
        assert_eq!(ContinuationRpc::Session.method_name(), "Session");
        for rpc in [
            ContinuationRpc::GetCapabilities,
            ContinuationRpc::CreateContinuation,
            ContinuationRpc::GetContinuation,
            ContinuationRpc::DeleteContinuation,
            ContinuationRpc::Append,
            ContinuationRpc::Session,
        ] {
            assert_eq!(
                rpc.full_path(),
                format!("{GRPC_CONTINUATIONS_PREFIX}{}", rpc.method_name())
            );
            assert_eq!(ContinuationRpc::from_path(rpc.full_path()), Some(rpc));
        }
    }

    #[test]
    fn grpc_content_type_and_percent_encoding() {
        for ct in [
            "application/grpc",
            "APPLICATION/GRPC",
            "application/grpc+proto",
            "application/grpc; charset=utf-8",
            "application/grpc ; charset=utf-8",
            "application/grpc\t;\tcharset=utf-8",
            "application/grpc+proto ; charset=utf-8",
            "  application/grpc+proto  ",
        ] {
            let mut h = HeaderMap::new();
            h.insert(header::CONTENT_TYPE, HeaderValue::from_str(ct).unwrap());
            assert!(is_grpc_content_type(&h), "expected grpc ct for {ct}");
        }
        for ct in [
            "application/json",
            "application/grpc-web",
            "application/grpcfoo",
            "application/grpc+",
            "application/grpc+ ; charset=utf-8",
            "application/grpc+bad/sub",
            "application/grpc+bad sub",
        ] {
            let mut h = HeaderMap::new();
            h.insert(header::CONTENT_TYPE, HeaderValue::from_str(ct).unwrap());
            assert!(!is_grpc_content_type(&h), "expected non-grpc ct for {ct}");
        }

        assert_eq!(
            percent_encode_grpc_message("bad 100% input\n✓"),
            "bad%20100%25%20input%0A%E2%9C%93"
        );

        // Duplicate Content-Type headers fail closed even when both specify gRPC.
        let mut dup_same = HeaderMap::new();
        dup_same.append(
            header::CONTENT_TYPE,
            HeaderValue::from_static("application/grpc"),
        );
        dup_same.append(
            header::CONTENT_TYPE,
            HeaderValue::from_static("application/grpc"),
        );
        assert!(!is_grpc_content_type(&dup_same));

        let mut dup_mixed = HeaderMap::new();
        dup_mixed.append(
            header::CONTENT_TYPE,
            HeaderValue::from_static("application/grpc"),
        );
        dup_mixed.append(
            header::CONTENT_TYPE,
            HeaderValue::from_static("application/json"),
        );
        assert!(!is_grpc_content_type(&dup_mixed));
    }

    #[test]
    fn validate_grpc_identity_encoding_permits_absent_or_identity_and_rejects_compression() {
        assert_eq!(HEADER_GRPC_ENCODING, "grpc-encoding");
        assert_eq!(HEADER_GRPC_ACCEPT_ENCODING, "grpc-accept-encoding");

        // Absent header is permitted.
        assert_eq!(validate_grpc_identity_encoding(&HeaderMap::new()), Ok(()));

        // Single and comma-separated identity values (case-insensitive, trimmed) are permitted.
        for val in [
            "identity",
            "IDENTITY",
            "  Identity\t",
            "identity, identity",
            " identity , IDENTITY ",
        ] {
            let mut h = HeaderMap::new();
            h.insert(HEADER_GRPC_ENCODING, HeaderValue::from_str(val).unwrap());
            assert_eq!(
                validate_grpc_identity_encoding(&h),
                Ok(()),
                "expected identity encoding to be accepted for {val:?}"
            );
        }

        // Multiple identity headers are permitted.
        let mut multi_ok = HeaderMap::new();
        multi_ok.append(HEADER_GRPC_ENCODING, HeaderValue::from_static("identity"));
        multi_ok.append(HEADER_GRPC_ENCODING, HeaderValue::from_static("IDENTITY"));
        assert_eq!(validate_grpc_identity_encoding(&multi_ok), Ok(()));

        // Empty values, empty comma elements, and non-identity codecs are rejected.
        for bad in [
            "",
            "   ",
            ",",
            "identity,",
            ",identity",
            "identity, ,identity",
            "gzip",
            "deflate",
            "zstd",
            "snappy",
            "identity, gzip",
            "gzip, identity",
        ] {
            let mut h = HeaderMap::new();
            h.insert(HEADER_GRPC_ENCODING, HeaderValue::from_str(bad).unwrap());
            assert_eq!(
                validate_grpc_identity_encoding(&h),
                Err(GRPC_IDENTITY_REQUIRED_ERR),
                "expected rejection for grpc-encoding={bad:?}"
            );
        }

        // Multi-header with mixed identity + gzip fails closed.
        let mut multi_bad = HeaderMap::new();
        multi_bad.append(HEADER_GRPC_ENCODING, HeaderValue::from_static("identity"));
        multi_bad.append(HEADER_GRPC_ENCODING, HeaderValue::from_static("gzip"));
        assert_eq!(
            validate_grpc_identity_encoding(&multi_bad),
            Err(GRPC_IDENTITY_REQUIRED_ERR)
        );

        // Non-UTF-8 header value fails closed.
        let mut non_utf8 = HeaderMap::new();
        non_utf8.insert(
            HEADER_GRPC_ENCODING,
            HeaderValue::from_bytes(b"identity\xff").unwrap(),
        );
        assert_eq!(
            validate_grpc_identity_encoding(&non_utf8),
            Err(GRPC_IDENTITY_REQUIRED_ERR)
        );
    }

    #[test]
    fn peek_grpc_frame_handles_uncompressed_compressed_and_malformed() {
        let f0 = frame(0, b"hello");
        assert_eq!(
            peek_grpc_frame(&f0),
            Some(GrpcFramePeek::Uncompressed(b"hello"))
        );
        let f1 = frame(1, b"gzipped");
        assert_eq!(peek_grpc_frame(&f1), Some(GrpcFramePeek::Compressed));
        assert_eq!(peek_grpc_frame(&[0, 0, 0, 0]), None);
        assert_eq!(peek_grpc_frame(&[0, 0, 0, 0, 5, b'a']), None);
        assert_eq!(peek_grpc_frame(&[2, 0, 0, 0, 0]), None);
    }

    #[test]
    fn tap_handles_one_byte_splits_and_multiple_frames_per_chunk() {
        let mut stream = Vec::new();
        stream.extend_from_slice(&frame(0, b"first"));
        stream.extend_from_slice(&frame(0, b""));
        stream.extend_from_slice(&frame(0, b"third-payload"));

        // 1 byte at a time across every header and payload byte.
        let mut tap = GrpcFrameTap::new();
        let mut got = Vec::new();
        for b in &stream {
            tap.feed(std::slice::from_ref(b), |ev| match ev {
                TapFrameEvent::Uncompressed(p) => got.push(p.to_vec()),
                other => panic!("unexpected event: {other:?}"),
            });
        }
        assert!(!tap.is_poisoned());
        assert_eq!(
            got,
            vec![b"first".to_vec(), Vec::new(), b"third-payload".to_vec()]
        );

        // All frames in a single chunk.
        let mut tap2 = GrpcFrameTap::new();
        let mut got2 = Vec::new();
        tap2.feed(&stream, |ev| match ev {
            TapFrameEvent::Uncompressed(p) => got2.push(p.to_vec()),
            other => panic!("unexpected event: {other:?}"),
        });
        assert_eq!(got2, got);
    }

    #[test]
    fn tap_skips_compressed_frame_accurately_and_resumes_next_frame() {
        let mut stream = Vec::new();
        stream.extend_from_slice(&frame(1, b"compressed-body-bytes"));
        stream.extend_from_slice(&frame(1, b""));
        stream.extend_from_slice(&frame(0, b"after-compressed"));

        let mut tap = GrpcFrameTap::new();
        let mut events = Vec::new();
        for chunk in stream.chunks(3) {
            tap.feed(chunk, |ev| match ev {
                TapFrameEvent::Uncompressed(p) => {
                    events.push(format!("ok:{}", std::str::from_utf8(p).unwrap()))
                }
                TapFrameEvent::SkippedCompressed { len } => events.push(format!("comp:{len}")),
                other => panic!("unexpected event: {other:?}"),
            });
        }
        assert!(!tap.is_poisoned());
        assert_eq!(events, vec!["comp:21", "comp:0", "ok:after-compressed"]);
    }

    #[test]
    fn tap_skips_oversized_frame_without_buffering_and_resumes_next_frame() {
        let oversized_len = MAX_TAP_FRAME_BYTES + 17;
        let mut header = [0u8; 5];
        header[0] = 0;
        header[1..5].copy_from_slice(&(oversized_len as u32).to_be_bytes());

        let mut tap = GrpcFrameTap::new();
        let mut events = Vec::new();
        tap.feed(&header, |ev| match ev {
            TapFrameEvent::SkippedOversized { len } => events.push(format!("big:{len}")),
            other => panic!("unexpected event: {other:?}"),
        });
        assert_eq!(events, vec![format!("big:{oversized_len}")]);

        // Feed the oversized payload in 1 MiB slices without allocating oversized_len bytes.
        let zero_block = vec![0u8; 1024 * 1024];
        let mut rem = oversized_len;
        while rem > 0 {
            let take = rem.min(zero_block.len());
            tap.feed(&zero_block[..take], |ev| {
                panic!("unexpected event while skipping oversized payload: {ev:?}");
            });
            rem -= take;
        }

        // Next valid frame immediately after the oversized frame parses cleanly.
        let next = frame(0, b"recovered");
        tap.feed(&next, |ev| match ev {
            TapFrameEvent::Uncompressed(p) => {
                events.push(format!("ok:{}", std::str::from_utf8(p).unwrap()));
            }
            other => panic!("unexpected event: {other:?}"),
        });
        assert!(!tap.is_poisoned());
        assert_eq!(
            events,
            vec![format!("big:{oversized_len}"), "ok:recovered".to_owned()]
        );
    }

    #[test]
    fn tap_poisons_permanently_on_malformed_compression_flag() {
        let mut stream = Vec::new();
        stream.extend_from_slice(&frame(0, b"before"));
        stream.extend_from_slice(&frame(2, b"corrupt"));
        stream.extend_from_slice(&frame(0, b"ignored-after"));

        let mut tap = GrpcFrameTap::new();
        let mut events = Vec::new();
        tap.feed(&stream, |ev| match ev {
            TapFrameEvent::Uncompressed(p) => {
                events.push(format!("ok:{}", std::str::from_utf8(p).unwrap()));
            }
            TapFrameEvent::MalformedCompressionFlag(flag) => events.push(format!("bad:{flag}")),
            other => panic!("unexpected event: {other:?}"),
        });
        assert!(tap.is_poisoned());
        assert_eq!(events, vec!["ok:before", "bad:2"]);

        // Subsequent chunks are completely ignored.
        tap.feed(&frame(0, b"still-ignored"), |ev| {
            panic!("poisoned tap emitted event: {ev:?}");
        });
        assert!(tap.is_poisoned());
    }

    #[test]
    fn tap_with_custom_cap_enforces_boundaries_and_mixed_chunk_splits() {
        let mut stream = Vec::new();
        stream.extend_from_slice(&frame(0, b"")); // 0 bytes (<= 8)
        stream.extend_from_slice(&frame(0, b"12345678")); // exact cap (8 == 8)
        stream.extend_from_slice(&frame(0, b"123456789")); // cap + 1 (9 > 8) -> skipped
        stream.extend_from_slice(&frame(1, b"comp")); // compressed -> skipped
        stream.extend_from_slice(&frame(0, b"ok")); // resumed after skip

        let expected = vec![
            "ok:".to_owned(),
            "ok:12345678".to_owned(),
            "big:9".to_owned(),
            "comp:4".to_owned(),
            "ok:ok".to_owned(),
        ];

        for chunk_size in [1usize, 2, 3, 5, 7, 13, stream.len()] {
            let mut tap = GrpcFrameTap::with_max_frame_bytes(8);
            assert_eq!(tap.max_frame_bytes(), 8);
            let mut events = Vec::new();
            for chunk in stream.chunks(chunk_size) {
                tap.feed(chunk, |ev| match ev {
                    TapFrameEvent::Uncompressed(p) => {
                        events.push(format!("ok:{}", std::str::from_utf8(p).unwrap()));
                    }
                    TapFrameEvent::SkippedCompressed { len } => {
                        events.push(format!("comp:{len}"));
                    }
                    TapFrameEvent::SkippedOversized { len } => {
                        events.push(format!("big:{len}"));
                    }
                    other => panic!("unexpected event for chunk_size={chunk_size}: {other:?}"),
                });
            }
            assert!(!tap.is_poisoned());
            assert_eq!(events, expected, "mismatch for chunk_size={chunk_size}");
        }

        // Zero cap still emits zero-length frames and skips any non-empty frame.
        let mut zero_tap = GrpcFrameTap::with_max_frame_bytes(0);
        let mut zero_stream = Vec::new();
        zero_stream.extend_from_slice(&frame(0, b""));
        zero_stream.extend_from_slice(&frame(0, b"x"));
        zero_stream.extend_from_slice(&frame(0, b""));
        let mut zero_events = Vec::new();
        zero_tap.feed(&zero_stream, |ev| match ev {
            TapFrameEvent::Uncompressed(p) => zero_events.push(format!("ok:{}", p.len())),
            TapFrameEvent::SkippedOversized { len } => zero_events.push(format!("big:{len}")),
            other => panic!("unexpected event: {other:?}"),
        });
        assert_eq!(zero_events, vec!["ok:0", "big:1", "ok:0"]);
    }

    #[test]
    fn tap_with_64mib_cap_buffers_17mib_frame_and_skips_u32_max_without_prealloc() {
        const CAP_64_MIB: usize = 64 * 1024 * 1024;
        const LEN_17_MIB: usize = 17 * 1024 * 1024;

        // Default 16 MiB tap skips 17 MiB while a 64 MiB tap buffers it cleanly.
        let mut hdr_17 = [0u8; 5];
        hdr_17[0] = 0;
        hdr_17[1..5].copy_from_slice(&(LEN_17_MIB as u32).to_be_bytes());

        let mut default_tap = GrpcFrameTap::new();
        assert_eq!(default_tap.max_frame_bytes(), MAX_TAP_FRAME_BYTES);
        let mut default_skipped = None;
        default_tap.feed(&hdr_17, |ev| {
            if let TapFrameEvent::SkippedOversized { len } = ev {
                default_skipped = Some(len);
            }
        });
        assert_eq!(default_skipped, Some(LEN_17_MIB));

        let mut tap64 = GrpcFrameTap::with_max_frame_bytes(CAP_64_MIB);
        assert_eq!(tap64.max_frame_bytes(), CAP_64_MIB);
        let mut received_len = None;
        let mut received_edge_bytes = None;
        tap64.feed(&hdr_17, |ev| panic!("header alone should not emit: {ev:?}"));
        let block = vec![0x5Au8; 1024 * 1024];
        for i in 0..17 {
            let chunk = if i == 0 {
                let mut first = block.clone();
                first[0] = 0xAA;
                first
            } else if i == 16 {
                let mut last = block.clone();
                *last.last_mut().unwrap() = 0xBB;
                last
            } else {
                block.clone()
            };
            tap64.feed(&chunk, |ev| match ev {
                TapFrameEvent::Uncompressed(p) => {
                    received_len = Some(p.len());
                    received_edge_bytes = Some((p[0], *p.last().unwrap()));
                }
                other => panic!("unexpected event: {other:?}"),
            });
        }
        assert_eq!(received_len, Some(LEN_17_MIB));
        assert_eq!(received_edge_bytes, Some((0xAA, 0xBB)));

        // Top-of-u32 frame header is skipped cleanly without allocating.
        let mut hdr_max = [0u8; 5];
        hdr_max[0] = 0;
        hdr_max[1..5].copy_from_slice(&u32::MAX.to_be_bytes());
        let mut skipped_max = None;
        tap64.feed(&hdr_max, |ev| {
            if let TapFrameEvent::SkippedOversized { len } = ev {
                skipped_max = Some(len);
            }
        });
        assert_eq!(skipped_max, Some(u32::MAX as usize));
        assert!(!tap64.is_poisoned());
    }
}
