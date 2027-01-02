//! Zero-allocation proto3 wire-field visitor and verified `flare.continuations.v1`
//! message extractors.

use serde::{Deserialize, Serialize};

use crate::grpc::ContinuationRpc;

/// Maximum accepted length of a continuation identifier.
pub const MAX_CONTINUATION_ID_LEN: usize = 256;

/// Return `true` when `id` is a non-empty ASCII-graphic continuation identifier
/// within `MAX_CONTINUATION_ID_LEN`.
pub fn is_valid_continuation_id(id: &str) -> bool {
    !id.is_empty()
        && id.len() <= MAX_CONTINUATION_ID_LEN
        && id.bytes().all(|b| b.is_ascii_graphic())
}

/// Decoded proto3 wire-format field value borrowed from a message slice.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WireField<'a> {
    /// Wire type 0 (base-128 varint).
    Varint(u64),
    /// Wire type 1 (little-endian 64-bit fixed value).
    Fixed64([u8; 8]),
    /// Wire type 2 (length-delimited bytes, string, or embedded message).
    Len(&'a [u8]),
    /// Wire type 5 (little-endian 32-bit fixed value).
    Fixed32([u8; 4]),
}

/// Decode an unsigned base-128 protobuf varint (at most 10 bytes) starting at `*pos`.
///
/// Advances `*pos` past the varint on success. Returns `None` without advancing `*pos`
/// on truncated input or an overflowing 10th byte (`> 1`).
pub fn read_varint(buf: &[u8], pos: &mut usize) -> Option<u64> {
    let mut idx = *pos;
    let mut val = 0u64;
    for shift in 0..10u32 {
        let byte = *buf.get(idx)?;
        idx += 1;
        // On the 10th byte only bit 0 is valid for a 64-bit unsigned varint.
        if shift == 9 && byte > 1 {
            return None;
        }
        val |= u64::from(byte & 0x7f) << (shift * 7);
        if (byte & 0x80) == 0 {
            *pos = idx;
            return Some(val);
        }
    }
    None
}

/// Maximum valid protobuf field number (`2^29 - 1`).
const MAX_PROTO_FIELD_NUMBER: u32 = (1u32 << 29) - 1;

/// Visit every proto3 wire field in `msg` in wire order.
///
/// Handles wire types 0 (varint), 1 (fixed64), 2 (length-delimited), and 5 (fixed32).
/// Rejects field number `0`, field numbers exceeding `2^29 - 1`, tags exceeding 5 varint
/// bytes or `u32::MAX`, deprecated/unknown wire types (`3`, `4`, `6`, `7`), and any
/// truncated varint or payload by returning `false`.
pub fn visit_wire_fields<'a, F>(msg: &'a [u8], mut visitor: F) -> bool
where
    F: FnMut(u32, WireField<'a>),
{
    let mut pos = 0usize;
    while pos < msg.len() {
        let tag_start = pos;
        let Some(key) = read_varint(msg, &mut pos) else {
            return false;
        };
        if pos - tag_start > 5 || key > u64::from(u32::MAX) {
            return false;
        }
        let field_num = (key >> 3) as u32;
        let wire_type = (key & 0x07) as u8;
        if field_num == 0 || field_num > MAX_PROTO_FIELD_NUMBER {
            return false;
        }
        match wire_type {
            0 => {
                let Some(val) = read_varint(msg, &mut pos) else {
                    return false;
                };
                visitor(field_num, WireField::Varint(val));
            }
            1 => {
                let Some(end) = pos.checked_add(8) else {
                    return false;
                };
                if end > msg.len() {
                    return false;
                }
                let mut fixed = [0u8; 8];
                fixed.copy_from_slice(&msg[pos..end]);
                pos = end;
                visitor(field_num, WireField::Fixed64(fixed));
            }
            2 => {
                let Some(len_u64) = read_varint(msg, &mut pos) else {
                    return false;
                };
                let Ok(len) = usize::try_from(len_u64) else {
                    return false;
                };
                let Some(end) = pos.checked_add(len) else {
                    return false;
                };
                if end > msg.len() {
                    return false;
                }
                let slice = &msg[pos..end];
                pos = end;
                visitor(field_num, WireField::Len(slice));
            }
            5 => {
                let Some(end) = pos.checked_add(4) else {
                    return false;
                };
                if end > msg.len() {
                    return false;
                }
                let mut fixed = [0u8; 4];
                fixed.copy_from_slice(&msg[pos..end]);
                pos = end;
                visitor(field_num, WireField::Fixed32(fixed));
            }
            _ => return false,
        }
    }
    true
}

/// `flare.continuations.v1.ContinuationInfo` (upstream `helios/proto/continuations.proto`).
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ContinuationInfo {
    /// Field 1 (`string continuation_id`).
    pub continuation_id: String,
    /// Field 2 (`string parent_continuation_id`).
    pub parent_continuation_id: String,
    /// Field 3 (`uint64 consumed_tokens`).
    pub consumed_tokens: u64,
    /// Field 4 (`uint32 message_count`).
    pub message_count: u64,
    /// Field 5 (`uint64 created_unix_ms`).
    pub created_unix_ms: u64,
    /// Field 6 (`string model_id`).
    pub model_id: String,
}

/// `flare.continuations.v1.AppendResponse` (upstream `helios/proto/continuations.proto`).
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct AppendResponse {
    /// Field 1 (`ContinuationInfo continuation`).
    pub continuation: Option<ContinuationInfo>,
    /// Field 2 (`uint64 prompt_tokens`).
    pub prompt_tokens: u64,
    /// Field 3 (`uint64 reused_tokens`).
    pub reused_tokens: u64,
    /// Field 4 (`uint64 elapsed_ms`).
    pub elapsed_ms: u64,
}

/// `flare.continuations.v1.TurnCompleted` (upstream `helios/proto/continuations.proto`).
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TurnCompleted {
    /// Field 1 (`ContinuationInfo continuation`).
    pub continuation: Option<ContinuationInfo>,
    /// Field 2 (`string finish_reason`).
    pub finish_reason: String,
    /// Field 3 (`uint64 prompt_tokens`).
    pub prompt_tokens: u64,
    /// Field 4 (`uint64 reused_tokens`).
    pub reused_tokens: u64,
    /// Field 5 (`uint64 output_tokens`).
    pub output_tokens: u64,
    /// Field 6 (`uint64 ttft_ms`).
    pub ttft_ms: u64,
    /// Field 7 (`uint64 elapsed_ms`).
    pub elapsed_ms: u64,
}

/// Discriminated `oneof event` payload of `flare.continuations.v1.SessionServerEvent`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum SessionServerEventKind {
    /// Field 2 (`started`).
    Started,
    /// Field 3 (`text_delta`).
    TextDelta,
    /// Field 4 (`reasoning_delta`).
    ReasoningDelta,
    /// Field 5 (`tool_call_delta`).
    ToolCallDelta,
    /// Field 6 (`TurnCompleted completed`).
    Completed(TurnCompleted),
    /// Field 7 (`error`, with optional extracted code or message).
    Error(Option<String>),
    /// Event carrying no recognized `oneof event` field.
    Unknown,
}

fn merge_continuation_info(msg: &[u8], out: &mut ContinuationInfo) -> bool {
    let mut valid = true;
    let ok = visit_wire_fields(msg, |field_num, field| match (field_num, field) {
        (1, WireField::Len(bytes)) => match std::str::from_utf8(bytes) {
            Ok(s) => out.continuation_id = s.to_owned(),
            Err(_) => valid = false,
        },
        (2, WireField::Len(bytes)) => match std::str::from_utf8(bytes) {
            Ok(s) => out.parent_continuation_id = s.to_owned(),
            Err(_) => valid = false,
        },
        (3, WireField::Varint(v)) => out.consumed_tokens = v,
        (4, WireField::Varint(v)) => out.message_count = v,
        (5, WireField::Varint(v)) => out.created_unix_ms = v,
        (6, WireField::Len(bytes)) => match std::str::from_utf8(bytes) {
            Ok(s) => out.model_id = s.to_owned(),
            Err(_) => valid = false,
        },
        _ => {}
    });
    ok && valid
}

fn merge_turn_completed(msg: &[u8], out: &mut TurnCompleted) -> bool {
    let mut valid = true;
    let ok = visit_wire_fields(msg, |field_num, field| match (field_num, field) {
        (1, WireField::Len(sub)) => {
            let info = out
                .continuation
                .get_or_insert_with(ContinuationInfo::default);
            if !merge_continuation_info(sub, info) {
                valid = false;
            }
        }
        (2, WireField::Len(bytes)) => match std::str::from_utf8(bytes) {
            Ok(s) => out.finish_reason = s.to_owned(),
            Err(_) => valid = false,
        },
        (3, WireField::Varint(v)) => out.prompt_tokens = v,
        (4, WireField::Varint(v)) => out.reused_tokens = v,
        (5, WireField::Varint(v)) => out.output_tokens = v,
        (6, WireField::Varint(v)) => out.ttft_ms = v,
        (7, WireField::Varint(v)) => out.elapsed_ms = v,
        _ => {}
    });
    ok && valid
}

/// Parse `ContinuationInfo` with strict truncation rollback.
pub fn parse_continuation_info(msg: &[u8]) -> Option<ContinuationInfo> {
    let mut out = ContinuationInfo::default();
    merge_continuation_info(msg, &mut out).then_some(out)
}

/// Parse `AppendResponse` with strict truncation rollback across outer and nested messages.
pub fn parse_append_response(msg: &[u8]) -> Option<AppendResponse> {
    let mut out = AppendResponse::default();
    let mut valid = true;
    let ok = visit_wire_fields(msg, |field_num, field| match (field_num, field) {
        (1, WireField::Len(sub)) => {
            let info = out
                .continuation
                .get_or_insert_with(ContinuationInfo::default);
            if !merge_continuation_info(sub, info) {
                valid = false;
            }
        }
        (2, WireField::Varint(v)) => out.prompt_tokens = v,
        (3, WireField::Varint(v)) => out.reused_tokens = v,
        (4, WireField::Varint(v)) => out.elapsed_ms = v,
        _ => {}
    });
    (ok && valid).then_some(out)
}

fn parse_session_error_detail(sub: &[u8]) -> Option<String> {
    if sub.is_empty() {
        return None;
    }
    let mut field1: Option<String> = None;
    let mut field2: Option<String> = None;
    let valid_proto = visit_wire_fields(sub, |num, field| match (num, field) {
        (1, WireField::Len(bytes)) => {
            if let Ok(s) = std::str::from_utf8(bytes) {
                let trimmed = s.trim();
                field1 = (!trimmed.is_empty()).then(|| trimmed.to_owned());
            }
        }
        (2, WireField::Len(bytes)) => {
            if let Ok(s) = std::str::from_utf8(bytes) {
                let trimmed = s.trim();
                field2 = (!trimmed.is_empty()).then(|| trimmed.to_owned());
            }
        }
        _ => {}
    });
    if valid_proto {
        match (field1, field2) {
            (Some(code), Some(msg)) => {
                if code == msg {
                    return Some(code);
                }
                return Some(format!("{code}: {msg}"));
            }
            (Some(code), None) => return Some(code),
            (None, Some(msg)) => return Some(msg),
            (None, None) => {}
        }
    }
    std::str::from_utf8(sub)
        .ok()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
}

/// Return `true` when `msg` is a well-formed `SessionClientEvent` carrying field `1`
/// (`StartTurn`) whose nested wire format is also valid.
pub fn is_session_start_turn(msg: &[u8]) -> bool {
    let mut saw_start = false;
    let mut valid = true;
    let ok = visit_wire_fields(msg, |field_num, field| {
        if field_num == 1
            && let WireField::Len(sub) = field
        {
            if visit_wire_fields(sub, |_, _| {}) {
                saw_start = true;
            } else {
                valid = false;
            }
        }
    });
    ok && valid && saw_start
}

/// Parse the `oneof event` discriminator of `SessionServerEvent` with strict outer and
/// nested truncation rollback. Returns `None` on malformed or truncated wire data.
pub fn parse_session_server_event_kind(msg: &[u8]) -> Option<SessionServerEventKind> {
    let mut kind = SessionServerEventKind::Unknown;
    let mut valid = true;
    let ok = visit_wire_fields(msg, |field_num, field| match (field_num, field) {
        (2, WireField::Len(_)) => kind = SessionServerEventKind::Started,
        (3, WireField::Len(_)) => kind = SessionServerEventKind::TextDelta,
        (4, WireField::Len(_)) => kind = SessionServerEventKind::ReasoningDelta,
        (5, WireField::Len(_)) => kind = SessionServerEventKind::ToolCallDelta,
        (6, WireField::Len(sub)) => {
            let mut tc = TurnCompleted::default();
            if merge_turn_completed(sub, &mut tc) {
                kind = SessionServerEventKind::Completed(tc);
            } else {
                valid = false;
            }
        }
        (7, WireField::Len(sub)) => {
            kind = SessionServerEventKind::Error(parse_session_error_detail(sub));
        }
        _ => {}
    });
    (ok && valid).then_some(kind)
}

/// Typed result of inspecting the routing continuation identifier in a request message.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ContinuationIdPeek {
    /// A valid non-empty continuation identifier is present.
    Present(String),
    /// The message is structurally valid and carries no continuation identifier (or an empty one).
    AbsentOrEmpty,
    /// The continuation identifier failed UTF-8 decoding or [`is_valid_continuation_id`].
    InvalidId,
    /// Outer or nested protobuf wire framing is malformed, or a required outer message is missing.
    MalformedWire,
}

fn classify_direct_continuation_id(msg: &[u8]) -> ContinuationIdPeek {
    let mut last_slice: Option<&[u8]> = None;
    let mut any_invalid_utf8 = false;
    let ok = visit_wire_fields(msg, |field_num, field| {
        if field_num == 1
            && let WireField::Len(slice) = field
        {
            if std::str::from_utf8(slice).is_err() {
                any_invalid_utf8 = true;
            }
            last_slice = Some(slice);
        }
    });
    if !ok {
        return ContinuationIdPeek::MalformedWire;
    }
    if any_invalid_utf8 {
        return ContinuationIdPeek::InvalidId;
    }
    match last_slice {
        None | Some(b"") => ContinuationIdPeek::AbsentOrEmpty,
        Some(slice) => match std::str::from_utf8(slice) {
            Ok(s) if is_valid_continuation_id(s) => ContinuationIdPeek::Present(s.to_owned()),
            _ => ContinuationIdPeek::InvalidId,
        },
    }
}

fn classify_nested_continuation_id(
    msg: &[u8],
    outer_field: u32,
    require_outer_field: bool,
    clear_on_field: Option<u32>,
) -> ContinuationIdPeek {
    let mut has_outer = false;
    let mut nested_malformed = false;
    let mut any_invalid_utf8 = false;
    let mut last_id: Option<&[u8]> = None;

    let ok = visit_wire_fields(msg, |field_num, field| {
        if field_num == outer_field
            && let WireField::Len(sub) = field
        {
            has_outer = true;
            if !visit_wire_fields(sub, |inner_num, inner_field| {
                if inner_num == 1
                    && let WireField::Len(slice) = inner_field
                {
                    if std::str::from_utf8(slice).is_err() {
                        any_invalid_utf8 = true;
                    }
                    last_id = Some(slice);
                }
            }) {
                nested_malformed = true;
            }
        } else if clear_on_field == Some(field_num) && matches!(field, WireField::Len(_)) {
            has_outer = false;
            last_id = None;
        }
    });

    if !ok || nested_malformed {
        return ContinuationIdPeek::MalformedWire;
    }
    if require_outer_field && !has_outer {
        return ContinuationIdPeek::MalformedWire;
    }
    if !has_outer {
        return ContinuationIdPeek::AbsentOrEmpty;
    }
    if any_invalid_utf8 {
        return ContinuationIdPeek::InvalidId;
    }
    match last_id {
        None | Some(b"") => ContinuationIdPeek::AbsentOrEmpty,
        Some(slice) => match std::str::from_utf8(slice) {
            Ok(s) if is_valid_continuation_id(s) => ContinuationIdPeek::Present(s.to_owned()),
            _ => ContinuationIdPeek::InvalidId,
        },
    }
}

/// Parsed continuation identity and model metadata from a direct
/// `ContinuationInfo` response (`CreateContinuation` and `GetContinuation`).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ContinuationResponseMeta {
    pub id: Option<String>,
    pub model_id: Option<String>,
}

/// Parse continuation identity (`id`) and `model_id` from a direct
/// `ContinuationInfo` message (`CreateContinuation` and `GetContinuation`
/// responses).
///
/// Applies proto3 last-wins semantics (including explicit empty strings), ignores
/// other valid wire fields, and returns `None` on malformed, truncated, or
/// invalid-UTF-8 wire bytes.
pub fn parse_continuation_response(msg: &[u8]) -> Option<ContinuationResponseMeta> {
    let info = parse_continuation_info(msg)?;
    Some(ContinuationResponseMeta {
        id: is_valid_continuation_id(&info.continuation_id).then_some(info.continuation_id),
        model_id: (!info.model_id.is_empty()).then_some(info.model_id),
    })
}

/// Peek direct field `1` (`continuation_id`) from `GetContinuationRequest`,
/// `DeleteContinuationRequest`, or `ContinuationInfo`.
pub fn peek_continuation_id(msg: &[u8]) -> Option<String> {
    match classify_direct_continuation_id(msg) {
        ContinuationIdPeek::Present(id) => Some(id),
        _ => None,
    }
}

/// Peek `continuation_id` from a `CreateContinuation` response (`ContinuationInfo` field `1`).
pub fn peek_create_response_id(msg: &[u8]) -> Option<String> {
    parse_continuation_response(msg)?.id
}

/// Peek `AppendRequest` field `1` (`AppendHeader`) -> field `1` (`parent_continuation_id`).
pub fn peek_append_parent_id(msg: &[u8]) -> Option<String> {
    peek_request_continuation_id(ContinuationRpc::Append, msg)
}

/// Peek `AppendResponse` field `1` (`ContinuationInfo`) -> field `1` (`continuation_id`).
pub fn peek_append_response_id(msg: &[u8]) -> Option<String> {
    let resp = parse_append_response(msg)?;
    let id = resp.continuation?.continuation_id;
    is_valid_continuation_id(&id).then_some(id)
}

/// Peek `SessionClientEvent` field `1` (`StartTurn`) -> field `1` (`parent_continuation_id`).
/// Returns `None` when `parent_continuation_id` is absent or empty (root turn).
pub fn peek_session_start_parent_id(msg: &[u8]) -> Option<String> {
    peek_request_continuation_id(ContinuationRpc::Session, msg)
}

/// Peek `SessionServerEvent` field `6` (`TurnCompleted`) -> field `1` (`ContinuationInfo`) ->
/// field `1` (`continuation_id`).
pub fn peek_session_turn_completed_id(msg: &[u8]) -> Option<String> {
    let SessionServerEventKind::Completed(completed) = parse_session_server_event_kind(msg)? else {
        return None;
    };
    let id = completed.continuation?.continuation_id;
    is_valid_continuation_id(&id).then_some(id)
}

/// Classify the routing continuation identifier in an uncompressed request message for `rpc`.
///
/// Distinguishes valid present IDs, structurally valid absent/empty IDs (such as root
/// `Append` / `Session` turns or unpinned RPCs), invalid IDs (non-UTF-8 or failing
/// [`is_valid_continuation_id`]), and malformed protobuf framing (including an initial
/// `AppendRequest` missing field `1` `AppendHeader` or carrying only `AppendChunk`).
pub fn classify_request_continuation_id(rpc: ContinuationRpc, msg: &[u8]) -> ContinuationIdPeek {
    match rpc {
        ContinuationRpc::GetCapabilities | ContinuationRpc::CreateContinuation => {
            if visit_wire_fields(msg, |_, _| {}) {
                ContinuationIdPeek::AbsentOrEmpty
            } else {
                ContinuationIdPeek::MalformedWire
            }
        }
        ContinuationRpc::GetContinuation | ContinuationRpc::DeleteContinuation => {
            classify_direct_continuation_id(msg)
        }
        ContinuationRpc::Append => classify_nested_continuation_id(msg, 1, true, Some(2)),
        ContinuationRpc::Session => classify_nested_continuation_id(msg, 1, false, None),
    }
}

/// Peek the routing continuation identifier from an uncompressed request message for `rpc`.
pub fn peek_request_continuation_id(rpc: ContinuationRpc, msg: &[u8]) -> Option<String> {
    match classify_request_continuation_id(rpc, msg) {
        ContinuationIdPeek::Present(id) => Some(id),
        ContinuationIdPeek::AbsentOrEmpty
        | ContinuationIdPeek::InvalidId
        | ContinuationIdPeek::MalformedWire => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn encode_varint(mut v: u64, out: &mut Vec<u8>) {
        loop {
            let mut byte = (v & 0x7f) as u8;
            v >>= 7;
            if v != 0 {
                byte |= 0x80;
            }
            out.push(byte);
            if v == 0 {
                break;
            }
        }
    }

    fn encode_varint_field(field_num: u32, val: u64, out: &mut Vec<u8>) {
        encode_varint(u64::from(field_num) << 3, out);
        encode_varint(val, out);
    }

    fn encode_fixed64_field(field_num: u32, val: u64, out: &mut Vec<u8>) {
        encode_varint((u64::from(field_num) << 3) | 1, out);
        out.extend_from_slice(&val.to_le_bytes());
    }

    fn encode_len_field(field_num: u32, payload: &[u8], out: &mut Vec<u8>) {
        encode_varint((u64::from(field_num) << 3) | 2, out);
        encode_varint(payload.len() as u64, out);
        out.extend_from_slice(payload);
    }

    fn encode_fixed32_field(field_num: u32, val: u32, out: &mut Vec<u8>) {
        encode_varint((u64::from(field_num) << 3) | 5, out);
        out.extend_from_slice(&val.to_le_bytes());
    }

    fn build_full_continuation_info() -> Vec<u8> {
        let mut out = Vec::new();
        encode_len_field(1, b"cont_child_1", &mut out);
        encode_len_field(2, b"cont_parent_0", &mut out);
        encode_varint_field(3, 4096, &mut out);
        encode_varint_field(4, 12, &mut out);
        encode_varint_field(5, 1_760_000_000_123, &mut out);
        encode_len_field(6, b"qwen3-coder-30b", &mut out);
        out
    }

    #[test]
    fn wire_visitor_decodes_all_four_wire_types_and_rejects_malformed() {
        let mut msg = Vec::new();
        encode_varint_field(1, 0x1234_5678, &mut msg);
        encode_fixed64_field(2, 0x0102_0304_0506_0708, &mut msg);
        encode_len_field(3, b"payload", &mut msg);
        encode_fixed32_field(4, 0xdead_beef, &mut msg);

        let mut seen = Vec::new();
        let ok = visit_wire_fields(&msg, |num, field| {
            seen.push((
                num,
                match field {
                    WireField::Varint(v) => format!("v:{v}"),
                    WireField::Fixed64(b) => format!("f64:{:016x}", u64::from_le_bytes(b)),
                    WireField::Len(s) => format!("len:{}", std::str::from_utf8(s).unwrap()),
                    WireField::Fixed32(b) => format!("f32:{:08x}", u32::from_le_bytes(b)),
                },
            ));
        });
        assert!(ok);
        assert_eq!(
            seen,
            vec![
                (1, format!("v:{}", 0x1234_5678u64)),
                (2, "f64:0102030405060708".to_owned()),
                (3, "len:payload".to_owned()),
                (4, "f32:deadbeef".to_owned()),
            ]
        );

        // Field number 0 is invalid in protobuf.
        assert!(!visit_wire_fields(&[0x00, 0x01], |_, _| {}));
        // Maximum legal field number (2^29 - 1) is accepted; 2^29 and 6-byte tags are rejected.
        let mut max_field_msg = Vec::new();
        encode_varint_field(MAX_PROTO_FIELD_NUMBER, 7, &mut max_field_msg);
        let mut saw_max = None;
        assert!(visit_wire_fields(&max_field_msg, |num, field| {
            saw_max = Some((num, field));
        }));
        assert_eq!(
            saw_max,
            Some((MAX_PROTO_FIELD_NUMBER, WireField::Varint(7)))
        );

        let mut overflow_field_msg = Vec::new();
        encode_varint((1u64 << 29) << 3, &mut overflow_field_msg);
        encode_varint(1, &mut overflow_field_msg);
        assert!(!visit_wire_fields(&overflow_field_msg, |_, _| {}));

        // Non-canonical 6-byte varint encoding of tag `0x08` (field 1, wire type 0) is rejected.
        let overlong_tag = [0x88, 0x80, 0x80, 0x80, 0x80, 0x00, 0x01];
        assert!(!visit_wire_fields(&overlong_tag, |_, _| {}));

        // Deprecated/invalid wire types 3, 4, 6, 7.
        for wt in [3u8, 4, 6, 7] {
            let tag = (1u8 << 3) | wt;
            assert!(!visit_wire_fields(&[tag, 0x00], |_, _| {}));
        }
        // Truncated varint, fixed64, fixed32, and len payload.
        assert!(!visit_wire_fields(&[0x08, 0x80], |_, _| {}));
        assert!(!visit_wire_fields(&[0x09, 1, 2, 3], |_, _| {}));
        assert!(!visit_wire_fields(&[0x0d, 1, 2], |_, _| {}));
        assert!(!visit_wire_fields(&[0x0a, 5, b'a', b'b'], |_, _| {}));
        // Oversized 10-byte varint with invalid high bits (> 1 on 10th byte).
        let mut bad_10th = vec![0x80; 9];
        bad_10th.push(0x02);
        let mut pos = 0;
        assert_eq!(read_varint(&bad_10th, &mut pos), None);
        assert_eq!(pos, 0);
        // Valid u64::MAX varint (10 bytes, 10th byte == 0x01).
        let mut max_v = Vec::new();
        encode_varint(u64::MAX, &mut max_v);
        assert_eq!(read_varint(&max_v, &mut pos), Some(u64::MAX));
        assert_eq!(pos, max_v.len());
    }

    #[test]
    fn parses_continuation_info_and_rolls_back_on_truncation() {
        let mut msg = build_full_continuation_info();
        // Add unknown future fields across all 4 wire types.
        encode_varint_field(99, 777, &mut msg);
        encode_fixed64_field(98, 42, &mut msg);
        encode_len_field(97, b"future", &mut msg);
        encode_fixed32_field(96, 9, &mut msg);

        let info = parse_continuation_info(&msg).expect("valid ContinuationInfo");
        assert_eq!(
            info,
            ContinuationInfo {
                continuation_id: "cont_child_1".to_owned(),
                parent_continuation_id: "cont_parent_0".to_owned(),
                consumed_tokens: 4096,
                message_count: 12,
                created_unix_ms: 1_760_000_000_123,
                model_id: "qwen3-coder-30b".to_owned(),
            }
        );

        // Truncating any trailing byte after valid fields must fail closed.
        let mut truncated = build_full_continuation_info();
        truncated.extend_from_slice(&[0x32, 0x0a, b'a', b'b']); // truncated field 6
        assert_eq!(parse_continuation_info(&truncated), None);
    }

    #[test]
    fn parses_append_response_and_rolls_back_on_outer_or_nested_truncation() {
        let info_bytes = build_full_continuation_info();
        let mut msg = Vec::new();
        encode_len_field(1, &info_bytes, &mut msg);
        encode_varint_field(2, 1200, &mut msg);
        encode_varint_field(3, 950, &mut msg);
        encode_varint_field(4, 88, &mut msg);

        let resp = parse_append_response(&msg).expect("valid AppendResponse");
        assert_eq!(resp.prompt_tokens, 1200);
        assert_eq!(resp.reused_tokens, 950);
        assert_eq!(resp.elapsed_ms, 88);
        assert_eq!(
            resp.continuation.as_ref().unwrap().continuation_id,
            "cont_child_1"
        );
        assert_eq!(
            peek_append_response_id(&msg).as_deref(),
            Some("cont_child_1")
        );

        // Truncated outer message (dangling varint on field 4).
        let mut outer_trunc = msg.clone();
        outer_trunc.extend_from_slice(&[0x20, 0x80]);
        assert_eq!(parse_append_response(&outer_trunc), None);
        assert_eq!(peek_append_response_id(&outer_trunc), None);

        // Truncated nested ContinuationInfo inside valid outer length prefix.
        let mut bad_info = info_bytes.clone();
        bad_info.truncate(bad_info.len() - 3);
        let mut nested_trunc = Vec::new();
        encode_len_field(1, &bad_info, &mut nested_trunc);
        encode_varint_field(2, 1200, &mut nested_trunc);
        assert_eq!(parse_append_response(&nested_trunc), None);
        assert_eq!(peek_append_response_id(&nested_trunc), None);
    }

    #[test]
    fn parses_session_server_event_turn_completed_and_rolls_back_on_nested_truncation() {
        let info_bytes = build_full_continuation_info();
        let mut tc = Vec::new();
        encode_len_field(1, &info_bytes, &mut tc);
        encode_len_field(2, b"stop", &mut tc);
        encode_varint_field(3, 2048, &mut tc);
        encode_varint_field(4, 1800, &mut tc);
        encode_varint_field(5, 320, &mut tc);
        encode_varint_field(6, 45, &mut tc);
        encode_varint_field(7, 910, &mut tc);

        let mut event = Vec::new();
        encode_varint_field(1, 42, &mut event);
        encode_len_field(6, &tc, &mut event);

        let completed = match parse_session_server_event_kind(&event) {
            Some(SessionServerEventKind::Completed(c)) => c,
            other => panic!("expected Completed event, got {other:?}"),
        };
        assert_eq!(completed.finish_reason, "stop");
        assert_eq!(completed.prompt_tokens, 2048);
        assert_eq!(completed.reused_tokens, 1800);
        assert_eq!(completed.output_tokens, 320);
        assert_eq!(completed.ttft_ms, 45);
        assert_eq!(completed.elapsed_ms, 910);
        assert_eq!(
            completed.continuation.as_ref().unwrap().model_id,
            "qwen3-coder-30b"
        );
        assert_eq!(
            peek_session_turn_completed_id(&event).as_deref(),
            Some("cont_child_1")
        );

        // Non-completed SessionServerEvent (e.g. text_delta on field 3) yields TextDelta and no completed ID.
        let mut delta_event = Vec::new();
        encode_varint_field(1, 7, &mut delta_event);
        encode_len_field(3, b"hello", &mut delta_event);
        assert_eq!(
            parse_session_server_event_kind(&delta_event),
            Some(SessionServerEventKind::TextDelta)
        );
        assert_eq!(peek_session_turn_completed_id(&delta_event), None);

        // Truncated nested TurnCompleted inside valid outer SessionServerEvent fails closed.
        let mut bad_tc = tc.clone();
        bad_tc.extend_from_slice(&[0x38, 0x80]); // truncated varint on field 7
        let mut bad_event = Vec::new();
        encode_varint_field(1, 42, &mut bad_event);
        encode_len_field(6, &bad_tc, &mut bad_event);
        assert_eq!(parse_session_server_event_kind(&bad_event), None);
        assert_eq!(peek_session_turn_completed_id(&bad_event), None);

        // Truncated deeply nested ContinuationInfo inside TurnCompleted fails closed.
        let mut bad_info = info_bytes.clone();
        bad_info.truncate(bad_info.len() - 2);
        let mut tc_bad_info = Vec::new();
        encode_len_field(1, &bad_info, &mut tc_bad_info);
        encode_len_field(2, b"stop", &mut tc_bad_info);
        let mut deep_bad_event = Vec::new();
        encode_varint_field(1, 42, &mut deep_bad_event);
        encode_len_field(6, &tc_bad_info, &mut deep_bad_event);
        assert_eq!(parse_session_server_event_kind(&deep_bad_event), None);
        assert_eq!(peek_session_turn_completed_id(&deep_bad_event), None);
    }

    #[test]
    fn request_and_create_response_id_peekers_cover_all_rpcs() {
        // Direct ContinuationInfo (CreateContinuation response & Get/Delete requests).
        let direct = build_full_continuation_info();
        assert_eq!(
            peek_create_response_id(&direct).as_deref(),
            Some("cont_child_1")
        );
        assert_eq!(
            peek_request_continuation_id(ContinuationRpc::GetContinuation, &direct).as_deref(),
            Some("cont_child_1")
        );
        assert_eq!(
            peek_request_continuation_id(ContinuationRpc::DeleteContinuation, &direct).as_deref(),
            Some("cont_child_1")
        );
        assert_eq!(
            peek_request_continuation_id(ContinuationRpc::GetCapabilities, &direct),
            None
        );
        assert_eq!(
            peek_request_continuation_id(ContinuationRpc::CreateContinuation, &direct),
            None
        );

        // AppendRequest (field 1 AppendHeader -> field 1 parent_continuation_id).
        let mut header = Vec::new();
        encode_len_field(1, b"cont_parent_9", &mut header);
        let mut append_req = Vec::new();
        encode_len_field(1, &header, &mut append_req);
        assert_eq!(
            peek_request_continuation_id(ContinuationRpc::Append, &append_req).as_deref(),
            Some("cont_parent_9")
        );

        // SessionClientEvent (field 1 StartTurn -> field 1 parent_continuation_id).
        let mut start = Vec::new();
        encode_len_field(1, b"cont_sess_5", &mut start);
        let mut sess_req = Vec::new();
        encode_len_field(1, &start, &mut sess_req);
        assert_eq!(
            peek_request_continuation_id(ContinuationRpc::Session, &sess_req).as_deref(),
            Some("cont_sess_5")
        );

        // Root turn with empty parent_continuation_id returns None.
        let mut root_start = Vec::new();
        encode_len_field(2, b"prompt", &mut root_start);
        let mut root_sess = Vec::new();
        encode_len_field(1, &root_start, &mut root_sess);
        assert_eq!(
            peek_request_continuation_id(ContinuationRpc::Session, &root_sess),
            None
        );

        // Truncated nested AppendHeader returns None.
        let mut bad_header = header.clone();
        bad_header.push(0x80);
        let mut bad_append = Vec::new();
        encode_len_field(1, &bad_header, &mut bad_append);
        assert_eq!(peek_append_parent_id(&bad_append), None);

        // Truncated direct CreateContinuation response returns None.
        let mut bad_direct = direct.clone();
        bad_direct.truncate(bad_direct.len() - 2);
        assert_eq!(peek_create_response_id(&bad_direct), None);

        // TurnCompleted with invalid UTF-8 finish_reason fails closed.
        let mut bad_utf8_tc = Vec::new();
        encode_len_field(1, &direct, &mut bad_utf8_tc);
        encode_len_field(2, &[0xff, 0xfe], &mut bad_utf8_tc);
        let mut bad_utf8_event = Vec::new();
        encode_len_field(6, &bad_utf8_tc, &mut bad_utf8_event);
        assert_eq!(parse_session_server_event_kind(&bad_utf8_event), None);

        // Valid TurnCompleted round-trips through serde_json cleanly.
        let mut good_tc = Vec::new();
        encode_len_field(1, &direct, &mut good_tc);
        encode_len_field(2, b"length", &mut good_tc);
        encode_varint_field(3, 500, &mut good_tc);
        let mut good_event = Vec::new();
        encode_len_field(6, &good_tc, &mut good_event);
        let tc = match parse_session_server_event_kind(&good_event) {
            Some(SessionServerEventKind::Completed(tc)) => tc,
            other => panic!("expected Completed, got {other:?}"),
        };
        let json = serde_json::to_string(&tc).expect("serialize TurnCompleted");
        let decoded: TurnCompleted =
            serde_json::from_str(&json).expect("deserialize TurnCompleted");
        assert_eq!(decoded, tc);
    }

    #[test]
    fn detects_session_start_turn_and_rejects_truncation() {
        let mut start = Vec::new();
        encode_len_field(1, b"cont_parent_1", &mut start);
        let mut start_event = Vec::new();
        encode_len_field(1, &start, &mut start_event);
        assert!(is_session_start_turn(&start_event));

        // Empty StartTurn submessage (root turn) is still a StartTurn event.
        let mut empty_start = Vec::new();
        encode_len_field(1, b"", &mut empty_start);
        assert!(is_session_start_turn(&empty_start));

        // Non-StartTurn client event (e.g. cancel on field 2) is not StartTurn.
        let mut cancel_event = Vec::new();
        encode_len_field(2, b"", &mut cancel_event);
        assert!(!is_session_start_turn(&cancel_event));

        // Empty message is not StartTurn.
        assert!(!is_session_start_turn(&[]));

        // Truncated outer message rolls back to false.
        let mut outer_trunc = start_event.clone();
        outer_trunc.extend_from_slice(&[0x10, 0x80]);
        assert!(!is_session_start_turn(&outer_trunc));

        // Truncated nested StartTurn payload rolls back to false.
        let mut bad_start = start.clone();
        bad_start.extend_from_slice(&[0x0a, 0x05, b'a']);
        let mut nested_trunc = Vec::new();
        encode_len_field(1, &bad_start, &mut nested_trunc);
        assert!(!is_session_start_turn(&nested_trunc));
    }

    #[test]
    fn parses_all_session_server_event_kinds_with_strict_rollback() {
        // Started (#2)
        let mut started = Vec::new();
        encode_varint_field(1, 1, &mut started);
        encode_len_field(2, b"", &mut started);
        assert_eq!(
            parse_session_server_event_kind(&started),
            Some(SessionServerEventKind::Started)
        );

        // TextDelta (#3)
        let mut text_delta = Vec::new();
        encode_varint_field(1, 2, &mut text_delta);
        encode_len_field(3, b"hello", &mut text_delta);
        assert_eq!(
            parse_session_server_event_kind(&text_delta),
            Some(SessionServerEventKind::TextDelta)
        );

        // ReasoningDelta (#4)
        let mut reasoning_delta = Vec::new();
        encode_varint_field(1, 3, &mut reasoning_delta);
        encode_len_field(4, b"think", &mut reasoning_delta);
        assert_eq!(
            parse_session_server_event_kind(&reasoning_delta),
            Some(SessionServerEventKind::ReasoningDelta)
        );

        // ToolCallDelta (#5)
        let mut tool_delta = Vec::new();
        encode_varint_field(1, 4, &mut tool_delta);
        encode_len_field(5, b"tool", &mut tool_delta);
        assert_eq!(
            parse_session_server_event_kind(&tool_delta),
            Some(SessionServerEventKind::ToolCallDelta)
        );

        // Completed (#6)
        let info_bytes = build_full_continuation_info();
        let mut tc = Vec::new();
        encode_len_field(1, &info_bytes, &mut tc);
        encode_len_field(2, b"stop", &mut tc);
        encode_varint_field(3, 1000, &mut tc);
        encode_varint_field(4, 800, &mut tc);
        encode_varint_field(5, 120, &mut tc);
        let mut completed = Vec::new();
        encode_varint_field(1, 5, &mut completed);
        encode_len_field(6, &tc, &mut completed);
        match parse_session_server_event_kind(&completed) {
            Some(SessionServerEventKind::Completed(parsed)) => {
                assert_eq!(parsed.prompt_tokens, 1000);
                assert_eq!(parsed.reused_tokens, 800);
                assert_eq!(parsed.output_tokens, 120);
            }
            other => panic!("expected Completed, got {other:?}"),
        }

        // Error (#7) as structured proto message
        let mut err_sub = Vec::new();
        encode_len_field(1, b"context_length_exceeded", &mut err_sub);
        let mut err_proto = Vec::new();
        encode_varint_field(1, 6, &mut err_proto);
        encode_len_field(7, &err_sub, &mut err_proto);
        assert_eq!(
            parse_session_server_event_kind(&err_proto),
            Some(SessionServerEventKind::Error(Some(
                "context_length_exceeded".to_owned()
            )))
        );

        // Error (#7) as direct string or empty
        let mut err_plain = Vec::new();
        encode_len_field(7, b"backend_error", &mut err_plain);
        assert_eq!(
            parse_session_server_event_kind(&err_plain),
            Some(SessionServerEventKind::Error(Some(
                "backend_error".to_owned()
            )))
        );
        let mut err_empty = Vec::new();
        encode_len_field(7, b"", &mut err_empty);
        assert_eq!(
            parse_session_server_event_kind(&err_empty),
            Some(SessionServerEventKind::Error(None))
        );

        // Unknown / sequence-only event
        let mut unknown = Vec::new();
        encode_varint_field(1, 9, &mut unknown);
        encode_varint_field(99, 1, &mut unknown);
        assert_eq!(
            parse_session_server_event_kind(&unknown),
            Some(SessionServerEventKind::Unknown)
        );

        // Truncated outer event returns None.
        let mut trunc_outer = started.clone();
        trunc_outer.extend_from_slice(&[0x18, 0x80]);
        assert_eq!(parse_session_server_event_kind(&trunc_outer), None);

        // Truncated nested TurnCompleted returns None.
        let mut bad_tc = tc.clone();
        bad_tc.extend_from_slice(&[0x38, 0x80]);
        let mut trunc_nested = Vec::new();
        encode_len_field(6, &bad_tc, &mut trunc_nested);
        assert_eq!(parse_session_server_event_kind(&trunc_nested), None);
    }

    #[test]
    fn session_error_detail_preserves_plain_text_and_combines_structured_fields() {
        // Plain-text strings that happen to decode as valid proto3 wire fields (with no
        // field 1 or 2) must fall back to UTF-8 text instead of returning None.
        for plain in ["internal error", "user error", "backend_error"] {
            let mut ev = Vec::new();
            encode_len_field(7, plain.as_bytes(), &mut ev);
            assert_eq!(
                parse_session_server_event_kind(&ev),
                Some(SessionServerEventKind::Error(Some(plain.to_owned()))),
                "expected plain-text error detail for {plain:?}"
            );
        }

        // Structured error with both distinct field 1 (code) and field 2 (message).
        let mut err_both = Vec::new();
        encode_len_field(1, b"resource_exhausted", &mut err_both);
        encode_len_field(2, b"kv cache full", &mut err_both);
        let mut ev_both = Vec::new();
        encode_len_field(7, &err_both, &mut ev_both);
        assert_eq!(
            parse_session_server_event_kind(&ev_both),
            Some(SessionServerEventKind::Error(Some(
                "resource_exhausted: kv cache full".to_owned()
            )))
        );

        // Identical field 1 and field 2 are not duplicated.
        let mut err_same = Vec::new();
        encode_len_field(1, b"overloaded", &mut err_same);
        encode_len_field(2, b"overloaded", &mut err_same);
        let mut ev_same = Vec::new();
        encode_len_field(7, &err_same, &mut ev_same);
        assert_eq!(
            parse_session_server_event_kind(&ev_same),
            Some(SessionServerEventKind::Error(Some("overloaded".to_owned())))
        );

        // Field 2 only is still returned.
        let mut err_msg_only = Vec::new();
        encode_len_field(2, b"upstream timed out", &mut err_msg_only);
        let mut ev_msg_only = Vec::new();
        encode_len_field(7, &err_msg_only, &mut ev_msg_only);
        assert_eq!(
            parse_session_server_event_kind(&ev_msg_only),
            Some(SessionServerEventKind::Error(Some(
                "upstream timed out".to_owned()
            )))
        );
    }

    #[test]
    fn nested_peeker_applies_proto3_last_wins_clearing_and_start_turn_ignores_wrong_wire_type() {
        // Repeated nested StartTurn where a later message explicitly clears parent_continuation_id.
        let mut start_with_id = Vec::new();
        encode_len_field(1, b"cont_old", &mut start_with_id);
        let mut start_cleared = Vec::new();
        encode_len_field(1, b"", &mut start_cleared);
        let mut start_other_only = Vec::new();
        encode_len_field(2, b"prompt", &mut start_other_only);

        let mut cleared_msg = Vec::new();
        encode_len_field(1, &start_with_id, &mut cleared_msg);
        encode_len_field(1, &start_cleared, &mut cleared_msg);
        assert_eq!(peek_session_start_parent_id(&cleared_msg), None);
        assert_eq!(peek_append_parent_id(&cleared_msg), None);

        // A later message that omits field 1 preserves the earlier ID (proto3 merge).
        let mut preserved_msg = Vec::new();
        encode_len_field(1, &start_with_id, &mut preserved_msg);
        encode_len_field(1, &start_other_only, &mut preserved_msg);
        assert_eq!(
            peek_session_start_parent_id(&preserved_msg).as_deref(),
            Some("cont_old")
        );

        // Explicit clear followed by a new ID yields the new ID.
        let mut start_new = Vec::new();
        encode_len_field(1, b"cont_new", &mut start_new);
        let mut replaced_msg = cleared_msg.clone();
        encode_len_field(1, &start_new, &mut replaced_msg);
        assert_eq!(
            peek_session_start_parent_id(&replaced_msg).as_deref(),
            Some("cont_new")
        );

        // Wrong-wire-type field 1 before a valid Len StartTurn is treated as unknown.
        let mut mixed_start = Vec::new();
        encode_varint_field(1, 99, &mut mixed_start);
        encode_len_field(1, &start_with_id, &mut mixed_start);
        assert!(is_session_start_turn(&mixed_start));

        // Only a wrong-wire-type field 1 is NOT a StartTurn.
        let mut only_varint_f1 = Vec::new();
        encode_varint_field(1, 99, &mut only_varint_f1);
        assert!(!is_session_start_turn(&only_varint_f1));
    }

    #[test]
    fn parse_continuation_response_parses_direct_continuation_info_unambiguously() {
        // Direct full ContinuationInfo.
        let direct = build_full_continuation_info();
        assert_eq!(
            parse_continuation_response(&direct),
            Some(ContinuationResponseMeta {
                id: Some("cont_child_1".to_owned()),
                model_id: Some("qwen3-coder-30b".to_owned()),
            })
        );

        // Direct minimal ContinuationInfo carrying only continuation_id.
        let mut direct_id_only = Vec::new();
        encode_len_field(1, b"cont_minimal", &mut direct_id_only);
        assert_eq!(
            parse_continuation_response(&direct_id_only),
            Some(ContinuationResponseMeta {
                id: Some("cont_minimal".to_owned()),
                model_id: None,
            })
        );
        assert_eq!(
            peek_create_response_id(&direct_id_only).as_deref(),
            Some("cont_minimal")
        );

        // A 67-byte field-1-only continuation_id starting with "2A" (0x32 0x41, which also
        // happens to decode as field 6 Len(65)) MUST parse directly as `id = Some("2A...")`
        // and `model_id = None` without misinterpreting the string as a nested submessage.
        let tricky_id = format!("2A{}", "x".repeat(65));
        assert_eq!(tricky_id.len(), 67);
        let mut tricky_msg = Vec::new();
        encode_len_field(1, tricky_id.as_bytes(), &mut tricky_msg);
        assert_eq!(
            parse_continuation_response(&tricky_msg),
            Some(ContinuationResponseMeta {
                id: Some(tricky_id.clone()),
                model_id: None,
            })
        );
        assert_eq!(
            peek_create_response_id(&tricky_msg).as_deref(),
            Some(tricky_id.as_str())
        );

        // Proto3 last-wins semantics including explicit empty-string clearing.
        let mut cleared = build_full_continuation_info();
        encode_len_field(1, b"", &mut cleared);
        encode_len_field(6, b"", &mut cleared);
        assert_eq!(
            parse_continuation_response(&cleared),
            Some(ContinuationResponseMeta {
                id: None,
                model_id: None,
            })
        );

        // Truncated ContinuationInfo fails closed.
        let mut truncated = direct.clone();
        truncated.truncate(truncated.len() - 2);
        assert_eq!(parse_continuation_response(&truncated), None);
    }

    #[test]
    fn classify_request_continuation_id_covers_all_rpcs_and_outcomes() {
        let bad_wire = [0x0a, 0x05, b'a', b'b']; // truncated len field
        let too_long = "x".repeat(MAX_CONTINUATION_ID_LEN + 1);

        // GetCapabilities & CreateContinuation: valid wire -> AbsentOrEmpty, bad wire -> MalformedWire.
        for rpc in [
            ContinuationRpc::GetCapabilities,
            ContinuationRpc::CreateContinuation,
        ] {
            assert_eq!(
                classify_request_continuation_id(rpc, &[]),
                ContinuationIdPeek::AbsentOrEmpty
            );
            let mut valid = Vec::new();
            encode_len_field(1, b"ignored-model", &mut valid);
            assert_eq!(
                classify_request_continuation_id(rpc, &valid),
                ContinuationIdPeek::AbsentOrEmpty
            );
            assert_eq!(
                classify_request_continuation_id(rpc, &bad_wire),
                ContinuationIdPeek::MalformedWire
            );
        }

        // GetContinuation & DeleteContinuation: present, absent/empty, invalid ID/UTF-8, malformed wire.
        for rpc in [
            ContinuationRpc::GetContinuation,
            ContinuationRpc::DeleteContinuation,
        ] {
            let mut valid = Vec::new();
            encode_len_field(1, b"cont_42", &mut valid);
            assert_eq!(
                classify_request_continuation_id(rpc, &valid),
                ContinuationIdPeek::Present("cont_42".to_owned())
            );
            assert_eq!(
                classify_request_continuation_id(rpc, &[]),
                ContinuationIdPeek::AbsentOrEmpty
            );
            let mut empty_id = Vec::new();
            encode_len_field(1, b"", &mut empty_id);
            assert_eq!(
                classify_request_continuation_id(rpc, &empty_id),
                ContinuationIdPeek::AbsentOrEmpty
            );
            let mut cleared = valid.clone();
            encode_len_field(1, b"", &mut cleared);
            assert_eq!(
                classify_request_continuation_id(rpc, &cleared),
                ContinuationIdPeek::AbsentOrEmpty
            );
            let mut bad_space = Vec::new();
            encode_len_field(1, b"bad id", &mut bad_space);
            assert_eq!(
                classify_request_continuation_id(rpc, &bad_space),
                ContinuationIdPeek::InvalidId
            );
            let mut bad_len = Vec::new();
            encode_len_field(1, too_long.as_bytes(), &mut bad_len);
            assert_eq!(
                classify_request_continuation_id(rpc, &bad_len),
                ContinuationIdPeek::InvalidId
            );
            let mut bad_utf8 = Vec::new();
            encode_len_field(1, &[0xff, 0xfe], &mut bad_utf8);
            assert_eq!(
                classify_request_continuation_id(rpc, &bad_utf8),
                ContinuationIdPeek::InvalidId
            );
            assert_eq!(
                classify_request_continuation_id(rpc, &bad_wire),
                ContinuationIdPeek::MalformedWire
            );
            // Wire truncation overrides an earlier invalid ID.
            let mut invalid_then_trunc = bad_space.clone();
            invalid_then_trunc.extend_from_slice(&bad_wire);
            assert_eq!(
                classify_request_continuation_id(rpc, &invalid_then_trunc),
                ContinuationIdPeek::MalformedWire
            );
        }

        // Append: missing AppendHeader / AppendChunk-only -> MalformedWire;
        // valid AppendHeader with absent/empty parent -> AbsentOrEmpty (valid root Append);
        // valid non-empty parent -> Present; invalid parent -> InvalidId; bad wire -> MalformedWire.
        assert_eq!(
            classify_request_continuation_id(ContinuationRpc::Append, &[]),
            ContinuationIdPeek::MalformedWire
        );
        let mut chunk_only = Vec::new();
        encode_len_field(2, b"chunk-data", &mut chunk_only);
        assert_eq!(
            classify_request_continuation_id(ContinuationRpc::Append, &chunk_only),
            ContinuationIdPeek::MalformedWire
        );

        let mut root_hdr_empty = Vec::new();
        encode_len_field(1, b"", &mut root_hdr_empty);
        assert_eq!(
            classify_request_continuation_id(ContinuationRpc::Append, &root_hdr_empty),
            ContinuationIdPeek::AbsentOrEmpty
        );

        let mut root_hdr_explicit_empty_inner = Vec::new();
        encode_len_field(1, b"", &mut root_hdr_explicit_empty_inner);
        let mut root_append_explicit_empty = Vec::new();
        encode_len_field(
            1,
            &root_hdr_explicit_empty_inner,
            &mut root_append_explicit_empty,
        );
        assert_eq!(
            classify_request_continuation_id(ContinuationRpc::Append, &root_append_explicit_empty),
            ContinuationIdPeek::AbsentOrEmpty
        );

        let mut pinned_hdr = Vec::new();
        encode_len_field(1, b"cont_parent_7", &mut pinned_hdr);
        let mut pinned_append = Vec::new();
        encode_len_field(1, &pinned_hdr, &mut pinned_append);
        assert_eq!(
            classify_request_continuation_id(ContinuationRpc::Append, &pinned_append),
            ContinuationIdPeek::Present("cont_parent_7".to_owned())
        );

        // AppendHeader overwritten by a trailing AppendChunk oneof lacks AppendHeader -> MalformedWire.
        let mut hdr_then_chunk = pinned_append.clone();
        encode_len_field(2, b"chunk-bytes", &mut hdr_then_chunk);
        assert_eq!(
            classify_request_continuation_id(ContinuationRpc::Append, &hdr_then_chunk),
            ContinuationIdPeek::MalformedWire
        );

        let mut bad_id_hdr = Vec::new();
        encode_len_field(1, b"bad\nid", &mut bad_id_hdr);
        let mut bad_id_append = Vec::new();
        encode_len_field(1, &bad_id_hdr, &mut bad_id_append);
        assert_eq!(
            classify_request_continuation_id(ContinuationRpc::Append, &bad_id_append),
            ContinuationIdPeek::InvalidId
        );

        let mut bad_utf8_hdr = Vec::new();
        encode_len_field(1, &[0x80, 0x81], &mut bad_utf8_hdr);
        let mut bad_utf8_append = Vec::new();
        encode_len_field(1, &bad_utf8_hdr, &mut bad_utf8_append);
        assert_eq!(
            classify_request_continuation_id(ContinuationRpc::Append, &bad_utf8_append),
            ContinuationIdPeek::InvalidId
        );

        let mut bad_nested_append = Vec::new();
        encode_len_field(1, &bad_wire, &mut bad_nested_append);
        assert_eq!(
            classify_request_continuation_id(ContinuationRpc::Append, &bad_nested_append),
            ContinuationIdPeek::MalformedWire
        );
        assert_eq!(
            classify_request_continuation_id(ContinuationRpc::Append, &bad_wire),
            ContinuationIdPeek::MalformedWire
        );

        // Session: absent StartTurn (empty or CancelTurn) -> AbsentOrEmpty;
        // StartTurn with absent/empty parent -> AbsentOrEmpty; present -> Present;
        // invalid ID/UTF-8 -> InvalidId; outer/nested wire corruption -> MalformedWire.
        assert_eq!(
            classify_request_continuation_id(ContinuationRpc::Session, &[]),
            ContinuationIdPeek::AbsentOrEmpty
        );
        let mut cancel_turn = Vec::new();
        encode_len_field(2, b"", &mut cancel_turn);
        assert_eq!(
            classify_request_continuation_id(ContinuationRpc::Session, &cancel_turn),
            ContinuationIdPeek::AbsentOrEmpty
        );
        assert_eq!(
            classify_request_continuation_id(ContinuationRpc::Session, &root_hdr_empty),
            ContinuationIdPeek::AbsentOrEmpty
        );
        assert_eq!(
            classify_request_continuation_id(ContinuationRpc::Session, &root_append_explicit_empty),
            ContinuationIdPeek::AbsentOrEmpty
        );
        assert_eq!(
            classify_request_continuation_id(ContinuationRpc::Session, &pinned_append),
            ContinuationIdPeek::Present("cont_parent_7".to_owned())
        );
        assert_eq!(
            classify_request_continuation_id(ContinuationRpc::Session, &bad_id_append),
            ContinuationIdPeek::InvalidId
        );
        assert_eq!(
            classify_request_continuation_id(ContinuationRpc::Session, &bad_utf8_append),
            ContinuationIdPeek::InvalidId
        );
        assert_eq!(
            classify_request_continuation_id(ContinuationRpc::Session, &bad_nested_append),
            ContinuationIdPeek::MalformedWire
        );
        assert_eq!(
            classify_request_continuation_id(ContinuationRpc::Session, &bad_wire),
            ContinuationIdPeek::MalformedWire
        );
    }
}
