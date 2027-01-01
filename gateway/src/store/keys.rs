//! Virtual key minting, fixed-offset parsing, constant-time verification,
//! in-memory cache, and dedicated `AdminWriter` thread for `gateway.db` + `AuditLog`.

use std::collections::HashMap;
use std::fmt;
use std::path::Path;
use std::sync::{Arc, RwLock, mpsc};
use std::thread::{self, JoinHandle};

use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use ring::digest::{SHA256, digest};
use ring::rand::{SecureRandom, SystemRandom};
use rusqlite::{Connection, OptionalExtension, TransactionBehavior, params};
use serde::{Deserialize, Serialize};
use tokio::sync::oneshot;

use crate::fs_sec::{
    AuditEvent, AuditLockGuard, AuditLog, PreparedAuditWrite, lock_audit_exclusive,
};

use super::migrations::{WalCheckpointMode, checkpoint_wal, open_and_migrate_gateway_db};
use super::{StoreError, now_unix_ms};

pub const VIRTUAL_KEY_PREFIX: &str = "sk-chaldea-vk_";
const VIRTUAL_KEY_ID_BYTES: usize = 9;
const VIRTUAL_KEY_ID_LEN: usize = 12;
const VIRTUAL_KEY_SECRET_BYTES: usize = 32;
const VIRTUAL_KEY_SECRET_B64_LEN: usize = 43;
const VIRTUAL_KEY_BODY_LEN: usize = VIRTUAL_KEY_ID_LEN + 1 + VIRTUAL_KEY_SECRET_B64_LEN;
const ADMIN_CHANNEL_CAPACITY: usize = 256;
const MAX_KEY_NAME_CHARS: usize = 80;
const MAX_KEY_NOTES_CHARS: usize = 1024;
const MAX_SETTING_KEY_LEN: usize = 128;
const MAX_SETTING_JSON_BYTES: usize = 64 * 1024;
const PENDING_AUDIT_SETTING_KEY: &str = "_pending_audit";

const DUMMY_SECRET_RAW: [u8; 32] = [0x5au8; 32];
const DUMMY_SECRET_HASH: [u8; 32] = [0xa5u8; 32];

#[derive(Clone, PartialEq, Eq)]
pub struct ParsedVirtualKey<'a> {
    pub id: &'a str,
    pub secret_raw: [u8; 32],
}

impl fmt::Debug for ParsedVirtualKey<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ParsedVirtualKey")
            .field("id", &self.id)
            .field("secret_raw", &"[REDACTED]")
            .finish()
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CachedKey {
    pub id: String,
    pub name: String,
    pub key_prefix: String,
    pub secret_hash: [u8; 32],
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VerifiedKey {
    pub id: String,
    pub name: String,
    pub key_prefix: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct VirtualKeyRecord {
    pub id: String,
    pub name: String,
    pub key_prefix: String,
    pub enabled: bool,
    pub notes: String,
    pub created_at_ms: i64,
    pub updated_at_ms: i64,
    pub rotated_at_ms: Option<i64>,
    pub revoked_at_ms: Option<i64>,
    pub last_used_at_ms: Option<i64>,
}

#[derive(Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct CreatedVirtualKey {
    pub key: VirtualKeyRecord,
    pub secret: String,
}

impl fmt::Debug for CreatedVirtualKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CreatedVirtualKey")
            .field("key", &self.key)
            .field("secret", &"[REDACTED]")
            .finish()
    }
}

#[derive(Debug, Clone, Default)]
pub struct CreateKeyInput {
    pub name: String,
    pub notes: Option<String>,
}

#[derive(Debug, Clone, Default)]
pub struct UpdateKeyInput {
    pub name: Option<String>,
    pub notes: Option<String>,
    pub enabled: Option<bool>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct GatewaySetting {
    pub key: String,
    pub value_json: String,
    pub updated_at_ms: i64,
}

pub enum AdminCmd {
    ListKeys {
        reply: oneshot::Sender<Result<Vec<VirtualKeyRecord>, StoreError>>,
    },
    GetKey {
        id: String,
        reply: oneshot::Sender<Result<Option<VirtualKeyRecord>, StoreError>>,
    },
    CreateKey {
        input: CreateKeyInput,
        reply: oneshot::Sender<Result<CreatedVirtualKey, StoreError>>,
    },
    UpdateKey {
        id: String,
        input: UpdateKeyInput,
        reply: oneshot::Sender<Result<VirtualKeyRecord, StoreError>>,
    },
    RotateKey {
        id: String,
        reply: oneshot::Sender<Result<CreatedVirtualKey, StoreError>>,
    },
    RevokeKey {
        id: String,
        reply: oneshot::Sender<Result<VirtualKeyRecord, StoreError>>,
    },
    FlushLastUsed {
        batch: Vec<(String, i64)>,
    },
    GetSetting {
        key: String,
        reply: oneshot::Sender<Result<Option<GatewaySetting>, StoreError>>,
    },
    SetSetting {
        key: String,
        value_json: String,
        reply: oneshot::Sender<Result<GatewaySetting, StoreError>>,
    },
    Shutdown,
}

#[derive(Clone)]
pub struct KeyVerifier {
    cache: Arc<RwLock<Arc<HashMap<String, CachedKey>>>>,
}

#[derive(Clone)]
pub struct AdminHandle {
    tx: mpsc::SyncSender<AdminCmd>,
    verifier: KeyVerifier,
}

/// Parses `sk-chaldea-vk_<12-char b64url id>_<43-char b64url secret>` strictly by
/// fixed byte offsets because `base64url` allows `_` inside both `id` and `secret`.
pub fn parse_virtual_key(token: &str) -> Option<ParsedVirtualKey<'_>> {
    let rest = token.strip_prefix(VIRTUAL_KEY_PREFIX)?;
    if rest.len() != VIRTUAL_KEY_BODY_LEN || !rest.is_ascii() {
        return None;
    }
    if rest.as_bytes()[VIRTUAL_KEY_ID_LEN] != b'_' {
        return None;
    }

    let id = &rest[..VIRTUAL_KEY_ID_LEN];
    let secret_b64 = &rest[VIRTUAL_KEY_ID_LEN + 1..VIRTUAL_KEY_BODY_LEN];

    let id_decoded = URL_SAFE_NO_PAD.decode(id).ok()?;
    if id_decoded.len() != VIRTUAL_KEY_ID_BYTES {
        return None;
    }

    let secret_decoded = URL_SAFE_NO_PAD.decode(secret_b64).ok()?;
    let secret_raw: [u8; VIRTUAL_KEY_SECRET_BYTES] = secret_decoded.try_into().ok()?;

    Some(ParsedVirtualKey { id, secret_raw })
}

fn sha256_32(input: &[u8]) -> [u8; 32] {
    let d = digest(&SHA256, input);
    let mut out = [0u8; 32];
    out.copy_from_slice(d.as_ref());
    out
}

fn key_prefix_for_id(id: &str) -> String {
    format!("{VIRTUAL_KEY_PREFIX}{id}")
}

fn format_virtual_key(id: &str, secret_raw: &[u8; 32]) -> String {
    let secret_b64 = URL_SAFE_NO_PAD.encode(secret_raw);
    format!("{VIRTUAL_KEY_PREFIX}{id}_{secret_b64}")
}

fn mint_secret(rng: &SystemRandom) -> Result<([u8; 32], [u8; 32]), StoreError> {
    let mut secret_raw = [0u8; VIRTUAL_KEY_SECRET_BYTES];
    rng.fill(&mut secret_raw)
        .map_err(|_| StoreError::Crypto("failed to generate random key secret".to_string()))?;
    let secret_hash = sha256_32(&secret_raw);
    Ok((secret_raw, secret_hash))
}

fn mint_id(rng: &SystemRandom) -> Result<String, StoreError> {
    let mut id_bytes = [0u8; VIRTUAL_KEY_ID_BYTES];
    rng.fill(&mut id_bytes)
        .map_err(|_| StoreError::Crypto("failed to generate random key id".to_string()))?;
    Ok(URL_SAFE_NO_PAD.encode(id_bytes))
}

fn validate_key_name(raw: &str) -> Result<String, StoreError> {
    let trimmed = raw.trim();
    let count = trimmed.chars().count();
    if count == 0 || count > MAX_KEY_NAME_CHARS {
        return Err(StoreError::InvalidInput(format!(
            "key name must be 1..={MAX_KEY_NAME_CHARS} characters"
        )));
    }
    if trimmed.chars().any(char::is_control) {
        return Err(StoreError::InvalidInput(
            "key name must not contain control characters".to_string(),
        ));
    }
    Ok(trimmed.to_string())
}

fn validate_key_notes(raw: &str) -> Result<String, StoreError> {
    let normalized = raw.replace("\r\n", "\n");
    if normalized.chars().count() > MAX_KEY_NOTES_CHARS {
        return Err(StoreError::InvalidInput(format!(
            "key notes must be at most {MAX_KEY_NOTES_CHARS} characters"
        )));
    }
    if normalized
        .chars()
        .any(|c| c.is_control() && c != '\n' && c != '\t')
    {
        return Err(StoreError::InvalidInput(
            "key notes must not contain control characters".to_string(),
        ));
    }
    Ok(normalized)
}

fn validate_setting_key(key: &str) -> Result<(), StoreError> {
    if key == PENDING_AUDIT_SETTING_KEY {
        return Err(StoreError::InvalidInput(
            "setting key is reserved for internal audit recovery".to_string(),
        ));
    }
    if key.is_empty()
        || key.len() > MAX_SETTING_KEY_LEN
        || !key
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'.' || b == b'_' || b == b'-')
    {
        return Err(StoreError::InvalidInput(format!(
            "setting key must be 1..={MAX_SETTING_KEY_LEN} ASCII [A-Za-z0-9._-] characters"
        )));
    }
    Ok(())
}

fn validate_setting_json(value_json: &str) -> Result<(), StoreError> {
    if value_json.len() > MAX_SETTING_JSON_BYTES {
        return Err(StoreError::InvalidInput(format!(
            "setting value exceeds {MAX_SETTING_JSON_BYTES} bytes"
        )));
    }
    serde_json::from_str::<serde_json::Value>(value_json)
        .map_err(|e| StoreError::InvalidInput(format!("setting value is not valid JSON: {e}")))?;
    Ok(())
}

#[allow(deprecated)]
fn constant_time_eq_32(a: &[u8; 32], b: &[u8; 32]) -> bool {
    ring::constant_time::verify_slices_are_equal(a, b).is_ok()
}

impl KeyVerifier {
    /// Verifies a virtual key token against the lock-free snapshot of active keys using
    /// SHA-256 and constant-time digest comparison. Always runs a SHA-256 + constant-time
    /// comparison even when the token is malformed or the key ID is absent/inactive.
    pub fn verify(&self, token: &str) -> Option<VerifiedKey> {
        let snapshot = {
            let guard = self.cache.read().unwrap_or_else(|e| e.into_inner());
            Arc::clone(&guard)
        };

        let Some(parsed) = parse_virtual_key(token) else {
            let dummy = sha256_32(&DUMMY_SECRET_RAW);
            let _ = constant_time_eq_32(&dummy, &DUMMY_SECRET_HASH);
            return None;
        };

        let computed = sha256_32(&parsed.secret_raw);
        let Some(cached) = snapshot.get(parsed.id) else {
            let _ = constant_time_eq_32(&computed, &DUMMY_SECRET_HASH);
            return None;
        };

        if constant_time_eq_32(&computed, &cached.secret_hash) {
            Some(VerifiedKey {
                id: cached.id.clone(),
                name: cached.name.clone(),
                key_prefix: cached.key_prefix.clone(),
            })
        } else {
            None
        }
    }
}

fn row_to_key_record(row: &rusqlite::Row<'_>) -> rusqlite::Result<VirtualKeyRecord> {
    let enabled_int: i64 = row.get(3)?;
    Ok(VirtualKeyRecord {
        id: row.get(0)?,
        name: row.get(1)?,
        key_prefix: row.get(2)?,
        enabled: enabled_int != 0,
        notes: row.get(4)?,
        created_at_ms: row.get(5)?,
        updated_at_ms: row.get(6)?,
        rotated_at_ms: row.get(7)?,
        revoked_at_ms: row.get(8)?,
        last_used_at_ms: row.get(9)?,
    })
}

fn load_active_cache(conn: &Connection) -> Result<HashMap<String, CachedKey>, StoreError> {
    let mut stmt = conn.prepare(
        "SELECT id, name, key_prefix, secret_hash
         FROM virtual_keys
         WHERE enabled = 1 AND revoked_at_ms IS NULL",
    )?;
    let mut rows = stmt.query([])?;
    let mut map = HashMap::new();
    while let Some(row) = rows.next()? {
        let id: String = row.get(0)?;
        let name: String = row.get(1)?;
        let key_prefix: String = row.get(2)?;
        let hash_blob: Vec<u8> = row.get(3)?;
        let secret_hash: [u8; 32] = hash_blob.try_into().map_err(|_| {
            StoreError::Internal(format!("corrupt secret_hash length for key id {id}"))
        })?;
        map.insert(
            id.clone(),
            CachedKey {
                id,
                name,
                key_prefix,
                secret_hash,
            },
        );
    }
    Ok(map)
}

fn swap_cache_entry(
    cache: &Arc<RwLock<Arc<HashMap<String, CachedKey>>>>,
    key_id: &str,
    entry: Option<CachedKey>,
) {
    let mut guard = cache.write().unwrap_or_else(|e| e.into_inner());
    let mut next = (**guard).clone();
    match entry {
        Some(cached) => {
            next.insert(key_id.to_string(), cached);
        }
        None => {
            next.remove(key_id);
        }
    }
    *guard = Arc::new(next);
}

fn query_key_by_id(conn: &Connection, id: &str) -> Result<Option<VirtualKeyRecord>, StoreError> {
    conn.query_row(
        "SELECT id, name, key_prefix, enabled, notes, created_at_ms, updated_at_ms,
                rotated_at_ms, revoked_at_ms, last_used_at_ms
         FROM virtual_keys
         WHERE id = ?1",
        [id],
        row_to_key_record,
    )
    .optional()
    .map_err(StoreError::from)
}

fn query_key_with_hash(
    conn: &Connection,
    id: &str,
) -> Result<Option<(VirtualKeyRecord, [u8; 32])>, StoreError> {
    let row_opt = conn
        .query_row(
            "SELECT id, name, key_prefix, enabled, notes, created_at_ms, updated_at_ms,
                    rotated_at_ms, revoked_at_ms, last_used_at_ms, secret_hash
             FROM virtual_keys
             WHERE id = ?1",
            [id],
            |row| {
                let record = row_to_key_record(row)?;
                let hash_blob: Vec<u8> = row.get(10)?;
                Ok((record, hash_blob))
            },
        )
        .optional()?;
    match row_opt {
        Some((record, hash_blob)) => {
            let secret_hash: [u8; 32] = hash_blob.try_into().map_err(|_| {
                StoreError::Internal(format!("corrupt secret_hash length for key {id}"))
            })?;
            Ok(Some((record, secret_hash)))
        }
        None => Ok(None),
    }
}

fn stage_pending_audit(
    tx: &rusqlite::Transaction<'_>,
    event_json: &str,
    now: i64,
) -> Result<(), StoreError> {
    tx.execute(
        "INSERT INTO gateway_settings (key, value_json, updated_at_ms)
         VALUES (?1, ?2, ?3)
         ON CONFLICT(key) DO UPDATE SET
           value_json = excluded.value_json,
           updated_at_ms = excluded.updated_at_ms",
        params![PENDING_AUDIT_SETTING_KEY, event_json, now],
    )?;
    Ok(())
}

fn flush_pending_audit_locked(
    conn: &Connection,
    audit: &mut AuditLog,
    lock: &AuditLockGuard,
) -> Result<(), StoreError> {
    let pending: Option<String> = conn
        .query_row(
            "SELECT value_json FROM gateway_settings WHERE key = ?1",
            [PENDING_AUDIT_SETTING_KEY],
            |row| row.get(0),
        )
        .optional()?;
    let Some(event_json) = pending else {
        return Ok(());
    };
    let trimmed = event_json.trim();
    if !trimmed.is_empty() {
        let already_at_tail = audit
            .last_line_locked(lock)?
            .is_some_and(|last| last == trimmed);
        if !already_at_tail {
            let prepared = audit.prepare_raw_line_locked(lock, trimmed)?;
            audit.commit_prepared_locked(lock, prepared)?;
        }
    }
    conn.execute(
        "DELETE FROM gateway_settings WHERE key = ?1",
        [PENDING_AUDIT_SETTING_KEY],
    )?;
    Ok(())
}

struct AdminWriterState {
    conn: Connection,
    audit: AuditLog,
    cache: Arc<RwLock<Arc<HashMap<String, CachedKey>>>>,
    rng: SystemRandom,
    has_pending_audit: bool,
}

impl AdminWriterState {
    fn handle_cmd(&mut self, cmd: AdminCmd) {
        match cmd {
            AdminCmd::ListKeys { reply } => {
                let _ = reply.send(self.list_keys());
            }
            AdminCmd::GetKey { id, reply } => {
                let _ = reply.send(query_key_by_id(&self.conn, &id));
            }
            AdminCmd::CreateKey { input, reply } => {
                let _ = reply.send(self.create_key(input));
            }
            AdminCmd::UpdateKey { id, input, reply } => {
                let _ = reply.send(self.update_key(&id, input));
            }
            AdminCmd::RotateKey { id, reply } => {
                let _ = reply.send(self.rotate_key(&id));
            }
            AdminCmd::RevokeKey { id, reply } => {
                let _ = reply.send(self.revoke_key(&id));
            }
            AdminCmd::FlushLastUsed { batch } => {
                if let Err(err) = self.flush_last_used(&batch) {
                    tracing::warn!(error = %err, count = batch.len(), "failed to flush virtual key last_used timestamps");
                }
            }
            AdminCmd::GetSetting { key, reply } => {
                let _ = reply.send(self.get_setting(&key));
            }
            AdminCmd::SetSetting {
                key,
                value_json,
                reply,
            } => {
                let _ = reply.send(self.set_setting(&key, &value_json));
            }
            AdminCmd::Shutdown => {}
        }
    }

    fn list_keys(&self) -> Result<Vec<VirtualKeyRecord>, StoreError> {
        let mut stmt = self.conn.prepare(
            "SELECT id, name, key_prefix, enabled, notes, created_at_ms, updated_at_ms,
                    rotated_at_ms, revoked_at_ms, last_used_at_ms
             FROM virtual_keys
             ORDER BY created_at_ms DESC, id ASC",
        )?;
        let rows = stmt.query_map([], row_to_key_record)?;
        let mut keys = Vec::new();
        for row in rows {
            keys.push(row?);
        }
        Ok(keys)
    }

    fn clear_pending_audit_after_write(&mut self) {
        if let Err(err) = self.conn.execute(
            "DELETE FROM gateway_settings WHERE key = ?1",
            [PENDING_AUDIT_SETTING_KEY],
        ) {
            self.has_pending_audit = true;
            tracing::warn!(error = %err, "failed to clear _pending_audit recovery marker");
        }
    }

    /// Commits a preflighted audit write after `tx.commit()` has already persisted both the
    /// mutation and its `_pending_audit` outbox row. Never fails the already-committed mutation
    /// (which would discard a one-time minted or rotated plaintext virtual key secret); instead
    /// retains `has_pending_audit = true` so the staged record is replayed before any subsequent
    /// mutation or on startup.
    fn finish_committed_audit(
        &mut self,
        lock: &AuditLockGuard,
        prepared: PreparedAuditWrite,
        action: &'static str,
    ) {
        match self.audit.commit_prepared_locked(lock, prepared) {
            Ok(()) => self.clear_pending_audit_after_write(),
            Err(err) => {
                self.has_pending_audit = true;
                tracing::error!(
                    action,
                    error = %err,
                    "audit log write failed after SQLite commit; staged _pending_audit retained for replay"
                );
            }
        }
    }

    fn ensure_no_pending_audit(&mut self, lock: &AuditLockGuard) -> Result<(), StoreError> {
        if self.has_pending_audit {
            flush_pending_audit_locked(&self.conn, &mut self.audit, lock)?;
            self.has_pending_audit = false;
        }
        Ok(())
    }

    fn create_key(&mut self, input: CreateKeyInput) -> Result<CreatedVirtualKey, StoreError> {
        let name = validate_key_name(&input.name)?;
        let notes = validate_key_notes(input.notes.as_deref().unwrap_or(""))?;
        let id = mint_id(&self.rng)?;
        let key_prefix = key_prefix_for_id(&id);
        let (secret_raw, secret_hash) = mint_secret(&self.rng)?;
        let secret = format_virtual_key(&id, &secret_raw);
        let now = now_unix_ms();

        let audit_lock = lock_audit_exclusive(self.audit.dir())?;
        self.ensure_no_pending_audit(&audit_lock)?;

        let event = AuditEvent {
            ts_ms: now,
            action: "key.create".to_string(),
            target_id: Some(id.clone()),
            detail: serde_json::json!({
                "name": name,
                "key_prefix": key_prefix,
            }),
        };

        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        tx.execute(
            "INSERT INTO virtual_keys (
                id, name, key_prefix, secret_hash, enabled, notes,
                created_at_ms, updated_at_ms, rotated_at_ms, revoked_at_ms, last_used_at_ms
             ) VALUES (?1, ?2, ?3, ?4, 1, ?5, ?6, ?6, NULL, NULL, NULL)",
            params![id, name, key_prefix, secret_hash.as_slice(), notes, now],
        )?;

        let prepared = self.audit.prepare_locked(&audit_lock, &event)?;
        stage_pending_audit(&tx, prepared.event_json(), now)?;
        tx.commit()?;

        swap_cache_entry(
            &self.cache,
            &id,
            Some(CachedKey {
                id: id.clone(),
                name: name.clone(),
                key_prefix: key_prefix.clone(),
                secret_hash,
            }),
        );

        self.finish_committed_audit(&audit_lock, prepared, "key.create");

        let record = VirtualKeyRecord {
            id,
            name,
            key_prefix,
            enabled: true,
            notes,
            created_at_ms: now,
            updated_at_ms: now,
            rotated_at_ms: None,
            revoked_at_ms: None,
            last_used_at_ms: None,
        };

        Ok(CreatedVirtualKey {
            key: record,
            secret,
        })
    }

    fn update_key(
        &mut self,
        id: &str,
        input: UpdateKeyInput,
    ) -> Result<VirtualKeyRecord, StoreError> {
        let audit_lock = lock_audit_exclusive(self.audit.dir())?;
        self.ensure_no_pending_audit(&audit_lock)?;

        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let (existing, secret_hash) = query_key_with_hash(&tx, id)?
            .ok_or_else(|| StoreError::NotFound(format!("virtual key not found: {id}")))?;
        if existing.revoked_at_ms.is_some() {
            return Err(StoreError::Conflict(
                "cannot modify a revoked virtual key".to_string(),
            ));
        }

        let new_name = match input.name {
            Some(ref n) => validate_key_name(n)?,
            None => existing.name.clone(),
        };
        let new_notes = match input.notes {
            Some(ref n) => validate_key_notes(n)?,
            None => existing.notes.clone(),
        };
        let new_enabled = input.enabled.unwrap_or(existing.enabled);
        let now = now_unix_ms();

        tx.execute(
            "UPDATE virtual_keys
             SET name = ?2, notes = ?3, enabled = ?4, updated_at_ms = ?5
             WHERE id = ?1",
            params![id, new_name, new_notes, i64::from(new_enabled), now],
        )?;

        let event = AuditEvent {
            ts_ms: now,
            action: "key.update".to_string(),
            target_id: Some(id.to_string()),
            detail: serde_json::json!({
                "name": new_name,
                "enabled": new_enabled,
            }),
        };
        let prepared = self.audit.prepare_locked(&audit_lock, &event)?;
        stage_pending_audit(&tx, prepared.event_json(), now)?;
        tx.commit()?;

        let updated = VirtualKeyRecord {
            name: new_name.clone(),
            notes: new_notes,
            enabled: new_enabled,
            updated_at_ms: now,
            ..existing
        };

        if new_enabled {
            swap_cache_entry(
                &self.cache,
                id,
                Some(CachedKey {
                    id: id.to_string(),
                    name: new_name,
                    key_prefix: updated.key_prefix.clone(),
                    secret_hash,
                }),
            );
        } else {
            swap_cache_entry(&self.cache, id, None);
        }

        self.finish_committed_audit(&audit_lock, prepared, "key.update");

        Ok(updated)
    }

    fn rotate_key(&mut self, id: &str) -> Result<CreatedVirtualKey, StoreError> {
        let audit_lock = lock_audit_exclusive(self.audit.dir())?;
        self.ensure_no_pending_audit(&audit_lock)?;

        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let existing = query_key_by_id(&tx, id)?
            .ok_or_else(|| StoreError::NotFound(format!("virtual key not found: {id}")))?;
        if existing.revoked_at_ms.is_some() {
            return Err(StoreError::Conflict(
                "cannot rotate a revoked virtual key".to_string(),
            ));
        }

        let (secret_raw, secret_hash) = mint_secret(&self.rng)?;
        let secret = format_virtual_key(&existing.id, &secret_raw);
        let now = now_unix_ms();

        tx.execute(
            "UPDATE virtual_keys
             SET secret_hash = ?2, rotated_at_ms = ?3, updated_at_ms = ?3
             WHERE id = ?1",
            params![id, secret_hash.as_slice(), now],
        )?;

        let event = AuditEvent {
            ts_ms: now,
            action: "key.rotate".to_string(),
            target_id: Some(existing.id.clone()),
            detail: serde_json::json!({
                "key_prefix": existing.key_prefix,
            }),
        };
        let prepared = self.audit.prepare_locked(&audit_lock, &event)?;
        stage_pending_audit(&tx, prepared.event_json(), now)?;
        tx.commit()?;

        let updated = VirtualKeyRecord {
            updated_at_ms: now,
            rotated_at_ms: Some(now),
            ..existing
        };

        if updated.enabled {
            swap_cache_entry(
                &self.cache,
                id,
                Some(CachedKey {
                    id: updated.id.clone(),
                    name: updated.name.clone(),
                    key_prefix: updated.key_prefix.clone(),
                    secret_hash,
                }),
            );
        } else {
            swap_cache_entry(&self.cache, id, None);
        }

        self.finish_committed_audit(&audit_lock, prepared, "key.rotate");

        Ok(CreatedVirtualKey {
            key: updated,
            secret,
        })
    }

    fn revoke_key(&mut self, id: &str) -> Result<VirtualKeyRecord, StoreError> {
        let audit_lock = lock_audit_exclusive(self.audit.dir())?;
        self.ensure_no_pending_audit(&audit_lock)?;

        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let existing = query_key_by_id(&tx, id)?
            .ok_or_else(|| StoreError::NotFound(format!("virtual key not found: {id}")))?;
        let now = now_unix_ms();

        tx.execute(
            "UPDATE virtual_keys
             SET revoked_at_ms = COALESCE(revoked_at_ms, ?2),
                 enabled = 0,
                 updated_at_ms = ?2
             WHERE id = ?1",
            params![id, now],
        )?;

        let event = AuditEvent {
            ts_ms: now,
            action: "key.revoke".to_string(),
            target_id: Some(existing.id.clone()),
            detail: serde_json::json!({
                "key_prefix": existing.key_prefix,
            }),
        };
        let prepared = self.audit.prepare_locked(&audit_lock, &event)?;
        stage_pending_audit(&tx, prepared.event_json(), now)?;
        tx.commit()?;

        swap_cache_entry(&self.cache, id, None);

        self.finish_committed_audit(&audit_lock, prepared, "key.revoke");

        let revoked_at_ms = existing.revoked_at_ms.or(Some(now));
        Ok(VirtualKeyRecord {
            enabled: false,
            updated_at_ms: now,
            revoked_at_ms,
            ..existing
        })
    }

    fn flush_last_used(&mut self, batch: &[(String, i64)]) -> Result<(), StoreError> {
        if batch.is_empty() {
            return Ok(());
        }
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        {
            let mut stmt = tx.prepare_cached(
                "UPDATE virtual_keys
                 SET last_used_at_ms = MAX(COALESCE(last_used_at_ms, 0), ?2)
                 WHERE id = ?1",
            )?;
            for (key_id, ts_ms) in batch {
                stmt.execute(params![key_id, ts_ms])?;
            }
        }
        tx.commit()?;
        Ok(())
    }

    fn get_setting(&self, key: &str) -> Result<Option<GatewaySetting>, StoreError> {
        validate_setting_key(key)?;
        self.conn
            .query_row(
                "SELECT key, value_json, updated_at_ms
                 FROM gateway_settings
                 WHERE key = ?1",
                [key],
                |row| {
                    Ok(GatewaySetting {
                        key: row.get(0)?,
                        value_json: row.get(1)?,
                        updated_at_ms: row.get(2)?,
                    })
                },
            )
            .optional()
            .map_err(StoreError::from)
    }

    fn set_setting(&mut self, key: &str, value_json: &str) -> Result<GatewaySetting, StoreError> {
        validate_setting_key(key)?;
        validate_setting_json(value_json)?;
        let now = now_unix_ms();

        let audit_lock = lock_audit_exclusive(self.audit.dir())?;
        self.ensure_no_pending_audit(&audit_lock)?;

        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        tx.execute(
            "INSERT INTO gateway_settings (key, value_json, updated_at_ms)
             VALUES (?1, ?2, ?3)
             ON CONFLICT(key) DO UPDATE SET
               value_json = excluded.value_json,
               updated_at_ms = excluded.updated_at_ms",
            params![key, value_json, now],
        )?;

        let event = AuditEvent {
            ts_ms: now,
            action: "setting.update".to_string(),
            target_id: Some(key.to_string()),
            detail: serde_json::json!({ "key": key }),
        };
        let prepared = self.audit.prepare_locked(&audit_lock, &event)?;
        stage_pending_audit(&tx, prepared.event_json(), now)?;
        tx.commit()?;

        self.finish_committed_audit(&audit_lock, prepared, "setting.update");

        Ok(GatewaySetting {
            key: key.to_string(),
            value_json: value_json.to_string(),
            updated_at_ms: now,
        })
    }
}

/// Opens `gateway.db` and `gateway-audit.jsonl`, replays any uncommitted crash-recovery
/// audit record, warms the in-memory virtual-key cache, and spawns the dedicated
/// `AdminWriter` OS thread.
pub fn spawn_admin_writer(
    data_dir: &Path,
) -> Result<(AdminHandle, JoinHandle<Result<(), StoreError>>), StoreError> {
    let conn = open_and_migrate_gateway_db(data_dir)?;
    let mut audit = AuditLog::open(data_dir)?;
    {
        let lock = lock_audit_exclusive(audit.dir())?;
        flush_pending_audit_locked(&conn, &mut audit, &lock)?;
    }
    let initial_cache = load_active_cache(&conn)?;
    let cache = Arc::new(RwLock::new(Arc::new(initial_cache)));
    let verifier = KeyVerifier {
        cache: Arc::clone(&cache),
    };

    let (tx, rx) = mpsc::sync_channel::<AdminCmd>(ADMIN_CHANNEL_CAPACITY);
    let mut state = AdminWriterState {
        conn,
        audit,
        cache,
        rng: SystemRandom::new(),
        has_pending_audit: false,
    };

    let join_handle = thread::Builder::new()
        .name("gateway-admin-writer".to_string())
        .spawn(move || -> Result<(), StoreError> {
            while let Ok(cmd) = rx.recv() {
                if matches!(cmd, AdminCmd::Shutdown) {
                    break;
                }
                state.handle_cmd(cmd);
            }
            drop(rx);
            if let Err(err) = checkpoint_wal(&state.conn, WalCheckpointMode::Truncate) {
                tracing::warn!(error = %err, "gateway.db WAL truncate checkpoint failed on shutdown");
            }
            if let Err((_, err)) = state.conn.close() {
                return Err(StoreError::Sqlite(err));
            }
            Ok(())
        })?;

    Ok((AdminHandle { tx, verifier }, join_handle))
}

impl AdminHandle {
    pub fn verifier(&self) -> KeyVerifier {
        self.verifier.clone()
    }

    pub fn verify(&self, token: &str) -> Option<VerifiedKey> {
        self.verifier.verify(token)
    }

    pub(crate) fn sender(&self) -> mpsc::SyncSender<AdminCmd> {
        self.tx.clone()
    }

    pub(crate) async fn request_shutdown(&self) {
        let _ = self.send_cmd(AdminCmd::Shutdown).await;
    }

    async fn send_cmd(&self, cmd: AdminCmd) -> Result<(), StoreError> {
        let tx = self.tx.clone();
        tokio::task::spawn_blocking(move || tx.send(cmd))
            .await
            .map_err(|_| StoreError::Closed)?
            .map_err(|_| StoreError::Closed)
    }

    pub async fn list_keys(&self) -> Result<Vec<VirtualKeyRecord>, StoreError> {
        let (reply, rx) = oneshot::channel();
        self.send_cmd(AdminCmd::ListKeys { reply }).await?;
        rx.await.map_err(|_| StoreError::Closed)?
    }

    pub async fn get_key(
        &self,
        id: impl Into<String>,
    ) -> Result<Option<VirtualKeyRecord>, StoreError> {
        let (reply, rx) = oneshot::channel();
        self.send_cmd(AdminCmd::GetKey {
            id: id.into(),
            reply,
        })
        .await?;
        rx.await.map_err(|_| StoreError::Closed)?
    }

    pub async fn create_key(&self, input: CreateKeyInput) -> Result<CreatedVirtualKey, StoreError> {
        let (reply, rx) = oneshot::channel();
        self.send_cmd(AdminCmd::CreateKey { input, reply }).await?;
        rx.await.map_err(|_| StoreError::Closed)?
    }

    pub async fn update_key(
        &self,
        id: impl Into<String>,
        input: UpdateKeyInput,
    ) -> Result<VirtualKeyRecord, StoreError> {
        let (reply, rx) = oneshot::channel();
        self.send_cmd(AdminCmd::UpdateKey {
            id: id.into(),
            input,
            reply,
        })
        .await?;
        rx.await.map_err(|_| StoreError::Closed)?
    }

    pub async fn rotate_key(&self, id: impl Into<String>) -> Result<CreatedVirtualKey, StoreError> {
        let (reply, rx) = oneshot::channel();
        self.send_cmd(AdminCmd::RotateKey {
            id: id.into(),
            reply,
        })
        .await?;
        rx.await.map_err(|_| StoreError::Closed)?
    }

    pub async fn revoke_key(&self, id: impl Into<String>) -> Result<VirtualKeyRecord, StoreError> {
        let (reply, rx) = oneshot::channel();
        self.send_cmd(AdminCmd::RevokeKey {
            id: id.into(),
            reply,
        })
        .await?;
        rx.await.map_err(|_| StoreError::Closed)?
    }

    pub async fn flush_last_used(&self, batch: Vec<(String, i64)>) -> Result<(), StoreError> {
        self.send_cmd(AdminCmd::FlushLastUsed { batch }).await
    }

    pub async fn get_setting(
        &self,
        key: impl Into<String>,
    ) -> Result<Option<GatewaySetting>, StoreError> {
        let (reply, rx) = oneshot::channel();
        self.send_cmd(AdminCmd::GetSetting {
            key: key.into(),
            reply,
        })
        .await?;
        rx.await.map_err(|_| StoreError::Closed)?
    }

    pub async fn set_setting(
        &self,
        key: impl Into<String>,
        value_json: impl Into<String>,
    ) -> Result<GatewaySetting, StoreError> {
        let (reply, rx) = oneshot::channel();
        self.send_cmd(AdminCmd::SetSetting {
            key: key.into(),
            value_json: value_json.into(),
            reply,
        })
        .await?;
        rx.await.map_err(|_| StoreError::Closed)?
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fs_sec::{AUDIT_LOG_FILENAME, AuditEvent};
    use crate::store::migrations::open_and_migrate_gateway_db;
    use base64::engine::general_purpose::URL_SAFE_NO_PAD;
    use ring::digest::{SHA256, digest};
    use std::fs;
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicU64, Ordering};

    struct TempDir(PathBuf);

    impl TempDir {
        fn new(prefix: &str) -> Self {
            static COUNTER: AtomicU64 = AtomicU64::new(0);
            let n = COUNTER.fetch_add(1, Ordering::Relaxed);
            let path = std::env::temp_dir().join(format!(
                "chaldea-gw-keys-{prefix}-{}-{n}",
                std::process::id()
            ));
            let _ = fs::remove_dir_all(&path);
            Self(path)
        }

        fn path(&self) -> &Path {
            &self.0
        }
    }

    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    #[test]
    fn fixed_offset_parser_handles_underscores_and_hyphens_in_id_and_secret() {
        // 0xfb, 0xff, 0xfe encodes in base64url as "-__-" (contains both '-' and '_').
        let id_bytes = [0xfb, 0xff, 0xfe, 0xfb, 0xff, 0xfe, 0xfb, 0xff, 0xfe];
        let id = URL_SAFE_NO_PAD.encode(id_bytes);
        assert_eq!(id.len(), 12);
        assert!(id.contains('_') && id.contains('-'));

        let mut secret_bytes = [0u8; 32];
        for (i, b) in secret_bytes.iter_mut().enumerate() {
            *b = match i % 3 {
                0 => 0xfb,
                1 => 0xff,
                _ => 0xfe,
            };
        }
        let secret_b64 = URL_SAFE_NO_PAD.encode(secret_bytes);
        assert_eq!(secret_b64.len(), 43);
        assert!(secret_b64.contains('_') && secret_b64.contains('-'));

        let full = format!("{VIRTUAL_KEY_PREFIX}{id}_{secret_b64}");
        let parsed = parse_virtual_key(&full).expect("fixed-offset parser must accept '_' and '-'");
        assert_eq!(parsed.id, id);
        assert_eq!(parsed.secret_raw, secret_bytes);

        // Static / wrong-prefix / wrong-length keys must be rejected.
        assert!(parse_virtual_key("sk-chaldea-static-key").is_none());
        assert!(parse_virtual_key(&full[..full.len() - 1]).is_none());
        assert!(parse_virtual_key(&format!("{full}A")).is_none());
    }

    #[tokio::test]
    async fn virtual_key_lifecycle_audit_and_underscore_key_rotation() {
        let dir = TempDir::new("lifecycle");

        // Pre-seed a key whose id AND secret contain both '_' and '-' to verify
        // reload-from-disk + constant-time verify + rotate end-to-end.
        let seeded_id_bytes = [0xfb, 0xff, 0xfe, 0xfb, 0xff, 0xfe, 0xfb, 0xff, 0xfe];
        let seeded_id = URL_SAFE_NO_PAD.encode(seeded_id_bytes);
        assert!(seeded_id.contains('_') && seeded_id.contains('-'));
        let mut seeded_secret_raw = [0u8; 32];
        for (i, b) in seeded_secret_raw.iter_mut().enumerate() {
            *b = match i % 3 {
                0 => 0xfb,
                1 => 0xff,
                _ => 0xfe,
            };
        }
        let seeded_secret_b64 = URL_SAFE_NO_PAD.encode(seeded_secret_raw);
        assert!(seeded_secret_b64.contains('_') && seeded_secret_b64.contains('-'));
        let seeded_token = format!("{VIRTUAL_KEY_PREFIX}{seeded_id}_{seeded_secret_b64}");
        let seeded_hash = digest(&SHA256, &seeded_secret_raw);
        {
            let conn = open_and_migrate_gateway_db(dir.path()).unwrap();
            conn.execute(
                "INSERT INTO virtual_keys (id, name, key_prefix, secret_hash, enabled, notes, created_at_ms, updated_at_ms)
                 VALUES (?1, ?2, ?3, ?4, 1, '', 1000, 1000)",
                rusqlite::params![
                    seeded_id,
                    "seeded-underscore",
                    format!("{VIRTUAL_KEY_PREFIX}{seeded_id}"),
                    seeded_hash.as_ref()
                ],
            )
            .unwrap();
        }

        let (admin, handle) = spawn_admin_writer(dir.path()).expect("spawn admin writer");

        // Seeded key with '_' and '-' verifies cleanly and rotates cleanly.
        let verified_seeded = admin
            .verify(&seeded_token)
            .expect("seeded key with '_' and '-' must verify");
        assert_eq!(verified_seeded.id, seeded_id);

        let rotated_seeded = admin
            .rotate_key(&seeded_id)
            .await
            .expect("rotate seeded key");
        assert_eq!(rotated_seeded.key.id, seeded_id);
        assert!(rotated_seeded.key.rotated_at_ms.is_some());
        assert!(
            admin.verify(&seeded_token).is_none(),
            "old secret must fail after rotation"
        );
        assert!(
            admin.verify(&rotated_seeded.secret).is_some(),
            "new secret must verify after rotation"
        );

        // Create a fresh key.
        let created = admin
            .create_key(CreateKeyInput {
                name: "  operator-cli  ".to_string(),
                notes: Some("local dev".to_string()),
            })
            .await
            .expect("create key");
        assert_eq!(created.key.name, "operator-cli");
        assert_eq!(
            created.key.key_prefix,
            format!("{VIRTUAL_KEY_PREFIX}{}", created.key.id)
        );
        assert!(created.key.enabled);
        assert!(created.key.revoked_at_ms.is_none());

        // Verify valid secret, reject tampered secret and static keys.
        let verified = admin.verify(&created.secret).expect("valid key verifies");
        assert_eq!(verified.id, created.key.id);
        assert_eq!(verified.name, "operator-cli");

        let mut tampered = created.secret.clone();
        let last = tampered.pop().unwrap();
        tampered.push(if last == 'A' { 'B' } else { 'A' });
        assert!(admin.verify(&tampered).is_none());
        assert!(admin.verify("sk-uplink-static-token").is_none());

        // Disable -> verify fails; re-enable -> verify succeeds.
        let updated = admin
            .update_key(
                &created.key.id,
                UpdateKeyInput {
                    name: Some("operator-cli-v2".to_string()),
                    notes: Some("disabled temporarily".to_string()),
                    enabled: Some(false),
                },
            )
            .await
            .expect("disable key");
        assert!(!updated.enabled);
        assert_eq!(updated.name, "operator-cli-v2");
        assert!(admin.verify(&created.secret).is_none());

        let reenabled = admin
            .update_key(
                &created.key.id,
                UpdateKeyInput {
                    enabled: Some(true),
                    ..Default::default()
                },
            )
            .await
            .expect("re-enable key");
        assert!(reenabled.enabled);
        assert_eq!(
            admin.verify(&created.secret).unwrap().name,
            "operator-cli-v2"
        );

        // Out-of-order FlushLastUsed keeps MAX timestamp.
        admin
            .flush_last_used(vec![
                (created.key.id.clone(), 20_000),
                (created.key.id.clone(), 15_000),
            ])
            .await
            .expect("flush last_used");
        admin
            .flush_last_used(vec![(created.key.id.clone(), 18_000)])
            .await
            .expect("older flush last_used");
        let fetched = admin
            .get_key(&created.key.id)
            .await
            .unwrap()
            .expect("key exists");
        assert_eq!(fetched.last_used_at_ms, Some(20_000));

        // Revoke -> verify fails permanently, cannot rotate or re-enable.
        let revoked = admin.revoke_key(&created.key.id).await.expect("revoke key");
        assert!(revoked.revoked_at_ms.is_some());
        assert!(!revoked.enabled);
        assert!(admin.verify(&created.secret).is_none());
        assert!(matches!(
            admin.rotate_key(&created.key.id).await,
            Err(StoreError::Conflict(_))
        ));
        assert!(matches!(
            admin
                .update_key(
                    &created.key.id,
                    UpdateKeyInput {
                        enabled: Some(true),
                        ..Default::default()
                    },
                )
                .await,
            Err(StoreError::Conflict(_))
        ));

        // Settings roundtrip.
        let set = admin
            .set_setting("retention_days", "30")
            .await
            .expect("set setting");
        assert_eq!(set.value_json, "30");
        let got = admin
            .get_setting("retention_days")
            .await
            .unwrap()
            .expect("setting exists");
        assert_eq!(got.value_json, "30");

        // Validation rejects empty/control-char names.
        assert!(
            admin
                .create_key(CreateKeyInput {
                    name: "   ".to_string(),
                    notes: None,
                })
                .await
                .is_err()
        );
        assert!(
            admin
                .create_key(CreateKeyInput {
                    name: "bad\nname".to_string(),
                    notes: None,
                })
                .await
                .is_err()
        );

        // Audit trail contains every mutating action and zero raw secrets.
        let audit_text = fs::read_to_string(dir.path().join(AUDIT_LOG_FILENAME)).unwrap();
        assert!(!audit_text.contains(&created.secret));
        assert!(!audit_text.contains(&rotated_seeded.secret));
        let events: Vec<AuditEvent> = audit_text
            .lines()
            .map(|l| serde_json::from_str(l).unwrap())
            .collect();
        let actions: Vec<&str> = events.iter().map(|e| e.action.as_str()).collect();
        assert!(actions.contains(&"key.rotate"));
        assert!(actions.contains(&"key.create"));
        assert!(actions.contains(&"key.update"));
        assert!(actions.contains(&"key.revoke"));
        assert!(actions.contains(&"setting.update"));

        // Clean shutdown.
        drop(admin);
        handle
            .join()
            .expect("join thread")
            .expect("clean admin shutdown");
    }

    #[tokio::test]
    async fn audit_append_failure_rolls_back_all_mutations_atomically() {
        let dir = TempDir::new("audit-fail-atomic");
        let (admin, handle) = spawn_admin_writer(dir.path()).expect("spawn admin writer");

        let k_disable = admin
            .create_key(CreateKeyInput {
                name: "k-disable".to_string(),
                notes: Some("orig-notes".to_string()),
            })
            .await
            .unwrap();
        let k_rotate = admin
            .create_key(CreateKeyInput {
                name: "k-rotate".to_string(),
                notes: None,
            })
            .await
            .unwrap();
        let k_revoke = admin
            .create_key(CreateKeyInput {
                name: "k-revoke".to_string(),
                notes: None,
            })
            .await
            .unwrap();
        admin.set_setting("retention_days", "30").await.unwrap();

        assert!(admin.verify(&k_disable.secret).is_some());
        assert!(admin.verify(&k_rotate.secret).is_some());
        assert!(admin.verify(&k_revoke.secret).is_some());

        // Replace gateway-audit.jsonl with a directory so AuditLog::append fails reliably
        // regardless of process UID while gateway.db remains writable.
        let audit_path = dir.path().join(AUDIT_LOG_FILENAME);
        fs::remove_file(&audit_path).unwrap();
        fs::create_dir(&audit_path).unwrap();

        // 1. create_key rolls back transaction: row never persisted and never cached.
        assert!(
            admin
                .create_key(CreateKeyInput {
                    name: "k-unissued".to_string(),
                    notes: None,
                })
                .await
                .is_err()
        );
        let keys_after_failed_create = admin.list_keys().await.unwrap();
        assert_eq!(keys_after_failed_create.len(), 3);

        // 2. update_key rolls back transaction: SQLite and cache retain exact previous state.
        assert!(
            admin
                .update_key(
                    &k_disable.key.id,
                    UpdateKeyInput {
                        name: Some("mutated-name".to_string()),
                        notes: Some("mutated-notes".to_string()),
                        enabled: Some(false),
                    },
                )
                .await
                .is_err()
        );
        let disable_row = admin.get_key(&k_disable.key.id).await.unwrap().unwrap();
        assert!(disable_row.enabled);
        assert_eq!(disable_row.name, "k-disable");
        assert_eq!(disable_row.notes, "orig-notes");
        assert!(
            admin.verify(&k_disable.secret).is_some(),
            "failed update_key must not evict key from auth cache"
        );

        // 3. rotate_key rolls back transaction: old secret stays valid in SQLite and cache!
        assert!(admin.rotate_key(&k_rotate.key.id).await.is_err());
        let rotate_row = admin.get_key(&k_rotate.key.id).await.unwrap().unwrap();
        assert!(rotate_row.rotated_at_ms.is_none());
        assert!(
            admin.verify(&k_rotate.secret).is_some(),
            "failed rotate_key must keep old secret valid so credential is never silently lost"
        );

        // 4. revoke_key rolls back transaction: key remains active in SQLite and cache.
        assert!(admin.revoke_key(&k_revoke.key.id).await.is_err());
        let revoke_row = admin.get_key(&k_revoke.key.id).await.unwrap().unwrap();
        assert!(revoke_row.revoked_at_ms.is_none());
        assert!(revoke_row.enabled);
        assert!(
            admin.verify(&k_revoke.secret).is_some(),
            "failed revoke_key must keep key intact in auth cache"
        );

        // 5. set_setting rolls back transaction: previous setting value stays intact.
        assert!(admin.set_setting("retention_days", "7").await.is_err());
        let setting_after = admin
            .get_setting("retention_days")
            .await
            .unwrap()
            .expect("original setting must survive failed update");
        assert_eq!(setting_after.value_json, "30");

        drop(admin);
        handle
            .join()
            .expect("join thread")
            .expect("clean admin shutdown");

        // Reopen fresh from disk after removing the obstructing directory to verify SQLite
        // itself rolled back every mutation (zero drift between cache and disk).
        fs::remove_dir(&audit_path).unwrap();
        let (reopened, handle2) = spawn_admin_writer(dir.path()).expect("reopen admin writer");
        assert_eq!(reopened.list_keys().await.unwrap().len(), 3);
        assert!(reopened.verify(&k_disable.secret).is_some());
        assert!(reopened.verify(&k_rotate.secret).is_some());
        assert!(reopened.verify(&k_revoke.secret).is_some());
        assert_eq!(
            reopened
                .get_setting("retention_days")
                .await
                .unwrap()
                .unwrap()
                .value_json,
            "30"
        );
        drop(reopened);
        handle2.join().unwrap().unwrap();
    }

    #[tokio::test]
    async fn corrupt_secret_hash_length_maps_to_internal_store_error() {
        let dir = TempDir::new("corrupt-hash");
        {
            let conn = open_and_migrate_gateway_db(dir.path()).unwrap();
            conn.execute(
                "INSERT INTO virtual_keys (id, name, key_prefix, secret_hash, enabled, notes, created_at_ms, updated_at_ms)
                 VALUES ('badhash00001', 'bad', 'sk-chaldea-vk_badhash00001', ?1, 1, '', 1000, 1000)",
                rusqlite::params![&[1u8, 2, 3][..]],
            )
            .unwrap();
        }
        let err = match spawn_admin_writer(dir.path()) {
            Ok(_) => panic!("corrupt secret_hash must fail startup"),
            Err(err) => err,
        };
        assert!(
            matches!(err, StoreError::Internal(_)),
            "expected StoreError::Internal, got {err:?}"
        );

        // Also test update_key on a disabled row with a corrupt hash.
        let dir2 = TempDir::new("corrupt-hash-update");
        {
            let conn = open_and_migrate_gateway_db(dir2.path()).unwrap();
            conn.execute(
                "INSERT INTO virtual_keys (id, name, key_prefix, secret_hash, enabled, notes, created_at_ms, updated_at_ms)
                 VALUES ('badhash00002', 'bad-dis', 'sk-chaldea-vk_badhash00002', ?1, 0, '', 1000, 1000)",
                rusqlite::params![&[1u8, 2, 3][..]],
            )
            .unwrap();
        }
        let (admin, handle) = spawn_admin_writer(dir2.path()).unwrap();
        let upd_err = admin
            .update_key(
                "badhash00002",
                UpdateKeyInput {
                    enabled: Some(true),
                    ..Default::default()
                },
            )
            .await
            .expect_err("corrupt hash on update must fail");
        assert!(
            matches!(upd_err, StoreError::Internal(_)),
            "expected StoreError::Internal on corrupt update_key, got {upd_err:?}"
        );
        drop(admin);
        handle.join().unwrap().unwrap();
    }

    #[tokio::test]
    async fn debug_formatting_redacts_secrets_and_notes_normalize_crlf() {
        let dir = TempDir::new("debug-crlf");
        let (admin, handle) = spawn_admin_writer(dir.path()).expect("spawn admin writer");

        // CRLF multi-line notes are accepted and normalized to LF.
        let created = admin
            .create_key(CreateKeyInput {
                name: "crlf-key".to_string(),
                notes: Some("line1\r\nline2\r\n\tindented".to_string()),
            })
            .await
            .expect("CRLF notes must be accepted");
        assert_eq!(created.key.notes, "line1\nline2\n\tindented");

        // Lone CR control character is still rejected.
        assert!(
            admin
                .create_key(CreateKeyInput {
                    name: "lone-cr".to_string(),
                    notes: Some("bad\rnote".to_string()),
                })
                .await
                .is_err()
        );

        // Debug representations must redact raw secret material.
        let created_dbg = format!("{created:?}");
        assert!(created_dbg.contains("[REDACTED]"));
        assert!(!created_dbg.contains(&created.secret));
        let secret_part = created
            .secret
            .rsplit_once('_')
            .map(|(_, s)| s)
            .expect("virtual key has secret suffix");
        assert!(!created_dbg.contains(secret_part));

        let parsed = parse_virtual_key(&created.secret).expect("parse created virtual key");
        let parsed_dbg = format!("{parsed:?}");
        assert!(parsed_dbg.contains("[REDACTED]"));
        assert!(parsed_dbg.contains(parsed.id));
        assert!(!parsed_dbg.contains(&format!("{:?}", parsed.secret_raw)));

        drop(admin);
        handle
            .join()
            .expect("join thread")
            .expect("clean admin shutdown");
    }

    #[tokio::test]
    async fn tx_commit_failure_writes_zero_phantom_audit_lines() {
        let dir = TempDir::new("commit-fail-no-phantom");
        let (admin, handle) = spawn_admin_writer(dir.path()).expect("spawn admin writer");
        let existing = admin
            .create_key(CreateKeyInput {
                name: "base-key".to_string(),
                notes: Some("orig".to_string()),
            })
            .await
            .unwrap();
        admin.set_setting("k1", "1").await.unwrap();
        drop(admin);
        handle.join().unwrap().unwrap();

        let audit_path = dir.path().join(AUDIT_LOG_FILENAME);
        let audit_before = fs::read_to_string(&audit_path).unwrap();
        let line_count_before = audit_before.lines().count();
        assert_eq!(line_count_before, 2);

        // Install a deferred FK check triggered when `_pending_audit` is staged so
        // `prepare_locked` and all statements inside `tx` succeed, and `tx.commit()` itself fails.
        {
            let conn = open_and_migrate_gateway_db(dir.path()).unwrap();
            conn.execute_batch(
                "CREATE TABLE test_fk_parent (id INTEGER PRIMARY KEY);
                 CREATE TABLE test_fk_child (
                     parent_id INTEGER REFERENCES test_fk_parent(id) DEFERRABLE INITIALLY DEFERRED
                 );
                 CREATE TRIGGER test_fail_on_commit
                 AFTER INSERT ON gateway_settings
                 WHEN NEW.key = '_pending_audit'
                 BEGIN
                     INSERT INTO test_fk_child (parent_id) VALUES (999999);
                 END;
                 CREATE TRIGGER test_fail_on_commit_upd
                 AFTER UPDATE ON gateway_settings
                 WHEN NEW.key = '_pending_audit'
                 BEGIN
                     INSERT INTO test_fk_child (parent_id) VALUES (999999);
                 END;",
            )
            .unwrap();
        }

        let (admin, handle) = spawn_admin_writer(dir.path()).expect("reopen with commit failure");
        assert!(matches!(
            admin
                .create_key(CreateKeyInput {
                    name: "phantom-create".to_string(),
                    notes: None,
                })
                .await,
            Err(StoreError::Sqlite(_))
        ));
        assert!(matches!(
            admin
                .update_key(
                    &existing.key.id,
                    UpdateKeyInput {
                        name: Some("phantom-update".to_string()),
                        enabled: Some(false),
                        ..Default::default()
                    },
                )
                .await,
            Err(StoreError::Sqlite(_))
        ));
        assert!(matches!(
            admin.rotate_key(&existing.key.id).await,
            Err(StoreError::Sqlite(_))
        ));
        assert!(matches!(
            admin.revoke_key(&existing.key.id).await,
            Err(StoreError::Sqlite(_))
        ));
        assert!(matches!(
            admin.set_setting("k1", "2").await,
            Err(StoreError::Sqlite(_))
        ));

        // Zero phantom lines were appended to gateway-audit.jsonl and auth cache stayed intact.
        let audit_after = fs::read_to_string(&audit_path).unwrap();
        assert_eq!(audit_after, audit_before);
        assert_eq!(audit_after.lines().count(), line_count_before);
        assert!(admin.verify(&existing.secret).is_some());
        assert_eq!(admin.list_keys().await.unwrap().len(), 1);
        assert_eq!(
            admin.get_setting("k1").await.unwrap().unwrap().value_json,
            "1"
        );

        drop(admin);
        handle.join().unwrap().unwrap();
    }

    #[tokio::test]
    async fn startup_replays_pending_audit_once_and_deduplicates_tail_line() {
        let dir = TempDir::new("pending-audit-replay");
        let (admin, handle) = spawn_admin_writer(dir.path()).expect("spawn admin writer");
        // Public setting APIs reject the reserved recovery key.
        assert!(matches!(
            admin.get_setting(PENDING_AUDIT_SETTING_KEY).await,
            Err(StoreError::InvalidInput(_))
        ));
        assert!(matches!(
            admin.set_setting(PENDING_AUDIT_SETTING_KEY, "{}").await,
            Err(StoreError::InvalidInput(_))
        ));
        drop(admin);
        handle.join().unwrap().unwrap();

        let staged_event = AuditEvent {
            ts_ms: 1_700_000_001_234,
            action: "key.create".to_string(),
            target_id: Some("recovered_key_1".to_string()),
            detail: serde_json::json!({ "name": "recovered", "key_prefix": "sk-chaldea-vk_recovered" }),
        };
        let staged_json = serde_json::to_string(&staged_event).unwrap();

        // 1. Simulate crash after tx.commit() and before audit write: `_pending_audit` is replayed.
        {
            let conn = open_and_migrate_gateway_db(dir.path()).unwrap();
            conn.execute(
                "INSERT OR REPLACE INTO gateway_settings (key, value_json, updated_at_ms)
                 VALUES (?1, ?2, ?3)",
                params![PENDING_AUDIT_SETTING_KEY, staged_json, 1_700_000_001_234i64],
            )
            .unwrap();
        }
        let (admin1, handle1) = spawn_admin_writer(dir.path()).expect("replay on startup");
        let audit_path = dir.path().join(AUDIT_LOG_FILENAME);
        let lines1: Vec<String> = fs::read_to_string(&audit_path)
            .unwrap()
            .lines()
            .map(str::to_owned)
            .collect();
        assert_eq!(lines1, vec![staged_json.clone()]);
        drop(admin1);
        handle1.join().unwrap().unwrap();

        // `_pending_audit` must have been deleted from gateway_settings.
        {
            let conn = open_and_migrate_gateway_db(dir.path()).unwrap();
            let remaining: Option<String> = conn
                .query_row(
                    "SELECT value_json FROM gateway_settings WHERE key = ?1",
                    [PENDING_AUDIT_SETTING_KEY],
                    |r| r.get(0),
                )
                .optional()
                .unwrap();
            assert_eq!(remaining, None);

            // 2. Simulate crash after audit write and before deleting `_pending_audit`:
            //    startup must deduplicate against the tail line and remove `_pending_audit`.
            conn.execute(
                "INSERT OR REPLACE INTO gateway_settings (key, value_json, updated_at_ms)
                 VALUES (?1, ?2, ?3)",
                params![PENDING_AUDIT_SETTING_KEY, staged_json, 1_700_000_001_234i64],
            )
            .unwrap();
        }
        let (admin2, handle2) = spawn_admin_writer(dir.path()).expect("dedup replay on startup");
        let lines2: Vec<String> = fs::read_to_string(&audit_path)
            .unwrap()
            .lines()
            .map(str::to_owned)
            .collect();
        assert_eq!(
            lines2,
            vec![staged_json],
            "tail-matching pending audit must not be duplicated"
        );
        drop(admin2);
        handle2.join().unwrap().unwrap();
    }

    #[tokio::test]
    async fn in_memory_key_mutation_records_match_persisted_rows_and_idempotent_revoke() {
        let dir = TempDir::new("in-mem-records");
        let (admin, handle) = spawn_admin_writer(dir.path()).expect("spawn admin writer");

        let created = admin
            .create_key(CreateKeyInput {
                name: "k-orig".to_string(),
                notes: Some("n1".to_string()),
            })
            .await
            .unwrap();
        admin
            .flush_last_used(vec![(created.key.id.clone(), 55_000)])
            .await
            .unwrap();

        let updated = admin
            .update_key(
                &created.key.id,
                UpdateKeyInput {
                    name: Some("k-upd".to_string()),
                    notes: Some("n2".to_string()),
                    enabled: Some(true),
                },
            )
            .await
            .unwrap();
        assert_eq!(updated.last_used_at_ms, Some(55_000));
        assert_eq!(
            Some(updated.clone()),
            admin.get_key(&created.key.id).await.unwrap()
        );

        let rotated = admin.rotate_key(&created.key.id).await.unwrap();
        assert_eq!(rotated.key.last_used_at_ms, Some(55_000));
        assert!(rotated.key.rotated_at_ms.is_some());
        assert_eq!(
            Some(rotated.key.clone()),
            admin.get_key(&created.key.id).await.unwrap()
        );

        let revoked1 = admin.revoke_key(&created.key.id).await.unwrap();
        assert!(!revoked1.enabled);
        let first_revoked_at = revoked1.revoked_at_ms.expect("revoked_at_ms set");
        assert_eq!(
            Some(revoked1.clone()),
            admin.get_key(&created.key.id).await.unwrap()
        );

        // Second revoke preserves original revoked_at_ms just like COALESCE(revoked_at_ms, ?2).
        let revoked2 = admin.revoke_key(&created.key.id).await.unwrap();
        assert_eq!(revoked2.revoked_at_ms, Some(first_revoked_at));
        assert_eq!(
            Some(revoked2),
            admin.get_key(&created.key.id).await.unwrap()
        );

        drop(admin);
        handle.join().unwrap().unwrap();
    }

    #[test]
    fn post_commit_audit_io_failure_preserves_committed_secrets_and_replays_pending_audit() {
        use std::os::unix::fs::PermissionsExt;

        if unsafe { libc::geteuid() } == 0 {
            // Root bypasses mode 0500 directory write checks (CAP_DAC_OVERRIDE).
            return;
        }

        struct RestoreDirMode<'a>(&'a Path);
        impl Drop for RestoreDirMode<'_> {
            fn drop(&mut self) {
                let _ = fs::set_permissions(self.0, fs::Permissions::from_mode(0o700));
            }
        }

        let dir = TempDir::new("post-commit-audit-fail");
        let conn = open_and_migrate_gateway_db(dir.path()).unwrap();
        // Use a small 220-byte rotation threshold so the first event fills `gateway-audit.jsonl`
        // and the second event triggers `needs_rotation = true` (`fs::rename` inside `dir`).
        let audit = AuditLog::open_with_max_bytes(dir.path(), 220).unwrap();
        let initial_cache = load_active_cache(&conn).unwrap();
        let cache = Arc::new(RwLock::new(Arc::new(initial_cache)));
        let verifier = KeyVerifier {
            cache: Arc::clone(&cache),
        };
        let mut state = AdminWriterState {
            conn,
            audit,
            cache,
            rng: SystemRandom::new(),
            has_pending_audit: false,
        };

        // 1. Seed one key while directory is writable (0700) so WAL/SHM/lock/audit files exist
        //    and `gateway-audit.jsonl` has non-zero bytes (>0, so next write triggers rotation).
        let base_key = state
            .create_key(CreateKeyInput {
                name: "seed-key-filling-audit-window".to_string(),
                notes: None,
            })
            .expect("seed create_key succeeds");
        assert!(verifier.verify(&base_key.secret).is_some());
        assert!(!state.has_pending_audit);

        // 2. Make directory read+execute only (0500): `prepare_locked` and `tx.commit()` succeed
        //    on already-existing files, while `commit_prepared_locked`'s rotation `fs::rename`
        //    fails with EACCES *after* SQLite commit and cache update.
        let _restore = RestoreDirMode(dir.path());
        fs::set_permissions(dir.path(), fs::Permissions::from_mode(0o500)).unwrap();

        let minted = state
            .create_key(CreateKeyInput {
                name: "minted-under-audit-io-err".to_string(),
                notes: Some("must not lose secret".to_string()),
            })
            .expect("create_key must return committed secret even when post-commit audit rotation fails");
        assert!(
            verifier.verify(&minted.secret).is_some(),
            "minted key must verify immediately in cache"
        );
        assert!(
            state.has_pending_audit,
            "has_pending_audit must remain true for deferred replay"
        );
        let staged: Option<String> = state
            .conn
            .query_row(
                "SELECT value_json FROM gateway_settings WHERE key = ?1",
                [PENDING_AUDIT_SETTING_KEY],
                |r| r.get(0),
            )
            .optional()
            .unwrap();
        assert!(
            staged
                .as_deref()
                .is_some_and(|s| s.contains(&minted.key.id)),
            "expected _pending_audit staged for minted key, got {staged:?}"
        );

        // While directory remains 0500, a subsequent mutation fails closed BEFORE committing
        // because `ensure_no_pending_audit` cannot flush the staged record yet.
        assert!(
            state.rotate_key(&base_key.key.id).is_err(),
            "subsequent mutation must block until pending audit can flush"
        );
        assert!(
            verifier.verify(&base_key.secret).is_some(),
            "blocked rotate_key must not mutate base_key"
        );

        // 3. Restore directory permissions (0700) so `set_setting` flushes `minted`'s pending audit,
        //    then induce a post-commit audit rotation failure on `rotate_key` itself to confirm
        //    newly rotated secrets are likewise preserved.
        fs::set_permissions(dir.path(), fs::Permissions::from_mode(0o700)).unwrap();
        assert!(state.set_setting("flush.trigger", "true").is_ok());
        assert!(!state.has_pending_audit);
        let audit_after_mint_replay = format!(
            "{}\n{}",
            fs::read_to_string(dir.path().join("gateway-audit.jsonl.1")).unwrap_or_default(),
            fs::read_to_string(dir.path().join(AUDIT_LOG_FILENAME)).unwrap_or_default(),
        );
        assert!(
            audit_after_mint_replay.contains(&minted.key.id),
            "replayed audit must contain minted key id: {audit_after_mint_replay}"
        );

        // Now gateway-audit.jsonl has the `setting.update` line (>0 bytes); chmod 0500
        // so `rotate_key` hits post-commit rotation EACCES.
        fs::set_permissions(dir.path(), fs::Permissions::from_mode(0o500)).unwrap();
        let rotated = state
            .rotate_key(&base_key.key.id)
            .expect("rotate_key must return new committed secret on post-commit audit I/O failure");
        assert!(verifier.verify(&base_key.secret).is_none());
        assert!(verifier.verify(&rotated.secret).is_some());
        assert!(state.has_pending_audit);

        // Restore 0700 and confirm subsequent update_key replays `key.rotate` and commits `key.update`.
        fs::set_permissions(dir.path(), fs::Permissions::from_mode(0o700)).unwrap();
        let updated = state
            .update_key(
                &base_key.key.id,
                UpdateKeyInput {
                    name: Some("replayed-and-updated".to_string()),
                    ..Default::default()
                },
            )
            .expect("update_key replays pending rotate audit and commits");
        assert_eq!(updated.name, "replayed-and-updated");
        assert!(!state.has_pending_audit);

        let all_audit = format!(
            "{}\n{}",
            fs::read_to_string(dir.path().join("gateway-audit.jsonl.1")).unwrap_or_default(),
            fs::read_to_string(dir.path().join(AUDIT_LOG_FILENAME)).unwrap_or_default(),
        );
        assert!(all_audit.contains("\"action\":\"key.rotate\""));
        assert!(all_audit.contains("\"action\":\"key.update\""));
    }
}
