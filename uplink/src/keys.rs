//! API keys: random secrets shown once, stored as SHA-256 digests.
//!
//! A key is `chu_` followed by 32 random bytes in hex. The secret has 256 bits of entropy, so
//! an unsalted digest is enough: there is nothing to guess. Keys live in `keys.toml` in the
//! configuration directory, apart from the hand-edited `uplink.toml`.

use std::fs;
use std::io::Write;
use std::os::unix::fs::{MetadataExt, OpenOptionsExt};
use std::path::{Path, PathBuf};
use std::time::SystemTime;

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::Failure;

const PREFIX: &str = "chu_";
/// Maximum allowed key lifetime for `--expires-in` (10 years).
const MAX_KEY_LIFETIME_SECS: u64 = 10 * 365 * 86_400;

/// Privilege tier attached to an API key (`read < control < admin`, CR-11).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum KeyScope {
    /// Read-only cluster, metrics, groups, cores, catalog, logs, audit, doctor, and redacted config.
    Read,
    /// Everything in `read` plus serving lifecycle control (start/stop/switch/ping groups,
    /// start/stop services & ComfyUI, full-stack control, cancel operations, benchmarks,
    /// gateway sync, cache purge, and notify test).
    Control,
    /// Full authority: everything in `control` plus fleet OS updates/reboots, model/core
    /// deletion & GC, core push/relocate, downloads, group launch/rm, and service registration.
    Admin,
}

impl KeyScope {
    pub fn parse(raw: &str) -> Result<Self, Failure> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "read" | "readonly" | "ro" => Ok(Self::Read),
            "control" | "operator" => Ok(Self::Control),
            "admin" | "maintenance" | "full" => Ok(Self::Admin),
            other => Err(format!(
                "invalid key scope '{other}'; expected one of: read, control, admin"
            )
            .into()),
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Read => "read",
            Self::Control => "control",
            Self::Admin => "admin",
        }
    }

    /// Explicit numeric privilege rank so reordering enum variants can never silently invert access.
    fn rank(self) -> u8 {
        match self {
            Self::Read => 1,
            Self::Control => 2,
            Self::Admin => 3,
        }
    }

    pub fn satisfies(self, required: Self) -> bool {
        self.rank() >= required.rank()
    }
}

fn default_scope() -> KeyScope {
    KeyScope::Admin
}

/// Parse a human-friendly duration such as `30m`, `24h`, `7d`, `90d`, or `3600s` into seconds
/// (capped at 10 years).
pub fn parse_duration_secs(raw: &str) -> Result<u64, Failure> {
    let trimmed = raw.trim().to_ascii_lowercase();
    if trimmed.is_empty() {
        return Err("duration cannot be empty (examples: 30m, 24h, 7d, 90d)".into());
    }
    let (num_str, mult): (&str, u64) = if let Some(s) = trimmed.strip_suffix('d') {
        (s, 86_400)
    } else if let Some(s) = trimmed.strip_suffix('h') {
        (s, 3_600)
    } else if let Some(s) = trimmed.strip_suffix('m') {
        (s, 60)
    } else if let Some(s) = trimmed.strip_suffix('s') {
        (s, 1)
    } else {
        return Err(format!(
            "invalid duration '{raw}'; use a suffix of s, m, h, or d (e.g. 24h, 30d)"
        )
        .into());
    };
    let value = num_str.parse::<u64>().map_err(|_| {
        format!("invalid duration '{raw}'; expected positive integer followed by s, m, h, or d")
    })?;
    if value == 0 {
        return Err("duration must be greater than zero".into());
    }
    let secs = value
        .checked_mul(mult)
        .ok_or_else(|| format!("duration '{raw}' overflows u64 seconds"))?;
    if secs > MAX_KEY_LIFETIME_SECS {
        return Err(format!("duration '{raw}' exceeds maximum allowed lifetime (3650d)").into());
    }
    Ok(secs)
}

fn now_unix_secs() -> u64 {
    SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .map_or(0, |d| d.as_secs())
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct VerifiedKey {
    pub name: String,
    pub scope: KeyScope,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Entry {
    pub name: String,
    pub sha256: String,
    /// Unix seconds.
    pub created: u64,
    /// Privilege scope (`read`, `control`, `admin`). Legacy entries without `scope` default
    /// to `admin` for backwards compatibility (CR-11).
    pub scope: KeyScope,
    /// Optional expiry timestamp in Unix seconds. `None` means never expires.
    pub expires_at: Option<u64>,
    /// True when `scope` was explicitly present in `keys.toml` (or set via CLI); false only
    /// for pre-CR-11 legacy entries loaded without a `scope` field.
    explicit_scope: bool,
}

impl Entry {
    pub fn is_expired_at(&self, now_secs: u64) -> bool {
        self.expires_at.is_some_and(|exp| now_secs >= exp)
    }

    fn to_raw(&self) -> RawEntry {
        RawEntry {
            name: self.name.clone(),
            sha256: self.sha256.clone(),
            created: self.created,
            // Preserve legacy provenance across unrelated saves: only emit `scope` when
            // explicitly set, so adding another key never freezes a legacy entry as `admin`.
            scope: self.explicit_scope.then_some(self.scope),
            expires_at: self.expires_at,
        }
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawEntry {
    name: String,
    sha256: String,
    created: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    scope: Option<KeyScope>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    expires_at: Option<u64>,
}

impl From<RawEntry> for Entry {
    fn from(raw: RawEntry) -> Self {
        Self {
            name: raw.name,
            sha256: raw.sha256,
            created: raw.created,
            explicit_scope: raw.scope.is_some(),
            scope: raw.scope.unwrap_or_else(default_scope),
            expires_at: raw.expires_at,
        }
    }
}

#[derive(Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawStored {
    #[serde(default)]
    key: Vec<RawEntry>,
}

/// Stat fingerprint used to detect edits/replacements of `keys.toml` even within one filesystem
/// timestamp tick: `(mtime, inode, byte_len)`.
pub type FileStamp = (Option<SystemTime>, u64, u64);

pub fn stamp_of(meta: &fs::Metadata) -> FileStamp {
    (meta.modified().ok(), meta.ino(), meta.len())
}

/// The key file and the entries last read from it.
pub struct Keys {
    path: PathBuf,
    stamp: Option<FileStamp>,
    entries: Vec<Entry>,
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

pub fn digest(key: &str) -> String {
    hex(&Sha256::digest(key.as_bytes()))
}

/// A fresh secret. It is never stored; only its digest is.
pub fn generate() -> Result<String, Failure> {
    let mut bytes = [0u8; 32];
    getrandom::fill(&mut bytes).map_err(|error| format!("cannot read random bytes: {error}"))?;
    Ok(format!("{PREFIX}{}", hex(&bytes)))
}

/// Constant-time comparison using `black_box` over every byte so the compiler cannot turn it into
/// a short-circuiting branch.
fn same(left: &str, right: &str) -> bool {
    let a = left.as_bytes();
    let b = right.as_bytes();
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (&x, &y) in a.iter().zip(b.iter()) {
        diff |= std::hint::black_box(x ^ y);
    }
    std::hint::black_box(diff) == 0
}

impl Keys {
    pub fn open(directory: &Path) -> Result<Self, Failure> {
        let mut keys = Self {
            path: directory.join("keys.toml"),
            stamp: None,
            entries: Vec::new(),
        };
        keys.reload()?;
        Ok(keys)
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn entries(&self) -> &[Entry] {
        &self.entries
    }

    pub fn stamp(&self) -> Option<FileStamp> {
        self.stamp
    }

    #[cfg(test)]
    pub fn clear_modified(&mut self) {
        self.stamp = None;
    }

    /// Replace entries from already-read file contents. Parse errors keep the previous entries
    /// and leave `stamp` unchanged so a transient half-write is retried on the next request.
    pub fn apply_text(&mut self, text: Option<&str>, stamp: Option<FileStamp>) {
        match text {
            Some(text) => match toml::from_str::<RawStored>(text) {
                Ok(stored) => {
                    self.entries = stored.key.into_iter().map(Entry::from).collect();
                    self.stamp = stamp;
                }
                Err(error) => {
                    if tracing::dispatcher::has_been_set() {
                        tracing::warn!(
                            path = %self.path.display(),
                            error = %error,
                            "ignoring malformed keys.toml (keeping previous keys)"
                        );
                    } else {
                        eprintln!(
                            "uplink: ignoring malformed {} (keeping previous keys): {error}",
                            self.path.display()
                        );
                    }
                }
            },
            None => {
                self.entries.clear();
                self.stamp = None;
            }
        }
    }

    fn reload(&mut self) -> Result<(), Failure> {
        match fs::read_to_string(&self.path) {
            Ok(text) => {
                let stored: RawStored = toml::from_str(&text)
                    .map_err(|error| format!("{}: {error}", self.path.display()))?;
                self.entries = stored.key.into_iter().map(Entry::from).collect();
                self.stamp = fs::metadata(&self.path).ok().map(|m| stamp_of(&m));
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                self.entries.clear();
                self.stamp = None;
            }
            Err(error) => return Err(format!("{}: {error}", self.path.display()).into()),
        }
        Ok(())
    }

    fn save(&mut self) -> Result<(), Failure> {
        if let Some(parent) = self.path.parent() {
            fs::create_dir_all(parent)?;
        }
        let text = toml::to_string(&RawStored {
            key: self.entries.iter().map(Entry::to_raw).collect(),
        })?;
        let mut nonce = [0u8; 8];
        getrandom::fill(&mut nonce)
            .map_err(|error| format!("cannot read random bytes: {error}"))?;
        let temporary =
            self.path
                .with_extension(format!("toml.{}.{}.tmp", std::process::id(), hex(&nonce)));
        let mut file = fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&temporary)?;
        if let Err(error) = file
            .write_all(text.as_bytes())
            .and_then(|()| file.sync_all())
            .and_then(|()| fs::rename(&temporary, &self.path))
        {
            let _ = fs::remove_file(&temporary);
            return Err(error.into());
        }
        self.stamp = fs::metadata(&self.path).ok().map(|m| stamp_of(&m));
        Ok(())
    }

    /// Add an `admin` key under `name` (never expiring) and return its secret.
    pub fn create(&mut self, name: &str) -> Result<String, Failure> {
        self.create_with_options(name, KeyScope::Admin, None)
    }

    /// Add a key under `name` with an explicit [`KeyScope`] and optional Unix-second expiry.
    pub fn create_with_options(
        &mut self,
        name: &str,
        scope: KeyScope,
        expires_at: Option<u64>,
    ) -> Result<String, Failure> {
        if name.is_empty()
            || !name
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || "-_.".contains(c))
        {
            return Err("a key name uses letters, digits, '-', '_' and '.'".into());
        }
        if self.entries.iter().any(|entry| entry.name == name) {
            return Err(format!("a key named {name} exists; revoke it first").into());
        }
        let now = now_unix_secs();
        if let Some(exp) = expires_at
            && exp <= now
        {
            return Err("key expiry timestamp must be in the future".into());
        }
        let secret = generate()?;
        self.entries.push(Entry {
            name: name.to_owned(),
            sha256: digest(&secret),
            created: now,
            scope,
            expires_at,
            explicit_scope: true,
        });
        self.save()?;
        Ok(secret)
    }

    /// Replace the secret of the key `name` and return the new one. The old secret stops
    /// working; the key keeps its name, scope, and expiry unless overridden via
    /// [`Self::reset_with_options`].
    #[cfg(test)]
    pub fn reset(&mut self, name: &str) -> Result<String, Failure> {
        self.reset_with_options(name, None, None)
    }

    /// Replace the secret of `name`, optionally updating its scope and/or expiry
    /// (`Some(None)` clears an existing expiry, `Some(Some(ts))` sets a new expiry, `None` keeps).
    /// Refuses to silently re-issue an already-expired key unless a new expiry or `--no-expiry`
    /// is explicitly provided.
    pub fn reset_with_options(
        &mut self,
        name: &str,
        scope: Option<KeyScope>,
        expires_at: Option<Option<u64>>,
    ) -> Result<String, Failure> {
        let now = now_unix_secs();
        if let Some(Some(exp)) = expires_at
            && exp <= now
        {
            return Err("key expiry timestamp must be in the future".into());
        }
        let entry = self
            .entries
            .iter_mut()
            .find(|entry| entry.name == name)
            .ok_or_else(|| {
                format!("no key named {name}; create it with `chaldea key new {name}`")
            })?;
        if expires_at.is_none() && entry.is_expired_at(now) {
            return Err(format!(
                "key '{name}' is expired; pass `--expires-in <DURATION>` or `--no-expiry` to reactivate it"
            )
            .into());
        }
        let secret = generate()?;
        entry.sha256 = digest(&secret);
        entry.created = now;
        if let Some(new_scope) = scope {
            entry.scope = new_scope;
            entry.explicit_scope = true;
        }
        if let Some(new_expiry) = expires_at {
            entry.expires_at = new_expiry;
        }
        self.save()?;
        Ok(secret)
    }

    /// Update the privilege scope of an existing key without rotating its secret.
    pub fn set_scope(&mut self, name: &str, scope: KeyScope) -> Result<(), Failure> {
        let entry = self
            .entries
            .iter_mut()
            .find(|entry| entry.name == name)
            .ok_or_else(|| format!("no key named {name}"))?;
        entry.scope = scope;
        entry.explicit_scope = true;
        self.save()
    }

    /// Update or clear the expiry of an existing key without rotating its secret.
    pub fn set_expiry(&mut self, name: &str, expires_at: Option<u64>) -> Result<(), Failure> {
        let now = now_unix_secs();
        if let Some(exp) = expires_at
            && exp <= now
        {
            return Err("key expiry timestamp must be in the future".into());
        }
        let entry = self
            .entries
            .iter_mut()
            .find(|entry| entry.name == name)
            .ok_or_else(|| format!("no key named {name}"))?;
        entry.expires_at = expires_at;
        self.save()
    }

    pub fn revoke(&mut self, name: &str) -> Result<(), Failure> {
        let before = self.entries.len();
        self.entries.retain(|entry| entry.name != name);
        if self.entries.len() == before {
            return Err(format!("no key named {name}").into());
        }
        self.save()
    }

    /// Constant-time scan over all entries, returning the matched entry only if unexpired.
    fn match_entry_at(&self, presented: &str, now_secs: u64) -> Option<&Entry> {
        if !presented.starts_with(PREFIX) {
            return None;
        }
        let digest = digest(presented);
        let mut matched: Option<&Entry> = None;
        for entry in &self.entries {
            if same(&entry.sha256, &digest) {
                matched = Some(entry);
            }
        }
        matched.filter(|entry| !entry.is_expired_at(now_secs))
    }

    /// Verify `presented` against all entries in constant time, rejecting expired keys.
    pub fn verify_entry_at(&self, presented: &str, now_secs: u64) -> Option<VerifiedKey> {
        self.match_entry_at(presented, now_secs)
            .map(|entry| VerifiedKey {
                name: entry.name.clone(),
                scope: entry.scope,
            })
    }

    /// Verify `presented` at the current system time.
    pub fn verify_entry(&self, presented: &str) -> Option<VerifiedKey> {
        self.verify_entry_at(presented, now_unix_secs())
    }

    /// The name of the non-expired key `presented` matches.
    #[cfg(test)]
    pub fn verify(&self, presented: &str) -> Option<&str> {
        self.match_entry_at(presented, now_unix_secs())
            .map(|entry| entry.name.as_str())
    }

    /// Whether at least one key in the keyring is currently unexpired.
    pub fn has_active_key(&self) -> bool {
        self.active_count() > 0
    }

    /// Number of currently unexpired keys in the keyring.
    pub fn active_count(&self) -> usize {
        let now = now_unix_secs();
        self.entries
            .iter()
            .filter(|entry| !entry.is_expired_at(now))
            .count()
    }
}

/// Name of the dedicated API key auto-provisioned for local `chaldea top` sessions.
pub const LOCAL_TOP_KEY_NAME: &str = "local-top";

/// Path to the local `chaldea top` client key file (`<config-dir>/top.key`, mode `0600`).
pub fn local_top_key_path(directory: &Path) -> PathBuf {
    directory.join("top.key")
}

/// Read a saved API key from `<config-dir>/top.key` if present and non-empty.
pub fn read_local_top_key(directory: &Path) -> Option<String> {
    let raw = fs::read_to_string(local_top_key_path(directory)).ok()?;
    let trimmed = raw.trim();
    (!trimmed.is_empty()).then(|| trimmed.to_owned())
}

/// Write a client API key to `<config-dir>/top.key` with owner-only `0600` permissions.
fn write_local_top_key(directory: &Path, secret: &str) -> Result<(), Failure> {
    use std::io::Write;
    use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};

    fs::create_dir_all(directory)?;
    let path = local_top_key_path(directory);
    let tmp = directory.join(format!("top.key.tmp.{}", std::process::id()));
    let mut file = fs::OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .mode(0o600)
        .open(&tmp)?;
    writeln!(file, "{secret}")?;
    file.sync_all()?;
    let _ = fs::set_permissions(&tmp, fs::Permissions::from_mode(0o600));
    fs::rename(&tmp, &path)?;
    Ok(())
}

/// Ensure a valid local `chaldea top` key exists in `<config-dir>/top.key` (mode `0600`)
/// and matches an entry in `<config-dir>/keys.toml`.
///
/// Newly provisioned `local-top` keys default to `control` scope. Pre-CR-11 legacy entries
/// lacking an explicit `scope` field are downgraded to `control` in-place; any explicit
/// operator-configured scope (including `read`) is strictly preserved and never escalated.
pub fn ensure_local_top_key(directory: &Path) -> Result<String, Failure> {
    let mut keys = Keys::open(directory)?;
    if let Some(existing) = read_local_top_key(directory)
        && let Some(verified) = keys.verify_entry(&existing)
    {
        let needs_legacy_downgrade = verified.name == LOCAL_TOP_KEY_NAME
            && verified.scope == KeyScope::Admin
            && keys
                .entries()
                .iter()
                .any(|e| e.name == LOCAL_TOP_KEY_NAME && !e.explicit_scope);
        if needs_legacy_downgrade {
            keys.set_scope(LOCAL_TOP_KEY_NAME, KeyScope::Control)?;
        }
        return Ok(existing);
    }
    let secret = if let Some(existing_entry) =
        keys.entries().iter().find(|e| e.name == LOCAL_TOP_KEY_NAME)
    {
        let scope_override = (!existing_entry.explicit_scope).then_some(KeyScope::Control);
        keys.reset_with_options(LOCAL_TOP_KEY_NAME, scope_override, Some(None))?
    } else {
        keys.create_with_options(LOCAL_TOP_KEY_NAME, KeyScope::Control, None)?
    };
    write_local_top_key(directory, &secret)?;
    Ok(secret)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn keys_are_stored_as_digests_and_verified_after_a_reload() {
        let directory = std::env::temp_dir().join(format!("chaldea-keys-{}", std::process::id()));
        let _ = fs::remove_dir_all(&directory);
        let mut keys = Keys::open(&directory).unwrap();
        assert!(keys.entries().is_empty());
        let secret = keys.create("aurora").unwrap();
        assert!(secret.starts_with("chu_") && secret.len() == 4 + 64);
        assert!(keys.create("aurora").is_err());
        assert!(keys.create("bad name").is_err());

        let text = fs::read_to_string(keys.path()).unwrap();
        assert!(!text.contains(&secret));
        use std::os::unix::fs::PermissionsExt;
        let mode = fs::metadata(keys.path()).unwrap().permissions().mode();
        assert_eq!(mode & 0o777, 0o600);

        let mut reopened = Keys::open(&directory).unwrap();
        assert_eq!(reopened.verify(&secret), Some("aurora"));
        assert_eq!(reopened.verify("chu_wrong"), None);
        assert_eq!(reopened.verify(&secret[4..]), None);

        // A reset keeps the name and replaces the secret.
        let replaced = keys.reset("aurora").unwrap();
        assert_ne!(replaced, secret);
        assert_eq!(keys.entries().len(), 1);
        assert_eq!(keys.verify(&replaced), Some("aurora"));
        assert_eq!(keys.verify(&secret), None);
        assert!(keys.reset("absent").is_err());
        let text = fs::read_to_string(keys.path()).unwrap();
        reopened.apply_text(Some(&text), None);
        assert_eq!(reopened.verify(&secret), None);
        assert_eq!(reopened.verify(&replaced), Some("aurora"));
        // Invalid TOML keeps the previous entries.
        reopened.apply_text(Some("not = [valid"), None);
        assert_eq!(reopened.verify(&replaced), Some("aurora"));
        let secret = replaced;

        keys.revoke("aurora").unwrap();
        assert!(keys.revoke("aurora").is_err());
        let text = fs::read_to_string(keys.path()).unwrap();
        reopened.apply_text(Some(&text), None);
        assert_eq!(reopened.verify(&secret), None);
        // Removing the file clears all entries.
        reopened.apply_text(None, None);
        assert!(reopened.entries().is_empty());
        let _ = fs::remove_dir_all(&directory);
    }

    #[test]
    fn ensure_local_top_key_persists_0600_and_rotates_if_stale() {
        use std::os::unix::fs::PermissionsExt;

        let dir = std::env::temp_dir().join(format!("chaldea-topkey-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);

        let k1 = ensure_local_top_key(&dir).unwrap();
        assert!(k1.starts_with("chu_"));
        let mode = fs::metadata(local_top_key_path(&dir))
            .unwrap()
            .permissions()
            .mode();
        assert_eq!(mode & 0o777, 0o600);
        assert_eq!(
            Keys::open(&dir).unwrap().verify(&k1),
            Some(LOCAL_TOP_KEY_NAME)
        );

        // Second call returns the same key without rotating.
        assert_eq!(ensure_local_top_key(&dir).unwrap(), k1);

        // Stale top.key rotates cleanly and stays verifiable.
        fs::write(local_top_key_path(&dir), "chu_stale_value\n").unwrap();
        let k2 = ensure_local_top_key(&dir).unwrap();
        assert_ne!(k2, k1);
        assert_eq!(
            Keys::open(&dir).unwrap().verify(&k2),
            Some(LOCAL_TOP_KEY_NAME)
        );
        assert_eq!(Keys::open(&dir).unwrap().verify(&k1), None);
        assert_eq!(
            Keys::open(&dir).unwrap().verify_entry(&k2),
            Some(VerifiedKey {
                name: LOCAL_TOP_KEY_NAME.to_owned(),
                scope: KeyScope::Control,
            })
        );

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn key_scopes_expiry_and_legacy_defaults_are_enforced() {
        let dir = std::env::temp_dir().join(format!("chaldea-scopes-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let mut keys = Keys::open(&dir).unwrap();

        let now = now_unix_secs();
        let ro_secret = keys
            .create_with_options("monitor", KeyScope::Read, Some(now + 3600))
            .unwrap();
        let ctrl_secret = keys
            .create_with_options("ops", KeyScope::Control, None)
            .unwrap();
        assert!(
            keys.create_with_options("past", KeyScope::Read, Some(now.saturating_sub(1)))
                .is_err()
        );

        let reopened = Keys::open(&dir).unwrap();
        assert_eq!(
            reopened.verify_entry_at(&ro_secret, now + 100),
            Some(VerifiedKey {
                name: "monitor".to_owned(),
                scope: KeyScope::Read,
            })
        );
        // Once time reaches or passes `expires_at`, verification fails closed.
        assert_eq!(reopened.verify_entry_at(&ro_secret, now + 3600), None);
        assert_eq!(reopened.verify_entry_at(&ro_secret, now + 3601), None);
        assert_eq!(
            reopened.verify_entry_at(&ctrl_secret, now + 10_000),
            Some(VerifiedKey {
                name: "ops".to_owned(),
                scope: KeyScope::Control,
            })
        );

        // set_scope updates privileges without rotating the secret.
        keys.set_scope("ops", KeyScope::Admin).unwrap();
        assert_eq!(
            Keys::open(&dir).unwrap().verify_entry(&ctrl_secret),
            Some(VerifiedKey {
                name: "ops".to_owned(),
                scope: KeyScope::Admin,
            })
        );

        // Legacy TOML entries without `scope` or `expires_at` default to `admin` + no expiry.
        let legacy_secret = generate().unwrap();
        let legacy_toml = format!(
            "[[key]]\nname = \"legacy\"\nsha256 = \"{}\"\ncreated = 1700000000\n",
            digest(&legacy_secret)
        );
        fs::write(keys.path(), legacy_toml).unwrap();
        let legacy_keys = Keys::open(&dir).unwrap();
        assert_eq!(
            legacy_keys.verify_entry(&legacy_secret),
            Some(VerifiedKey {
                name: "legacy".to_owned(),
                scope: KeyScope::Admin,
            })
        );

        // Duration parsing covers valid and invalid forms.
        assert_eq!(parse_duration_secs("30s").unwrap(), 30);
        assert_eq!(parse_duration_secs("15m").unwrap(), 900);
        assert_eq!(parse_duration_secs("24h").unwrap(), 86_400);
        assert_eq!(parse_duration_secs("7d").unwrap(), 604_800);
        assert!(parse_duration_secs("0h").is_err());
        assert!(parse_duration_secs("10w").is_err());
        assert!(parse_duration_secs("4000d").is_err());
        assert!(parse_duration_secs("").is_err());

        // Unknown fields (e.g. typo `scopes = "read"`) must fail parsing rather than silently
        // yielding an admin key.
        let typo_toml = format!(
            "[[key]]\nname = \"typo\"\nsha256 = \"{}\"\ncreated = 1700000000\nscopes = \"read\"\n",
            digest(&legacy_secret)
        );
        fs::write(keys.path(), typo_toml).unwrap();
        assert!(Keys::open(&dir).is_err());

        // Resetting an already-expired key without explicit expiry flags must fail loudly,
        // while `set_expiry` reactivates it without rotating the secret.
        let expired_secret = generate().unwrap();
        let expired_toml = format!(
            "[[key]]\nname = \"old\"\nsha256 = \"{}\"\ncreated = 1700000000\nscope = \"read\"\nexpires_at = 1700000001\n",
            digest(&expired_secret)
        );
        fs::write(keys.path(), expired_toml).unwrap();
        let mut exp_keys = Keys::open(&dir).unwrap();
        assert!(exp_keys.reset_with_options("old", None, None).is_err());
        exp_keys.set_expiry("old", None).unwrap();
        assert_eq!(
            Keys::open(&dir).unwrap().verify_entry(&expired_secret),
            Some(VerifiedKey {
                name: "old".to_owned(),
                scope: KeyScope::Read,
            })
        );

        // Pre-existing legacy `local-top` (no `scope` field -> defaulted to admin) is downgraded
        // to `control` in-place by `ensure_local_top_key` without rotating the secret — even
        // when another key is created and saved in `keys.toml` first.
        let legacy_top = generate().unwrap();
        let legacy_top_toml = format!(
            "[[key]]\nname = \"{LOCAL_TOP_KEY_NAME}\"\nsha256 = \"{}\"\ncreated = 1700000000\n",
            digest(&legacy_top)
        );
        fs::write(keys.path(), legacy_top_toml).unwrap();
        write_local_top_key(&dir, &legacy_top).unwrap();
        // Intervening save of an unrelated key must preserve legacy `local-top`'s omitted scope.
        let mut intervening = Keys::open(&dir).unwrap();
        let _ = intervening
            .create_with_options("monitor-other", KeyScope::Read, None)
            .unwrap();
        let returned = ensure_local_top_key(&dir).unwrap();
        assert_eq!(returned, legacy_top);
        assert_eq!(
            Keys::open(&dir).unwrap().verify_entry(&legacy_top),
            Some(VerifiedKey {
                name: LOCAL_TOP_KEY_NAME.to_owned(),
                scope: KeyScope::Control,
            })
        );

        // An explicitly narrowed `scope = "read"` `local-top` key is NEVER silently escalated
        // to `control` (nor is an explicit `scope = "admin"` overridden).
        let mut explicit_keys = Keys::open(&dir).unwrap();
        explicit_keys
            .set_scope(LOCAL_TOP_KEY_NAME, KeyScope::Read)
            .unwrap();
        assert_eq!(ensure_local_top_key(&dir).unwrap(), legacy_top);
        assert_eq!(
            Keys::open(&dir).unwrap().verify_entry(&legacy_top),
            Some(VerifiedKey {
                name: LOCAL_TOP_KEY_NAME.to_owned(),
                scope: KeyScope::Read,
            })
        );
        let mut explicit_keys = Keys::open(&dir).unwrap();
        explicit_keys
            .set_scope(LOCAL_TOP_KEY_NAME, KeyScope::Admin)
            .unwrap();
        assert_eq!(ensure_local_top_key(&dir).unwrap(), legacy_top);
        assert_eq!(
            Keys::open(&dir).unwrap().verify_entry(&legacy_top),
            Some(VerifiedKey {
                name: LOCAL_TOP_KEY_NAME.to_owned(),
                scope: KeyScope::Admin,
            })
        );

        assert!(KeyScope::Admin.satisfies(KeyScope::Admin));
        assert!(KeyScope::Admin.satisfies(KeyScope::Control));
        assert!(KeyScope::Control.satisfies(KeyScope::Read));
        assert!(!KeyScope::Control.satisfies(KeyScope::Admin));
        assert!(!KeyScope::Read.satisfies(KeyScope::Control));

        let _ = fs::remove_dir_all(&dir);
    }
}
