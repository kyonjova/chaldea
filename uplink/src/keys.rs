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

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Entry {
    pub name: String,
    pub sha256: String,
    /// Unix seconds.
    pub created: u64,
}

#[derive(Default, Serialize, Deserialize)]
struct Stored {
    #[serde(default)]
    key: Vec<Entry>,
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
            Some(text) => match toml::from_str::<Stored>(text) {
                Ok(stored) => {
                    self.entries = stored.key;
                    self.stamp = stamp;
                }
                Err(error) => {
                    eprintln!(
                        "uplink: ignoring malformed {} (keeping previous keys): {error}",
                        self.path.display()
                    );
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
                let stored: Stored = toml::from_str(&text)
                    .map_err(|error| format!("{}: {error}", self.path.display()))?;
                self.entries = stored.key;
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
        let text = toml::to_string(&Stored {
            key: self.entries.clone(),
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

    /// Add a key under `name` and return its secret.
    pub fn create(&mut self, name: &str) -> Result<String, Failure> {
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
        let secret = generate()?;
        self.entries.push(Entry {
            name: name.to_owned(),
            sha256: digest(&secret),
            created: SystemTime::now()
                .duration_since(SystemTime::UNIX_EPOCH)
                .map_or(0, |d| d.as_secs()),
        });
        self.save()?;
        Ok(secret)
    }

    /// Replace the secret of the key `name` and return the new one. The old secret stops
    /// working; the key keeps its name.
    pub fn reset(&mut self, name: &str) -> Result<String, Failure> {
        let entry = self
            .entries
            .iter_mut()
            .find(|entry| entry.name == name)
            .ok_or_else(|| {
                format!("no key named {name}; create it with `chaldea key new {name}`")
            })?;
        let secret = generate()?;
        entry.sha256 = digest(&secret);
        entry.created = SystemTime::now()
            .duration_since(SystemTime::UNIX_EPOCH)
            .map_or(0, |d| d.as_secs());
        self.save()?;
        Ok(secret)
    }

    pub fn revoke(&mut self, name: &str) -> Result<(), Failure> {
        let before = self.entries.len();
        self.entries.retain(|entry| entry.name != name);
        if self.entries.len() == before {
            return Err(format!("no key named {name}").into());
        }
        self.save()
    }

    /// The name of the key `presented` matches.
    pub fn verify(&self, presented: &str) -> Option<&str> {
        if !presented.starts_with(PREFIX) {
            return None;
        }
        let digest = digest(presented);
        let mut found = None;
        for entry in &self.entries {
            if same(&entry.sha256, &digest) {
                found = Some(entry.name.as_str());
            }
        }
        found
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
pub fn ensure_local_top_key(directory: &Path) -> Result<String, Failure> {
    let mut keys = Keys::open(directory)?;
    if let Some(existing) = read_local_top_key(directory)
        && keys.verify(&existing).is_some()
    {
        return Ok(existing);
    }
    let secret = if keys.entries().iter().any(|e| e.name == LOCAL_TOP_KEY_NAME) {
        keys.reset(LOCAL_TOP_KEY_NAME)?
    } else {
        keys.create(LOCAL_TOP_KEY_NAME)?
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

        let _ = fs::remove_dir_all(&dir);
    }
}
