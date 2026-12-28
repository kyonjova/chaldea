//! Typed error definitions for the gateway SQLite storage layer.

use std::fmt;
use std::io;

#[derive(Debug)]
pub enum StoreError {
    Io(io::Error),
    Sqlite(rusqlite::Error),
    UnsupportedSchemaVersion {
        db_name: &'static str,
        found: i32,
        latest: i32,
    },
    InvalidInput(String),
    Conflict(String),
    NotFound(String),
    Closed,
    IntegrityCheckFailed(Vec<String>),
    BackupConflict(String),
    Crypto(String),
    Internal(String),
}

impl fmt::Display for StoreError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(err) => write!(f, "filesystem I/O error: {err}"),
            Self::Sqlite(err) => write!(f, "SQLite error: {err}"),
            Self::UnsupportedSchemaVersion {
                db_name,
                found,
                latest,
            } => write!(
                f,
                "unsupported schema version for {db_name}: found user_version={found}, latest supported is {latest}"
            ),
            Self::InvalidInput(msg) => write!(f, "invalid input: {msg}"),
            Self::Conflict(msg) => write!(f, "conflict: {msg}"),
            Self::NotFound(msg) => write!(f, "not found: {msg}"),
            Self::Closed => write!(f, "gateway store is shut down"),
            Self::IntegrityCheckFailed(rows) => {
                write!(f, "SQLite integrity_check failed: {}", rows.join("; "))
            }
            Self::BackupConflict(msg) => write!(f, "backup path conflict: {msg}"),
            Self::Crypto(msg) => write!(f, "cryptographic error: {msg}"),
            Self::Internal(msg) => write!(f, "internal storage error: {msg}"),
        }
    }
}

impl std::error::Error for StoreError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Io(err) => Some(err),
            Self::Sqlite(err) => Some(err),
            _ => None,
        }
    }
}

impl From<io::Error> for StoreError {
    fn from(err: io::Error) -> Self {
        Self::Io(err)
    }
}

impl From<rusqlite::Error> for StoreError {
    fn from(err: rusqlite::Error) -> Self {
        Self::Sqlite(err)
    }
}
