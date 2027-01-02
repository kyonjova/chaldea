use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicU64, Ordering};

use chaldea_gateway::fs_sec::AUDIT_LOG_FILENAME;
use chaldea_gateway::store::backup::{BACKUP_MANIFEST_FILENAME, BackupManifest};
use chaldea_gateway::store::migrations::{GATEWAY_DB_FILENAME, GATEWAY_LOGS_DB_FILENAME};
use chaldea_gateway::store::{CreateKeyInput, GatewayStore};

struct TempDir(PathBuf);

impl TempDir {
    fn new(prefix: &str) -> Self {
        static COUNTER: AtomicU64 = AtomicU64::new(0);
        let n = COUNTER.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "chaldea-gw-cli-{prefix}-{}-{n}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&path);
        fs::create_dir_all(&path).unwrap();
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

#[tokio::test]
async fn backup_cli_creates_verified_snapshot_and_supports_no_logs() {
    let root = TempDir::new("backup");
    let data_dir = root.path().join("data");
    let out_full = root.path().join("out-full");
    let out_no_logs = root.path().join("out-no-logs");

    let store = GatewayStore::open(&data_dir).unwrap();
    let created = store
        .admin()
        .create_key(CreateKeyInput {
            name: "cli-test".to_string(),
            notes: None,
        })
        .await
        .unwrap();
    let rotated = store.admin().rotate_key(&created.key.id).await.unwrap();
    assert!(rotated.key.rotated_at_ms.is_some());

    let bin = env!("CARGO_BIN_EXE_chaldea-gateway");

    // 1) Full backup (includes gateway-logs.db).
    let output = Command::new(bin)
        .args([
            "backup",
            "--data-dir",
            data_dir.to_str().unwrap(),
            "--out",
            out_full.to_str().unwrap(),
        ])
        .output()
        .expect("run chaldea-gateway backup");
    assert!(
        output.status.success(),
        "backup CLI failed: stderr={}",
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout_manifest: BackupManifest =
        serde_json::from_slice(&output.stdout).expect("stdout must be valid manifest JSON");
    assert!(stdout_manifest.include_logs);
    let names: Vec<&str> = stdout_manifest
        .files
        .iter()
        .map(|f| f.name.as_str())
        .collect();
    assert!(names.contains(&GATEWAY_DB_FILENAME));
    assert!(names.contains(&GATEWAY_LOGS_DB_FILENAME));
    assert!(names.contains(&AUDIT_LOG_FILENAME));
    let backed_audit = fs::read_to_string(out_full.join(AUDIT_LOG_FILENAME)).unwrap();
    assert!(backed_audit.contains("\"action\":\"key.create\""));
    assert!(backed_audit.contains("\"action\":\"key.rotate\""));
    let manifest_mode = fs::symlink_metadata(out_full.join(BACKUP_MANIFEST_FILENAME))
        .unwrap()
        .permissions()
        .mode()
        & 0o777;
    assert_eq!(manifest_mode, 0o600);

    // 2) Backup with --no-logs omits gateway-logs.db.
    let output_no_logs = Command::new(bin)
        .args([
            "backup",
            "--data-dir",
            data_dir.to_str().unwrap(),
            "--out",
            out_no_logs.to_str().unwrap(),
            "--no-logs",
        ])
        .output()
        .expect("run chaldea-gateway backup --no-logs");
    assert!(
        output_no_logs.status.success(),
        "backup --no-logs failed: stderr={}",
        String::from_utf8_lossy(&output_no_logs.stderr)
    );
    let no_logs_manifest: BackupManifest =
        serde_json::from_slice(&output_no_logs.stdout).expect("valid manifest JSON");
    assert!(!no_logs_manifest.include_logs);
    assert!(
        !no_logs_manifest
            .files
            .iter()
            .any(|f| f.name == GATEWAY_LOGS_DB_FILENAME)
    );
    assert!(!out_no_logs.join(GATEWAY_LOGS_DB_FILENAME).exists());

    // 3) Rejects --out inside --data-dir with non-zero exit code.
    let bad = Command::new(bin)
        .args([
            "backup",
            "--data-dir",
            data_dir.to_str().unwrap(),
            "--out",
            data_dir.join("inside").to_str().unwrap(),
        ])
        .output()
        .expect("run invalid backup CLI");
    assert!(!bad.status.success());

    store.shutdown().await.unwrap();
}
