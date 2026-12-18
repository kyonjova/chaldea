use super::*;

// ---- Local `/mnt/models` inspection & disk stats -----------------------------------------------

pub fn statvfs_bytes(path: &Path) -> (Option<u64>, Option<u64>) {
    let mut probe = path;
    while !probe.exists() {
        let Some(parent) = probe.parent() else {
            return (None, None);
        };
        probe = parent;
    }
    let Ok(c_path) = CString::new(probe.as_os_str().as_bytes()) else {
        return (None, None);
    };
    let mut stat: libc::statvfs = unsafe { std::mem::zeroed() };
    // SAFETY: `c_path` is a valid NUL-terminated path and `stat` is writable.
    if unsafe { libc::statvfs(c_path.as_ptr(), &mut stat) } != 0 {
        return (None, None);
    }
    let frsize = stat.f_frsize;
    let total = stat.f_blocks.saturating_mul(frsize);
    let free = stat.f_bavail.saturating_mul(frsize);
    (Some(total), Some(free))
}

/// Detect whether `path` (or its nearest existing ancestor) resides on a network filesystem
/// (NFS, SMB/CIFS, CephFS, Lustre, 9P, AFS, or FUSE mounts such as sshfs/rclone).
pub fn is_network_fs(path: &Path) -> Option<bool> {
    let mut probe = path;
    while !probe.exists() {
        probe = probe.parent()?;
    }
    let c_path = CString::new(probe.as_os_str().as_bytes()).ok()?;
    let mut stat: libc::statfs = unsafe { std::mem::zeroed() };
    // SAFETY: `c_path` is a valid NUL-terminated path and `stat` is writable.
    if unsafe { libc::statfs(c_path.as_ptr(), &mut stat) } != 0 {
        return None;
    }
    let magic = stat.f_type as u64;
    // Linux filesystem magic constants from `<linux/magic.h>`.
    const NFS_SUPER_MAGIC: u64 = 0x6969;
    const SMB_SUPER_MAGIC: u64 = 0x517B;
    const CIFS_SUPER_MAGIC: u64 = 0xFF53_4D42;
    const SMB2_SUPER_MAGIC: u64 = 0xFE53_4D42;
    const FUSE_SUPER_MAGIC: u64 = 0x6573_5546;
    const CEPH_SUPER_MAGIC: u64 = 0x00C3_6400;
    const LUSTRE_SUPER_MAGIC: u64 = 0x0BD0_0BD0;
    const V9FS_MAGIC: u64 = 0x0102_1997;
    const AFS_SUPER_MAGIC: u64 = 0x5346_414F;
    Some(matches!(
        magic,
        NFS_SUPER_MAGIC
            | SMB_SUPER_MAGIC
            | CIFS_SUPER_MAGIC
            | SMB2_SUPER_MAGIC
            | FUSE_SUPER_MAGIC
            | CEPH_SUPER_MAGIC
            | LUSTRE_SUPER_MAGIC
            | V9FS_MAGIC
            | AFS_SUPER_MAGIC
    ))
}

/// Heuristic: returns true when a repository/revision looks like a prepared FLARE core rather
/// than a raw Ignition source checkpoint (e.g. `org/Model-FLARE` or `gb10-tp2` revision).
pub fn looks_like_flare_core_repo(repository: &str, revision: &str) -> bool {
    let repo_name = default_dir_name(repository).to_ascii_lowercase();
    repo_name.ends_with("-flare")
        || repo_name.ends_with("_flare")
        || classify_core_branch(revision).is_some()
}

const PREVIEW_MAX_DEPTH: usize = 8;
const PREVIEW_MAX_ENTRIES: usize = 16_384;
/// Generous safety depth cap for exact destructive-delete accounting: prevents stack/path
/// pathology on malformed trees (symlinks are already skipped) while covering every realistic
/// model or core directory tree.
const EXACT_MAX_DEPTH: usize = 64;
const PREVIEW_SAMPLE_LIMIT: usize = 8;

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub(super) enum DirWalkCap {
    /// Fast bounded walk for UI previews (`dry_run`) and catalog summaries.
    Preview,
    /// Unbounded-entry non-symlink walk (safety depth cap 64) for exact `freed_bytes`
    /// accounting on confirmed deletions and audit records.
    Exact,
}

#[derive(Default)]
pub(super) struct DirWalkStats {
    pub(super) bytes: u64,
    pub(super) file_count: usize,
    pub(super) sample_files: Vec<String>,
    pub(super) truncated: bool,
}

pub(super) fn scan_dir_stats(root: &Path, cap: DirWalkCap) -> DirWalkStats {
    let max_depth = match cap {
        DirWalkCap::Preview => PREVIEW_MAX_DEPTH,
        DirWalkCap::Exact => EXACT_MAX_DEPTH,
    };
    let max_entries = match cap {
        DirWalkCap::Preview => Some(PREVIEW_MAX_ENTRIES),
        DirWalkCap::Exact => None,
    };
    let mut stats = DirWalkStats::default();
    let mut visited = 0usize;
    let mut all_samples: Vec<String> = Vec::new();
    let mut stack: Vec<(PathBuf, String, usize)> = vec![(root.to_path_buf(), String::new(), 0)];

    while let Some((dir, prefix, depth)) = stack.pop() {
        let Ok(entries) = fs::read_dir(&dir) else {
            continue;
        };
        for entry in entries.flatten() {
            visited += 1;
            if let Some(limit) = max_entries
                && visited > limit
            {
                stats.truncated = true;
                break;
            }
            let path = entry.path();
            let Ok(meta) = fs::symlink_metadata(&path) else {
                continue;
            };
            if meta.file_type().is_symlink() {
                continue;
            }
            let Some(name) = path.file_name().and_then(|s| s.to_str()) else {
                continue;
            };
            let rel = if prefix.is_empty() {
                name.to_owned()
            } else {
                format!("{prefix}/{name}")
            };
            if meta.is_file() {
                stats.file_count += 1;
                stats.bytes = stats.bytes.saturating_add(meta.len());
                if cap == DirWalkCap::Preview && all_samples.len() < 64 {
                    all_samples.push(rel);
                }
            } else if meta.is_dir() {
                if depth >= max_depth {
                    stats.truncated = true;
                } else {
                    stack.push((path, rel, depth + 1));
                }
            }
        }
        if stats.truncated && max_entries.is_some() {
            break;
        }
    }
    if cap == DirWalkCap::Preview {
        all_samples.sort();
        all_samples.truncate(PREVIEW_SAMPLE_LIMIT);
        stats.sample_files = all_samples;
    }
    stats
}

pub(super) fn file_sha256_hex(path: &Path) -> Option<String> {
    let bytes = fs::read(path).ok()?;
    let digest = Sha256::digest(&bytes);
    Some(digest.iter().map(|b| format!("{b:02x}")).collect())
}

pub(super) fn default_dir_name(repository: &str) -> String {
    repository
        .trim_end_matches('/')
        .rsplit('/')
        .next()
        .unwrap_or("model")
        .to_owned()
}

pub(super) fn read_sidecar(dir: &Path) -> Option<DownloadSidecar> {
    let text = fs::read_to_string(dir.join(SIDECAR_FILE)).ok()?;
    serde_json::from_str(&text).ok()
}

/// Read the commit hash recorded by `hf download --local-dir` in
/// `.cache/huggingface/download/**/*.metadata`. Bounded to the shared cache entry budget and a
/// small depth limit so a large download cache cannot turn a status check into an unbounded
/// scan. Returns a commit only
/// when every observed metadata file agrees; disagreement, truncation, or malformed metadata
/// yields `None` (unverified) instead of an arbitrary first entry.
pub(super) fn read_local_hf_commit(dir: &Path) -> Option<String> {
    const MAX_DEPTH: usize = 4;
    let download_dir = dir.join(".cache/huggingface/download");
    if !fs::symlink_metadata(&download_dir).is_ok_and(|m| m.is_dir() && !m.file_type().is_symlink())
    {
        return None;
    }
    let mut stack = vec![(download_dir, 0usize)];
    let mut visited = 0usize;
    let mut commits = std::collections::BTreeSet::new();
    while let Some((cur, depth)) = stack.pop() {
        let Ok(entries) = fs::read_dir(&cur) else {
            continue;
        };
        for entry in entries.flatten() {
            visited += 1;
            if visited > FP_MAX_CACHE_ENTRIES {
                return None;
            }
            let path = entry.path();
            let Some(name) = path.file_name().and_then(|s| s.to_str()) else {
                continue;
            };
            let Ok(meta) = fs::symlink_metadata(&path) else {
                continue;
            };
            if meta.file_type().is_symlink() {
                continue;
            }
            if meta.is_dir() {
                if depth >= MAX_DEPTH {
                    return None;
                }
                stack.push((path, depth + 1));
                continue;
            }
            if !meta.is_file() || !name.ends_with(".metadata") {
                continue;
            }
            let Some((bytes, _)) = read_bounded_file(&path, 128) else {
                continue;
            };
            let text = String::from_utf8_lossy(&bytes);
            let commit = text.lines().next().unwrap_or("").trim();
            if !(7..=64).contains(&commit.len()) || !commit.bytes().all(|b| b.is_ascii_hexdigit()) {
                return None;
            }
            commits.insert(commit.to_ascii_lowercase());
            if commits.len() > 1 {
                return None;
            }
        }
    }
    if commits.len() == 1 {
        commits.into_iter().next()
    } else {
        None
    }
}

pub(super) fn scan_local_dirs(models_dir: &Path) -> Vec<LocalModelDir> {
    let Ok(entries) = fs::read_dir(models_dir) else {
        return Vec::new();
    };
    let mut out = Vec::new();
    for entry in entries.flatten() {
        let path = entry.path();
        let Ok(meta) = fs::symlink_metadata(&path) else {
            continue;
        };
        if !meta.is_dir() || meta.file_type().is_symlink() {
            continue;
        }
        let Some(name) = path.file_name().and_then(|s| s.to_str()) else {
            continue;
        };
        if name.starts_with('.') || matches!(name, "blobs" | "xet" | "tmp") {
            continue;
        }
        let sidecar = read_sidecar(&path);
        out.push(LocalModelDir {
            dir_name: name.to_owned(),
            bytes: scan_dir_stats(&path, DirWalkCap::Exact).bytes,
            path,
            repository: sidecar.as_ref().map(|s| s.repository.clone()),
            revision: sidecar.as_ref().map(|s| s.revision.clone()),
            source: sidecar.and_then(|s| s.source),
        });
    }
    out.sort_by(|a, b| a.dir_name.cmp(&b.dir_name));
    out
}

/// Classify a directory under `models_dir` or `cores_dir` and locate a primary `.safetensors` core
/// file when it looks like a prepared FLARE core ready to promote via `POST /api/cores/push`.
pub(super) fn classify_local_dir(
    dir: &LocalModelDir,
    is_cores_tier: bool,
) -> (&'static str, Option<PathBuf>) {
    let hf_hub = resolve_hf_hub_snapshot_root(&dir.path);
    let (scan_dir, allowed_symlink_roots): (PathBuf, Vec<PathBuf>) = match hf_hub {
        Some((snap, roots)) => (snap, roots),
        None => (dir.path.clone(), Vec::new()),
    };

    let mut first_safetensors: Option<PathBuf> = None;
    let mut has_config_json = false;
    let mut has_flare_marker = false;
    let mut has_deployments_dir = false;
    if let Ok(entries) = fs::read_dir(&scan_dir) {
        let mut safetensors: Vec<PathBuf> = Vec::new();
        for e in entries.flatten() {
            let p = e.path();
            let Ok(meta) = fs::symlink_metadata(&p) else {
                continue;
            };
            if meta.is_dir() && !meta.file_type().is_symlink() {
                if p.file_name().and_then(|s| s.to_str()) == Some("deployments") {
                    has_deployments_dir = true;
                }
                continue;
            }
            let is_valid_file = if meta.file_type().is_symlink() {
                if allowed_symlink_roots.is_empty() {
                    false
                } else {
                    fs::canonicalize(&p).ok().is_some_and(|canon| {
                        allowed_symlink_roots
                            .iter()
                            .any(|root| canon.starts_with(root))
                            && fs::metadata(&canon).is_ok_and(|tm| tm.is_file())
                    })
                }
            } else {
                meta.is_file()
            };
            if !is_valid_file {
                continue;
            }
            let Some(name) = p.file_name().and_then(|s| s.to_str()) else {
                continue;
            };
            if name == "config.json" {
                has_config_json = true;
            } else if name == "publisher.json"
                || name == ".flare-verified.json"
                || name.ends_with(".flare")
            {
                has_flare_marker = true;
            } else if name.ends_with(".safetensors") && !name.contains("-of-") {
                safetensors.push(p);
            }
        }
        safetensors.sort();
        first_safetensors = safetensors
            .iter()
            .find(|p| p.file_name().and_then(|s| s.to_str()) == Some("model.safetensors"))
            .cloned()
            .or_else(|| safetensors.into_iter().next());
    }
    let repo_looks_flare = dir
        .repository
        .as_deref()
        .is_some_and(|r| looks_like_flare_core_repo(r, dir.revision.as_deref().unwrap_or("")))
        || dir.dir_name.to_ascii_lowercase().contains("flare");

    if is_cores_tier
        || has_flare_marker
        || has_deployments_dir
        || (repo_looks_flare && first_safetensors.is_some())
    {
        ("flare_core", first_safetensors)
    } else if has_config_json {
        ("ignition_checkpoint", None)
    } else {
        ("unknown", None)
    }
}

const FP_MAX_DEPTH: usize = 4;
const FP_MAX_ENTRIES: usize = 4096;
const FP_MAX_CACHE_ENTRIES: usize = 65_536;
const FP_MAX_META_BYTES: u64 = 2 * 1024 * 1024;
const FP_METADATA_FILES: &[&str] = &[
    "config.json",
    "model.safetensors.index.json",
    "publisher.json",
    ".flare-verified.json",
    "tokenizer_config.json",
    "generation_config.json",
];

/// Fast content-addressed fingerprint and on-disk completeness check for a local model/core dir.
///
/// Never reads multi-GB weight payloads: hashes the whitelisted metadata files
/// (`FP_METADATA_FILES`, capped at 2 MiB each, with root `model.safetensors.index.json`
/// stream-hashed in full and validated with a streaming JSON parser) plus the sorted manifest of
/// weight shard names and byte sizes. Equality indicates identical whitelisted metadata and shard
/// sizes (not arbitrary auxiliary files like READMEs).
#[derive(Clone, Debug, Default, Serialize, PartialEq, Eq)]
pub(super) struct CoreFingerprint {
    /// Full 64-hex SHA-256 over metadata file contents + sorted weight shard `(rel_path, bytes)`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub fingerprint: Option<String>,
    /// Full 64-hex SHA-256 over sorted non-empty weight shard `(basename, bytes)` — matches
    /// Orbit's per-node `CoreEntry.files` manifest without requiring extra SSH calls.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub shard_fingerprint: Option<String>,
    /// Number of weight/core files discovered (`.safetensors`, `.flare`, `.gguf`, `.bin`, `.pt`, `.pth`).
    pub weight_files: usize,
    /// Number of small metadata files hashed.
    pub metadata_files: usize,
    /// True when the directory contains partial markers, missing/zero-byte shards, or corrupt index JSON.
    pub incomplete: bool,
    /// Human-readable reasons when `incomplete` is true.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub incomplete_reasons: Vec<String>,
    /// True if directory walking stopped at the safety entry cap (`FP_MAX_ENTRIES`).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub scan_truncated: bool,
}

pub(super) fn is_weight_filename(name: &str) -> bool {
    let lower = name.to_ascii_lowercase();
    if lower.ends_with(".index.json") {
        return false;
    }
    lower.ends_with(".safetensors")
        || lower.ends_with(".flare")
        || lower.ends_with(".gguf")
        || lower.ends_with(".bin")
        || lower.ends_with(".pt")
        || lower.ends_with(".pth")
}

pub(super) fn is_incomplete_marker(name: &str) -> bool {
    let lower = name.to_ascii_lowercase();
    lower.ends_with(".incomplete")
        || lower.ends_with(".part")
        || lower.ends_with(".tmp")
        || lower.ends_with(".aria2")
        || lower.ends_with(".crdownload")
}

/// Parse Hugging Face sharded weight names like `model-00001-of-00008.safetensors`
/// into `(stem="model", index=1, total=8)`.
pub(super) fn parse_shard_sequence(name: &str) -> Option<(String, u32, u32)> {
    let stem = name.strip_suffix(".safetensors")?;
    let (prefix, total_s) = stem.rsplit_once("-of-")?;
    let (base, idx_s) = prefix.rsplit_once('-')?;
    if base.is_empty()
        || idx_s.is_empty()
        || total_s.is_empty()
        || !idx_s.bytes().all(|b| b.is_ascii_digit())
        || !total_s.bytes().all(|b| b.is_ascii_digit())
    {
        return None;
    }
    let idx: u32 = idx_s.parse().ok()?;
    let total: u32 = total_s.parse().ok()?;
    if !(2..=1024).contains(&total) || idx == 0 || idx > total {
        return None;
    }
    Some((base.to_owned(), idx, total))
}

pub(super) fn hex_digest(hasher: Sha256) -> String {
    let digest = hasher.finalize();
    let mut out = String::with_capacity(64);
    for b in digest {
        use std::fmt::Write as _;
        let _ = write!(out, "{b:02x}");
    }
    out
}

/// Hash a file into an existing SHA-256 context using the `D` + length + content metadata marker,
/// streaming in fixed chunks so arbitrarily large `model.safetensors.index.json` files do not
/// need to be buffered in memory.
fn stream_file_into_hasher(path: &Path, hasher: &mut Sha256) -> std::io::Result<()> {
    let file = fs::File::open(path)?;
    let len = file.metadata()?.len();
    hasher.update(b"D");
    hasher.update(len.to_le_bytes());
    let mut reader = std::io::BufReader::new(file);
    let mut buf = [0u8; 64 * 1024];
    loop {
        let n = reader.read(&mut buf)?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
    }
    Ok(())
}

#[derive(serde::Deserialize)]
struct SafetensorsIndexDoc {
    #[serde(default)]
    weight_map: Option<BTreeMap<String, Value>>,
}

enum IndexParseError {
    Unreadable,
    Invalid,
}

/// Parse only the `weight_map` of a safetensors index, skipping unknown metadata without
/// buffering it (serde_json's ignore path consumes ignored strings in place).
fn parse_safetensors_index_weight_map(
    path: &Path,
) -> Result<Option<BTreeMap<String, Value>>, IndexParseError> {
    let file = fs::File::open(path).map_err(|_| IndexParseError::Unreadable)?;
    let doc: SafetensorsIndexDoc = serde_json::from_reader(std::io::BufReader::new(file))
        .map_err(|_| IndexParseError::Invalid)?;
    Ok(doc.weight_map)
}

pub(super) fn compute_shard_manifest_hash(
    domain: &[u8],
    entries: &[(String, u64)],
) -> Option<String> {
    if entries.is_empty() {
        return None;
    }
    let mut sorted = entries.to_vec();
    sorted.sort();
    let mut h = Sha256::new();
    h.update(domain);
    for (name, size) in sorted {
        h.update((name.len() as u64).to_le_bytes());
        h.update(name.as_bytes());
        h.update([0u8]);
        h.update(size.to_le_bytes());
    }
    Some(hex_digest(h))
}

/// Compute a fast shard-manifest SHA-256 from Orbit's `CoreEntry.files` metadata.
///
/// Uses the exact same `"chaldea-shards-v1\n"` domain and sorted `(basename, size)` encoding as
/// [`compute_dir_fingerprint`] when weight files are present so local staging/cold directories
/// match Orbit hot caches directly without extra SSH probes.
pub fn compute_orbit_shard_fingerprint(files: &[crate::flare::CoreFile]) -> Option<String> {
    let mut weight_entries: Vec<(String, u64)> = Vec::new();
    let mut all_entries: Vec<(String, u64)> = Vec::new();
    for f in files {
        if f.size == 0 {
            continue;
        }
        let base = Path::new(&f.name)
            .file_name()
            .and_then(|s| s.to_str())
            .unwrap_or(&f.name)
            .to_owned();
        if base.is_empty() {
            continue;
        }
        if is_weight_filename(&base) {
            weight_entries.push((base.clone(), f.size));
        }
        all_entries.push((base, f.size));
    }
    if !weight_entries.is_empty() {
        compute_shard_manifest_hash(b"chaldea-shards-v1\n", &weight_entries)
    } else {
        compute_shard_manifest_hash(b"chaldea-orbit-files-v1\n", &all_entries)
    }
}

pub(super) fn read_bounded_file(path: &Path, max_bytes: u64) -> Option<(Vec<u8>, bool)> {
    let f = fs::File::open(path).ok()?;
    let mut buf = Vec::new();
    let mut limited = f.take(max_bytes.saturating_add(1));
    limited.read_to_end(&mut buf).ok()?;
    let oversized = buf.len() as u64 > max_bytes;
    if oversized {
        buf.truncate(max_bytes as usize);
    }
    Some((buf, oversized))
}

/// Read a bounded, non-symlink HF Hub ref file strictly contained under `canon_dir`.
fn read_bounded_hf_ref(ref_path: &Path, canon_dir: &Path) -> Option<String> {
    const MAX_REF_BYTES: u64 = 256;
    let meta = fs::symlink_metadata(ref_path).ok()?;
    if !meta.is_file() || meta.file_type().is_symlink() {
        return None;
    }
    let canon = fs::canonicalize(ref_path).ok()?;
    if !canon.starts_with(canon_dir) {
        return None;
    }
    let (bytes, oversized) = read_bounded_file(&canon, MAX_REF_BYTES)?;
    if oversized {
        return None;
    }
    let text = String::from_utf8(bytes).ok()?;
    let rev = text.trim();
    if rev.is_empty() || rev.contains('/') || rev.contains('\\') || rev.contains("..") {
        return None;
    }
    Some(rev.to_owned())
}

/// Verify that `snapshots_dir/<rev>` is a real (non-symlink) directory strictly contained under `canon_dir`.
fn verified_hf_snapshot_dir(snapshots_dir: &Path, rev: &str, canon_dir: &Path) -> Option<PathBuf> {
    let snap = snapshots_dir.join(rev);
    let meta = fs::symlink_metadata(&snap).ok()?;
    if !meta.is_dir() || meta.file_type().is_symlink() {
        return None;
    }
    let canon = fs::canonicalize(&snap).ok()?;
    if !canon.starts_with(canon_dir) {
        return None;
    }
    Some(snap)
}

/// When `dir` uses the standard Hugging Face Hub cache layout (`models--<org>--<repo>/` with
/// `snapshots/<rev>/` symlinks into `blobs/`), return the active snapshot directory plus the
/// canonicalized cache root(s) that symlinks are safely allowed to point into.
fn resolve_hf_hub_snapshot_root(dir: &Path) -> Option<(PathBuf, Vec<PathBuf>)> {
    let dir_name = dir.file_name().and_then(|s| s.to_str()).unwrap_or("");
    let canon_dir = fs::canonicalize(dir).ok()?;

    let snapshots_dir = dir.join("snapshots");
    let snap_meta = fs::symlink_metadata(&snapshots_dir).ok()?;
    if !snap_meta.is_dir() || snap_meta.file_type().is_symlink() {
        return None;
    }
    if !fs::canonicalize(&snapshots_dir)
        .ok()?
        .starts_with(&canon_dir)
    {
        return None;
    }

    let has_local_blobs = fs::symlink_metadata(dir.join("blobs"))
        .is_ok_and(|m| m.is_dir() && !m.file_type().is_symlink());
    let parent_blobs = dir.parent().map(|p| p.join("blobs")).filter(|p| {
        fs::symlink_metadata(p).is_ok_and(|m| m.is_dir() && !m.file_type().is_symlink())
    });
    if !dir_name.starts_with("models--") && !has_local_blobs && parent_blobs.is_none() {
        return None;
    }

    let mut allowed_roots = vec![canon_dir.clone()];
    if let Some(pb) = parent_blobs
        && let Ok(canon_pb) = fs::canonicalize(pb)
    {
        allowed_roots.push(canon_pb);
    }

    // Prefer `refs/main`, then any other valid ref in `refs/`, then the newest snapshot subdir.
    let refs_dir = dir.join("refs");
    let refs_is_real_dir = fs::symlink_metadata(&refs_dir)
        .is_ok_and(|m| m.is_dir() && !m.file_type().is_symlink())
        && fs::canonicalize(&refs_dir)
            .ok()
            .is_some_and(|c| c.starts_with(&canon_dir));
    if refs_is_real_dir {
        if let Some(rev) = read_bounded_hf_ref(&refs_dir.join("main"), &canon_dir)
            && let Some(snap) = verified_hf_snapshot_dir(&snapshots_dir, &rev, &canon_dir)
        {
            return Some((snap, allowed_roots));
        }
        if let Ok(ref_entries) = fs::read_dir(&refs_dir) {
            let mut paths: Vec<PathBuf> = ref_entries.flatten().map(|e| e.path()).collect();
            paths.sort();
            for p in paths {
                if let Some(rev) = read_bounded_hf_ref(&p, &canon_dir)
                    && let Some(snap) = verified_hf_snapshot_dir(&snapshots_dir, &rev, &canon_dir)
                {
                    return Some((snap, allowed_roots));
                }
            }
        }
    }

    let mut candidates: Vec<(std::time::SystemTime, PathBuf)> = Vec::new();
    if let Ok(entries) = fs::read_dir(&snapshots_dir) {
        for entry in entries.flatten() {
            let p = entry.path();
            if let Ok(m) = fs::symlink_metadata(&p)
                && m.is_dir()
                && !m.file_type().is_symlink()
                && fs::canonicalize(&p)
                    .ok()
                    .is_some_and(|c| c.starts_with(&canon_dir))
            {
                let mtime = m.modified().unwrap_or(std::time::SystemTime::UNIX_EPOCH);
                candidates.push((mtime, p));
            }
        }
    }
    candidates.sort_by(|a, b| b.0.cmp(&a.0).then_with(|| a.1.cmp(&b.1)));
    candidates
        .into_iter()
        .next()
        .map(|(_, p)| (p, allowed_roots))
}

/// Compute a fast content-addressed fingerprint and completeness report for a local model/core dir.
pub fn compute_dir_fingerprint(dir: &Path) -> CoreFingerprint {
    let mut fp = CoreFingerprint::default();
    let mut meta_files: Vec<(String, PathBuf, u64)> = Vec::new();
    // (rel_path, basename, size)
    let mut weight_shards: Vec<(String, String, u64)> = Vec::new();
    let mut top_level_sizes: BTreeMap<String, u64> = BTreeMap::new();
    let mut incomplete_markers = 0usize;
    let mut has_sidecar = false;
    let mut total_regular_bytes = 0u64;
    let mut visited = 0usize;

    // Detect Hugging Face Hub cache repo (`models--<org>--<repo>/snapshots/<rev>/...`).
    let hf_hub_root = resolve_hf_hub_snapshot_root(dir);
    let (scan_root, allowed_symlink_roots): (PathBuf, Vec<PathBuf>) = match hf_hub_root {
        Some((snap, roots)) => (snap, roots),
        None => (dir.to_path_buf(), Vec::new()),
    };

    // Also count `.incomplete` blobs inside an HF Hub cache repo's own non-symlink `blobs/` dir
    // (bounded by `FP_MAX_ENTRIES`) so interrupted HF cache downloads are still caught accurately.
    let local_blobs_dir = dir.join("blobs");
    if !allowed_symlink_roots.is_empty()
        && fs::symlink_metadata(&local_blobs_dir)
            .is_ok_and(|m| m.is_dir() && !m.file_type().is_symlink())
        && let Ok(blob_entries) = fs::read_dir(&local_blobs_dir)
    {
        for entry in blob_entries.flatten() {
            visited += 1;
            if visited > FP_MAX_ENTRIES {
                fp.scan_truncated = true;
                break;
            }
            if let Some(name) = entry.file_name().to_str()
                && is_incomplete_marker(name)
            {
                incomplete_markers += 1;
            }
        }
    }

    // (abs_path, rel_prefix, depth, in_cache_dir)
    let mut stack: Vec<(PathBuf, String, usize, bool)> = vec![(scan_root, String::new(), 0, false)];
    let mut cache_entries = 0usize;

    while let Some((cur_dir, rel_prefix, depth, in_cache)) = stack.pop() {
        let Ok(entries) = fs::read_dir(&cur_dir) else {
            continue;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            let Some(name) = path.file_name().and_then(|s| s.to_str()) else {
                continue;
            };
            if in_cache {
                // `.cache` (e.g. `.cache/huggingface/download/`) can hold thousands of lock and
                // metadata entries alongside the shards. Those entries are irrelevant to the
                // fingerprint; use a separate bounded budget for cache entries and count only
                // `.incomplete`/`.part` markers by filename. Exceeding the cache budget marks
                // the scan truncated (unverified) instead of silently skipping entries.
                cache_entries += 1;
                if cache_entries > FP_MAX_CACHE_ENTRIES {
                    fp.scan_truncated = true;
                    break;
                }
                let Ok(file_type) = entry.file_type() else {
                    continue;
                };
                if file_type.is_dir() {
                    // Entry count bounds the cache walk; depth is measured from the repository
                    // root and would otherwise cut off normal nested `hf download --local-dir`
                    // metadata paths.
                    stack.push((path, String::new(), depth + 1, true));
                } else if file_type.is_file() && is_incomplete_marker(name) {
                    incomplete_markers += 1;
                }
                continue;
            }
            visited += 1;
            if visited > FP_MAX_ENTRIES {
                fp.scan_truncated = true;
                break;
            }
            let Ok(meta) = fs::symlink_metadata(&path) else {
                continue;
            };
            let rel = if rel_prefix.is_empty() {
                name.to_owned()
            } else {
                format!("{rel_prefix}/{name}")
            };

            let (effective_path, effective_meta) = if meta.file_type().is_symlink() {
                // Only resolve symlinks inside verified HF Hub snapshot trees whose canonical
                // target stays strictly contained inside the HF cache's own root/blobs directory.
                if allowed_symlink_roots.is_empty() {
                    continue;
                }
                let Ok(canon) = fs::canonicalize(&path) else {
                    continue;
                };
                if !allowed_symlink_roots
                    .iter()
                    .any(|root| canon.starts_with(root))
                {
                    continue;
                }
                let Ok(target_meta) = fs::metadata(&canon) else {
                    continue;
                };
                if !target_meta.is_file() {
                    continue;
                }
                (canon, target_meta)
            } else {
                (path.clone(), meta)
            };

            if effective_meta.is_dir() {
                if name == ".git" {
                    continue;
                }
                if name == ".cache" {
                    if depth >= FP_MAX_DEPTH {
                        continue;
                    }
                    stack.push((path, rel, depth + 1, true));
                } else if !name.starts_with('.') {
                    if depth >= FP_MAX_DEPTH {
                        fp.scan_truncated = true;
                        continue;
                    }
                    stack.push((path, rel, depth + 1, false));
                }
                continue;
            }

            if !effective_meta.is_file() {
                continue;
            }
            let len = effective_meta.len();
            if is_incomplete_marker(name) {
                incomplete_markers += 1;
                continue;
            }

            total_regular_bytes = total_regular_bytes.saturating_add(len);
            if depth == 0 {
                top_level_sizes.insert(name.to_owned(), len);
                if name == SIDECAR_FILE {
                    has_sidecar = true;
                }
                if FP_METADATA_FILES.contains(&name) {
                    meta_files.push((rel.clone(), effective_path.clone(), len));
                }
            }
            if is_weight_filename(name) {
                weight_shards.push((rel, name.to_owned(), len));
            }
        }
        if fp.scan_truncated {
            break;
        }
    }

    meta_files.sort_by(|a, b| a.0.cmp(&b.0));
    weight_shards.sort_by(|a, b| a.0.cmp(&b.0));

    fp.metadata_files = meta_files.len();
    fp.weight_files = weight_shards.len();

    if incomplete_markers > 0 {
        fp.incomplete_reasons.push(format!(
            "contains {incomplete_markers} partial/incomplete download file(s)"
        ));
    }
    for (rel, _, size) in &weight_shards {
        if *size == 0 {
            fp.incomplete_reasons
                .push(format!("zero-byte weight file: {rel}"));
        }
    }

    // Validate `model.safetensors.index.json` shard references with a streaming parser so
    // large NVFP4 MoE indexes (40–100+ MiB) are accepted without buffering the whole file.
    let mut index_checked_shards = false;
    if let Some((_, idx_path, _)) = meta_files
        .iter()
        .find(|(rel, _, _)| rel == "model.safetensors.index.json")
    {
        match parse_safetensors_index_weight_map(idx_path) {
            Err(IndexParseError::Unreadable) => {
                fp.incomplete_reasons
                    .push("unreadable model.safetensors.index.json".to_owned());
            }
            Err(IndexParseError::Invalid) => {
                fp.incomplete_reasons
                    .push("corrupt or truncated model.safetensors.index.json".to_owned());
            }
            Ok(None) => {}
            Ok(Some(wmap)) => {
                index_checked_shards = true;
                let mut referenced = BTreeSet::new();
                let mut invalid_ref = false;
                for v in wmap.values() {
                    if let Some(fname) = v.as_str() {
                        if fname.is_empty()
                            || fname.contains('/')
                            || fname.contains('\\')
                            || fname.contains("..")
                            || fname.contains('\0')
                        {
                            invalid_ref = true;
                        } else {
                            referenced.insert(fname.to_owned());
                        }
                    }
                }
                if invalid_ref {
                    fp.incomplete_reasons.push(
                        "model.safetensors.index.json references invalid shard path".to_owned(),
                    );
                }
                let missing: Vec<&String> = referenced
                    .iter()
                    .filter(|fname| {
                        top_level_sizes.get(*fname).copied().unwrap_or(0) == 0
                            && !weight_shards
                                .iter()
                                .any(|(_, base, sz)| base == *fname && *sz > 0)
                    })
                    .collect();
                if !missing.is_empty() {
                    let sample: Vec<&str> = missing.iter().take(3).map(|s| s.as_str()).collect();
                    let more = if missing.len() > 3 {
                        format!(" (+{} more)", missing.len() - 3)
                    } else {
                        String::new()
                    };
                    fp.incomplete_reasons.push(format!(
                        "missing {}/{} shard(s) from index: {}{}",
                        missing.len(),
                        referenced.len(),
                        sample.join(", "),
                        more
                    ));
                }
            }
        }
    }

    // Validate sharded `*-00001-of-0000N.safetensors` sequences even when index.json is absent.
    if !index_checked_shards {
        let mut seqs: BTreeMap<(String, String, u32), BTreeSet<u32>> = BTreeMap::new();
        for (rel, base, size) in &weight_shards {
            if *size == 0 {
                continue;
            }
            if let Some((stem, idx, total)) = parse_shard_sequence(base) {
                let parent = rel
                    .rsplit_once('/')
                    .map(|(p, _)| p.to_owned())
                    .unwrap_or_default();
                seqs.entry((parent, stem, total)).or_default().insert(idx);
            }
        }
        for ((_, stem, total), seen) in seqs {
            if (seen.len() as u32) < total {
                let missing = total.saturating_sub(seen.len() as u32);
                fp.incomplete_reasons.push(format!(
                    "missing {missing}/{total} shard(s) in {stem} sequence"
                ));
            }
        }
    }

    if weight_shards.is_empty()
        && !fp.scan_truncated
        && (!meta_files.is_empty() || has_sidecar || total_regular_bytes > 0)
    {
        fp.incomplete_reasons
            .push("no weight or core files found (.safetensors/.flare/.gguf/.bin)".to_owned());
    }

    if !fp.scan_truncated {
        let non_empty_shards: Vec<(String, u64)> = weight_shards
            .iter()
            .filter(|(_, _, sz)| *sz > 0)
            .map(|(_, base, sz)| (base.clone(), *sz))
            .collect();
        fp.shard_fingerprint =
            compute_shard_manifest_hash(b"chaldea-shards-v1\n", &non_empty_shards);

        if !meta_files.is_empty() || !weight_shards.is_empty() {
            let mut h = Sha256::new();
            let mut fingerprint_ok = true;
            h.update(b"chaldea-core-fp-v1\n");
            for (rel, path, size) in &meta_files {
                h.update(b"M\0");
                h.update((rel.len() as u64).to_le_bytes());
                h.update(rel.as_bytes());
                h.update([0u8]);
                if rel == "model.safetensors.index.json" {
                    if stream_file_into_hasher(path, &mut h).is_err() {
                        fingerprint_ok = false;
                        if !fp
                            .incomplete_reasons
                            .iter()
                            .any(|r| r.contains("model.safetensors.index.json"))
                        {
                            fp.incomplete_reasons
                                .push("unreadable model.safetensors.index.json".to_owned());
                        }
                    }
                } else {
                    match read_bounded_file(path, FP_MAX_META_BYTES) {
                        Some((bytes, false)) => {
                            h.update(b"D");
                            h.update((bytes.len() as u64).to_le_bytes());
                            h.update(&bytes);
                        }
                        _ => {
                            h.update(b"O");
                            h.update(size.to_le_bytes());
                        }
                    }
                }
            }
            for (rel, _, size) in &weight_shards {
                h.update(b"W\0");
                h.update((rel.len() as u64).to_le_bytes());
                h.update(rel.as_bytes());
                h.update([0u8]);
                h.update(size.to_le_bytes());
            }
            if fingerprint_ok {
                fp.fingerprint = Some(hex_digest(h));
            }
        }
    }

    fp.incomplete = !fp.incomplete_reasons.is_empty();
    fp
}

pub(super) struct ScannedInventoryItem {
    tier: &'static str,
    dir: LocalModelDir,
    kind: &'static str,
    promotable: Option<PathBuf>,
    fp: CoreFingerprint,
    downloading: bool,
}

impl ScannedInventoryItem {
    fn to_json(&self) -> Value {
        json!({
            "dir_name": self.dir.dir_name,
            "path": self.dir.path,
            "bytes": self.dir.bytes,
            "kind": self.kind,
            "repository": self.dir.repository,
            "revision": self.dir.revision,
            "source": self.dir.source,
            "promotable_core_path": self.promotable,
            "fingerprint": self.fp.fingerprint,
            "shard_fingerprint": self.fp.shard_fingerprint,
            "weight_files": self.fp.weight_files,
            "metadata_files": self.fp.metadata_files,
            "incomplete": self.fp.incomplete,
            "incomplete_reasons": self.fp.incomplete_reasons,
            "scan_truncated": self.fp.scan_truncated,
            "downloading": self.downloading,
        })
    }
}

pub(super) struct OrbitMatrixRow {
    pub(super) display_name: String,
    /// Resolved parent model/core name when the cache entry's deployment hash maps to a local
    /// core directory (`deployments/<hash>/...`).
    pub(super) parent_model: Option<String>,
    pub(super) per_node: BTreeMap<String, Value>,
    pub(super) saved_groups: Vec<String>,
    /// Per-node `(bytes, verified, shard_fingerprint)` across reachable nodes.
    pub(super) node_stats: BTreeMap<String, (u64, bool, Option<String>)>,
}

fn format_human_bytes(bytes: u64) -> String {
    const KIB: f64 = 1024.0;
    const MIB: f64 = 1024.0 * 1024.0;
    const GIB: f64 = 1024.0 * 1024.0 * 1024.0;
    let b = bytes as f64;
    if b >= GIB {
        format!("{:.1} GiB", b / GIB)
    } else if b >= MIB {
        format!("{:.1} MiB", b / MIB)
    } else if b >= KIB {
        format!("{:.1} KiB", b / KIB)
    } else {
        format!("{bytes} B")
    }
}

fn format_per_node_bytes(row: &OrbitMatrixRow) -> String {
    row.node_stats
        .iter()
        .map(|(node, (bytes, _, _))| format!("{node}: {} ({bytes} B)", format_human_bytes(*bytes)))
        .collect::<Vec<_>>()
        .join(", ")
}

pub(super) struct OrbitCoreMatch {
    pub(super) core_key: String,
    pub(super) display_name: String,
    pub(super) nodes: Vec<String>,
    pub(super) bytes_per_node: u64,
    pub(super) all_verified: bool,
}

pub(super) fn analyze_orbit_consistency(
    row: &OrbitMatrixRow,
) -> (bool, Vec<String>, Option<String>, bool) {
    let mut reasons = Vec::new();
    let mut distinct_fps: BTreeSet<&str> = BTreeSet::new();
    let mut distinct_bytes: BTreeSet<u64> = BTreeSet::new();
    let mut any_verified = false;
    let mut any_unverified = false;
    let mut missing_fp = false;

    for (bytes, verified, fp) in row.node_stats.values() {
        distinct_bytes.insert(*bytes);
        if *verified {
            any_verified = true;
        } else {
            any_unverified = true;
        }
        match fp.as_deref() {
            Some(s) => {
                distinct_fps.insert(s);
            }
            None => missing_fp = true,
        }
    }

    if row.node_stats.len() >= 2 {
        if distinct_fps.len() > 1 {
            reasons.push("shard manifest differs across nodes".to_owned());
        } else if missing_fp && !distinct_fps.is_empty() {
            reasons.push("shard file list missing on some nodes".to_owned());
        }
        if distinct_bytes.len() > 1 {
            let sizes = format_per_node_bytes(row);
            let parent = row
                .parent_model
                .as_deref()
                .map(|p| format!(" for {p}"))
                .unwrap_or_default();
            reasons.push(format!(
                "cached byte size differs across nodes{parent} ({sizes})"
            ));
        }
        if any_verified && any_unverified {
            reasons.push("verification state differs across nodes (some unverified)".to_owned());
        }
    }

    let consistent = reasons.is_empty();
    let consensus_fp = if consistent && !missing_fp && distinct_fps.len() == 1 {
        distinct_fps.into_iter().next().map(str::to_owned)
    } else {
        None
    };
    let all_verified = any_verified && !any_unverified;
    (consistent, reasons, consensus_fp, all_verified)
}

/// Unified cluster storage & model inventory (`GET /api/catalog/inventory`):
/// shows cold storage (`models_dir`, e.g. NFS for Ignition + archived cores), controller local
/// `cores_dir`, per-Spark hot local NVMe Orbit caches (`flare orbit cores`), a cross-node
/// `by_core` matrix, fast content-addressed fingerprints, and inventory diagnostics (cross-Spark
/// mismatches, redundant duplicates / cold-hot mirrors, and incomplete downloads).
pub async fn get_storage_inventory(app: &App) -> Value {
    let models_dir = app.config.catalog.models_dir.clone();
    let cores_dir = app.config.catalog.effective_cores_dir();
    let flare_core_cache = CatalogConfig::flare_core_cache_dir();

    let (active_dl_dir, active_orbit_push_nodes) = {
        match app.catalog.active_download() {
            Some(job) => {
                let dir = if job.mode == DownloadMode::OrbitPush {
                    None
                } else {
                    Some(job.target_dir)
                };
                let push_nodes: BTreeSet<String> = if job.mode == DownloadMode::OrbitPush {
                    job.target_nodes.into_iter().collect()
                } else {
                    BTreeSet::new()
                };
                (dir, push_nodes)
            }
            None => (None, BTreeSet::new()),
        }
    };

    let models_dir_scan = models_dir.clone();
    let cores_dir_scan = cores_dir.clone();
    let active_dl_scan = active_dl_dir.clone();
    let (cold_scan, hot_local_scan, deployment_hash_to_name) =
        tokio::task::spawn_blocking(move || {
            let cold_disk = statvfs_bytes(&models_dir_scan);
            let cold_net = is_network_fs(&models_dir_scan);
            let cold_items: Vec<ScannedInventoryItem> = scan_local_dirs(&models_dir_scan)
                .into_iter()
                .map(|d| {
                    let (kind, promotable) = classify_local_dir(&d, false);
                    let fp = compute_dir_fingerprint(&d.path);
                    let downloading = active_dl_scan.as_ref().is_some_and(|p| {
                        p == &d.path
                            || matches!(
                                (fs::canonicalize(p), fs::canonicalize(&d.path)),
                                (Ok(a), Ok(b)) if a == b
                            )
                    });
                    ScannedInventoryItem {
                        tier: "cold_storage",
                        dir: d,
                        kind,
                        promotable,
                        fp,
                        downloading,
                    }
                })
                .collect();

            let local_disk = statvfs_bytes(&cores_dir_scan);
            let local_net = is_network_fs(&cores_dir_scan);
            let same_tier_dir = cores_dir_scan == models_dir_scan
                || match (
                    fs::canonicalize(&cores_dir_scan),
                    fs::canonicalize(&models_dir_scan),
                ) {
                    (Ok(a), Ok(b)) => a == b,
                    _ => false,
                };
            let local_core_items: Vec<ScannedInventoryItem> = if same_tier_dir {
                Vec::new()
            } else {
                scan_local_dirs(&cores_dir_scan)
                    .into_iter()
                    .map(|d| {
                        let (kind, promotable) = classify_local_dir(&d, true);
                        let fp = compute_dir_fingerprint(&d.path);
                        let downloading = active_dl_scan.as_ref().is_some_and(|p| {
                            p == &d.path
                                || matches!(
                                    (fs::canonicalize(p), fs::canonicalize(&d.path)),
                                    (Ok(a), Ok(b)) if a == b
                                )
                        });
                        ScannedInventoryItem {
                            tier: "local_cores_dir",
                            dir: d,
                            kind,
                            promotable,
                            fp,
                            downloading,
                        }
                    })
                    .collect()
            };
            let mut deployment_hash_to_name: BTreeMap<String, String> = BTreeMap::new();
            for item in cold_items.iter().chain(local_core_items.iter()) {
                let deployments = item.dir.path.join("deployments");
                let is_real_dir = fs::symlink_metadata(&deployments)
                    .is_ok_and(|m| m.is_dir() && !m.file_type().is_symlink());
                if !is_real_dir {
                    continue;
                }
                if let Ok(entries) = fs::read_dir(&deployments) {
                    for e in entries.flatten() {
                        if let Some(hash) = e.file_name().to_str() {
                            deployment_hash_to_name
                                .entry(hash.to_owned())
                                .or_insert_with(|| item.dir.dir_name.clone());
                        }
                    }
                }
            }
            (
                (cold_disk, cold_net, cold_items),
                (local_disk, local_net, local_core_items),
                deployment_hash_to_name,
            )
        })
        .await
        .unwrap_or_else(|_| {
            (
                ((None, None), None, Vec::new()),
                ((None, None), None, Vec::new()),
                BTreeMap::new(),
            )
        });

    let ((cold_total, cold_free), cold_net, cold_items) = cold_scan;
    let ((local_total, local_free), local_net, local_core_items) = hot_local_scan;

    let orbit_cores = app.cores().await.ok();
    let orbit_ls = app.ls().await.ok();

    let mut nodes_json = Vec::new();
    // Cross-node matrix keyed by unique Orbit cache core name (`c.name`) so two models with a
    // generic filename like `model.safetensors` never collide.
    let mut matrix: BTreeMap<String, OrbitMatrixRow> = BTreeMap::new();
    let mut incomplete_items: Vec<Value> = Vec::new();

    if let Some(cores_doc) = &orbit_cores {
        for node in &cores_doc.nodes {
            let used_bytes: u64 = node.cores.iter().map(|c| c.bytes).sum();
            let mut node_cores = Vec::new();
            for c in &node.cores {
                let display_name = c
                    .files
                    .first()
                    .map(|f| f.name.clone())
                    .unwrap_or_else(|| c.name.clone());
                let shard_fp = compute_orbit_shard_fingerprint(&c.files);
                let saved_groups: Vec<String> = orbit_ls
                    .as_ref()
                    .map(|l| {
                        l.saved
                            .iter()
                            .filter(|s| {
                                s.nodes.contains(&node.name)
                                    && (s.core.contains(&c.name)
                                        || c.files.iter().any(|f| s.core.contains(&f.name)))
                            })
                            .map(|s| s.name.clone())
                            .collect()
                    })
                    .unwrap_or_default();
                let parent_model = c.files.iter().find_map(|f| {
                    let mut parts = f.name.split('/');
                    while let Some(seg) = parts.next() {
                        if seg == "deployments" {
                            return parts
                                .next()
                                .and_then(|hash| deployment_hash_to_name.get(hash).cloned());
                        }
                    }
                    None
                });
                let entry = matrix
                    .entry(c.name.clone())
                    .or_insert_with(|| OrbitMatrixRow {
                        display_name: display_name.clone(),
                        parent_model: parent_model.clone(),
                        per_node: BTreeMap::new(),
                        saved_groups: Vec::new(),
                        node_stats: BTreeMap::new(),
                    });
                if entry.parent_model.is_none() {
                    entry.parent_model = parent_model;
                }
                entry.per_node.insert(
                    node.name.clone(),
                    json!({
                        "cache_name": c.name,
                        "bytes": c.bytes,
                        "verified": c.verified,
                        "shard_fingerprint": shard_fp,
                    }),
                );
                if node.reachable {
                    entry
                        .node_stats
                        .insert(node.name.clone(), (c.bytes, c.verified, shard_fp.clone()));
                    if !c.verified || c.bytes == 0 {
                        let mut reasons = Vec::new();
                        if !c.verified {
                            reasons.push("Orbit core verification failed or incomplete".to_owned());
                        }
                        if c.bytes == 0 {
                            reasons.push("Orbit core reports 0 bytes on disk".to_owned());
                        }
                        incomplete_items.push(json!({
                            "tier": "orbit_cache",
                            "node": node.name,
                            "core": c.name,
                            "display_name": display_name,
                            "bytes": c.bytes,
                            "downloading": active_orbit_push_nodes.contains(&node.name),
                            "reasons": reasons,
                        }));
                    }
                }
                for g in &saved_groups {
                    if !entry.saved_groups.contains(g) {
                        entry.saved_groups.push(g.clone());
                    }
                }
                node_cores.push(json!({
                    "name": c.name,
                    "display_name": display_name,
                    "bytes": c.bytes,
                    "verified": c.verified,
                    "shard_fingerprint": shard_fp,
                    "files": c.files,
                    "saved_groups": saved_groups,
                }));
            }
            nodes_json.push(json!({
                "name": node.name,
                "reachable": node.reachable,
                "error": node.error,
                "free_bytes": node.free_bytes,
                "used_bytes": used_bytes,
                "core_count": node.cores.len(),
                "cores": node_cores,
            }));
        }
    }

    let mut cross_node_mismatches: Vec<Value> = Vec::new();
    let mut orbit_by_shard_fp: BTreeMap<String, Vec<OrbitCoreMatch>> = BTreeMap::new();
    let mut by_core: Vec<Value> = Vec::new();

    for (core_key, row) in matrix {
        let (consistent, mismatch_reasons, consensus_fp, all_verified) =
            analyze_orbit_consistency(&row);
        let node_names: Vec<String> = row.per_node.keys().cloned().collect();
        if !consistent {
            cross_node_mismatches.push(json!({
                "core": core_key,
                "display_name": row.display_name,
                "parent_model": row.parent_model,
                "nodes": node_names,
                "reasons": mismatch_reasons,
                "per_node": row.per_node,
            }));
        }
        if let Some(ref fp) = consensus_fp {
            let sample_bytes = row.node_stats.values().next().map_or(0, |(b, _, _)| *b);
            orbit_by_shard_fp
                .entry(fp.clone())
                .or_default()
                .push(OrbitCoreMatch {
                    core_key: core_key.clone(),
                    display_name: row.display_name.clone(),
                    nodes: node_names.clone(),
                    bytes_per_node: sample_bytes,
                    all_verified,
                });
        }
        by_core.push(json!({
            "name": core_key,
            "display_name": row.display_name,
            "parent_model": row.parent_model,
            "nodes": node_names,
            "per_node": row.per_node,
            "saved_groups": row.saved_groups,
            "consistent": consistent,
            "mismatch_reasons": mismatch_reasons,
            "shard_fingerprint": consensus_fp,
        }));
    }

    // Collect incomplete local directories.
    for item in cold_items.iter().chain(local_core_items.iter()) {
        if item.fp.incomplete {
            incomplete_items.push(json!({
                "tier": item.tier,
                "dir_name": item.dir.dir_name,
                "path": item.dir.path,
                "bytes": item.dir.bytes,
                "downloading": item.downloading,
                "reasons": item.fp.incomplete_reasons,
            }));
        }
    }

    // 1. Verified content-identical duplicates across local directories (`cold_storage` + `local_cores_dir`).
    let mut duplicates: Vec<Value> = Vec::new();
    let mut counted_reclaimable: BTreeSet<PathBuf> = BTreeSet::new();
    let mut reclaimable_bytes = 0u64;
    let mut redundant_duplicates_count = 0usize;
    let mut cold_hot_mirrors_count = 0usize;

    let mut local_by_fp: BTreeMap<&str, Vec<&ScannedInventoryItem>> = BTreeMap::new();
    for item in cold_items.iter().chain(local_core_items.iter()) {
        if !item.fp.incomplete
            && let Some(ref fp) = item.fp.fingerprint
        {
            local_by_fp.entry(fp.as_str()).or_default().push(item);
        }
    }
    for (fp, group) in local_by_fp {
        if group.len() < 2 {
            continue;
        }
        // Keep the cold_storage copy if one exists (so hot local_cores_dir is the reclaimable copy),
        // otherwise keep the first item deterministically.
        let keep_idx = group
            .iter()
            .position(|it| it.tier == "cold_storage")
            .unwrap_or(0);
        let mut group_reclaim = 0u64;
        for (i, it) in group.iter().enumerate() {
            if i != keep_idx && counted_reclaimable.insert(it.dir.path.clone()) {
                group_reclaim = group_reclaim.saturating_add(it.dir.bytes);
            }
        }
        reclaimable_bytes = reclaimable_bytes.saturating_add(group_reclaim);
        redundant_duplicates_count += 1;
        let copies: Vec<Value> = group
            .iter()
            .map(|it| {
                json!({
                    "tier": it.tier,
                    "dir_name": it.dir.dir_name,
                    "path": it.dir.path,
                    "bytes": it.dir.bytes,
                })
            })
            .collect();
        duplicates.push(json!({
            "kind": "redundant_local",
            "match_basis": "content_fingerprint",
            "fingerprint": fp,
            "reclaimable_bytes": group_reclaim,
            "copies": copies,
        }));
    }

    // 2. Local staging (`local_cores_dir`) copies already verified in Orbit hot NVMe caches.
    for item in &local_core_items {
        if item.fp.incomplete {
            continue;
        }
        let Some(ref sfp) = item.fp.shard_fingerprint else {
            continue;
        };
        let Some(orbit_matches) = orbit_by_shard_fp.get(sfp) else {
            continue;
        };
        let verified_matches: Vec<&OrbitCoreMatch> =
            orbit_matches.iter().filter(|m| m.all_verified).collect();
        if verified_matches.is_empty() {
            continue;
        }
        let extra = if counted_reclaimable.insert(item.dir.path.clone()) {
            item.dir.bytes
        } else {
            0
        };
        if extra == 0 {
            // Already flagged as a redundant local copy (e.g., identical copy exists in cold_storage).
            continue;
        }
        reclaimable_bytes = reclaimable_bytes.saturating_add(extra);
        redundant_duplicates_count += 1;
        let mut copies = vec![json!({
            "tier": "local_cores_dir",
            "dir_name": item.dir.dir_name,
            "path": item.dir.path,
            "bytes": item.dir.bytes,
        })];
        for m in verified_matches {
            copies.push(json!({
                "tier": "orbit_cache",
                "core": m.core_key,
                "display_name": m.display_name,
                "nodes": m.nodes,
                "bytes": m.bytes_per_node,
                "verified": m.all_verified,
            }));
        }
        duplicates.push(json!({
            "kind": "staged_also_in_orbit",
            "match_basis": "shard_manifest",
            "shard_fingerprint": sfp,
            "reclaimable_bytes": extra,
            "copies": copies,
        }));
    }

    // 3. Cold-storage (NFS) <-> Orbit hot NVMe verified mirrors (informational: confirms cold backup).
    for item in &cold_items {
        if item.fp.incomplete {
            continue;
        }
        let Some(ref sfp) = item.fp.shard_fingerprint else {
            continue;
        };
        let Some(orbit_matches) = orbit_by_shard_fp.get(sfp) else {
            continue;
        };
        cold_hot_mirrors_count += 1;
        let mut copies = vec![json!({
            "tier": "cold_storage",
            "dir_name": item.dir.dir_name,
            "path": item.dir.path,
            "bytes": item.dir.bytes,
        })];
        for m in orbit_matches {
            copies.push(json!({
                "tier": "orbit_cache",
                "core": m.core_key,
                "display_name": m.display_name,
                "nodes": m.nodes,
                "bytes": m.bytes_per_node,
                "verified": m.all_verified,
            }));
        }
        duplicates.push(json!({
            "kind": "cold_hot_mirror",
            "match_basis": "shard_manifest",
            "shard_fingerprint": sfp,
            "reclaimable_bytes": 0,
            "copies": copies,
        }));
    }

    let cold_items_json: Vec<Value> = cold_items
        .iter()
        .map(ScannedInventoryItem::to_json)
        .collect();
    let local_core_items_json: Vec<Value> = local_core_items
        .iter()
        .map(ScannedInventoryItem::to_json)
        .collect();

    json!({
        "cold_storage": {
            "path": models_dir,
            "is_network_fs": cold_net,
            "disk_total_bytes": cold_total,
            "disk_free_bytes": cold_free,
            "items": cold_items_json,
        },
        "local_cores_dir": {
            "path": cores_dir,
            "is_network_fs": local_net,
            "disk_total_bytes": local_total,
            "disk_free_bytes": local_free,
            "items": local_core_items_json,
        },
        "flare_core_cache": flare_core_cache,
        "nodes": nodes_json,
        "by_core": by_core,
        "diagnostics": {
            "cross_node_mismatches": cross_node_mismatches,
            "duplicates": duplicates,
            "incomplete": incomplete_items,
            "reclaimable_bytes": reclaimable_bytes,
            "summary": {
                "cross_node_mismatches": cross_node_mismatches.len(),
                "redundant_duplicates": redundant_duplicates_count,
                "cold_hot_mirrors": cold_hot_mirrors_count,
                "incomplete_items": incomplete_items.len(),
                "reclaimable_bytes": reclaimable_bytes,
            }
        }
    })
}
