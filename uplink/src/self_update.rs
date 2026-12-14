//! `chaldea update`: git-checkout self-update, release build, and atomic binary swap.

use std::fs;
use std::path::{Path, PathBuf};
use std::time::Duration;

use crate::Failure;
use crate::cli::UpdateArgs;

fn is_chaldea_repo(dir: &Path) -> bool {
    let cargo = dir.join("uplink/Cargo.toml");
    let has_git = dir.join(".git").exists();
    if !has_git || !cargo.is_file() {
        return false;
    }
    fs::read_to_string(&cargo)
        .map(|s| s.contains("name = \"chaldea-uplink\""))
        .unwrap_or(false)
}

fn find_chaldea_repo(explicit: Option<&Path>) -> Result<PathBuf, Failure> {
    if let Some(p) = explicit {
        let canon = fs::canonicalize(p).unwrap_or_else(|_| p.to_path_buf());
        if is_chaldea_repo(&canon) {
            return Ok(canon);
        }
        return Err(format!(
            "'{}' is not a chaldea git checkout (expected .git and uplink/Cargo.toml)",
            p.display()
        )
        .into());
    }

    // 1. Check current working directory (or any parent via git rev-parse --show-toplevel).
    if let Ok(out) = std::process::Command::new("git")
        .args(["rev-parse", "--show-toplevel"])
        .output()
        && out.status.success()
    {
        let top = PathBuf::from(String::from_utf8_lossy(&out.stdout).trim());
        if is_chaldea_repo(&top) {
            return Ok(top);
        }
    }

    // 2. Fallback to the checkout this binary was originally compiled from.
    let manifest_dir = Path::new(env!("CARGO_MANIFEST_DIR"));
    if let Some(parent) = manifest_dir.parent()
        && is_chaldea_repo(parent)
    {
        return Ok(parent.to_path_buf());
    }

    Err(
        "Not inside a chaldea git checkout. `cd` into your chaldea repo or pass `--repo /path/to/chaldea`."
            .into(),
    )
}

fn git_output(repo: &Path, args: &[&str]) -> Result<String, Failure> {
    let out = std::process::Command::new("git")
        .arg("-C")
        .arg(repo)
        .args(args)
        .output()?;
    if !out.status.success() {
        let stderr = String::from_utf8_lossy(&out.stderr).trim().to_owned();
        return Err(format!("git {} failed: {stderr}", args.join(" ")).into());
    }
    Ok(String::from_utf8_lossy(&out.stdout).trim().to_owned())
}

fn resolve_install_target(repo: &Path) -> PathBuf {
    let default_local = std::env::var_os("HOME")
        .map(|h| PathBuf::from(h).join(".local/bin/chaldea"))
        .unwrap_or_else(|| PathBuf::from("/usr/local/bin/chaldea"));
    if let Ok(exe) = std::env::current_exe() {
        let target_dir = repo.join("uplink/target");
        // If invoked directly from `target/release/chaldea`, install to `~/.local/bin/chaldea`;
        // otherwise atomically replace the installed executable in-place.
        if !exe.starts_with(&target_dir) {
            return exe;
        }
    }
    default_local
}

fn post_update_hints(config_dir: &Path) -> Vec<String> {
    if config_dir.join("uplink.toml").is_file() {
        vec![
            "Next steps:".to_owned(),
            "  • Review new optional features (non-destructive):  chaldea init".to_owned(),
            "  • Verify config & sync helper scripts/sudoers:     chaldea doctor  (or `chaldea doctor --fix`)"
                .to_owned(),
        ]
    } else {
        vec![
            "Next steps:".to_owned(),
            "  • Create initial configuration:                    chaldea init".to_owned(),
            "  • Verify environment:                              chaldea doctor".to_owned(),
        ]
    }
}

pub(crate) fn run_self_update(config_dir: &Path, args: UpdateArgs) -> Result<(), Failure> {
    use std::os::unix::fs::PermissionsExt;

    let repo = find_chaldea_repo(args.repo.as_deref())?;
    let before_sha = git_output(&repo, &["rev-parse", "--short", "HEAD"])?;
    println!("Chaldea repo: {} (HEAD {})", repo.display(), before_sha);

    let dirty = !git_output(&repo, &["status", "--porcelain"])?.is_empty();
    if dirty && !args.allow_dirty {
        return Err(
            "git working tree has uncommitted changes; commit/stash them or pass `--allow-dirty` to rebuild local changes."
                .into(),
        );
    }

    let after_sha = if dirty {
        println!("Working tree is dirty (--allow-dirty); skipping git pull.");
        before_sha.clone()
    } else {
        println!("Fetching & pulling latest from origin...");
        let status = std::process::Command::new("git")
            .arg("-C")
            .arg(&repo)
            .args(["pull", "--ff-only"])
            .status()?;
        if !status.success() {
            return Err("git pull --ff-only failed".into());
        }
        git_output(&repo, &["rev-parse", "--short", "HEAD"])?
    };

    let install_dest = resolve_install_target(&repo);
    let current_ver = env!("CHALDEA_VERSION");
    if !dirty && !args.force && before_sha == after_sha && current_ver.contains(&after_sha) {
        println!("Already up to date at {after_sha} (pass `--force` to rebuild anyway).");
        let _ = std::process::Command::new(&install_dest)
            .arg("--version")
            .status();
        return Ok(());
    }

    if before_sha != after_sha {
        println!("Updated git HEAD: {before_sha} -> {after_sha}");
    }

    let manifest = repo.join("uplink/Cargo.toml");
    let target_dir = repo.join("uplink/target");
    println!("Building release binary ({})...", manifest.display());
    let build_status = std::process::Command::new("cargo")
        .args(["build", "--release", "--locked", "--manifest-path"])
        .arg(&manifest)
        .arg("--target-dir")
        .arg(&target_dir)
        .status()?;
    if !build_status.success() {
        return Err("cargo build --release --locked failed".into());
    }

    let built_bin = target_dir.join("release/chaldea");
    if !built_bin.is_file() {
        return Err(format!("expected built binary at {}", built_bin.display()).into());
    }
    if let Some(parent) = install_dest.parent() {
        fs::create_dir_all(parent)?;
    }
    // Atomic copy + chmod + rename so replacing a running binary never hits ETXTBSY.
    let tmp_dest = install_dest.with_extension(format!("new.{}", std::process::id()));
    fs::copy(&built_bin, &tmp_dest)?;
    fs::set_permissions(&tmp_dest, fs::Permissions::from_mode(0o755))?;
    fs::rename(&tmp_dest, &install_dest)?;
    println!("Installed: {}", install_dest.display());

    let mut restarted = false;
    if !args.no_restart {
        let active = std::process::Command::new("systemctl")
            .args(["--user", "is-active", "--quiet", "chaldea-uplink.service"])
            .status()
            .is_ok_and(|s| s.success());
        if active {
            println!("Restarting chaldea-uplink.service...");
            let rs = std::process::Command::new("systemctl")
                .args(["--user", "restart", "chaldea-uplink.service"])
                .status()?;
            if !rs.success() {
                return Err("systemctl --user restart chaldea-uplink.service failed".into());
            }
            restarted = true;
            std::thread::sleep(Duration::from_millis(800));
        }
    }

    let _ = std::process::Command::new(&install_dest)
        .arg("--version")
        .status();
    if restarted {
        let _ = std::process::Command::new(&install_dest)
            .args(["uplink", "status"])
            .status();
    }
    println!();
    for line in post_update_hints(config_dir) {
        println!("{line}");
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn self_update_rejects_dirty_repo_and_non_git_directory() {
        let dir = std::env::temp_dir().join(format!("chaldea-update-test-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();

        // Non-git directory fails cleanly.
        let err = run_self_update(
            &dir,
            UpdateArgs {
                repo: Some(dir.clone()),
                allow_dirty: false,
                force: false,
                no_restart: true,
            },
        )
        .unwrap_err();
        assert!(!err.to_string().is_empty());

        // Initialize a minimal Chaldea-shaped git repository with an uncommitted dirty file.
        fs::create_dir_all(dir.join("uplink")).unwrap();
        fs::write(
            dir.join("uplink/Cargo.toml"),
            "[package]\nname = \"chaldea-uplink\"\n",
        )
        .unwrap();
        let run_git = |args: &[&str]| {
            let st = std::process::Command::new("git")
                .arg("-C")
                .arg(&dir)
                .args(args)
                .status()
                .unwrap();
            assert!(st.success(), "git {args:?} failed");
        };
        run_git(&["init", "-q"]);
        run_git(&["config", "user.email", "test@chaldea.local"]);
        run_git(&["config", "user.name", "Chaldea Test"]);
        run_git(&["add", "."]);
        run_git(&["commit", "-q", "-m", "init"]);
        fs::write(dir.join("dirty.txt"), "uncommitted").unwrap();

        let err = run_self_update(
            &dir,
            UpdateArgs {
                repo: Some(dir.clone()),
                allow_dirty: false,
                force: false,
                no_restart: true,
            },
        )
        .unwrap_err();
        assert!(
            err.to_string().contains("uncommitted changes"),
            "unexpected error: {err}"
        );
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn post_update_hints_remind_init_and_doctor() {
        let dir = std::env::temp_dir().join(format!("chaldea-update-hints-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();

        let fresh = post_update_hints(&dir).join("\n");
        assert!(fresh.contains("chaldea init"));
        assert!(fresh.contains("chaldea doctor"));
        assert!(fresh.contains("Create initial configuration"));

        fs::write(dir.join("uplink.toml"), "schema_version = 1\n").unwrap();
        let existing = post_update_hints(&dir).join("\n");
        assert!(existing.contains("chaldea init"));
        assert!(existing.contains("chaldea doctor --fix"));
        assert!(existing.contains("non-destructive"));

        let _ = fs::remove_dir_all(&dir);
    }
}
