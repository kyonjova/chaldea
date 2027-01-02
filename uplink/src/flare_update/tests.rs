use super::*;

#[test]
fn validators_reject_injection_traversal_and_bad_schemes() {
    assert!(
        validate_repo_url(
            "core_repo_url",
            "https://github.com/NVIDIA/hyperflare-inference.git"
        )
        .is_ok()
    );
    assert!(
        validate_repo_url(
            "core_repo_url",
            "git@github.com:local-inference-lab/flare-local-inference.git"
        )
        .is_ok()
    );
    // Reject embedded credentials in https:// URLs.
    assert!(
        validate_repo_url(
            "core_repo_url",
            "https://user:ghp_secret123@github.com/org/hyperflare-inference.git"
        )
        .is_err()
    );
    assert!(
        validate_repo_url(
            "core_repo_url",
            "https://ghp_secret123@github.com/org/hyperflare-inference.git"
        )
        .is_err()
    );
    let legacy = FlareUpdateSettings {
        core_repo_url: "https://user:ghp_secret@github.com/org/core.git".into(),
        recipes_repo_url: "https://tok@github.com/org/recipes.git".into(),
        diffusion_recipes_repo_url: "git@github.com:org/diffusion.git".into(),
        ..FlareUpdateSettings::default()
    };
    let redacted = legacy.redacted();
    assert_eq!(
        redacted.core_repo_url,
        "https://<redacted>@github.com/org/core.git"
    );
    assert_eq!(
        redacted.recipes_repo_url,
        "https://<redacted>@github.com/org/recipes.git"
    );
    assert_eq!(
        redacted.diffusion_recipes_repo_url,
        "git@github.com:org/diffusion.git"
    );
    assert!(validate_repo_url("core_repo_url", "file:///etc/passwd").is_err());
    assert!(validate_repo_url("core_repo_url", "https://github.com/a/b;rm -rf /").is_err());
    assert!(validate_repo_url("core_repo_url", "ext::sh -c id").is_err());

    assert!(validate_branch_name("core_branch", "develop").is_ok());
    assert!(validate_branch_name("core_branch", "feat/roce-ring").is_ok());
    assert!(validate_branch_name("core_branch", "-u").is_err());
    assert!(validate_branch_name("core_branch", "a..b").is_err());
    assert!(validate_branch_name("core_branch", "main;id").is_err());

    assert!(validate_safe_dir("core_dir", "~/hyperflare/repos/hyperflare-inference").is_ok());
    assert!(validate_safe_dir("core_dir", "/opt/hyperflare").is_ok());
    assert!(validate_safe_dir("core_dir", "relative/path").is_err());
    assert!(validate_safe_dir("core_dir", "~/data/../etc").is_err());
    assert!(validate_safe_dir("core_dir", "~/data/$(whoami)").is_err());
}

#[test]
fn compute_fleet_parity_detects_matching_and_drifted_nodes() {
    let ok_node = |sha: &str, rec: &str, diff: &str| FlareNodeParity {
        core_sha: Some(sha.into()),
        built_core_sha: None,
        core_branch: Some("develop".into()),
        recipes_sha: Some(rec.into()),
        diffusion_recipes_sha: Some(diff.into()),
        flare_version: Some("flare 0.2.0 (abc1234)".into()),
        selene_status: Some("installed".into()),
        agent_state: Some("active".into()),
    };

    let matching = vec![
        (
            "spark-1".into(),
            MaintRole::Peer,
            ok_node("abc1234", "def5678", "7778889"),
        ),
        (
            "spark-0".into(),
            MaintRole::Controller,
            ok_node("abc1234", "def5678", "7778889"),
        ),
    ];
    let (ok, mismatches) =
        compute_fleet_parity(&matching, true, true, RecipesNodeScope::All, true, true);
    assert!(ok, "expected parity match: {mismatches:?}");

    let mut drifted = matching.clone();
    drifted[0].2.core_sha = Some("9999999".into());
    drifted[0].2.diffusion_recipes_sha = Some("1112223".into());
    drifted[1].2.agent_state = Some("inactive".into());
    let (ok2, mismatches2) =
        compute_fleet_parity(&drifted, true, true, RecipesNodeScope::All, true, true);
    assert!(!ok2);
    assert!(mismatches2.iter().any(|m| m.contains("core SHA mismatch")));
    assert!(
        mismatches2
            .iter()
            .any(|m| m.contains("diffusion recipes SHA mismatch"))
    );
    assert!(
        mismatches2
            .iter()
            .any(|m| m.contains("flare-agent is inactive"))
    );

    // Controller-only recipes scope ignores skipped peer recipes and diffusion recipes.
    let mut ctrl_only = matching;
    ctrl_only[0].2.recipes_sha = Some("skipped".into());
    ctrl_only[0].2.diffusion_recipes_sha = Some("skipped".into());
    let (ok3, mismatches3) = compute_fleet_parity(
        &ctrl_only,
        true,
        true,
        RecipesNodeScope::Controller,
        true,
        true,
    );
    assert!(ok3, "controller-only recipes should pass: {mismatches3:?}");
}

#[test]
fn parse_verify_output_extracts_all_markers() {
    let lines = vec![
        "CHALDEA_VERIFY_CORE_SHA=a1b2c3d".to_owned(),
        "CHALDEA_VERIFY_BUILT_CORE_SHA=a1b2c3d".to_owned(),
        "CHALDEA_VERIFY_CORE_BRANCH=develop".to_owned(),
        "CHALDEA_VERIFY_RECIPES_SHA=9f8e7d6".to_owned(),
        "CHALDEA_VERIFY_DIFFUSION_RECIPES_SHA=4c5d6e7".to_owned(),
        "CHALDEA_VERIFY_FLARE_VERSION=flare 0.3.1 (a1b2c3d)".to_owned(),
        "CHALDEA_VERIFY_SELENE=installed".to_owned(),
        "CHALDEA_VERIFY_AGENT_STATE=active".to_owned(),
    ];
    let p = parse_verify_output(&lines);
    assert_eq!(p.core_sha.as_deref(), Some("a1b2c3d"));
    assert_eq!(p.built_core_sha.as_deref(), Some("a1b2c3d"));
    assert_eq!(p.core_branch.as_deref(), Some("develop"));
    assert_eq!(p.recipes_sha.as_deref(), Some("9f8e7d6"));
    assert_eq!(p.diffusion_recipes_sha.as_deref(), Some("4c5d6e7"));
    assert_eq!(p.flare_version.as_deref(), Some("flare 0.3.1 (a1b2c3d)"));
    assert_eq!(p.selene_status.as_deref(), Some("installed"));
    assert_eq!(p.agent_state.as_deref(), Some("active"));
}

#[test]
fn selene_builtin_passes_fleet_parity_for_v080_unified_cli() {
    let mk = |selene: &str| FlareNodeParity {
        core_sha: Some("a1b2c3d".into()),
        built_core_sha: Some("a1b2c3d".into()),
        core_branch: Some("main".into()),
        recipes_sha: Some("skipped".into()),
        diffusion_recipes_sha: Some("skipped".into()),
        flare_version: Some("flare 0.8.0".into()),
        selene_status: Some(selene.into()),
        agent_state: Some("active".into()),
    };

    let builtin_fleet = vec![
        ("spark-0".into(), MaintRole::Controller, mk("builtin")),
        ("spark-1".into(), MaintRole::Peer, mk("builtin")),
    ];
    let (ok, mm) = compute_fleet_parity(
        &builtin_fleet,
        false,
        false,
        RecipesNodeScope::All,
        true,
        true,
    );
    assert!(ok, "builtin flare selene must pass parity: {mm:?}");

    let missing_fleet = vec![
        ("spark-0".into(), MaintRole::Controller, mk("builtin")),
        ("spark-1".into(), MaintRole::Peer, mk("missing")),
    ];
    let (ok_miss, mm_miss) = compute_fleet_parity(
        &missing_fleet,
        false,
        false,
        RecipesNodeScope::All,
        true,
        true,
    );
    assert!(!ok_miss);
    assert!(
        mm_miss
            .iter()
            .any(|m| m.contains("spark-1: selene missing")),
        "{mm_miss:?}"
    );
}

#[test]
fn built_sha_mismatch_and_remote_revision_comparison_work() {
    let node = |core: &str, built: Option<&str>, recipes: &str| FlareNodeParity {
        core_sha: Some(core.into()),
        built_core_sha: built.map(str::to_owned),
        core_branch: Some("develop".into()),
        recipes_sha: Some(recipes.into()),
        diffusion_recipes_sha: Some("2222222".into()),
        flare_version: Some("flare 0.4.0".into()),
        selene_status: Some("installed".into()),
        agent_state: Some("active".into()),
    };

    // 1. Unbuilt manual git pull (`built_core_sha` != `core_sha`) flags parity mismatch.
    let unbuilt = vec![(
        "spark-0".into(),
        MaintRole::Controller,
        node("bbbbbbb", Some("aaaaaaa"), "1111111"),
    )];
    let (ok_unbuilt, mm_unbuilt) =
        compute_fleet_parity(&unbuilt, true, false, RecipesNodeScope::All, true, true);
    assert!(!ok_unbuilt);
    assert!(
        mm_unbuilt.iter().any(|m| m.contains("rebuild needed")),
        "{mm_unbuilt:?}"
    );

    // 2. Remote comparison prefers `built_core_sha` when present, so a stale binary still
    //    shows `core_update_available = Some(true)` even if git checkout was pulled.
    let st_stale = build_remote_revision_status(
        &unbuilt,
        "https://github.com/local-inference-lab/flare-local-inference.git",
        "develop",
        Ok("bbbbbbb000000000000000000000000000000000".into()),
        Ok("ccccccc000000000000000000000000000000000".into()),
        Some(RemoteRepoProbe {
            url: "https://github.com/local-inference-lab/hyperflare-recipes.git",
            branch: "main",
            scope: RecipesNodeScope::All,
            result: Ok("1111111000000000000000000000000000000000".into()),
        }),
        Some(RemoteRepoProbe {
            url: "https://github.com/local-inference-lab/hyperflare-diffusion-recipes.git",
            branch: "main",
            scope: RecipesNodeScope::All,
            result: Ok("3333333000000000000000000000000000000000".into()),
        }),
    );
    assert_eq!(st_stale.remote_core_sha.as_deref(), Some("bbbbbbb"));
    assert_eq!(st_stale.core_update_available, Some(true));
    assert_eq!(st_stale.upstream_main_sha.as_deref(), Some("ccccccc"));
    assert_eq!(st_stale.upstream_differs, Some(true));
    assert_eq!(st_stale.remote_recipes_sha.as_deref(), Some("1111111"));
    assert!(st_stale.recipes_checked);
    assert_eq!(st_stale.recipes_update_available, Some(false));
    assert!(st_stale.diffusion_recipes_checked);
    assert_eq!(
        st_stale.remote_diffusion_recipes_sha.as_deref(),
        Some("3333333")
    );
    assert_eq!(st_stale.diffusion_recipes_update_available, Some(true));

    // 3. Matching built SHA reports up-to-date and handles offline remote errors gracefully.
    let fresh = vec![(
        "spark-0".into(),
        MaintRole::Controller,
        node("bbbbbbb", Some("bbbbbbb"), "1111111"),
    )];
    let st_ok = build_remote_revision_status(
        &fresh,
        UPSTREAM_CORE_REPO_URL,
        UPSTREAM_CORE_BRANCH,
        Ok("bbbbbbb999999999999999999999999999999999".into()),
        Err("offline".into()),
        None,
        None,
    );
    assert_eq!(st_ok.core_update_available, Some(false));
    assert!(!st_ok.recipes_checked);
    assert!(!st_ok.diffusion_recipes_checked);
    assert_eq!(st_ok.upstream_main_sha, None);
    assert_eq!(st_ok.upstream_error.as_deref(), Some("offline"));

    // 4. `short_sha` is char-boundary-safe on arbitrary non-ASCII inputs.
    assert_eq!(short_sha("éééé"), "éééé");
    assert_eq!(short_sha("abcdef😀"), "abcdef😀");
    assert_eq!(short_sha("ABCDEF012345"), "abcdef0");

    // 5. Swapped binary sentinel (`binary-modified`) flags parity drift.
    let swapped = vec![(
        "spark-0".into(),
        MaintRole::Controller,
        node("bbbbbbb", Some("binary-modified"), "1111111"),
    )];
    let (ok_swapped, mm_swapped) =
        compute_fleet_parity(&swapped, true, false, RecipesNodeScope::All, true, true);
    assert!(!ok_swapped);
    assert!(
        mm_swapped.iter().any(|m| m.contains("binary-modified")),
        "{mm_swapped:?}"
    );
}

#[test]
fn persisted_settings_ignore_unknown_future_fields_while_http_request_rejects_them() {
    let mut val = serde_json::to_value(FlareUpdateSettings::default()).unwrap();
    val["core_branch"] = serde_json::json!("develop");
    val["future_setting_v99"] = serde_json::json!(true);
    let raw = serde_json::to_string(&val).unwrap();

    let loaded: FlareUpdateSettings =
        serde_json::from_str(&raw).expect("persisted settings must tolerate unknown fields");
    assert_eq!(loaded.core_branch, "develop");

    let http_err = FlareUpdateSettings::from_strict_json(raw.as_bytes())
        .expect_err("HTTP config request must still reject unknown fields");
    assert!(http_err.contains("future_setting_v99"));
}

#[test]
fn phase_args_gate_recipes_and_diffusion_by_scope_and_role() {
    fn flag_value<'a>(args: &'a [String], flag: &str) -> Option<&'a str> {
        args.windows(2)
            .find(|w| w[0] == flag)
            .map(|w| w[1].as_str())
    }

    let cases = [
        // (update_recipes, update_diffusion, scope, role, expect_recipes, expect_diff)
        (
            true,
            true,
            RecipesNodeScope::All,
            MaintRole::Controller,
            true,
            true,
        ),
        (
            true,
            true,
            RecipesNodeScope::All,
            MaintRole::Peer,
            true,
            true,
        ),
        (
            true,
            true,
            RecipesNodeScope::Controller,
            MaintRole::Controller,
            true,
            true,
        ),
        (
            true,
            true,
            RecipesNodeScope::Controller,
            MaintRole::Peer,
            false,
            false,
        ),
        (
            true,
            false,
            RecipesNodeScope::All,
            MaintRole::Controller,
            true,
            false,
        ),
        (
            false,
            true,
            RecipesNodeScope::Controller,
            MaintRole::Peer,
            false,
            false,
        ),
    ];

    for (upd_rec, upd_diff, scope, role, exp_rec, exp_diff) in cases {
        let target = FlareUpdateTarget {
            channel: FlareUpdateChannel::Source,
            target_version: None,
            core_dir: "~/core".into(),
            core_repo_url: UPSTREAM_CORE_REPO_URL.into(),
            core_branch: "main".into(),
            pinned_core_sha: Some("aaaaaaa".into()),
            build_selene: true,
            install_agent: true,
            update_recipes: upd_rec,
            recipes_nodes: scope,
            recipes_dir: "~/recipes".into(),
            recipes_repo_url: DEFAULT_RECIPES_REPO_URL.into(),
            recipes_branch: "main".into(),
            pinned_recipes_sha: Some("bbbbbbb".into()),
            update_diffusion_recipes: upd_diff,
            diffusion_recipes_dir: "~/diff-recipes".into(),
            diffusion_recipes_repo_url: default_diffusion_recipes_repo_url(),
            diffusion_recipes_branch: "main".into(),
            pinned_diffusion_recipes_sha: Some("ccccccc".into()),
            clean_dirty: false,
        };

        let b = build_phase_args(&target, role);
        assert_eq!(
            flag_value(&b, "--update-recipes"),
            Some(if exp_rec { "1" } else { "0" })
        );
        assert_eq!(
            flag_value(&b, "--update-diffusion-recipes"),
            Some(if exp_diff { "1" } else { "0" })
        );
        assert_eq!(
            flag_value(&b, "--diffusion-recipes-url").is_some(),
            exp_diff
        );
        assert_eq!(
            flag_value(&b, "--diffusion-recipes-dir").is_some(),
            exp_diff
        );

        let i = install_phase_args(&target, role);
        assert_eq!(
            flag_value(&i, "--update-recipes"),
            Some(if exp_rec { "1" } else { "0" })
        );
        assert_eq!(flag_value(&i, "--recipes-dir").is_some(), exp_rec);
        assert_eq!(
            flag_value(&i, "--update-diffusion-recipes"),
            Some(if exp_diff { "1" } else { "0" })
        );
        assert_eq!(
            flag_value(&i, "--diffusion-recipes-dir").is_some(),
            exp_diff
        );

        let v = verify_phase_args(
            &VerifyPhaseSpec {
                core_dir: &target.core_dir,
                recipes_dir: &target.recipes_dir,
                diffusion_recipes_dir: &target.diffusion_recipes_dir,
                update_recipes: target.update_recipes,
                update_diffusion_recipes: target.update_diffusion_recipes,
                recipes_nodes: target.recipes_nodes,
                build_selene: target.build_selene,
            },
            role,
        );
        assert_eq!(
            flag_value(&v, "--update-recipes"),
            Some(if exp_rec { "1" } else { "0" })
        );
        assert_eq!(
            flag_value(&v, "--update-diffusion-recipes"),
            Some(if exp_diff { "1" } else { "0" })
        );
    }
}

#[test]
fn helper_sync_git_repo_tracks_single_branch_origin_for_another_branch() {
    use std::process::Command;
    let root = std::env::temp_dir().join(format!(
        "chaldea-helper-single-branch-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(&root).unwrap();
    let upstream = root.join("upstream");
    std::fs::create_dir_all(&upstream).unwrap();
    let run = |args: &[&str], dir: &std::path::Path| {
        let out = Command::new("git")
            .args(args)
            .current_dir(dir)
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "git {:?} failed: {}{}",
            args,
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
        String::from_utf8_lossy(&out.stdout).trim().to_owned()
    };
    run(&["init", "-q", "-b", "main"], &upstream);
    run(&["config", "user.email", "test@example.com"], &upstream);
    run(&["config", "user.name", "Test"], &upstream);
    std::fs::write(upstream.join("file.txt"), "main").unwrap();
    run(&["add", "file.txt"], &upstream);
    run(&["commit", "-q", "-m", "main commit"], &upstream);
    run(&["branch", "feature"], &upstream);

    // Single-branch clone (also the shape of a shallow clone) contains only main.
    let clone = root.join("clone");
    let out = Command::new("git")
        .args([
            "clone",
            "-q",
            "--single-branch",
            "-b",
            "main",
            upstream.to_str().unwrap(),
            clone.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    run(&["config", "user.email", "test@example.com"], &clone);
    run(&["config", "user.name", "Test"], &clone);

    // Advance feature upstream so the clone must actually fetch it.
    run(&["checkout", "-q", "feature"], &upstream);
    std::fs::write(upstream.join("feature.txt"), "feature").unwrap();
    run(&["add", "feature.txt"], &upstream);
    run(&["commit", "-q", "-m", "feature commit"], &upstream);
    let feature_sha = run(&["rev-parse", "--short", "HEAD"], &upstream);
    run(&["checkout", "-q", "main"], &upstream);

    // Extract the real helper function definitions (everything before the phase dispatcher)
    // and drive them against the local clone.
    let script = include_str!("../../examples/flare-update/chaldea-flare-update");
    let defs = script
        .split_once("\nphase=\"${1:-}\"")
        .map(|(defs, _)| defs)
        .expect("helper phase dispatcher marker");
    let extract = format!("{defs}\nsync_git_repo core \"$1\" \"$2\" \"$3\" \"\" \"0\"\n");
    let test_script = root.join("run.sh");
    std::fs::write(&test_script, extract).unwrap();
    let out = Command::new("bash")
        .arg(&test_script)
        .arg(&clone)
        .arg(upstream.to_str().unwrap())
        .arg("feature")
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "helper failed on single-branch origin tracking: {}{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    let upstream_branch = run(&["rev-parse", "--abbrev-ref", "@{upstream}"], &clone);
    assert_eq!(upstream_branch, "origin/feature");
    assert_eq!(run(&["rev-parse", "--short", "HEAD"], &clone), feature_sha);

    // Re-running must be idempotent: one matching refspec, no duplicates.
    for _ in 0..2 {
        let again = Command::new("bash")
            .arg(&test_script)
            .arg(&clone)
            .arg(upstream.to_str().unwrap())
            .arg("feature")
            .output()
            .unwrap();
        assert!(
            again.status.success(),
            "{}",
            String::from_utf8_lossy(&again.stderr)
        );
    }
    let refspecs = run(&["config", "--get-all", "remote.origin.fetch"], &clone);
    assert_eq!(
        refspecs
            .lines()
            .filter(|l| *l == "+refs/heads/feature:refs/remotes/origin/feature")
            .count(),
        1,
        "refspec duplicated: {refspecs}"
    );

    // A full clone's wildcard refspec already covers every branch; repeated runs must leave its
    // fetch refspec untouched instead of appending branch-specific duplicates.
    let full_clone = root.join("full-clone");
    let full = Command::new("git")
        .args([
            "clone",
            "-q",
            upstream.to_str().unwrap(),
            full_clone.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(
        full.status.success(),
        "{}",
        String::from_utf8_lossy(&full.stderr)
    );
    let full_script = root.join("run-full.sh");
    std::fs::write(
        &full_script,
        format!("{defs}\nsync_git_repo core \"$1\" \"$2\" \"$3\" \"\" \"0\"\n"),
    )
    .unwrap();
    for _ in 0..2 {
        let out = Command::new("bash")
            .arg(&full_script)
            .arg(&full_clone)
            .arg(upstream.to_str().unwrap())
            .arg("main")
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "{}",
            String::from_utf8_lossy(&out.stderr)
        );
    }
    let full_refspecs = run(&["config", "--get-all", "remote.origin.fetch"], &full_clone);
    assert_eq!(
        full_refspecs, "+refs/heads/*:refs/remotes/origin/*",
        "full clone refspec changed: {full_refspecs}"
    );

    // Pinned SHA path also sets upstream tracking on the single-branch origin clone.
    let pinned_script = root.join("run-pinned.sh");
    let pinned_extract = format!("{defs}\nsync_git_repo core \"$1\" \"$2\" \"$3\" \"$4\" \"0\"\n");
    std::fs::write(&pinned_script, pinned_extract).unwrap();
    let full_sha = run(&["rev-parse", "feature"], &upstream);
    let pinned_out = Command::new("bash")
        .arg(&pinned_script)
        .arg(&clone)
        .arg(upstream.to_str().unwrap())
        .arg("feature")
        .arg(&full_sha)
        .output()
        .unwrap();
    assert!(
        pinned_out.status.success(),
        "pinned helper failed: {}{}",
        String::from_utf8_lossy(&pinned_out.stdout),
        String::from_utf8_lossy(&pinned_out.stderr)
    );
    assert_eq!(
        run(&["rev-parse", "--abbrev-ref", "@{upstream}"], &clone),
        "origin/feature"
    );

    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn manager_clear_rejects_active_jobs_and_clears_finished_jobs_while_keeping_next_id() {
    let root = std::env::temp_dir().join(format!(
        "chaldea-flare-clear-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(&root).unwrap();
    let manager = FlareUpdateManager::open(&FlareUpdateConfig::default(), root.clone());
    let job = |state: &str| -> FlareUpdateJob {
        serde_json::from_value(json!({
            "id": 7,
            "state": state,
            "requested_by": "ops",
            "started_at": 1000,
            "finished_at": if state == "building" { Value::Null } else { json!(2000) },
            "target": {
                "core_dir": "~/hyperflare/repos/hyperflare-inference",
                "core_repo_url": "https://github.com/NVIDIA/hyperflare-inference.git",
                "core_branch": "main",
                "pinned_core_sha": null,
                "build_selene": true,
                "install_agent": true,
                "update_recipes": false,
                "recipes_nodes": "all",
                "recipes_dir": "~/hyperflare/repos/hyperflare-recipes",
                "recipes_repo_url": "https://github.com/local-inference-lab/hyperflare-recipes.git",
                "recipes_branch": "main",
                "pinned_recipes_sha": null,
                "clean_dirty": false
            },
            "agents_untouched": true,
            "parity_ok": null,
            "any_failed": false,
            "error": null,
            "order": [],
            "nodes": {}
        }))
        .unwrap()
    };
    {
        let mut inner = manager.inner.lock().unwrap();
        inner.next_id = 8;
        inner.job = Some(job("building"));
    }
    let err = manager
        .clear()
        .expect_err("an active update must not be cleared");
    assert!(matches!(err, MaintError::Conflict(_)), "{err:?}");
    assert!(manager.snapshot().1.is_some());

    {
        let mut inner = manager.inner.lock().unwrap();
        inner.job = Some(job("succeeded"));
    }
    let mut rx = manager.subscribe();
    assert!(manager.clear().unwrap());
    assert!(matches!(
        rx.try_recv().expect("cleared event"),
        FlareUpdateEvent::Cleared
    ));
    let (_, job_after, parity_after) = manager.snapshot();
    assert!(job_after.is_none());
    assert!(parity_after.is_none());
    assert_eq!(
        manager.inner.lock().unwrap().next_id,
        8,
        "clearing must not reuse job ids"
    );
    let persisted =
        std::fs::read_to_string(root.join("flare-update-job.json")).expect("persisted state");
    let persisted: Value = serde_json::from_str(&persisted).unwrap();
    assert!(persisted["job"].is_null());
    assert_eq!(persisted["next_id"], 8);
    assert!(
        !manager.clear().unwrap(),
        "clearing an already cleared job is a no-op"
    );
    assert_eq!(
        event_to_json(&FlareUpdateEvent::Cleared),
        ("cleared", json!({ "job": Value::Null }))
    );
    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn from_strict_json_remains_backwards_compatible_without_channel_or_target_version() {
    let legacy_payload = r#"{
        "enabled": true,
        "core_dir": "~/hyperflare/repos/hyperflare-inference",
        "core_repo_url": "https://github.com/NVIDIA/hyperflare-inference.git",
        "core_branch": "main",
        "build_selene": true,
        "install_agent": true,
        "update_recipes": true,
        "recipes_nodes": "all",
        "recipes_dir": "~/hyperflare/repos/hyperflare-recipes",
        "recipes_repo_url": "https://github.com/local-inference-lab/hyperflare-recipes.git",
        "recipes_branch": "main",
        "build_timeout_seconds": 1800
    }"#;
    let parsed = FlareUpdateSettings::from_strict_json(legacy_payload.as_bytes())
        .expect("legacy payload omitting channel/target_version must parse");
    assert_eq!(parsed.channel, FlareUpdateChannel::Source);
    assert_eq!(parsed.target_version, None);

    let release_payload = r#"{
        "enabled": true,
        "channel": "release",
        "target_version": "v0.7.11",
        "core_dir": "~/hyperflare/repos/hyperflare-inference",
        "core_repo_url": "https://github.com/NVIDIA/hyperflare-inference.git",
        "core_branch": "main",
        "build_selene": true,
        "install_agent": true,
        "update_recipes": true,
        "recipes_nodes": "all",
        "recipes_dir": "~/hyperflare/repos/hyperflare-recipes",
        "recipes_repo_url": "https://github.com/local-inference-lab/hyperflare-recipes.git",
        "recipes_branch": "main",
        "build_timeout_seconds": 1800
    }"#;
    let parsed_rel = FlareUpdateSettings::from_strict_json(release_payload.as_bytes()).unwrap();
    assert_eq!(parsed_rel.channel, FlareUpdateChannel::Release);
    assert_eq!(parsed_rel.target_version.as_deref(), Some("v0.7.11"));
}

#[test]
fn target_version_validator_accepts_semver_tags_and_rejects_injection() {
    for ok in [
        "0.7.11",
        "v0.7.11",
        "v0.7.11-rc.1",
        "1.2.3.post1",
        "0.8.0-beta-2",
    ] {
        assert_eq!(
            validate_target_version(ok).unwrap(),
            ok,
            "expected valid version: {ok}"
        );
    }
    for bad in [
        "",
        "   ",
        "v0.7",
        "V0.7.11",
        "--version",
        "-v0.7.11",
        "v0.7.11;id",
        "v0.7.11 $(whoami)",
        "v0.7.11\n--all",
        "v0.7.11-",
        "v0.7.11.",
        "v0.7.11..1",
        "latest",
    ] {
        assert!(
            validate_target_version(bad).is_err(),
            "expected invalid version rejection for '{bad}'"
        );
    }
}

#[test]
fn release_channel_parity_passes_on_binary_only_nodes_and_checks_target_version() {
    // Binary-only Spark installs have no git repos, no core_sha, no recipes_sha, no selene.
    let bin_node = |ver: &str, agent: &str| FlareNodeParity {
        core_sha: None,
        built_core_sha: None,
        core_branch: None,
        recipes_sha: None,
        diffusion_recipes_sha: None,
        flare_version: Some(ver.into()),
        selene_status: None,
        agent_state: Some(agent.into()),
    };

    let matching = vec![
        (
            "spark-1".into(),
            MaintRole::Peer,
            bin_node("0.7.11", "active"),
        ),
        (
            "spark-0".into(),
            MaintRole::Controller,
            bin_node("flare 0.7.11", "active"),
        ),
    ];
    let (ok, mm) = compute_release_fleet_parity(&matching, Some("v0.7.11"));
    assert!(ok, "binary-only release nodes should pass parity: {mm:?}");

    // Mismatched target version fails parity.
    let (ok_wrong_target, mm_wrong_target) =
        compute_release_fleet_parity(&matching, Some("v0.7.12"));
    assert!(!ok_wrong_target);
    assert!(
        mm_wrong_target.iter().any(|m| m.contains("0.7.12")),
        "{mm_wrong_target:?}"
    );

    // Fleet drift between nodes fails parity.
    let drifted = vec![
        (
            "spark-1".into(),
            MaintRole::Peer,
            bin_node("0.7.10", "active"),
        ),
        (
            "spark-0".into(),
            MaintRole::Controller,
            bin_node("0.7.11", "active"),
        ),
    ];
    let (ok_drift, mm_drift) = compute_release_fleet_parity(&drifted, None);
    assert!(!ok_drift);
    assert!(
        mm_drift.iter().any(|m| m.contains("mismatch")),
        "{mm_drift:?}"
    );

    // Inactive agent fails release parity.
    let inactive = vec![(
        "spark-0".into(),
        MaintRole::Controller,
        bin_node("0.7.11", "inactive"),
    )];
    let (ok_inactive, mm_inactive) = compute_release_fleet_parity(&inactive, None);
    assert!(!ok_inactive);
    assert!(
        mm_inactive.iter().any(|m| m.contains("flare-agent")),
        "{mm_inactive:?}"
    );
}

#[test]
fn release_built_sha_marker_lifecycle_avoids_false_binary_modified_and_detects_real_tampering() {
    use std::os::unix::fs::PermissionsExt;
    use std::process::Command;

    let root = std::env::temp_dir().join(format!(
        "chaldea-helper-release-marker-{}-{}",
        std::process::id(),
        crate::util::now_millis()
    ));
    let _ = std::fs::remove_dir_all(&root);
    let bin_dir = root.join(".local/bin");
    std::fs::create_dir_all(&bin_dir).unwrap();
    let fake_flare = bin_dir.join("flare");
    std::fs::write(&fake_flare, "#!/bin/sh\necho 'flare 0.7.11'\n").unwrap();
    std::fs::set_permissions(&fake_flare, std::fs::Permissions::from_mode(0o755)).unwrap();
    // Simulate a prior source build marker whose recorded sha256 no longer matches the upgraded release binary.
    std::fs::write(
        bin_dir.join(".chaldea-flare-built-sha"),
        "a1b2c3d 0000000000000000000000000000000000000000000000000000000000000000\n",
    )
    .unwrap();

    let helper = root.join("chaldea-flare-update");
    std::fs::write(
        &helper,
        include_str!("../../examples/flare-update/chaldea-flare-update"),
    )
    .unwrap();
    std::fs::set_permissions(&helper, std::fs::Permissions::from_mode(0o755)).unwrap();

    // 1. Writing the release marker records `release:0.7.11 <bin_sha256>`.
    runner::write_release_built_sha_marker(&root, Some("v0.7.11")).unwrap();
    let marker_text = std::fs::read_to_string(bin_dir.join(".chaldea-flare-built-sha")).unwrap();
    let mut parts = marker_text.split_whitespace();
    assert_eq!(parts.next(), Some("release:0.7.11"));
    let hash_hex = parts.next().expect("recorded binary sha256");
    assert_eq!(hash_hex.len(), 64);

    let run_verify = || {
        let out = Command::new(&helper)
            .args([
                "verify",
                "--core-dir",
                &root.join("no-repo").display().to_string(),
                "--update-recipes",
                "0",
                "--update-diffusion-recipes",
                "0",
                "--build-selene",
                "0",
            ])
            .env("HOME", &root)
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "verify failed: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        let stdout = String::from_utf8_lossy(&out.stdout);
        let lines: Vec<String> = stdout.lines().map(str::to_owned).collect();
        parse_verify_output(&lines)
    };

    // 2. `chaldea-flare-update verify` recognizes `release:0.7.11` and does NOT emit `binary-modified`.
    let parsed = run_verify();
    assert_eq!(parsed.built_core_sha.as_deref(), Some("release:0.7.11"));

    // 3. Subsequent source-mode `compute_fleet_parity` treats `release:*` as a non-source install
    //    and does NOT report false `binary-modified` or "differs from checked-out repo" errors.
    let source_nodes = vec![
        (
            "spark-0".into(),
            MaintRole::Controller,
            FlareNodeParity {
                core_sha: Some("a1b2c3d".into()),
                built_core_sha: parsed.built_core_sha.clone(),
                flare_version: Some("flare 0.7.11".into()),
                agent_state: Some("active".into()),
                ..FlareNodeParity::default()
            },
        ),
        (
            "spark-1".into(),
            MaintRole::Peer,
            FlareNodeParity {
                core_sha: Some("a1b2c3d".into()),
                built_core_sha: Some("release:0.7.11".into()),
                flare_version: Some("flare 0.7.11".into()),
                agent_state: Some("active".into()),
                ..FlareNodeParity::default()
            },
        ),
    ];
    let (parity_ok, mismatches) = compute_fleet_parity(
        &source_nodes,
        false,
        false,
        RecipesNodeScope::Controller,
        false,
        true,
    );
    assert!(
        parity_ok,
        "release:* marker must not cause false binary-modified in source parity: {mismatches:?}"
    );

    // 4. `chaldea-flare-update mark-release --version v0.7.12` updates the marker cleanly.
    let mark_out = Command::new(&helper)
        .args(["mark-release", "--version", "v0.7.12"])
        .env("HOME", &root)
        .output()
        .unwrap();
    assert!(
        mark_out.status.success(),
        "mark-release failed: {}",
        String::from_utf8_lossy(&mark_out.stderr)
    );
    assert_eq!(
        run_verify().built_core_sha.as_deref(),
        Some("release:0.7.12")
    );

    // 5. Modifying the installed flare binary AFTER recording the release marker IS caught.
    std::fs::write(&fake_flare, "#!/bin/sh\necho 'tampered'\n").unwrap();
    let tampered = run_verify();
    assert_eq!(tampered.built_core_sha.as_deref(), Some("binary-modified"));
    let tampered_nodes = vec![(
        "spark-0".into(),
        MaintRole::Controller,
        FlareNodeParity {
            core_sha: Some("a1b2c3d".into()),
            built_core_sha: tampered.built_core_sha,
            flare_version: Some("tampered".into()),
            agent_state: Some("active".into()),
            ..FlareNodeParity::default()
        },
    )];
    let (tampered_ok, tampered_mm) = compute_fleet_parity(
        &tampered_nodes,
        false,
        false,
        RecipesNodeScope::Controller,
        false,
        true,
    );
    assert!(!tampered_ok);
    assert!(
        tampered_mm.iter().any(|m| m.contains("binary-modified")),
        "{tampered_mm:?}"
    );

    // 6. Passing `None` unlinks any stale marker cleanly.
    runner::write_release_built_sha_marker(&root, None).unwrap();
    assert!(!bin_dir.join(".chaldea-flare-built-sha").exists());

    // 7. Write failure (e.g. marker path blocked by a directory) returns Err instead of silently succeeding.
    let marker_dir = bin_dir.join(".chaldea-flare-built-sha");
    std::fs::create_dir(&marker_dir).unwrap();
    let err = runner::write_release_built_sha_marker(&root, Some("v0.7.12"))
        .expect_err("write to blocked marker path must return Err");
    assert!(err.contains("failed to write"), "{err}");

    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn verify_helper_fallback_classifier_falls_back_only_when_helper_is_missing_or_unsupported() {
    // Missing or unsupported helper on binary-only peers falls back cleanly.
    assert!(runner::should_fallback_from_verify_helper(
        Some(127),
        "bash: /home/u/.local/bin/chaldea-flare-update: No such file or directory",
        false,
    ));
    assert!(runner::should_fallback_from_verify_helper(
        Some(64),
        "usage: chaldea-flare-update {build|install|verify|mark-release} [flags]",
        false,
    ));
    assert!(runner::should_fallback_from_verify_helper(
        Some(64),
        "[flare-update] unknown flag: --foo",
        false,
    ));
    assert!(runner::should_fallback_from_verify_helper(
        None,
        "cannot start command: No such file or directory (os error 2)",
        true,
    ));
    assert!(runner::should_fallback_from_verify_helper(
        Some(2),
        "usage: chaldea-flare-update {build|install} [flags]",
        false,
    ));

    // Generic "unknown" in exit-2 validation/path errors must NOT trigger fallback.
    assert!(!runner::should_fallback_from_verify_helper(
        Some(2),
        "[flare-update] error: core_dir must start with '/': unknown/path",
        false,
    ));
    assert!(!runner::should_fallback_from_verify_helper(
        Some(2),
        "unknown subcommand: verify",
        false,
    ));

    // Signal termination or peer ssh spawn ENOENT (local_spawn_not_found = false) must NOT fall back.
    assert!(!runner::should_fallback_from_verify_helper(
        None,
        "core repo not found",
        false,
    ));
    assert!(!runner::should_fallback_from_verify_helper(
        None,
        "cannot start command: No such file or directory (os error 2)",
        false,
    ));

    // Timeouts, SSH transport failures, cancellations, and runtime errors must NOT fall back.
    assert!(!runner::should_fallback_from_verify_helper(
        None,
        "timed out after 30s",
        false,
    ));
    assert!(!runner::should_fallback_from_verify_helper(
        Some(255),
        "ssh: connect to host 192.0.2.10 port 22: Connection timed out",
        false,
    ));
    assert!(!runner::should_fallback_from_verify_helper(
        Some(255),
        "No such file or directory",
        false,
    ));
    assert!(!runner::should_fallback_from_verify_helper(
        None,
        "cancelled",
        false,
    ));
    assert!(!runner::should_fallback_from_verify_helper(
        Some(1),
        "permission denied reading repo",
        false,
    ));
    assert!(!runner::should_fallback_from_verify_helper(
        Some(1),
        "foo: No such file or directory",
        false,
    ));
    assert!(!runner::should_fallback_from_verify_helper(
        Some(1),
        "bar: command not found",
        false,
    ));
}

#[test]
fn helper_script_exits_64_on_unknown_subcommand_or_flag() {
    use std::os::unix::fs::PermissionsExt;
    use std::process::Command;

    let root = std::env::temp_dir().join(format!(
        "chaldea-helper-ex-usage-{}-{}",
        std::process::id(),
        crate::util::now_millis()
    ));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(&root).unwrap();
    let helper = root.join("chaldea-flare-update");
    std::fs::write(
        &helper,
        include_str!("../../examples/flare-update/chaldea-flare-update"),
    )
    .unwrap();
    std::fs::set_permissions(&helper, std::fs::Permissions::from_mode(0o755)).unwrap();

    let unknown_sub = Command::new(&helper)
        .args(["bogus-subcommand"])
        .output()
        .unwrap();
    assert_eq!(unknown_sub.status.code(), Some(64));

    let unknown_flag = Command::new(&helper)
        .args(["verify", "--bogus-flag", "1"])
        .output()
        .unwrap();
    assert_eq!(unknown_flag.status.code(), Some(64));

    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn ssh_transport_255_classifier_distinguishes_transport_errors_from_helper_exit_255() {
    // Genuine OpenSSH transport failures -> retry fallback target.
    assert!(runner::is_ssh_transport_255(
        false,
        &["ssh: connect to host 192.0.2.10 port 22: Connection timed out".to_owned()]
    ));
    assert!(runner::is_ssh_transport_255(
        false,
        &["kex_exchange_identification: Connection closed by remote host".to_owned()]
    ));
    assert!(runner::is_ssh_transport_255(
        false,
        &["Permission denied (publickey).".to_owned()]
    ));
    assert!(runner::is_ssh_transport_255(
        true,
        &["client_loop: send disconnect: Broken pipe".to_owned()]
    ));
    assert!(runner::is_ssh_transport_255(false, &[]));

    // Remote helper emitting [flare-update] or stdout before exiting 255 -> do NOT retry.
    assert!(!runner::is_ssh_transport_255(
        false,
        &["[flare-update] error: cargo exited 255".to_owned()]
    ));
    assert!(!runner::is_ssh_transport_255(
        false,
        &["[flare-update] error: git connection refused".to_owned()]
    ));
    assert!(!runner::is_ssh_transport_255(
        true,
        &["fatal: helper returned 255".to_owned()]
    ));
}

#[tokio::test]
async fn fan_out_node_phases_maps_task_panic_to_explicit_node_failure() {
    let nodes = vec![
        ("spark-0".to_owned(), MaintRole::Controller),
        ("spark-1".to_owned(), MaintRole::Peer),
    ];
    let outcomes = runner::fan_out_node_phases(&nodes, |node, _role| async move {
        if node == "spark-1" {
            panic!("simulated build task panic");
        }
        Ok(vec!["ok".to_owned()])
    })
    .await;

    assert_eq!(outcomes.len(), 2);
    assert_eq!(outcomes[0].0, "spark-0");
    assert!(outcomes[0].2.is_ok());
    assert_eq!(outcomes[1].0, "spark-1");
    let err = outcomes[1]
        .2
        .as_ref()
        .expect_err("panicked node must map to Err");
    assert!(err.code.is_none());
    assert!(
        err.message.contains("task panicked or cancelled"),
        "unexpected panic message: {}",
        err.message
    );
}

#[test]
fn built_core_marker_parses_sentinels_and_remote_status_ignores_release_marker_as_sha() {
    assert_eq!(
        parity::parse_built_core_marker(Some("a1b2c3d")),
        parity::BuiltCoreMarker::CommitSha("a1b2c3d")
    );
    assert_eq!(
        parity::parse_built_core_marker(Some("release:0.8.0")),
        parity::BuiltCoreMarker::Release("0.8.0")
    );
    assert_eq!(
        parity::parse_built_core_marker(Some("binary-modified")),
        parity::BuiltCoreMarker::BinaryModified
    );
    assert_eq!(
        parity::parse_built_core_marker(None),
        parity::BuiltCoreMarker::Missing
    );
    assert_eq!(
        parity::parse_built_core_marker(Some("-")),
        parity::BuiltCoreMarker::Missing
    );

    // After a release upgrade, `built_core_sha = "release:0.8.0"` must fall back to valid hex
    // `core_sha` instead of feeding `"release:0.8.0"` into `shas_match`.
    let release_marked_with_checkout = vec![(
        "spark-0".into(),
        MaintRole::Controller,
        FlareNodeParity {
            core_sha: Some("bbbbbbb".into()),
            built_core_sha: Some("release:0.8.0".into()),
            flare_version: Some("flare 0.8.0".into()),
            agent_state: Some("active".into()),
            ..FlareNodeParity::default()
        },
    )];
    let st = build_remote_revision_status(
        &release_marked_with_checkout,
        UPSTREAM_CORE_REPO_URL,
        UPSTREAM_CORE_BRANCH,
        Ok("bbbbbbb000000000000000000000000000000000".into()),
        Ok("bbbbbbb000000000000000000000000000000000".into()),
        None,
        None,
    );
    assert_eq!(st.core_update_available, Some(false));
    assert_eq!(st.upstream_differs, Some(false));

    // When `built_core_sha` is `release:0.8.0` and `core_sha` is absent (binary-only install),
    // remote SHA comparison must stay `None` rather than reporting a false update available.
    let release_only = vec![(
        "spark-0".into(),
        MaintRole::Controller,
        FlareNodeParity {
            core_sha: None,
            built_core_sha: Some("release:0.8.0".into()),
            flare_version: Some("flare 0.8.0".into()),
            agent_state: Some("active".into()),
            ..FlareNodeParity::default()
        },
    )];
    let st_bin = build_remote_revision_status(
        &release_only,
        UPSTREAM_CORE_REPO_URL,
        UPSTREAM_CORE_BRANCH,
        Ok("bbbbbbb000000000000000000000000000000000".into()),
        Ok("bbbbbbb000000000000000000000000000000000".into()),
        None,
        None,
    );
    assert_eq!(st_bin.core_update_available, None);
    assert_eq!(st_bin.upstream_differs, None);

    // `binary-modified` also never enters `shas_match` (falls back to valid hex `core_sha`).
    let modified = vec![(
        "spark-0".into(),
        MaintRole::Controller,
        FlareNodeParity {
            core_sha: Some("bbbbbbb".into()),
            built_core_sha: Some("binary-modified".into()),
            flare_version: Some("flare 0.8.0".into()),
            agent_state: Some("active".into()),
            ..FlareNodeParity::default()
        },
    )];
    let st_mod = build_remote_revision_status(
        &modified,
        UPSTREAM_CORE_REPO_URL,
        UPSTREAM_CORE_BRANCH,
        Ok("bbbbbbb000000000000000000000000000000000".into()),
        Ok("bbbbbbb000000000000000000000000000000000".into()),
        None,
        None,
    );
    assert_eq!(st_mod.core_update_available, Some(false));
    assert_eq!(st_mod.upstream_differs, Some(false));
}

#[test]
fn target_version_override_three_state_and_settings_merge_preserve_omitted_fields() {
    // 1. StartFlareUpdateRequest three-state target_version deserialization.
    let req_absent: StartFlareUpdateRequest = serde_json::from_str(r#"{}"#).unwrap();
    assert_eq!(
        req_absent.target_version,
        types::TargetVersionOverride::Absent
    );
    assert_eq!(
        req_absent.target_version.resolve(Some("v0.8.0")).as_deref(),
        Some("v0.8.0")
    );

    let req_null: StartFlareUpdateRequest =
        serde_json::from_str(r#"{"target_version": null}"#).unwrap();
    assert_eq!(req_null.target_version, types::TargetVersionOverride::Clear);
    assert_eq!(req_null.target_version.resolve(Some("v0.8.0")), None);

    let req_empty: StartFlareUpdateRequest =
        serde_json::from_str(r#"{"target_version": ""}"#).unwrap();
    assert_eq!(
        req_empty.target_version,
        types::TargetVersionOverride::Clear
    );
    assert_eq!(req_empty.target_version.resolve(Some("v0.8.0")), None);

    let req_pin: StartFlareUpdateRequest =
        serde_json::from_str(r#"{"target_version": "v0.9.0"}"#).unwrap();
    assert_eq!(
        req_pin.target_version.resolve(Some("v0.8.0")).as_deref(),
        Some("v0.9.0")
    );

    // 2. VerifyFlareRequest three-state target_version deserialization.
    let ver_absent: VerifyFlareRequest = serde_json::from_str(r#"{"channel":"release"}"#).unwrap();
    assert_eq!(
        ver_absent.target_version.resolve(Some("v0.8.0")).as_deref(),
        Some("v0.8.0")
    );
    let ver_null: VerifyFlareRequest =
        serde_json::from_str(r#"{"channel":"release","target_version":null}"#).unwrap();
    assert_eq!(ver_null.target_version.resolve(Some("v0.8.0")), None);
    let ver_pin: VerifyFlareRequest =
        serde_json::from_str(r#"{"channel":"release","target_version":"v0.8.1"}"#).unwrap();
    assert_eq!(
        ver_pin.target_version.resolve(Some("v0.8.0")).as_deref(),
        Some("v0.8.1")
    );

    // 3. Settings merge preserves omitted optional fields from saved settings,
    //    while explicit `target_version: null` or `""` clears the saved pin.
    let saved = FlareUpdateSettings {
        enabled: true,
        channel: FlareUpdateChannel::Release,
        target_version: Some("v0.8.0".into()),
        update_diffusion_recipes: true,
        diffusion_recipes_dir: "~/custom/diffusion".into(),
        diffusion_recipes_branch: "staging".into(),
        ..FlareUpdateSettings::default()
    };
    let legacy_payload = r#"{
        "enabled": true,
        "core_dir": "~/hyperflare/repos/hyperflare-inference",
        "core_repo_url": "https://github.com/NVIDIA/hyperflare-inference.git",
        "core_branch": "main",
        "build_selene": true,
        "install_agent": true,
        "update_recipes": true,
        "recipes_nodes": "all",
        "recipes_dir": "~/hyperflare/repos/hyperflare-recipes",
        "recipes_repo_url": "https://github.com/local-inference-lab/hyperflare-recipes.git",
        "recipes_branch": "main",
        "build_timeout_seconds": 1800
    }"#;
    let merged =
        FlareUpdateSettings::from_strict_json_merged(legacy_payload.as_bytes(), &saved).unwrap();
    assert_eq!(merged.channel, FlareUpdateChannel::Release);
    assert_eq!(merged.target_version.as_deref(), Some("v0.8.0"));
    assert!(merged.update_diffusion_recipes);
    assert_eq!(merged.diffusion_recipes_dir, "~/custom/diffusion");
    assert_eq!(merged.diffusion_recipes_branch, "staging");

    let clear_payload = r#"{
        "enabled": true,
        "target_version": null,
        "core_dir": "~/hyperflare/repos/hyperflare-inference",
        "core_repo_url": "https://github.com/NVIDIA/hyperflare-inference.git",
        "core_branch": "main",
        "build_selene": true,
        "install_agent": true,
        "update_recipes": true,
        "recipes_nodes": "all",
        "recipes_dir": "~/hyperflare/repos/hyperflare-recipes",
        "recipes_repo_url": "https://github.com/local-inference-lab/hyperflare-recipes.git",
        "recipes_branch": "main",
        "build_timeout_seconds": 1800
    }"#;
    let cleared =
        FlareUpdateSettings::from_strict_json_merged(clear_payload.as_bytes(), &saved).unwrap();
    assert_eq!(cleared.channel, FlareUpdateChannel::Release);
    assert_eq!(cleared.target_version, None);

    // Default restart retry policy has 30s deadline and 500ms..2s bounded backoff.
    let policy = types::RestartRetryPolicy::default();
    assert_eq!(policy.deadline, Duration::from_secs(30));
    assert_eq!(policy.initial_backoff, Duration::from_millis(500));
    assert_eq!(policy.max_backoff, Duration::from_secs(2));
}

#[tokio::test]
async fn verify_fanout_synthesizes_error_entry_on_task_panic_preventing_false_parity_ok() {
    let nodes = vec![
        ("spark-0".to_owned(), MaintRole::Controller),
        ("spark-1".to_owned(), MaintRole::Peer),
    ];
    let outcomes = runner::verify_fanout(&nodes, |node, _role| async move {
        if node == "spark-1" {
            panic!("simulated probe panic");
        }
        (
            FlareNodeParity {
                core_sha: Some("abcdef1".into()),
                flare_version: Some("0.7.11".into()),
                agent_state: Some("active".into()),
                ..FlareNodeParity::default()
            },
            None,
        )
    })
    .await;

    assert_eq!(outcomes.len(), 2);
    assert_eq!(outcomes[0].node, "spark-0");
    assert!(outcomes[0].error.is_none());
    assert_eq!(outcomes[1].node, "spark-1");
    assert_eq!(outcomes[1].parity.agent_state.as_deref(), Some("error"));
    assert!(outcomes[1].error.is_some());

    let inputs: Vec<(String, MaintRole, FlareNodeParity)> = outcomes
        .into_iter()
        .map(|o| (o.node, o.role, o.parity))
        .collect();
    let (rel_ok, rel_mm) = compute_release_fleet_parity(&inputs, Some("v0.7.11"));
    assert!(
        !rel_ok,
        "panicked peer task must never yield release parity_ok=true"
    );
    assert!(rel_mm.iter().any(|m| m.contains("spark-1")), "{rel_mm:?}");
    let (src_ok, src_mm) = compute_fleet_parity(
        &inputs,
        false,
        false,
        RecipesNodeScope::Controller,
        false,
        true,
    );
    assert!(
        !src_ok,
        "panicked peer task must never yield source parity_ok=true"
    );
    assert!(src_mm.iter().any(|m| m.contains("spark-1")), "{src_mm:?}");
}

#[test]
fn validate_target_version_and_normalize_release_version_agree_on_grammar() {
    for valid in ["0.7.11", "v0.7.11", "v0.8.0-rc.1", "0.8.0.1"] {
        assert!(validate_target_version(valid).is_ok(), "{valid}");
        let expected = valid.strip_prefix('v').unwrap_or(valid);
        assert_eq!(
            parity::normalize_release_version(valid).as_deref(),
            Some(expected),
            "{valid}"
        );
    }
    assert_eq!(
        parity::normalize_release_version("flare 0.7.11 (abc1234)").as_deref(),
        Some("0.7.11")
    );
    for invalid in ["V0.7.11", "v0.7", "latest", "-", "", "v0.7.11;id"] {
        assert!(validate_target_version(invalid).is_err(), "{invalid}");
        assert_eq!(
            parity::normalize_release_version(invalid),
            None,
            "normalize_release_version must reject '{invalid}' consistently with validate_target_version"
        );
    }
}

#[test]
fn peer_remote_mark_release_cmdline_updates_marker_with_and_without_helper() {
    use std::os::unix::fs::PermissionsExt;
    use std::process::Command;

    let root = std::env::temp_dir().join(format!(
        "chaldea-peer-mark-release-{}-{}",
        std::process::id(),
        crate::util::now_millis()
    ));
    let _ = std::fs::remove_dir_all(&root);

    // Case 1: Binary-only peer (no `chaldea-flare-update` installed) with stale source marker.
    let peer_a = root.join("peer-a");
    let peer_a_bin = peer_a.join(".local/bin");
    std::fs::create_dir_all(&peer_a_bin).unwrap();
    std::fs::write(peer_a_bin.join("flare"), "#!/bin/sh\necho 'flare 0.7.11'\n").unwrap();
    std::fs::set_permissions(
        peer_a_bin.join("flare"),
        std::fs::Permissions::from_mode(0o755),
    )
    .unwrap();
    std::fs::write(
        peer_a_bin.join(".chaldea-flare-built-sha"),
        "a1b2c3d 0000000000000000000000000000000000000000000000000000000000000000\n",
    )
    .unwrap();

    let cmdline = runner::build_remote_mark_release_cmdline(Some("v0.7.11"));
    let out_a = Command::new("sh")
        .args(["-c", &cmdline])
        .env("HOME", &peer_a)
        .output()
        .unwrap();
    assert!(
        out_a.status.success(),
        "peer-a mark-release failed: {}",
        String::from_utf8_lossy(&out_a.stderr)
    );
    let marker_a = std::fs::read_to_string(peer_a_bin.join(".chaldea-flare-built-sha")).unwrap();
    assert!(
        marker_a.starts_with("release:0.7.11 "),
        "peer-a marker should be release:0.7.11 <sha256>, got: {marker_a:?}"
    );

    // Case 2: Peer WITH `chaldea-flare-update` installed; subsequent `verify` reports `release:0.7.11`
    // (NOT `binary-modified`).
    let peer_b = root.join("peer-b");
    let peer_b_bin = peer_b.join(".local/bin");
    std::fs::create_dir_all(&peer_b_bin).unwrap();
    std::fs::write(peer_b_bin.join("flare"), "#!/bin/sh\necho 'flare 0.7.11'\n").unwrap();
    std::fs::set_permissions(
        peer_b_bin.join("flare"),
        std::fs::Permissions::from_mode(0o755),
    )
    .unwrap();
    std::fs::write(
        peer_b_bin.join("chaldea-flare-update"),
        include_str!("../../examples/flare-update/chaldea-flare-update"),
    )
    .unwrap();
    std::fs::set_permissions(
        peer_b_bin.join("chaldea-flare-update"),
        std::fs::Permissions::from_mode(0o755),
    )
    .unwrap();
    std::fs::write(
        peer_b_bin.join(".chaldea-flare-built-sha"),
        "a1b2c3d 1111111111111111111111111111111111111111111111111111111111111111\n",
    )
    .unwrap();

    let out_b = Command::new("sh")
        .args(["-c", &cmdline])
        .env("HOME", &peer_b)
        .output()
        .unwrap();
    assert!(
        out_b.status.success(),
        "peer-b mark-release failed: {}",
        String::from_utf8_lossy(&out_b.stderr)
    );
    let verify_b = Command::new(peer_b_bin.join("chaldea-flare-update"))
        .args([
            "verify",
            "--core-dir",
            &peer_b.join("no-repo").display().to_string(),
            "--update-recipes",
            "0",
            "--update-diffusion-recipes",
            "0",
            "--build-selene",
            "0",
        ])
        .env("HOME", &peer_b)
        .output()
        .unwrap();
    assert!(verify_b.status.success());
    let parsed_b = parse_verify_output(
        &String::from_utf8_lossy(&verify_b.stdout)
            .lines()
            .map(str::to_owned)
            .collect::<Vec<_>>(),
    );
    assert_eq!(parsed_b.built_core_sha.as_deref(), Some("release:0.7.11"));

    // Case 3: Shell-injection attempt in version is rejected by normalize_release_version and
    // safely falls back to clearing stale marker (never interpolated).
    let bad_cmdline = runner::build_remote_mark_release_cmdline(Some("v0.7.11;touch pwned"));
    assert!(!bad_cmdline.contains("pwned"));

    // Case 4: Older peer helper lacking `mark-release` (exits 2) falls back to the inline writer
    // and updates the marker cleanly.
    let peer_old_helper = root.join("peer-old-helper");
    let peer_old_bin = peer_old_helper.join(".local/bin");
    std::fs::create_dir_all(&peer_old_bin).unwrap();
    std::fs::write(
        peer_old_bin.join("flare"),
        "#!/bin/sh\necho 'flare 0.7.11'\n",
    )
    .unwrap();
    std::fs::set_permissions(
        peer_old_bin.join("flare"),
        std::fs::Permissions::from_mode(0o755),
    )
    .unwrap();
    std::fs::write(
        peer_old_bin.join("chaldea-flare-update"),
        "#!/bin/sh\necho 'usage: chaldea-flare-update {build|install|verify}' >&2\nexit 2\n",
    )
    .unwrap();
    std::fs::set_permissions(
        peer_old_bin.join("chaldea-flare-update"),
        std::fs::Permissions::from_mode(0o755),
    )
    .unwrap();
    let out_old = Command::new("sh")
        .args(["-c", &cmdline])
        .env("HOME", &peer_old_helper)
        .output()
        .unwrap();
    assert!(
        out_old.status.success(),
        "exit-2 helper should fall back to inline writer: {}",
        String::from_utf8_lossy(&out_old.stderr)
    );
    let marker_old =
        std::fs::read_to_string(peer_old_bin.join(".chaldea-flare-built-sha")).unwrap();
    assert!(
        marker_old.starts_with("release:0.7.11 "),
        "fallback writer should persist release:0.7.11, got: {marker_old:?}"
    );

    // Case 5: Peer helper returning non-2 error (e.g. exit 1) propagates its exit code and stderr
    // without falling back to the inline writer or touching the prior marker.
    let peer_err_helper = root.join("peer-err-helper");
    let peer_err_bin = peer_err_helper.join(".local/bin");
    std::fs::create_dir_all(&peer_err_bin).unwrap();
    std::fs::write(
        peer_err_bin.join("flare"),
        "#!/bin/sh\necho 'flare 0.7.11'\n",
    )
    .unwrap();
    std::fs::set_permissions(
        peer_err_bin.join("flare"),
        std::fs::Permissions::from_mode(0o755),
    )
    .unwrap();
    std::fs::write(
        peer_err_bin.join("chaldea-flare-update"),
        "#!/bin/sh\necho 'helper disk full' >&2\nexit 17\n",
    )
    .unwrap();
    std::fs::set_permissions(
        peer_err_bin.join("chaldea-flare-update"),
        std::fs::Permissions::from_mode(0o755),
    )
    .unwrap();
    let prior_err_marker =
        "deadbee 2222222222222222222222222222222222222222222222222222222222222222\n";
    std::fs::write(
        peer_err_bin.join(".chaldea-flare-built-sha"),
        prior_err_marker,
    )
    .unwrap();
    let out_err = Command::new("sh")
        .args(["-c", &cmdline])
        .env("HOME", &peer_err_helper)
        .output()
        .unwrap();
    assert_eq!(
        out_err.status.code(),
        Some(17),
        "non-2 helper exit code must propagate: {:?}",
        out_err.status
    );
    assert!(
        String::from_utf8_lossy(&out_err.stderr).contains("helper disk full"),
        "non-2 helper stderr must be preserved: {}",
        String::from_utf8_lossy(&out_err.stderr)
    );
    assert_eq!(
        std::fs::read_to_string(peer_err_bin.join(".chaldea-flare-built-sha")).unwrap(),
        prior_err_marker,
        "prior marker must remain untouched when helper fails"
    );

    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn mark_release_inline_and_helper_propagate_write_errors_without_destroying_prior_state() {
    use std::os::unix::fs::PermissionsExt;
    use std::process::Command;

    let root = std::env::temp_dir().join(format!(
        "chaldea-mark-release-err-{}-{}",
        std::process::id(),
        crate::util::now_millis()
    ));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(&root).unwrap();

    let helper_bin = root.join("chaldea-flare-update");
    std::fs::write(
        &helper_bin,
        include_str!("../../examples/flare-update/chaldea-flare-update"),
    )
    .unwrap();
    std::fs::set_permissions(&helper_bin, std::fs::Permissions::from_mode(0o755)).unwrap();

    let cmdline = runner::build_remote_mark_release_cmdline(Some("v0.7.11"));
    let prior_marker = "deadbee 3333333333333333333333333333333333333333333333333333333333333333\n";

    // 1. Blocked marker path (`.chaldea-flare-built-sha` is a directory containing a sentinel file):
    //    both `build_remote_mark_release_cmdline` (inline) and `chaldea-flare-update mark-release`
    //    must fail non-zero with diagnostic stderr and leave the directory + sentinel intact.
    for (label, use_helper) in [("inline", false), ("helper", true)] {
        let home = root.join(format!("blocked-{label}"));
        let bin_dir = home.join(".local/bin");
        std::fs::create_dir_all(&bin_dir).unwrap();
        std::fs::write(bin_dir.join("flare"), "#!/bin/sh\necho 'flare 0.7.11'\n").unwrap();
        std::fs::set_permissions(
            bin_dir.join("flare"),
            std::fs::Permissions::from_mode(0o755),
        )
        .unwrap();
        let marker_dir = bin_dir.join(".chaldea-flare-built-sha");
        std::fs::create_dir(&marker_dir).unwrap();
        std::fs::write(marker_dir.join("keep"), "sentinel").unwrap();

        let out = if use_helper {
            Command::new(&helper_bin)
                .args(["mark-release", "--version", "v0.7.11"])
                .env("HOME", &home)
                .output()
                .unwrap()
        } else {
            Command::new("sh")
                .args(["-c", &cmdline])
                .env("HOME", &home)
                .output()
                .unwrap()
        };
        assert!(
            !out.status.success(),
            "{label}: blocked marker path must fail non-zero"
        );
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(
            stderr.contains("directory"),
            "{label}: blocked marker failure must emit directory diagnostic, got: {stderr:?}"
        );
        assert!(
            marker_dir.is_dir(),
            "{label}: blocked marker directory must remain intact"
        );
        assert_eq!(
            std::fs::read_to_string(marker_dir.join("keep")).unwrap(),
            "sentinel",
            "{label}: sentinel inside blocked marker directory must remain untouched"
        );
    }

    // 2. Missing sha256 tool (empty hash branch) against a pre-existing marker file:
    //    must fail non-zero and NEVER fall through to `rm -f "$marker"`.
    //    Provide only `sh` on PATH (no `sha256sum` or `shasum`) so `sh -c <cmdline>` executes
    //    the inner `sh -c` and hits the empty-hash guard.
    let no_hash_path = root.join("no-hash-path");
    std::fs::create_dir_all(&no_hash_path).unwrap();
    std::os::unix::fs::symlink("/bin/sh", no_hash_path.join("sh")).unwrap();
    let bash_bin = if std::path::Path::new("/bin/bash").exists() {
        "/bin/bash"
    } else {
        "/usr/bin/bash"
    };
    for (label, use_helper) in [("inline", false), ("helper", true)] {
        let home = root.join(format!("nohash-{label}"));
        let bin_dir = home.join(".local/bin");
        std::fs::create_dir_all(&bin_dir).unwrap();
        std::fs::write(bin_dir.join("flare"), "#!/bin/sh\necho 'flare 0.7.11'\n").unwrap();
        std::fs::set_permissions(
            bin_dir.join("flare"),
            std::fs::Permissions::from_mode(0o755),
        )
        .unwrap();
        let marker_path = bin_dir.join(".chaldea-flare-built-sha");
        std::fs::write(&marker_path, prior_marker).unwrap();

        let out = if use_helper {
            Command::new(bash_bin)
                .args([
                    helper_bin.to_str().unwrap(),
                    "mark-release",
                    "--version",
                    "v0.7.11",
                ])
                .env("HOME", &home)
                .env("PATH", &no_hash_path)
                .output()
                .unwrap()
        } else {
            Command::new("/bin/sh")
                .args(["-c", &cmdline])
                .env("HOME", &home)
                .env("PATH", &no_hash_path)
                .output()
                .unwrap()
        };
        assert!(
            !out.status.success(),
            "{label}: missing sha256 tool must fail non-zero"
        );
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(
            stderr.contains("sha256"),
            "{label}: missing sha256 failure must emit sha256 diagnostic, got: {stderr:?}"
        );
        assert_eq!(
            std::fs::read_to_string(&marker_path).unwrap(),
            prior_marker,
            "{label}: pre-existing marker must not be removed on hash failure"
        );
    }

    // 3. Unwritable `.local/bin` directory containing a pre-existing marker file:
    //    `mktemp` fails, must exit non-zero and keep the pre-existing marker intact.
    //    (Skip permission assertion only if running as root where mode 0555 remains writable.)
    let probe_ro = root.join("probe-ro");
    std::fs::create_dir_all(&probe_ro).unwrap();
    std::fs::set_permissions(&probe_ro, std::fs::Permissions::from_mode(0o555)).unwrap();
    let ro_enforced = std::fs::write(probe_ro.join("test"), "x").is_err();
    std::fs::set_permissions(&probe_ro, std::fs::Permissions::from_mode(0o755)).unwrap();
    if ro_enforced {
        for (label, use_helper) in [("inline", false), ("helper", true)] {
            let home = root.join(format!("ro-{label}"));
            let bin_dir = home.join(".local/bin");
            std::fs::create_dir_all(&bin_dir).unwrap();
            std::fs::write(bin_dir.join("flare"), "#!/bin/sh\necho 'flare 0.7.11'\n").unwrap();
            std::fs::set_permissions(
                bin_dir.join("flare"),
                std::fs::Permissions::from_mode(0o755),
            )
            .unwrap();
            let marker_path = bin_dir.join(".chaldea-flare-built-sha");
            std::fs::write(&marker_path, prior_marker).unwrap();
            std::fs::set_permissions(&bin_dir, std::fs::Permissions::from_mode(0o555)).unwrap();

            let out = if use_helper {
                Command::new(&helper_bin)
                    .args(["mark-release", "--version", "v0.7.11"])
                    .env("HOME", &home)
                    .output()
                    .unwrap()
            } else {
                Command::new("sh")
                    .args(["-c", &cmdline])
                    .env("HOME", &home)
                    .output()
                    .unwrap()
            };

            std::fs::set_permissions(&bin_dir, std::fs::Permissions::from_mode(0o755)).unwrap();
            assert!(
                !out.status.success(),
                "{label}: unwritable .local/bin must fail non-zero"
            );
            assert!(
                !String::from_utf8_lossy(&out.stderr).trim().is_empty(),
                "{label}: unwritable .local/bin must emit diagnostic stderr"
            );
            assert_eq!(
                std::fs::read_to_string(&marker_path).unwrap(),
                prior_marker,
                "{label}: pre-existing marker must remain intact on mktemp failure"
            );
        }
    }

    let _ = std::fs::remove_dir_all(&root);
}

#[cfg(unix)]
#[test]
fn flare_update_helper_strips_trailing_slash_in_expand_home_and_verifies_selene_via_path_fallback()
{
    use std::os::unix::fs::{PermissionsExt, symlink};
    use std::process::Command;

    let root = std::env::temp_dir().join(format!("chaldea-flare-update-u5-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    let core_dir = root.join("hyperflare-inference");
    let release_dir = core_dir.join("flare-cli/target/release");
    let local_bin = root.join(".local/bin");
    let path_bin = root.join("extra-bin");
    std::fs::create_dir_all(&release_dir).unwrap();
    std::fs::create_dir_all(&local_bin).unwrap();
    std::fs::create_dir_all(&path_bin).unwrap();

    // Fake built flare binary inside core_dir + stale selene symlink pointing at core_dir/flare-cli/target/release/selene.
    let built_flare = release_dir.join("flare");
    std::fs::write(
        &built_flare,
        "#!/usr/bin/env bash\nif [ \"${1:-}\" = \"--version\" ]; then echo 'flare 0.8.0'; exit 0; fi\nif [ \"${1:-}\" = \"selene\" ]; then echo 'selene builtin'; exit 0; fi\nexit 0\n",
    )
    .unwrap();
    std::fs::set_permissions(&built_flare, std::fs::Permissions::from_mode(0o755)).unwrap();
    let expected_selene = release_dir.join("selene");
    symlink(&expected_selene, local_bin.join("selene")).unwrap();

    let helper = root.join("chaldea-flare-update");
    std::fs::write(
        &helper,
        include_str!("../../examples/flare-update/chaldea-flare-update"),
    )
    .unwrap();
    std::fs::set_permissions(&helper, std::fs::Permissions::from_mode(0o755)).unwrap();

    // Passing --core-dir with a trailing slash must still strip it so stale ~/.local/bin/selene is removed.
    let core_with_slash = format!("{}/", core_dir.display());
    let install_out = Command::new(&helper)
        .args([
            "install",
            "--core-dir",
            &core_with_slash,
            "--build-selene",
            "1",
            "--install-agent",
            "0",
        ])
        .env("HOME", &root)
        .output()
        .unwrap();
    assert!(
        install_out.status.success(),
        "install failed: {}",
        String::from_utf8_lossy(&install_out.stderr)
    );
    assert!(
        local_bin.join("selene").symlink_metadata().is_err(),
        "stale ~/.local/bin/selene symlink should be removed even with trailing slash on --core-dir"
    );

    // Verify with flare only on PATH (not in ~/.local/bin) detects both flare_ver and builtin selene.
    std::fs::remove_file(local_bin.join("flare")).unwrap();
    let path_flare = path_bin.join("flare");
    std::fs::copy(&built_flare, &path_flare).unwrap();
    std::fs::set_permissions(&path_flare, std::fs::Permissions::from_mode(0o755)).unwrap();

    let verify_builtin = Command::new(&helper)
        .args([
            "verify",
            "--core-dir",
            &core_with_slash,
            "--update-recipes",
            "0",
            "--update-diffusion-recipes",
            "0",
            "--build-selene",
            "1",
        ])
        .env("HOME", &root)
        .env("PATH", format!("{}:/usr/bin:/bin", path_bin.display()))
        .output()
        .unwrap();
    assert!(
        verify_builtin.status.success(),
        "verify builtin failed: {}",
        String::from_utf8_lossy(&verify_builtin.stderr)
    );
    let parsed_builtin = parse_verify_output(
        &String::from_utf8_lossy(&verify_builtin.stdout)
            .lines()
            .map(str::to_owned)
            .collect::<Vec<_>>(),
    );
    assert_eq!(parsed_builtin.flare_version.as_deref(), Some("flare 0.8.0"));
    assert_eq!(parsed_builtin.selene_status.as_deref(), Some("builtin"));

    // Legacy flare without `selene` subcommand + executable ~/.local/bin/selene reports `installed`.
    std::fs::write(
        &path_flare,
        "#!/usr/bin/env bash\nif [ \"${1:-}\" = \"--version\" ]; then echo 'flare 0.7.11'; exit 0; fi\nexit 1\n",
    )
    .unwrap();
    std::fs::set_permissions(&path_flare, std::fs::Permissions::from_mode(0o755)).unwrap();
    let standalone_selene = local_bin.join("selene");
    std::fs::write(&standalone_selene, "#!/usr/bin/env bash\nexit 0\n").unwrap();
    std::fs::set_permissions(&standalone_selene, std::fs::Permissions::from_mode(0o755)).unwrap();

    let verify_installed = Command::new(&helper)
        .args([
            "verify",
            "--core-dir",
            &core_with_slash,
            "--update-recipes",
            "0",
            "--update-diffusion-recipes",
            "0",
            "--build-selene",
            "1",
        ])
        .env("HOME", &root)
        .env("PATH", format!("{}:/usr/bin:/bin", path_bin.display()))
        .output()
        .unwrap();
    assert!(verify_installed.status.success());
    assert!(
        String::from_utf8_lossy(&verify_installed.stdout)
            .contains("CHALDEA_VERIFY_SELENE=installed")
    );

    // Removing ~/.local/bin/selene reports `missing`.
    std::fs::remove_file(&standalone_selene).unwrap();
    let verify_missing = Command::new(&helper)
        .args([
            "verify",
            "--core-dir",
            &core_with_slash,
            "--update-recipes",
            "0",
            "--update-diffusion-recipes",
            "0",
            "--build-selene",
            "1",
        ])
        .env("HOME", &root)
        .env("PATH", format!("{}:/usr/bin:/bin", path_bin.display()))
        .output()
        .unwrap();
    assert!(verify_missing.status.success());
    assert!(
        String::from_utf8_lossy(&verify_missing.stdout).contains("CHALDEA_VERIFY_SELENE=missing")
    );

    let _ = std::fs::remove_dir_all(&root);
}
