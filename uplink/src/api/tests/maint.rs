use super::*;

#[tokio::test(flavor = "multi_thread")]
async fn maintenance_pauses_at_reboot_gate_and_reboots_only_after_confirm() {
    use std::os::unix::fs::PermissionsExt;

    let dir = std::env::temp_dir().join(format!("chaldea-maint-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let reboot_flag = dir.join("rebooted.flag");
    let fake_helper = dir.join("fake-spark-update");
    std::fs::write(
        &fake_helper,
        format!(
            "#!/bin/sh\n\
                 if [ \"$1\" = \"upgrade\" ]; then\n\
                   echo 'apt-get update ok'\n\
                   echo 'fwupdmgr upgrade ok'\n\
                   echo 'REBOOT_REQUIRED=1'\n\
                   exit 0\n\
                 fi\n\
                 if [ \"$1\" = \"reboot\" ]; then\n\
                   touch \"{}\"\n\
                   echo 'reboot scheduled'\n\
                   exit 0\n\
                 fi\n\
                 exit 2\n",
            reboot_flag.display()
        ),
    )
    .unwrap();
    std::fs::set_permissions(&fake_helper, std::fs::Permissions::from_mode(0o755)).unwrap();

    let mut keys = Keys::open(&dir).unwrap();
    let secret = keys.create("aurora").unwrap();
    let flare = Flare::cli(
        PathBuf::from(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fake-flare")),
        Some("sparks".into()),
        Vec::new(),
    );
    let local_node = crate::sys::hostname_short();
    let mut config = Config::default();
    config.maintenance.upgrade_cmd = vec![fake_helper.display().to_string(), "upgrade".into()];
    config.maintenance.reboot_cmd = vec![fake_helper.display().to_string(), "reboot".into()];
    config.maintenance.verify_reboot_timeout_seconds = 0;
    config.maintenance.nodes = vec![local_node.clone()];

    // Store with a serving model verifies busy refusal unless `force=true`.
    let store = Arc::new(crate::metrics::tests::recorded());
    let app = Arc::new(App::new(
        config,
        flare,
        store,
        keys,
        None,
        dir.join("state"),
    ));
    let router = router(app);

    let (status, _) = post_json(&router, "/api/maintenance/update", &secret, "{}").await;
    assert_eq!(status, StatusCode::CONFLICT);

    let (status, body) = post_json(
        &router,
        "/api/maintenance/update",
        &secret,
        r#"{"force":true}"#,
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");

    let mut job = Value::Null;
    for _ in 0..80 {
        let (_, body) = get_json(&router, "/api/maintenance", Some(&secret)).await;
        if body["job"]["state"] == "awaiting_reboot" {
            job = body["job"].clone();
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert_eq!(job["state"], "awaiting_reboot", "{job}");
    assert_eq!(job["any_needs_reboot"], true);
    assert_eq!(job["nodes"][&local_node]["status"], "upgraded");
    assert!(
        !reboot_flag.exists(),
        "upgrade must never reboot without explicit confirmation"
    );

    // Explicitly confirm reboot.
    let (status, body) = post_json(
        &router,
        "/api/maintenance/reboot",
        &secret,
        r#"{"force":true}"#,
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");

    for _ in 0..80 {
        let (_, body) = get_json(&router, "/api/maintenance", Some(&secret)).await;
        if body["job"]["state"] == "succeeded" {
            job = body["job"].clone();
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert_eq!(job["state"], "succeeded", "{job}");
    assert_eq!(job["kind"], "reboot", "{job}");
    assert_eq!(job["nodes"][&local_node]["status"], "rebooted");
    assert!(reboot_flag.exists());

    // Dismiss path check: start another update and dismiss without rebooting.
    let (status, _) = post_json(
        &router,
        "/api/maintenance/update",
        &secret,
        r#"{"force":true}"#,
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED);
    for _ in 0..80 {
        let (_, body) = get_json(&router, "/api/maintenance", Some(&secret)).await;
        if body["job"]["state"] == "awaiting_reboot" {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    let (status, body) = post_json(&router, "/api/maintenance/dismiss", &secret, "").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["job"]["state"], "completed_no_reboot");

    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test(flavor = "multi_thread")]
async fn standalone_reboot_and_shutdown_enforce_scopes_busy_guard_and_post_upgrade_shutdown() {
    use std::os::unix::fs::PermissionsExt;

    let dir = std::env::temp_dir().join(format!("chaldea-power-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let reboot_flag = dir.join("rebooted");
    let shutdown_flag = dir.join("shutdown");
    let fake_helper = dir.join("fake-spark-update");
    std::fs::write(
        &fake_helper,
        format!(
            "#!/bin/sh\n\
             if [ \"$1\" = \"upgrade\" ]; then\n\
               echo \"REBOOT_REQUIRED=1\"\n\
             elif [ \"$1\" = \"reboot\" ]; then\n\
               touch \"{}\"\n\
               echo \"reboot scheduled\"\n\
             elif [ \"$1\" = \"shutdown\" ]; then\n\
               touch \"{}\"\n\
               echo \"shutdown scheduled\"\n\
             fi\n",
            reboot_flag.display(),
            shutdown_flag.display()
        ),
    )
    .unwrap();
    std::fs::set_permissions(&fake_helper, std::fs::Permissions::from_mode(0o755)).unwrap();

    let mut keys = Keys::open(&dir).unwrap();
    let ctrl_secret = keys
        .create_with_options("ops", KeyScope::Control, None)
        .unwrap();
    let admin_secret = keys
        .create_with_options("boss", KeyScope::Admin, None)
        .unwrap();
    let flare = Flare::cli(
        PathBuf::from(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fake-flare")),
        Some("sparks".into()),
        Vec::new(),
    );
    let local_node = crate::sys::hostname_short();
    let mut config = Config::default();
    config.maintenance.upgrade_cmd = vec![fake_helper.display().to_string(), "upgrade".into()];
    config.maintenance.reboot_cmd = vec![fake_helper.display().to_string(), "reboot".into()];
    config.maintenance.shutdown_cmd = vec![fake_helper.display().to_string(), "shutdown".into()];
    config.maintenance.verify_reboot_timeout_seconds = 0;
    config.maintenance.nodes = vec![local_node.clone()];

    // Recorded store has an active serving model to verify busy guards.
    let store = Arc::new(crate::metrics::tests::recorded());
    let app = Arc::new(App::new(
        config,
        flare,
        store,
        keys,
        None,
        dir.join("state"),
    ));
    let router = router(app);

    // 1. Control scope is forbidden on shutdown and reboot.
    let (status, _) = post_json(&router, "/api/maintenance/shutdown", &ctrl_secret, "{}").await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    let (status, _) = post_json(&router, "/api/maintenance/reboot", &ctrl_secret, "{}").await;
    assert_eq!(status, StatusCode::FORBIDDEN);

    // 2. Standalone reboot & shutdown refuse while a model is serving unless `force: true`.
    let (status, _) = post_json(&router, "/api/maintenance/reboot", &admin_secret, "{}").await;
    assert_eq!(status, StatusCode::CONFLICT);
    let (status, _) = post_json(&router, "/api/maintenance/shutdown", &admin_secret, "{}").await;
    assert_eq!(status, StatusCode::CONFLICT);

    // 3. Standalone reboot works directly without any prior upgrade job.
    let (status, body) = post_json(
        &router,
        "/api/maintenance/reboot",
        &admin_secret,
        r#"{"force":true}"#,
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    assert_eq!(body["job"]["kind"], "reboot");
    let mut job = Value::Null;
    for _ in 0..80 {
        let (_, b) = get_json(&router, "/api/maintenance", Some(&admin_secret)).await;
        if b["job"]["state"] == "succeeded" {
            job = b["job"].clone();
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert_eq!(job["state"], "succeeded", "{job}");
    assert_eq!(job["kind"], "reboot", "{job}");
    assert_eq!(job["nodes"][&local_node]["status"], "rebooted");
    assert!(reboot_flag.exists());

    // 4. Standalone shutdown works directly and marks node `shutdown`.
    let (status, body) = post_json(
        &router,
        "/api/maintenance/shutdown",
        &admin_secret,
        r#"{"force":true}"#,
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    assert_eq!(body["job"]["kind"], "shutdown");
    for _ in 0..80 {
        let (_, b) = get_json(&router, "/api/maintenance", Some(&admin_secret)).await;
        if b["job"]["state"] == "succeeded" {
            job = b["job"].clone();
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert_eq!(job["state"], "succeeded", "{job}");
    assert_eq!(job["nodes"][&local_node]["status"], "shutdown");
    assert!(shutdown_flag.exists());

    // 5. Post-upgrade shutdown works cleanly from `awaiting_reboot` gate too.
    let _ = std::fs::remove_file(&shutdown_flag);
    let (status, _) = post_json(
        &router,
        "/api/maintenance/update",
        &admin_secret,
        r#"{"force":true}"#,
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED);
    for _ in 0..80 {
        let (_, b) = get_json(&router, "/api/maintenance", Some(&admin_secret)).await;
        if b["job"]["state"] == "awaiting_reboot" {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    let (status, body) = post_json(
        &router,
        "/api/maintenance/shutdown",
        &admin_secret,
        r#"{"force":true}"#,
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    assert_eq!(body["job"]["kind"], "shutdown", "{body}");
    for _ in 0..80 {
        let (_, b) = get_json(&router, "/api/maintenance", Some(&admin_secret)).await;
        if b["job"]["state"] == "succeeded" {
            job = b["job"].clone();
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert_eq!(job["state"], "succeeded", "{job}");
    assert_eq!(job["kind"], "shutdown", "{job}");
    assert_eq!(job["nodes"][&local_node]["status"], "shutdown");
    assert!(shutdown_flag.exists());

    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn fleet_flare_update_routes_enforce_scopes_atomic_rollback_and_parity() {
    use std::os::unix::fs::PermissionsExt;

    let dir = std::env::temp_dir().join(format!("chaldea-flare-update-api-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let state_dir = dir.join("state");
    std::fs::create_dir_all(&state_dir).unwrap();
    let installed_flag = dir.join("installed.flag");
    let fail_build_flag = dir.join("fail-build.flag");

    let helper_script = dir.join("fake-flare-update.sh");
    std::fs::write(
        &helper_script,
        format!(
            "#!/usr/bin/env bash\n\
             set -euo pipefail\n\
             phase=\"${{1:-}}\"\n\
             case \"$phase\" in\n\
               build)\n\
                 echo \"[fake] building $*\"\n\
                 if [ -f \"{}\" ]; then\n\
                   echo \"[fake] simulated compile error\" >&2\n\
                   exit 1\n\
                 fi\n\
                 echo \"CHALDEA_FLARE_BUILD_CORE_SHA=abc1234\"\n\
                 echo \"CHALDEA_FLARE_BUILD_RECIPES_SHA=def5678\"\n\
                 ;;\n\
               install)\n\
                 echo \"[fake] installing $*\"\n\
                 touch \"{}\"\n\
                 ;;\n\
               verify)\n\
                 echo \"CHALDEA_VERIFY_CORE_SHA=abc1234\"\n\
                 echo \"CHALDEA_VERIFY_CORE_BRANCH=develop\"\n\
                 echo \"CHALDEA_VERIFY_RECIPES_SHA=def5678\"\n\
                 echo \"CHALDEA_VERIFY_FLARE_VERSION=flare 0.4.0 (abc1234)\"\n\
                 echo \"CHALDEA_VERIFY_SELENE=installed\"\n\
                 echo \"CHALDEA_VERIFY_AGENT_STATE=active\"\n\
                 ;;\n\
               *) exit 2 ;;\n\
             esac\n",
            fail_build_flag.display(),
            installed_flag.display(),
        ),
    )
    .unwrap();
    std::fs::set_permissions(&helper_script, std::fs::Permissions::from_mode(0o755)).unwrap();

    let mut keys = Keys::open(&dir).unwrap();
    let read_secret = keys
        .create_with_options("ro", KeyScope::Read, None)
        .unwrap();
    let ctrl_secret = keys
        .create_with_options("ctl", KeyScope::Control, None)
        .unwrap();
    let admin_secret = keys
        .create_with_options("adm", KeyScope::Admin, None)
        .unwrap();

    let local = crate::sys::hostname_short();
    let mut config = Config::default();
    config.maintenance.nodes = vec![local.clone()];
    config.flare_update = crate::flare_update::FlareUpdateConfig {
        enabled: true,
        helper_cmd: vec![helper_script.to_string_lossy().into_owned()],
        core_repo_url: "https://github.com/kyonjova/flare-local-inference.git".into(),
        core_branch: "develop".into(),
        skip_ls_remote: true,
        ..crate::flare_update::FlareUpdateConfig::default()
    };

    let flare = Flare {
        program: PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/fake-flare"),
        cluster: None,
        environment: vec![("FAKE_FLARE_STATE".into(), state_dir.display().to_string())],
        backend: crate::config::OrbitBackend::Cli,
        wire: None,
    };
    let app = Arc::new(App::new(
        config,
        flare,
        Arc::new(Store::new()),
        keys,
        Some("flare 0.4.0".into()),
        state_dir.clone(),
    ));
    let router = router(app.clone());

    // 1. Scope checks: GET allowed at read; config/start require admin; verify requires control.
    let (st, snap) = get_json(&router, "/api/flare-update", Some(&read_secret)).await;
    assert_eq!(st, StatusCode::OK, "{snap}");
    assert_eq!(snap["config"]["core_branch"], "develop");
    assert_eq!(snap["helper_installed"], true);

    let (st, _) = post_json(&router, "/api/flare-update/start", &ctrl_secret, "{}").await;
    assert_eq!(st, StatusCode::FORBIDDEN);
    let (st, _) = post_json(&router, "/api/flare-update/verify", &read_secret, "{}").await;
    assert_eq!(st, StatusCode::FORBIDDEN);

    // 2. Config validation rejects helper_cmd injection (strict unknown-field rejection) and file:// URLs.
    let (st, _) = post_json(
        &router,
        "/api/flare-update/config",
        &admin_secret,
        r#"{"enabled":true,"helper_cmd":["/bin/sh"],"core_dir":"~/data/projects/hyperflare-inference","core_repo_url":"https://github.com/NVIDIA/hyperflare-inference.git","core_branch":"main","build_selene":true,"install_agent":true,"update_recipes":true,"recipes_nodes":"all","recipes_dir":"~/data/projects/hyperflare-recipes","recipes_repo_url":"https://github.com/local-inference-lab/hyperflare-recipes.git","recipes_branch":"main","build_timeout_seconds":1800}"#,
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST);

    let (st, _) = post_json(
        &router,
        "/api/flare-update/config",
        &admin_secret,
        r#"{"enabled":true,"core_dir":"~/data/projects/hyperflare-inference","core_repo_url":"file:///etc/passwd","core_branch":"main","build_selene":true,"install_agent":true,"update_recipes":true,"recipes_nodes":"all","recipes_dir":"~/data/projects/hyperflare-recipes","recipes_repo_url":"https://github.com/local-inference-lab/hyperflare-recipes.git","recipes_branch":"main","build_timeout_seconds":1800}"#,
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST);

    // Disabling via config enforces enabled=false gate (409 on start).
    let (st, disabled_cfg) = post_json(
        &router,
        "/api/flare-update/config",
        &admin_secret,
        r#"{"enabled":false,"core_dir":"~/data/projects/hyperflare-inference","core_repo_url":"https://github.com/kyonjova/flare-local-inference.git","core_branch":"develop","build_selene":true,"install_agent":true,"update_recipes":true,"recipes_nodes":"all","recipes_dir":"~/data/projects/hyperflare-recipes","recipes_repo_url":"https://github.com/local-inference-lab/hyperflare-recipes.git","recipes_branch":"main","build_timeout_seconds":900}"#,
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{disabled_cfg}");
    assert_eq!(disabled_cfg["config"]["enabled"], false);
    let (st, refused) = post_json(&router, "/api/flare-update/start", &admin_secret, "{}").await;
    assert_eq!(st, StatusCode::CONFLICT, "{refused}");

    // Valid enabled config update persists cleanly and unlocks start.
    let (st, saved) = post_json(
        &router,
        "/api/flare-update/config",
        &admin_secret,
        r#"{"enabled":true,"core_dir":"~/data/projects/hyperflare-inference","core_repo_url":"https://github.com/kyonjova/flare-local-inference.git","core_branch":"develop","build_selene":true,"install_agent":true,"update_recipes":true,"recipes_nodes":"all","recipes_dir":"~/data/projects/hyperflare-recipes","recipes_repo_url":"https://github.com/local-inference-lab/hyperflare-recipes.git","recipes_branch":"main","build_timeout_seconds":900}"#,
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{saved}");
    assert_eq!(saved["config"]["build_timeout_seconds"], 900);
    assert!(state_dir.join("flare-update.json").is_file());

    // 3. Atomic Stage-1 failure: when build fails, install NEVER runs and agents_untouched stays true.
    std::fs::write(&fail_build_flag, "1").unwrap();
    let (st, started) = post_json(&router, "/api/flare-update/start", &admin_secret, "{}").await;
    assert_eq!(st, StatusCode::ACCEPTED, "{started}");

    let mut final_fail = serde_json::Value::Null;
    for _ in 0..80 {
        let (_, cur) = get_json(&router, "/api/flare-update", Some(&read_secret)).await;
        if cur["job"]["state"] == "failed" {
            final_fail = cur["job"].clone();
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert_eq!(final_fail["state"], "failed", "{final_fail}");
    assert_eq!(final_fail["agents_untouched"], true);
    assert!(
        !installed_flag.exists(),
        "install stage must NOT run when build stage fails"
    );

    // 4. Happy path: build -> install -> verify succeeds with parity_ok = true.
    std::fs::remove_file(&fail_build_flag).unwrap();
    let (st, started2) = post_json(&router, "/api/flare-update/start", &admin_secret, "{}").await;
    assert_eq!(st, StatusCode::ACCEPTED, "{started2}");

    let mut final_ok = serde_json::Value::Null;
    for _ in 0..80 {
        let (_, cur) = get_json(&router, "/api/flare-update", Some(&read_secret)).await;
        if cur["job"]["state"] == "succeeded" || cur["job"]["state"] == "failed" {
            final_ok = cur["job"].clone();
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert_eq!(final_ok["state"], "succeeded", "{final_ok}");
    assert_eq!(final_ok["agents_untouched"], false);
    assert_eq!(final_ok["parity_ok"], true);
    assert!(
        installed_flag.exists(),
        "install stage must run after build succeeds"
    );
    assert_eq!(final_ok["nodes"][&local]["parity"]["core_sha"], "abc1234");
    assert_eq!(
        final_ok["nodes"][&local]["parity"]["recipes_sha"],
        "def5678"
    );
    assert_eq!(final_ok["nodes"][&local]["parity"]["agent_state"], "active");

    // 5. Standalone parity verify succeeds at control scope (settings-only), rejects remote
    //    overrides at control scope (403 Forbidden), and validates overrides at admin scope.
    let (st, ver) = post_json(&router, "/api/flare-update/verify", &ctrl_secret, "{}").await;
    assert_eq!(st, StatusCode::OK, "{ver}");
    assert_eq!(ver["parity"]["parity_ok"], true);
    assert_eq!(ver["parity"]["nodes"][&local]["core_sha"], "abc1234");
    for override_body in [
        r#"{"core_repo_url":"https://github.com/NVIDIA/hyperflare-inference.git"}"#,
        r#"{"core_branch":"main"}"#,
        r#"{"recipes_repo_url":"https://github.com/local-inference-lab/hyperflare-recipes.git"}"#,
        r#"{"recipes_branch":"main"}"#,
    ] {
        let (st, denied) = post_json(
            &router,
            "/api/flare-update/verify",
            &ctrl_secret,
            override_body,
        )
        .await;
        assert_eq!(
            st,
            StatusCode::FORBIDDEN,
            "control key must not override verify target ({override_body}): {denied}"
        );
    }
    let (st, admin_ok) = post_json(
        &router,
        "/api/flare-update/verify",
        &admin_secret,
        r#"{"core_repo_url":"https://github.com/NVIDIA/hyperflare-inference.git","core_branch":"main","recipes_branch":"main"}"#,
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{admin_ok}");
    let (st, bad_ver) = post_json(
        &router,
        "/api/flare-update/verify",
        &admin_secret,
        r#"{"core_repo_url":"file:///etc/passwd"}"#,
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST, "{bad_ver}");
    let (st, bad_br) = post_json(
        &router,
        "/api/flare-update/verify",
        &admin_secret,
        r#"{"core_branch":"main;rm -rf /"}"#,
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST, "{bad_br}");
    let (st, bad_rec) = post_json(
        &router,
        "/api/flare-update/verify",
        &admin_secret,
        r#"{"recipes_repo_url":"file:///etc/passwd"}"#,
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST, "{bad_rec}");

    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn audit_hardening_fleet_lease_blocks_cross_subsystem_races() {
    let dir = std::env::temp_dir().join(format!("chaldea-api-lease-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let cores_dir = dir.join("cores");
    let models_dir = dir.join("models");
    std::fs::create_dir_all(cores_dir.join("alpha-core")).unwrap();
    std::fs::create_dir_all(&models_dir).unwrap();
    std::fs::write(cores_dir.join("alpha-core/model.safetensors"), "ok").unwrap();

    let mut keys = Keys::open(&dir).unwrap();
    let secret = keys.create("admin").unwrap();
    let flare = Flare::cli(
        PathBuf::from(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fake-flare")),
        Some("sparks".into()),
        vec![(
            "FAKE_FLARE_STATE".to_owned(),
            dir.join("cluster").display().to_string(),
        )],
    );
    let mut config = Config {
        pre_start: vec!["/bin/true".into()],
        ..Config::default()
    };
    config.catalog.cores_dir = Some(cores_dir.clone());
    config.catalog.models_dir = models_dir.clone();
    config.flare_update.enabled = true;

    let app_arc = Arc::new(App::new(
        config,
        flare,
        Arc::new(Store::new()),
        keys,
        None,
        dir.join("state"),
    ));
    let r = router(app_arc.clone());

    // Hold the FleetLease from a simulated maintenance job: all competing mutators MUST return 409.
    let lease = app_arc
        .fleet_lease
        .try_acquire("maintenance", "test upgrade")
        .unwrap();

    let (st, body) = post_json(&r, "/api/cluster/purge", &secret, "{}").await;
    assert_eq!(
        st,
        StatusCode::CONFLICT,
        "control purge while lease held: {body}"
    );

    let (st, body) = post_json(&r, "/api/maintenance/update", &secret, "{}").await;
    assert_eq!(st, StatusCode::CONFLICT, "maint while lease held: {body}");

    let (st, body) = post_json(&r, "/api/flare-update/start", &secret, "{}").await;
    assert_eq!(
        st,
        StatusCode::CONFLICT,
        "flare_update while lease held: {body}"
    );

    let (st, body) = post_json(
        &r,
        "/api/models/delete",
        &secret,
        r#"{"dir_name":"alpha-core","target":"cores","confirm":true}"#,
    )
    .await;
    assert_eq!(st, StatusCode::CONFLICT, "delete while lease held: {body}");

    let (st, body) = post_json(
        &r,
        "/api/cores/relocate",
        &secret,
        r#"{"dir_name":"alpha-core","destination":"cold_storage","delete_source":false}"#,
    )
    .await;
    assert_eq!(
        st,
        StatusCode::CONFLICT,
        "relocate while lease held: {body}"
    );

    // Dropping the lease immediately unblocks control operations.
    drop(lease);
    let (st, body) = post_json(&r, "/api/cluster/purge", &secret, "{}").await;
    assert_eq!(
        st,
        StatusCode::ACCEPTED,
        "control purge after lease drop: {body}"
    );

    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn audit_hardening_run_logged_does_not_wedge_on_detached_stdout_descendant() {
    use std::os::unix::fs::PermissionsExt;

    let dir = std::env::temp_dir().join(format!("chaldea-api-h3-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();

    // Script prints a line, spawns a detached background child that keeps stdout/stderr open for 20s,
    // and exits 0 immediately. Without bounded reader drain (H3), Control would wedge for 20s!
    let script = dir.join("spawn-holder.sh");
    std::fs::write(
        &script,
        "#!/bin/sh\necho parent-starting\n(sleep 20) &\necho parent-done\nexit 0\n",
    )
    .unwrap();
    let mut perms = std::fs::metadata(&script).unwrap().permissions();
    perms.set_mode(0o755);
    std::fs::set_permissions(&script, perms).unwrap();

    let (r, secret) = cluster_app("h3-detached", &[], &[script.to_str().unwrap()]);
    let started = std::time::Instant::now();
    let (st, body) = post_json(&r, "/api/cluster/purge", &secret, "{}").await;
    assert_eq!(st, StatusCode::ACCEPTED, "{body}");

    let mut final_state = String::new();
    for _ in 0..120 {
        let (_, op) = get_json(&r, "/api/operation", Some(&secret)).await;
        let state = op["operation"]["state"].as_str().unwrap_or("").to_owned();
        if state != "running" {
            final_state = state;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let elapsed = started.elapsed();
    assert_eq!(final_state, "succeeded");
    assert!(
        elapsed < Duration::from_secs(6),
        "run_logged wedged waiting on detached descendant stdout ({elapsed:?})"
    );

    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test(flavor = "multi_thread")]
async fn durable_job_state_reconciles_interrupted_jobs_and_preserves_awaiting_reboot() {
    use std::os::unix::fs::PermissionsExt;

    let dir = std::env::temp_dir().join(format!("chaldea-durable-jobs-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let state_dir = dir.join("state");
    std::fs::create_dir_all(&state_dir).unwrap();
    let local_node = crate::sys::hostname_short();

    // 1. Seed active jobs in all three state files (simulating crash/restart mid-job).
    let active_maint = serde_json::json!({
        "id": 7,
        "kind": "upgrade",
        "state": "upgrading_peers",
        "requested_by": "ops",
        "started_at": 1000,
        "finished_at": null,
        "any_needs_reboot": false,
        "any_failed": false,
        "error": null,
        "order": [local_node],
        "nodes": {
            local_node.clone(): {
                "name": local_node,
                "role": "controller",
                "order": 0,
                "status": "upgrading",
                "exit_code": null,
                "needs_reboot": false,
                "error": null,
                "log": ["apt-get dist-upgrade..."]
            }
        }
    });
    crate::config::write_atomic_json_0600(&state_dir.join("maintenance.json"), &active_maint)
        .unwrap();

    let active_flare = serde_json::json!({
        "next_id": 5,
        "job": {
            "id": 4,
            "state": "building",
            "requested_by": "ops",
            "started_at": 2000,
            "finished_at": null,
            "target": {
                "core_dir": "~/data/projects/hyperflare-inference",
                "core_repo_url": "https://github.com/NVIDIA/hyperflare-inference.git",
                "core_branch": "main",
                "pinned_core_sha": "abc1234",
                "build_selene": true,
                "install_agent": true,
                "update_recipes": false,
                "recipes_nodes": "all",
                "recipes_dir": "~/data/projects/hyperflare-recipes",
                "recipes_repo_url": "https://github.com/local-inference-lab/hyperflare-recipes.git",
                "recipes_branch": "main",
                "pinned_recipes_sha": null,
                "clean_dirty": false
            },
            "agents_untouched": true,
            "parity_ok": null,
            "parity_mismatches": [],
            "any_failed": false,
            "error": null,
            "order": [local_node],
            "nodes": {
                local_node.clone(): {
                    "name": local_node,
                    "role": "controller",
                    "order": 0,
                    "status": "building",
                    "exit_code": null,
                    "error": null,
                    "parity": {},
                    "log": ["cargo build..."]
                }
            }
        },
        "last_parity": null
    });
    crate::config::write_atomic_json_0600(&state_dir.join("flare-update-job.json"), &active_flare)
        .unwrap();

    let active_dl = serde_json::json!({
        "next_id": 9,
        "current": {
            "id": 9,
            "state": "running",
            "mode": "hf",
            "target": "models",
            "repository": "nvidia/example-model",
            "revision": "main",
            "dir_name": "example-model",
            "target_dir": "/tmp/models/example-model",
            "requested_by": "ops",
            "started_at": 3000,
            "finished_at": null,
            "error": null,
            "log": ["downloading shard 1..."]
        },
        "history": []
    });
    crate::config::write_atomic_json_0600(&state_dir.join("download-job.json"), &active_dl)
        .unwrap();

    // Verify 0600 mode on persisted job files.
    for file in [
        "maintenance.json",
        "flare-update-job.json",
        "download-job.json",
    ] {
        let mode = std::fs::metadata(state_dir.join(file))
            .unwrap()
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(mode, 0o600, "{file} must be mode 0600");
    }

    // 2. Opening managers reconciles all three running jobs cleanly to failed/interrupted.
    let maint = crate::maint::Maintenance::open(&state_dir);
    let mjob = maint.snapshot().expect("reconciled maint job");
    assert_eq!(mjob.id, 7);
    assert_eq!(mjob.state, crate::maint::MaintState::Failed);
    assert!(mjob.error.as_deref().unwrap_or("").contains("interrupted"));
    assert_eq!(
        mjob.nodes[&local_node].status,
        crate::maint::MaintNodeStatus::Failed
    );

    let flare_mgr = crate::flare_update::FlareUpdateManager::open(
        &crate::flare_update::FlareUpdateConfig::default(),
        state_dir.clone(),
    );
    let (_, fjob, _) = flare_mgr.snapshot();
    let fjob = fjob.expect("reconciled flare job");
    assert_eq!(fjob.id, 4);
    assert_eq!(fjob.state, crate::flare_update::FlareUpdateState::Failed);
    assert!(fjob.error.as_deref().unwrap_or("").contains("interrupted"));
    assert_eq!(
        fjob.nodes[&local_node].status,
        crate::flare_update::FlareNodeStatus::Failed
    );

    let cat = crate::catalog::CatalogState::open(&state_dir);
    let (dcur, dhist) = cat.download_snapshot();
    let dcur = dcur.expect("reconciled download job");
    assert_eq!(dcur.id, 9);
    assert_eq!(dcur.state, crate::catalog::DownloadState::Failed);
    assert!(dcur.error.as_deref().unwrap_or("").contains("interrupted"));
    assert_eq!(dhist.len(), 1);
    assert_eq!(dhist[0].id, 9);

    // 3. `awaiting_reboot` is preserved intact across restart and can still be dismissed.
    let awaiting = serde_json::json!({
        "id": 12,
        "kind": "upgrade",
        "state": "awaiting_reboot",
        "requested_by": "ops",
        "started_at": 4000,
        "finished_at": null,
        "any_needs_reboot": true,
        "any_failed": false,
        "error": null,
        "order": [local_node],
        "nodes": {
            local_node.clone(): {
                "name": local_node,
                "role": "controller",
                "order": 0,
                "status": "upgraded",
                "exit_code": 0,
                "needs_reboot": true,
                "error": null,
                "log": ["REBOOT_REQUIRED=1"]
            }
        }
    });
    crate::config::write_atomic_json_0600(&state_dir.join("maintenance.json"), &awaiting).unwrap();
    let maint2 = crate::maint::Maintenance::open(&state_dir);
    assert_eq!(
        maint2.snapshot().unwrap().state,
        crate::maint::MaintState::AwaitingReboot
    );
    let dismissed = maint2.dismiss().unwrap();
    assert_eq!(dismissed.state, crate::maint::MaintState::CompletedNoReboot);

    // 4. `shutting_down_controller` reconciles to `succeeded` on next boot.
    let shutting = serde_json::json!({
        "id": 15,
        "kind": "shutdown",
        "state": "shutting_down_controller",
        "requested_by": "ups-monitor",
        "started_at": 5000,
        "finished_at": null,
        "any_needs_reboot": false,
        "any_failed": false,
        "error": null,
        "order": [local_node],
        "nodes": {
            local_node.clone(): {
                "name": local_node,
                "role": "controller",
                "order": 0,
                "status": "shutting_down",
                "exit_code": null,
                "needs_reboot": false,
                "error": null,
                "log": []
            }
        }
    });
    crate::config::write_atomic_json_0600(&state_dir.join("maintenance.json"), &shutting).unwrap();
    let maint3 = crate::maint::Maintenance::open(&state_dir);
    let sjob = maint3.snapshot().unwrap();
    assert_eq!(sjob.state, crate::maint::MaintState::Succeeded);
    assert_eq!(
        sjob.nodes[&local_node].status,
        crate::maint::MaintNodeStatus::Shutdown
    );

    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test(flavor = "multi_thread")]
async fn post_reboot_verification_polls_boot_id_resumes_after_restart_and_times_out_cleanly() {
    use std::os::unix::fs::PermissionsExt;

    let dir = std::env::temp_dir().join(format!("chaldea-reboot-verify-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let state_dir = dir.join("state");
    std::fs::create_dir_all(&state_dir).unwrap();
    let local_node = crate::sys::hostname_short();

    // Stateful boot probe script: reads boot ID from a file so tests can simulate a fresh boot.
    let boot_id_file = dir.join("boot_id.txt");
    let probe_count_file = dir.join("probe_count.txt");
    let probe_script = dir.join("fake-boot-probe");
    std::fs::write(&boot_id_file, "boot-uuid-1\n").unwrap();
    std::fs::write(
        &probe_script,
        format!(
            "#!/bin/sh\n\
             c=0\n\
             if [ -f \"{cnt}\" ]; then c=$(cat \"{cnt}\"); fi\n\
             c=$((c + 1))\n\
             echo \"$c\" > \"{cnt}\"\n\
             # Flip boot_id on 3rd probe when auto-flip file exists\n\
             if [ -f \"{dir}/autoflip\" ] && [ \"$c\" -ge 3 ]; then\n\
               echo \"boot-uuid-2\" > \"{bid}\"\n\
             fi\n\
             cat \"{bid}\"\n\
             echo \"12.5\"\n",
            cnt = probe_count_file.display(),
            dir = dir.display(),
            bid = boot_id_file.display(),
        ),
    )
    .unwrap();
    std::fs::set_permissions(&probe_script, std::fs::Permissions::from_mode(0o755)).unwrap();

    let reboot_script = dir.join("fake-reboot");
    std::fs::write(&reboot_script, "#!/bin/sh\necho 'reboot scheduled'\n").unwrap();
    std::fs::set_permissions(&reboot_script, std::fs::Permissions::from_mode(0o755)).unwrap();

    let shutdown_script = dir.join("fake-shutdown");
    std::fs::write(&shutdown_script, "#!/bin/sh\necho 'shutdown scheduled'\n").unwrap();
    std::fs::set_permissions(&shutdown_script, std::fs::Permissions::from_mode(0o755)).unwrap();

    // 1. Live in-process reboot -> verifying_reboot -> fresh boot ID -> succeeded + verified.
    std::fs::write(dir.join("autoflip"), "1").unwrap();
    let mut keys = Keys::open(&dir).unwrap();
    let secret = keys.create("admin").unwrap();
    let flare = Flare::cli(
        PathBuf::from(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fake-flare")),
        Some("sparks".into()),
        Vec::new(),
    );
    let mut config = Config::default();
    config.maintenance.reboot_cmd = vec![reboot_script.display().to_string()];
    config.maintenance.shutdown_cmd = vec![shutdown_script.display().to_string()];
    config.maintenance.verify_boot_cmd = vec![probe_script.display().to_string()];
    config.maintenance.verify_reboot_timeout_seconds = 10;
    config.maintenance.verify_reboot_poll_seconds = 1;
    config.maintenance.nodes = vec![local_node.clone()];

    let app = Arc::new(App::new(
        config.clone(),
        flare.clone(),
        Arc::new(Store::new()),
        keys,
        None,
        state_dir.clone(),
    ));
    let r = router(app.clone());
    let (st, started) = post_json(&r, "/api/maintenance/reboot", &secret, "{}").await;
    assert_eq!(st, StatusCode::ACCEPTED, "{started}");

    let mut done_job = Value::Null;
    for _ in 0..80 {
        let (_, body) = get_json(&r, "/api/maintenance", Some(&secret)).await;
        if body["job"]["state"] == "succeeded" || body["job"]["state"] == "failed" {
            done_job = body["job"].clone();
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert_eq!(done_job["state"], "succeeded", "{done_job}");
    assert_eq!(done_job["nodes"][&local_node]["status"], "verified");
    assert_eq!(done_job["nodes"][&local_node]["pre_boot_id"], "boot-uuid-1");
    assert_eq!(
        done_job["nodes"][&local_node]["verified_boot_id"],
        "boot-uuid-2"
    );
    assert!(app.fleet_lease.current().is_none());

    // 2. Simulated controller restart while persisted state is `rebooting_controller` ->
    //    automatically resumes in `verifying_reboot` and completes once fresh boot ID is observed.
    let _ = std::fs::remove_file(dir.join("autoflip"));
    std::fs::write(&boot_id_file, "boot-uuid-3\n").unwrap();
    let rebooting_snap = serde_json::json!({
        "id": 20,
        "kind": "reboot",
        "state": "rebooting_controller",
        "requested_by": "admin",
        "started_at": 6000,
        "finished_at": null,
        "any_needs_reboot": false,
        "any_failed": false,
        "error": null,
        "order": [local_node],
        "nodes": {
            local_node.clone(): {
                "name": local_node,
                "role": "controller",
                "order": 0,
                "status": "rebooting",
                "exit_code": null,
                "needs_reboot": false,
                "error": null,
                "pre_boot_id": "boot-uuid-2",
                "log": ["[spark-update] reboot scheduled"]
            }
        }
    });
    crate::config::write_atomic_json_0600(&state_dir.join("maintenance.json"), &rebooting_snap)
        .unwrap();

    let keys2 = Keys::open(&dir).unwrap();
    let app2 = Arc::new(App::new(
        config.clone(),
        flare.clone(),
        Arc::new(Store::new()),
        keys2,
        None,
        state_dir.clone(),
    ));
    assert_eq!(
        app2.maint.snapshot().unwrap().state,
        crate::maint::MaintState::VerifyingReboot
    );
    crate::maint::resume_pending_verification(app2.clone());
    let mut resumed = None;
    for _ in 0..60 {
        let snap = app2.maint.snapshot().unwrap();
        if !snap.state.is_active() {
            resumed = Some(snap);
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let resumed = resumed.expect("resumed verification must finish");
    assert_eq!(resumed.state, crate::maint::MaintState::Succeeded);
    assert_eq!(
        resumed.nodes[&local_node].status,
        crate::maint::MaintNodeStatus::Verified
    );
    assert_eq!(
        resumed.nodes[&local_node].verified_boot_id.as_deref(),
        Some("boot-uuid-3")
    );
    assert!(app2.fleet_lease.current().is_none());

    // 3. Timeout path when boot ID never changes.
    std::fs::write(&boot_id_file, "boot-stuck\n").unwrap();
    let mut cfg_timeout = config.clone();
    cfg_timeout.maintenance.verify_reboot_timeout_seconds = 1;
    cfg_timeout.maintenance.verify_reboot_poll_seconds = 1;
    let keys3 = Keys::open(&dir).unwrap();
    let app3 = Arc::new(App::new(
        cfg_timeout.clone(),
        flare.clone(),
        Arc::new(Store::new()),
        keys3,
        None,
        dir.join("state-timeout"),
    ));
    let r3 = router(app3.clone());
    let (st, _) = post_json(&r3, "/api/maintenance/reboot", &secret, "{}").await;
    assert_eq!(st, StatusCode::ACCEPTED);
    let mut timed_out = Value::Null;
    for _ in 0..60 {
        let (_, body) = get_json(&r3, "/api/maintenance", Some(&secret)).await;
        if body["job"]["state"] == "failed" || body["job"]["state"] == "succeeded" {
            timed_out = body["job"].clone();
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert_eq!(timed_out["state"], "failed", "{timed_out}");
    assert_eq!(timed_out["nodes"][&local_node]["status"], "failed");
    assert!(
        timed_out["nodes"][&local_node]["error"]
            .as_str()
            .unwrap_or("")
            .contains("timed out"),
        "{timed_out}"
    );
    assert!(app3.fleet_lease.current().is_none());

    // 4. H-1 / M-2 regression: missing `pre_boot_id` + probe emitting NO uptime MUST fail closed
    //    (never false-positive `succeeded`) and surface the missing-baseline diagnostic.
    let one_line_probe = dir.join("one-line-probe");
    std::fs::write(&one_line_probe, "#!/bin/sh\necho 'some-boot-id-only'\n").unwrap();
    std::fs::set_permissions(&one_line_probe, std::fs::Permissions::from_mode(0o755)).unwrap();
    let state_no_ev = dir.join("state-no-evidence");
    std::fs::create_dir_all(&state_no_ev).unwrap();
    let no_baseline_snap = serde_json::json!({
        "id": 30,
        "kind": "reboot",
        "state": "verifying_reboot",
        "requested_by": "admin",
        "started_at": 7000,
        "finished_at": null,
        "any_needs_reboot": false,
        "any_failed": false,
        "error": null,
        "order": [local_node],
        "nodes": {
            local_node.clone(): {
                "name": local_node,
                "role": "controller",
                "order": 0,
                "status": "verifying",
                "exit_code": 0,
                "needs_reboot": false,
                "error": null,
                "log": []
            }
        }
    });
    crate::config::write_atomic_json_0600(&state_no_ev.join("maintenance.json"), &no_baseline_snap)
        .unwrap();
    let mut cfg_no_ev = cfg_timeout.clone();
    cfg_no_ev.maintenance.verify_boot_cmd = vec![one_line_probe.display().to_string()];
    let keys4 = Keys::open(&dir).unwrap();
    let app4 = Arc::new(App::new(
        cfg_no_ev,
        flare.clone(),
        Arc::new(Store::new()),
        keys4,
        None,
        state_no_ev,
    ));
    let pre_snap = app4.maint.snapshot().unwrap();
    assert!(
        pre_snap.nodes[&local_node]
            .error
            .as_deref()
            .unwrap_or("")
            .contains("no pre-reboot boot_id baseline"),
        "missing baseline must be surfaced to operator: {pre_snap:?}"
    );
    crate::maint::resume_pending_verification(app4.clone());
    let mut no_ev_final = None;
    for _ in 0..60 {
        let snap = app4.maint.snapshot().unwrap();
        if !snap.state.is_active() {
            no_ev_final = Some(snap);
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let no_ev_final = no_ev_final.expect("no-evidence verification must finish");
    assert_eq!(
        no_ev_final.state,
        crate::maint::MaintState::Failed,
        "must NEVER claim succeeded without boot_id change or bounded uptime: {no_ev_final:?}"
    );
    assert!(
        no_ev_final.nodes[&local_node]
            .error
            .as_deref()
            .unwrap_or("")
            .contains("no pre-reboot boot_id baseline"),
        "{no_ev_final:?}"
    );

    // 5. M-1 regression: truncated corrupt maintenance.json (`{"id": 42, ...`) still salvages
    //    monotonicity so the next issued maintenance job gets id 43.
    let state_corrupt = dir.join("state-corrupt");
    std::fs::create_dir_all(&state_corrupt).unwrap();
    std::fs::write(
        state_corrupt.join("maintenance.json"),
        r#"{"id": 42, "kind": "upgrade", "br"#,
    )
    .unwrap();
    let mut cfg_corrupt = cfg_timeout;
    cfg_corrupt.maintenance.verify_reboot_timeout_seconds = 0;
    let keys5 = Keys::open(&dir).unwrap();
    let app5 = Arc::new(App::new(
        cfg_corrupt,
        flare,
        Arc::new(Store::new()),
        keys5,
        None,
        state_corrupt,
    ));
    let r5 = router(app5);
    let (st, next_job) = post_json(&r5, "/api/maintenance/reboot", &secret, "{}").await;
    assert_eq!(st, StatusCode::ACCEPTED, "{next_job}");
    assert_eq!(
        next_job["job"]["id"], 43,
        "truncated maintenance.json with id 42 must issue id 43 next: {next_job}"
    );

    let _ = std::fs::remove_dir_all(&dir);
}
