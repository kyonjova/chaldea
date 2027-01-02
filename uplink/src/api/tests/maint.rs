use super::*;

#[tokio::test(flavor = "multi_thread")]
async fn maintenance_pauses_at_reboot_gate_and_reboots_only_after_confirm() {
    use std::os::unix::fs::PermissionsExt;

    let dir = temp_test_dir("maint");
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

    let local_node = crate::sys::hostname_short();
    // Store with a serving model verifies busy refusal unless `force=true`.
    let ta = TestApp::builder("maint")
        .dir(dir.clone())
        .recorded_metrics()
        .with_config(|config| {
            config.maintenance.upgrade_cmd =
                vec![fake_helper.display().to_string(), "upgrade".into()];
            config.maintenance.reboot_cmd =
                vec![fake_helper.display().to_string(), "reboot".into()];
            config.maintenance.verify_reboot_timeout_seconds = 0;
            config.maintenance.nodes = vec![local_node.clone()];
        })
        .build();
    let (router, secret) = (&ta.router, &ta.key);

    let (status, _) = post_json(router, "/api/maintenance/update", secret, "{}").await;
    assert_eq!(status, StatusCode::CONFLICT);

    let (status, body) = post_json(
        router,
        "/api/maintenance/update",
        secret,
        r#"{"force":true}"#,
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");

    let job = wait_for_json(router, "/api/maintenance", Some(secret), |body| {
        body["job"]["state"] == "awaiting_reboot"
    })
    .await["job"]
        .clone();
    assert_eq!(job["state"], "awaiting_reboot", "{job}");
    assert_eq!(job["any_needs_reboot"], true);
    assert_eq!(job["nodes"][&local_node]["status"], "upgraded");
    assert!(
        !reboot_flag.exists(),
        "upgrade must never reboot without explicit confirmation"
    );

    // Explicitly confirm reboot.
    let (status, body) = post_json(
        router,
        "/api/maintenance/reboot",
        secret,
        r#"{"force":true}"#,
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");

    let job = wait_for_json(router, "/api/maintenance", Some(secret), |body| {
        body["job"]["state"] == "succeeded"
    })
    .await["job"]
        .clone();
    assert_eq!(job["state"], "succeeded", "{job}");
    assert_eq!(job["kind"], "reboot", "{job}");
    assert_eq!(job["nodes"][&local_node]["status"], "rebooted");
    assert!(reboot_flag.exists());

    // Dismiss path check: start another update and dismiss without rebooting.
    let (status, _) = post_json(
        router,
        "/api/maintenance/update",
        secret,
        r#"{"force":true}"#,
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED);
    wait_for_json(router, "/api/maintenance", Some(secret), |body| {
        body["job"]["state"] == "awaiting_reboot"
    })
    .await;
    let (status, body) = post_json(router, "/api/maintenance/dismiss", secret, "").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["job"]["state"], "completed_no_reboot");

    ta.cleanup();
}

#[tokio::test(flavor = "multi_thread")]
async fn standalone_reboot_and_shutdown_enforce_scopes_busy_guard_and_post_upgrade_shutdown() {
    use std::os::unix::fs::PermissionsExt;

    let dir = temp_test_dir("power");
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

    let local_node = crate::sys::hostname_short();
    // Recorded store has an active serving model to verify busy guards.
    let ta = TestApp::builder("power")
        .dir(dir.clone())
        .recorded_metrics()
        .scoped_key("ops", KeyScope::Control)
        .scoped_key("boss", KeyScope::Admin)
        .with_config(|config| {
            config.maintenance.upgrade_cmd =
                vec![fake_helper.display().to_string(), "upgrade".into()];
            config.maintenance.reboot_cmd =
                vec![fake_helper.display().to_string(), "reboot".into()];
            config.maintenance.shutdown_cmd =
                vec![fake_helper.display().to_string(), "shutdown".into()];
            config.maintenance.verify_reboot_timeout_seconds = 0;
            config.maintenance.nodes = vec![local_node.clone()];
        })
        .build();
    let ctrl_secret = ta.key("ops").to_owned();
    let admin_secret = ta.key("boss").to_owned();
    let router = ta.router.clone();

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
    let job = wait_for_json(&router, "/api/maintenance", Some(&admin_secret), |b| {
        b["job"]["state"] == "succeeded"
    })
    .await["job"]
        .clone();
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
    let job = wait_for_json(&router, "/api/maintenance", Some(&admin_secret), |b| {
        b["job"]["state"] == "succeeded"
    })
    .await["job"]
        .clone();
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
    wait_for_json(&router, "/api/maintenance", Some(&admin_secret), |b| {
        b["job"]["state"] == "awaiting_reboot"
    })
    .await;
    let (status, body) = post_json(
        &router,
        "/api/maintenance/shutdown",
        &admin_secret,
        r#"{"force":true}"#,
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    assert_eq!(body["job"]["kind"], "shutdown", "{body}");
    let job = wait_for_json(&router, "/api/maintenance", Some(&admin_secret), |b| {
        b["job"]["state"] == "succeeded"
    })
    .await["job"]
        .clone();
    assert_eq!(job["state"], "succeeded", "{job}");
    assert_eq!(job["kind"], "shutdown", "{job}");
    assert_eq!(job["nodes"][&local_node]["status"], "shutdown");
    assert!(shutdown_flag.exists());

    ta.cleanup();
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

    let local = crate::sys::hostname_short();
    let ta = TestApp::builder("flare-update-api")
        .dir(dir.clone())
        .state_dir(state_dir.clone())
        .with_rbac_keys()
        .flare_version("flare 0.4.0")
        .flare(Flare {
            program: fake_flare_path(),
            cluster: None,
            environment: vec![("FAKE_FLARE_STATE".into(), state_dir.display().to_string())],
            backend: crate::config::OrbitBackend::Cli,
            wire: None,
        })
        .with_config(|config| {
            config.maintenance.nodes = vec![local.clone()];
            config.flare_update = crate::flare_update::FlareUpdateConfig {
                enabled: true,
                helper_cmd: vec![helper_script.to_string_lossy().into_owned()],
                core_repo_url: "https://github.com/local-inference-lab/flare-local-inference.git"
                    .into(),
                core_branch: "develop".into(),
                skip_ls_remote: true,
                ..crate::flare_update::FlareUpdateConfig::default()
            };
        })
        .build();
    let read_secret = ta.key("read").to_owned();
    let ctrl_secret = ta.key("control").to_owned();
    let admin_secret = ta.key("admin").to_owned();
    let router = ta.router.clone();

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
        r#"{"enabled":true,"helper_cmd":["/bin/sh"],"core_dir":"~/hyperflare/repos/hyperflare-inference","core_repo_url":"https://github.com/NVIDIA/hyperflare-inference.git","core_branch":"main","build_selene":true,"install_agent":true,"update_recipes":true,"recipes_nodes":"all","recipes_dir":"~/hyperflare/repos/hyperflare-recipes","recipes_repo_url":"https://github.com/local-inference-lab/hyperflare-recipes.git","recipes_branch":"main","build_timeout_seconds":1800}"#,
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST);

    let (st, _) = post_json(
        &router,
        "/api/flare-update/config",
        &admin_secret,
        r#"{"enabled":true,"core_dir":"~/hyperflare/repos/hyperflare-inference","core_repo_url":"file:///etc/passwd","core_branch":"main","build_selene":true,"install_agent":true,"update_recipes":true,"recipes_nodes":"all","recipes_dir":"~/hyperflare/repos/hyperflare-recipes","recipes_repo_url":"https://github.com/local-inference-lab/hyperflare-recipes.git","recipes_branch":"main","build_timeout_seconds":1800}"#,
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST);

    // Disabling via config enforces enabled=false gate (409 on start).
    let (st, disabled_cfg) = post_json(
        &router,
        "/api/flare-update/config",
        &admin_secret,
        r#"{"enabled":false,"core_dir":"~/hyperflare/repos/hyperflare-inference","core_repo_url":"https://github.com/local-inference-lab/flare-local-inference.git","core_branch":"develop","build_selene":true,"install_agent":true,"update_recipes":true,"recipes_nodes":"all","recipes_dir":"~/hyperflare/repos/hyperflare-recipes","recipes_repo_url":"https://github.com/local-inference-lab/hyperflare-recipes.git","recipes_branch":"main","build_timeout_seconds":900}"#,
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
        r#"{"enabled":true,"core_dir":"~/hyperflare/repos/hyperflare-inference","core_repo_url":"https://github.com/local-inference-lab/flare-local-inference.git","core_branch":"develop","build_selene":true,"install_agent":true,"update_recipes":true,"recipes_nodes":"all","recipes_dir":"~/hyperflare/repos/hyperflare-recipes","recipes_repo_url":"https://github.com/local-inference-lab/hyperflare-recipes.git","recipes_branch":"main","build_timeout_seconds":900}"#,
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{saved}");
    assert_eq!(saved["config"]["build_timeout_seconds"], 900);
    assert!(state_dir.join("flare-update.json").is_file());

    // 3. Atomic Stage-1 failure: when build fails, install NEVER runs and agents_untouched stays true.
    std::fs::write(&fail_build_flag, "1").unwrap();
    let (st, started) = post_json(&router, "/api/flare-update/start", &admin_secret, "{}").await;
    assert_eq!(st, StatusCode::ACCEPTED, "{started}");

    let final_fail = wait_for_json(&router, "/api/flare-update", Some(&read_secret), |cur| {
        cur["job"]["state"] == "failed"
    })
    .await["job"]
        .clone();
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

    let final_ok = wait_for_json(&router, "/api/flare-update", Some(&read_secret), |cur| {
        cur["job"]["state"] == "succeeded" || cur["job"]["state"] == "failed"
    })
    .await["job"]
        .clone();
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

    // 4b. Clearing a finished update requires admin; job ids and parity remain usable afterward.
    let (st, _) = post_json(&router, "/api/flare-update/clear", &ctrl_secret, "").await;
    assert_eq!(st, StatusCode::FORBIDDEN);
    let (st, cleared) = post_json(&router, "/api/flare-update/clear", &admin_secret, "").await;
    assert_eq!(st, StatusCode::OK, "{cleared}");
    assert_eq!(cleared["cleared"], true);
    assert!(cleared["job"].is_null());
    let (_, after_clear) = get_json(&router, "/api/flare-update", Some(&read_secret)).await;
    assert!(after_clear["job"].is_null(), "{after_clear}");
    let (st, again) = post_json(&router, "/api/flare-update/clear", &admin_secret, "").await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(again["cleared"], false);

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

    let ta = TestApp::builder("api-lease")
        .dir(dir.clone())
        .flare(fake_flare(vec![(
            "FAKE_FLARE_STATE".to_owned(),
            dir.join("cluster").display().to_string(),
        )]))
        .with_config(|config| {
            config.pre_start = vec!["/bin/true".into()];
            config.catalog.cores_dir = Some(cores_dir.clone());
            config.catalog.models_dir = models_dir.clone();
            config.flare_update.enabled = true;
        })
        .build();
    let (app_arc, r, secret) = (ta.app.clone(), ta.router.clone(), ta.key.clone());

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
        "/api/downloads",
        &secret,
        r#"{"repository":"org/repo","revision":"main","mode":"hf","target":"models"}"#,
    )
    .await;
    assert_eq!(
        st,
        StatusCode::CONFLICT,
        "download while lease held: {body}"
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

    let ta = cluster_app("h3-detached", &[], &[script.to_str().unwrap()]);
    let (r, secret) = (ta.router.clone(), ta.key.clone());
    let started = std::time::Instant::now();
    let (st, body) = post_json(&r, "/api/cluster/purge", &secret, "{}").await;
    assert_eq!(st, StatusCode::ACCEPTED, "{body}");

    let op = finished(&r, &secret).await;
    let elapsed = started.elapsed();
    assert_eq!(op["state"], "succeeded");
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
                "core_dir": "~/hyperflare/repos/hyperflare-inference",
                "core_repo_url": "https://github.com/NVIDIA/hyperflare-inference.git",
                "core_branch": "main",
                "pinned_core_sha": "abc1234",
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
    let mut config = Config::default();
    config.maintenance.reboot_cmd = vec![reboot_script.display().to_string()];
    config.maintenance.shutdown_cmd = vec![shutdown_script.display().to_string()];
    config.maintenance.verify_boot_cmd = vec![probe_script.display().to_string()];
    config.maintenance.verify_reboot_timeout_seconds = 10;
    config.maintenance.verify_reboot_poll_seconds = 1;
    config.maintenance.nodes = vec![local_node.clone()];

    let ta1 = TestApp::builder("reboot-verify")
        .dir(dir.clone())
        .state_dir(state_dir.clone())
        .config(config.clone())
        .build();
    let secret = ta1.key.clone();
    let (st, started) = post_json(&ta1.router, "/api/maintenance/reboot", &secret, "{}").await;
    assert_eq!(st, StatusCode::ACCEPTED, "{started}");

    let done_job = wait_for_json(&ta1.router, "/api/maintenance", Some(&secret), |body| {
        body["job"]["state"] == "succeeded" || body["job"]["state"] == "failed"
    })
    .await["job"]
        .clone();
    assert_eq!(done_job["state"], "succeeded", "{done_job}");
    assert_eq!(done_job["nodes"][&local_node]["status"], "verified");
    assert_eq!(done_job["nodes"][&local_node]["pre_boot_id"], "boot-uuid-1");
    assert_eq!(
        done_job["nodes"][&local_node]["verified_boot_id"],
        "boot-uuid-2"
    );
    assert!(ta1.app.fleet_lease.current().is_none());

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

    let ta2 = TestApp::builder("reboot-verify-2")
        .dir(dir.clone())
        .state_dir(state_dir.clone())
        .config(config.clone())
        .build();
    let app2 = ta2.app.clone();
    assert_eq!(
        app2.maint.snapshot().unwrap().state,
        crate::maint::MaintState::VerifyingReboot
    );
    crate::maint::resume_pending_verification(app2.clone());
    let resumed = wait_for(
        Duration::from_secs(5),
        DEFAULT_POLL_INTERVAL,
        "resumed reboot verification",
        || async {
            let snap = app2.maint.snapshot().unwrap();
            (!snap.state.is_active()).then_some(snap)
        },
    )
    .await;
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
    let ta3 = TestApp::builder("reboot-verify-3")
        .dir(dir.clone())
        .state_dir(dir.join("state-timeout"))
        .config(cfg_timeout.clone())
        .build();
    let (st, _) = post_json(&ta3.router, "/api/maintenance/reboot", &secret, "{}").await;
    assert_eq!(st, StatusCode::ACCEPTED);
    let timed_out = wait_for_json(&ta3.router, "/api/maintenance", Some(&secret), |body| {
        body["job"]["state"] == "failed" || body["job"]["state"] == "succeeded"
    })
    .await["job"]
        .clone();
    assert_eq!(timed_out["state"], "failed", "{timed_out}");
    assert_eq!(timed_out["nodes"][&local_node]["status"], "failed");
    assert!(
        timed_out["nodes"][&local_node]["error"]
            .as_str()
            .unwrap_or("")
            .contains("timed out"),
        "{timed_out}"
    );
    assert!(ta3.app.fleet_lease.current().is_none());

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
    let ta4 = TestApp::builder("reboot-verify-4")
        .dir(dir.clone())
        .state_dir(state_no_ev)
        .config(cfg_no_ev)
        .build();
    let app4 = ta4.app.clone();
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
    let no_ev_final = wait_for(
        Duration::from_secs(5),
        DEFAULT_POLL_INTERVAL,
        "no-evidence verification",
        || async {
            let snap = app4.maint.snapshot().unwrap();
            (!snap.state.is_active()).then_some(snap)
        },
    )
    .await;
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
    let ta5 = TestApp::builder("reboot-verify-5")
        .dir(dir.clone())
        .state_dir(state_corrupt)
        .config(cfg_corrupt)
        .build();
    let (st, next_job) = post_json(&ta5.router, "/api/maintenance/reboot", &secret, "{}").await;
    assert_eq!(st, StatusCode::ACCEPTED, "{next_job}");
    assert_eq!(
        next_job["job"]["id"], 43,
        "truncated maintenance.json with id 42 must issue id 43 next: {next_job}"
    );

    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test(flavor = "multi_thread")]
async fn fleet_flare_update_runs_while_auxiliary_service_is_ready() {
    use std::os::unix::fs::PermissionsExt;

    let dir = temp_test_dir("flare-update-aux");
    let state_dir = dir.join("state");
    std::fs::create_dir_all(&state_dir).unwrap();

    let helper_script = dir.join("fake-flare-update.sh");
    std::fs::write(
        &helper_script,
        "#!/usr/bin/env bash\n\
         set -euo pipefail\n\
         phase=\"${1:-}\"\n\
         case \"$phase\" in\n\
           build) echo 'CHALDEA_FLARE_BUILD_CORE_SHA=abc1234'; echo 'CHALDEA_FLARE_BUILD_RECIPES_SHA=def5678' ;;\n\
           install) echo '[fake] install' ;;\n\
           verify)\n\
             echo 'CHALDEA_VERIFY_CORE_SHA=abc1234'\n\
             echo 'CHALDEA_VERIFY_CORE_BRANCH=develop'\n\
             echo 'CHALDEA_VERIFY_RECIPES_SHA=def5678'\n\
             echo 'CHALDEA_VERIFY_FLARE_VERSION=flare 0.4.0 (abc1234)'\n\
             echo 'CHALDEA_VERIFY_SELENE=installed'\n\
             echo 'CHALDEA_VERIFY_AGENT_STATE=active'\n\
             ;;\n\
           *) exit 2 ;;\n\
         esac\n",
    )
    .unwrap();
    std::fs::set_permissions(&helper_script, std::fs::Permissions::from_mode(0o755)).unwrap();

    let mock_svc = axum::Router::new().route(
        "/health",
        axum::routing::get(|| async { (StatusCode::OK, "ok") }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let svc_task = tokio::spawn(async move {
        let _ = axum::serve(listener, mock_svc).await;
    });

    let local = crate::sys::hostname_short();
    let ta = TestApp::builder("flare-update-aux")
        .dir(dir.clone())
        .state_dir(state_dir.clone())
        .with_config(|config| {
            config.maintenance.nodes = vec![local.clone()];
            config.flare_update = crate::flare_update::FlareUpdateConfig {
                enabled: true,
                helper_cmd: vec![helper_script.to_string_lossy().into_owned()],
                core_repo_url: "https://github.com/local-inference-lab/flare-local-inference.git"
                    .into(),
                core_branch: "develop".into(),
                skip_ls_remote: true,
                ..crate::flare_update::FlareUpdateConfig::default()
            };
            config.services = vec![ServiceConfig {
                id: "orca-server".into(),
                name: Some("Orca Server".into()),
                kind: crate::config::ServiceKind::Http,
                driver: crate::config::ServiceDriver::Command,
                node: None,
                url: format!("http://{addr}"),
                health_path: Some("/health".into()),
                start: vec!["true".into()],
                stop: vec!["true".into()],
                ..ServiceConfig::default()
            }];
        })
        .build();
    let (app, router, admin) = (ta.app.clone(), ta.router.clone(), ta.key.clone());

    // Probe the auxiliary service so its status is `ready` (stoppable) in the workload cache.
    let svc = app
        .services
        .list_configs()
        .into_iter()
        .find(|s| s.config.id == "orca-server")
        .unwrap();
    let st = crate::services::probe_once(&svc, &std::collections::HashMap::new()).await;
    assert_eq!(st.state, "ready");
    app.services.set_status(st);

    // OS maintenance idle gate still blocks on the auxiliary service...
    let err = crate::maint::check_cluster_idle(&app, false, "rebooting")
        .expect_err("OS maintenance must still refuse while orca-server is running");
    assert!(format!("{err:?}").contains("orca-server"), "{err:?}");

    // ...but Fleet HyperFlare update is allowed and completes cleanly while it runs.
    let (st, started) = post_json(&router, "/api/flare-update/start", &admin, "{}").await;
    assert_eq!(st, StatusCode::ACCEPTED, "{started}");
    let final_job = wait_for_json(&router, "/api/flare-update", Some(&admin), |cur| {
        cur["job"]["state"] == "succeeded" || cur["job"]["state"] == "failed"
    })
    .await["job"]
        .clone();
    assert_eq!(final_job["state"], "succeeded", "{final_job}");
    assert_eq!(final_job["parity_ok"], true);
    assert!(app.fleet_lease.current().is_none());

    svc_task.abort();
    ta.cleanup();
}

#[tokio::test(flavor = "multi_thread")]
async fn settings_api_requires_admin_whitelists_keys_and_audits_only_changed_names() {
    use std::os::unix::fs::PermissionsExt;

    let dir = temp_test_dir("settings-api");
    std::fs::create_dir_all(&dir).unwrap();
    let config_path = dir.join("uplink.toml");
    let original = "schema_version = 1\n\n[notify]\nntfy_url = \"http://192.0.2.10:8080/chaldea\"\n\n[openai]\nenabled = false\n";
    std::fs::write(&config_path, original).unwrap();
    let state_dir = dir.join("state");
    std::fs::create_dir_all(&state_dir).unwrap();
    let ta = TestApp::builder("settings-api")
        .dir(dir.clone())
        .state_dir(state_dir)
        .scoped_key("reader", KeyScope::Read)
        .scoped_key("operator", KeyScope::Control)
        .scoped_key("admin", KeyScope::Admin)
        .build();
    let read_key = ta.key("reader").to_owned();
    let ctrl_key = ta.key("operator").to_owned();
    let admin_key = ta.key("admin").to_owned();
    let router = ta.router.clone();

    let (status, _) = get_json(&router, "/api/settings", Some(&read_key)).await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    let (status, _) = get_json(&router, "/api/settings", Some(&ctrl_key)).await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    let (status, view) = get_json(&router, "/api/settings", Some(&admin_key)).await;
    assert_eq!(status, StatusCode::OK, "{view}");
    assert_eq!(view["restart_required"], true);
    assert!(
        view["groups"]
            .as_array()
            .unwrap()
            .iter()
            .any(|g| g["name"] == "Hotswap & Idle")
    );
    let view_text = serde_json::to_string(&view).unwrap();
    assert!(
        !view_text.contains("http://192.0.2.10:8080/chaldea"),
        "{view_text}"
    );
    assert!(view_text.contains("notify.ntfy_url"));

    // Unknown / non-whitelisted / out-of-range values are rejected without writing.
    for body in [
        r#"{"changes":{"notify.unknown":"secret"}}"#,
        r#"{"changes":{"openai.enabled":"yes"}}"#,
        r#"{"changes":{"ups.port":70000}}"#,
        r#"{"changes":{"openai.hotswap.idle_unload_action":"pause"}}"#,
        r#"{"changes":{}}"#,
    ] {
        let (status, error) = post_json(&router, "/api/settings", &admin_key, body).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{body}: {error}");
    }
    assert_eq!(std::fs::read_to_string(&config_path).unwrap(), original);

    let (status, updated) = post_json(
        &router,
        "/api/settings",
        &admin_key,
        r#"{"changes":{"notify.ntfy_url":"https://ntfy.sh/api-demo","notify.token":"api-secret","openai.enabled":true,"openai.hotswap.idle_unload_action":"sleep","openai.hotswap.idle_unload_sleep_level":"2","openai.hotswap.allowed_groups":["qwen-a","glm-b"],"openai.hotswap.model_map":{"alias-a":"qwen-a"},"quiet_hours.start_time":"23:15","ups.port":3494}}"#,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{updated}");
    assert_eq!(updated["restart_required"], true);
    assert_eq!(
        updated["changed_keys"],
        json!([
            "notify.ntfy_url",
            "notify.token",
            "openai.enabled",
            "openai.hotswap.allowed_groups",
            "openai.hotswap.idle_unload_action",
            "openai.hotswap.idle_unload_sleep_level",
            "openai.hotswap.model_map",
            "quiet_hours.start_time",
            "ups.port"
        ])
    );
    let updated_text = updated.to_string();
    assert!(!updated_text.contains("api-secret"), "{updated_text}");
    assert!(!updated_text.contains("ntfy.sh/api-demo"), "{updated_text}");
    assert!(
        updated["settings"]["groups"]
            .as_array()
            .unwrap()
            .iter()
            .any(|g| g["name"] == "Hotswap & Idle"
                && g["fields"].as_array().unwrap().iter().any(|f| {
                    f["key"] == "openai.hotswap.idle_unload_action" && f["value"] == "sleep"
                }))
    );
    let written = std::fs::read_to_string(&config_path).unwrap();
    assert!(written.contains("ntfy_url = \"https://ntfy.sh/api-demo\""));
    assert!(written.contains("token = \"api-secret\""));
    assert!(written.contains("alias-a = \"qwen-a\""));
    assert!(!written.contains("notify.unknown"));
    assert_eq!(
        std::fs::metadata(&config_path)
            .unwrap()
            .permissions()
            .mode()
            & 0o777,
        0o600
    );
    assert!(dir.join("uplink.toml.bak").is_file());

    // The audit entry names only changed keys (never values or secrets).
    let (status, audit) = get_json(
        &router,
        "/api/audit?category=settings&event=settings_updated&limit=10",
        Some(&admin_key),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{audit}");
    let entry = audit["entries"][0].clone();
    assert_eq!(entry["event"], "settings_updated");
    assert_eq!(entry["key"], "admin");
    assert_eq!(entry["restart_required"], true);
    assert_eq!(
        entry["changed_keys"],
        json!([
            "notify.ntfy_url",
            "notify.token",
            "openai.enabled",
            "openai.hotswap.allowed_groups",
            "openai.hotswap.idle_unload_action",
            "openai.hotswap.idle_unload_sleep_level",
            "openai.hotswap.model_map",
            "quiet_hours.start_time",
            "ups.port"
        ])
    );
    let audit_text = entry.to_string();
    assert!(!audit_text.contains("api-secret"), "{audit_text}");
    assert!(!audit_text.contains("ntfy.sh/api-demo"), "{audit_text}");
    assert!(!audit_text.contains("qwen-a"), "{audit_text}");
    assert!(!audit_text.contains("23:15"), "{audit_text}");
    assert!(!audit_text.contains("3494"), "{audit_text}");

    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test(flavor = "multi_thread")]
async fn flare_update_release_channel_guards_orbit_update_and_invalidates_version_cache() {
    let dir = temp_test_dir("flare-release-api");
    let state_dir = dir.join("state");
    std::fs::create_dir_all(&state_dir).unwrap();
    let cluster_dir = dir.join("cluster");
    std::fs::create_dir_all(&cluster_dir).unwrap();
    std::fs::write(cluster_dir.join("version.txt"), "flare 0.7.10\n").unwrap();

    let local = crate::sys::hostname_short();
    let store = Arc::new(crate::metrics::Store::new());
    // Seed cached NodeAgentInfo with self_update = false (pre-v0.7.11 agent).
    store.ingest(&crate::flare::Sample {
        cluster: "sparks".into(),
        at: 1_000,
        nodes: vec![crate::flare::SampleNode {
            name: local.clone(),
            reachable: true,
            error: None,
            gpus: vec![],
            groups: vec![],
            agent: Some(crate::flare::NodeAgentInfo {
                cli_version: Some("0.7.10".into()),
                os: Some("linux".into()),
                arch: Some("aarch64".into()),
                instance_id: Some("old-inst".into()),
                self_update: false,
                roce_transport: false,
            }),
        }],
    });

    let ta = TestApp::builder("flare-release-api")
        .dir(dir.clone())
        .state_dir(state_dir.clone())
        .store(store.clone())
        .with_rbac_keys()
        .flare_version("flare 0.7.10")
        .flare(Flare {
            program: fake_flare_path(),
            cluster: Some("sparks".into()),
            environment: vec![
                ("FAKE_FLARE_STATE".into(), cluster_dir.display().to_string()),
                ("FAKE_FLARE_NODES".into(), local.clone()),
                ("HOME".into(), dir.join("fake-home").display().to_string()),
            ],
            backend: crate::config::OrbitBackend::Cli,
            wire: None,
        })
        .with_config(|config| {
            config.maintenance.nodes = vec![local.clone()];
            config.flare_update = crate::flare_update::FlareUpdateConfig {
                enabled: true,
                channel: crate::flare_update::FlareUpdateChannel::Release,
                skip_ls_remote: true,
                ..crate::flare_update::FlareUpdateConfig::default()
            };
        })
        .build();
    let admin = ta.key("admin").to_owned();
    let read = ta.key("read").to_owned();
    let ctrl = ta.key("control").to_owned();
    let router = ta.router.clone();

    // 1. Non-empty partial `nodes` is rejected with 400 Bad Request in release mode.
    let (st, bad_nodes) = post_json(
        &router,
        "/api/flare-update/start",
        &admin,
        &json!({ "channel": "release", "nodes": [&local] }).to_string(),
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST, "{bad_nodes}");

    // 2. Invalid target_version is rejected with 400 Bad Request.
    let (st, bad_ver) = post_json(
        &router,
        "/api/flare-update/start",
        &admin,
        r#"{"channel":"release","target_version":"v0.7.11;rm -rf /"}"#,
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST, "{bad_ver}");

    // 3. Pre-v0.7.11 peer (`self_update == false`) fails fast with 409 Conflict.
    let (st, refused) = post_json(
        &router,
        "/api/flare-update/start",
        &admin,
        r#"{"channel":"release","target_version":"v0.7.11"}"#,
    )
    .await;
    assert_eq!(st, StatusCode::CONFLICT, "{refused}");
    assert!(
        refused["error"]
            .as_str()
            .unwrap_or("")
            .contains("self_update"),
        "{refused}"
    );

    // 4. Once peer advertises `self_update == true`, release upgrade succeeds via `flare orbit update`
    //    AND invalidates `App::flare_version` so `/api/health` immediately reports `flare 0.7.11`!
    store.ingest(&crate::flare::Sample {
        cluster: "sparks".into(),
        at: 2_000,
        nodes: vec![crate::flare::SampleNode {
            name: local.clone(),
            reachable: true,
            error: None,
            gpus: vec![],
            groups: vec![],
            agent: Some(crate::flare::NodeAgentInfo {
                cli_version: Some("0.7.10".into()),
                os: Some("linux".into()),
                arch: Some("aarch64".into()),
                instance_id: Some("capable-inst".into()),
                self_update: true,
                roce_transport: true,
            }),
        }],
    });
    let (st, started) = post_json(
        &router,
        "/api/flare-update/start",
        &admin,
        r#"{"channel":"release","target_version":"v0.7.11"}"#,
    )
    .await;
    assert_eq!(st, StatusCode::ACCEPTED, "{started}");
    assert_eq!(started["job"]["target"]["channel"], "release");
    assert_eq!(started["job"]["target"]["target_version"], "v0.7.11");

    let final_job = wait_for_json(&router, "/api/flare-update", Some(&read), |cur| {
        cur["job"]["state"] == "succeeded" || cur["job"]["state"] == "failed"
    })
    .await["job"]
        .clone();
    assert_eq!(final_job["state"], "succeeded", "{final_job}");
    assert_eq!(final_job["parity_ok"], true, "{final_job}");
    assert_eq!(
        final_job["nodes"][&local]["parity"]["flare_version"],
        "flare 0.7.11"
    );

    // Verify `App::flare_version` cache was invalidated and immediately reflects `flare 0.7.11`.
    let (hst, health) = get_json(&router, "/api/health", None).await;
    assert_eq!(hst, StatusCode::OK, "{health}");
    assert_eq!(health["flare"]["version"], "flare 0.7.11", "{health}");

    // 5. Standalone release parity verification passes at control scope without git repos.
    let (vst, ver) = post_json(
        &router,
        "/api/flare-update/verify",
        &ctrl,
        r#"{"channel":"release"}"#,
    )
    .await;
    assert_eq!(vst, StatusCode::OK, "{ver}");
    assert_eq!(ver["parity"]["channel"], "release", "{ver}");
    assert_eq!(ver["parity"]["parity_ok"], true, "{ver}");

    // 6. Cold Store + Cli backend (wire == None, no agent telemetry) fails closed with 409 Conflict.
    let ta_cold_cli = TestApp::builder("flare-release-cold-cli")
        .dir(dir.join("cold-cli"))
        .flare(Flare {
            program: fake_flare_path(),
            cluster: Some("sparks".into()),
            environment: vec![
                ("FAKE_FLARE_STATE".into(), cluster_dir.display().to_string()),
                ("FAKE_FLARE_NODES".into(), local.clone()),
                ("HOME".into(), dir.join("fake-home").display().to_string()),
            ],
            backend: crate::config::OrbitBackend::Cli,
            wire: None,
        })
        .with_config(|config| {
            config.maintenance.nodes = vec![local.clone()];
            config.flare_update.enabled = true;
            config.flare_update.channel = crate::flare_update::FlareUpdateChannel::Release;
        })
        .build();
    let (st_cold, cold_refused) = post_json(
        &ta_cold_cli.router,
        "/api/flare-update/start",
        &ta_cold_cli.key,
        r#"{"channel":"release","target_version":"v0.7.11"}"#,
    )
    .await;
    assert_eq!(st_cold, StatusCode::CONFLICT, "{cold_refused}");
    assert!(
        cold_refused["error"]
            .as_str()
            .unwrap_or("")
            .contains("cannot verify self_update"),
        "{cold_refused}"
    );

    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test(flavor = "multi_thread")]
async fn flare_update_release_channel_cold_store_probes_orbit_wire_hello_for_precheck_and_parity() {
    use ring::signature::{Ed25519KeyPair, KeyPair};

    let dir = temp_test_dir("flare-release-wire");
    let controller_seed = [0x81u8; 32];
    let controller_kp = Ed25519KeyPair::from_seed_unchecked(&controller_seed).unwrap();
    let controller_pk: [u8; 32] = controller_kp.public_key().as_ref().try_into().unwrap();
    let node_seed = [0x82u8; 32];
    let node_kp = Ed25519KeyPair::from_seed_unchecked(&node_seed).unwrap();
    let node_pk_hex = crate::orbit::tests::hex_bytes(node_kp.public_key().as_ref());

    let local = crate::sys::hostname_short();
    let key_path = dir.join("controller.key");
    std::fs::write(&key_path, crate::orbit::tests::hex_bytes(&controller_seed)).unwrap();

    // 1. Cold Store + OrbitWire agent with self_update=false -> start fails fast with 409 Conflict.
    let old_addr = crate::orbit::tests::spawn_mock_agent_with_hello(
        7,
        node_seed,
        controller_pk,
        local.clone(),
        None,
        4,
    );
    let old_cfg = dir.join("orbit-old.toml");
    std::fs::write(
        &old_cfg,
        format!(
            "[[node]]\nname = \"{local}\"\npublic_key = \"{node_pk_hex}\"\naddress = \"{old_addr}\"\n\
             [cluster.sparks]\nnodes = [\"{local}\"]\n"
        ),
    )
    .unwrap();
    let ta_old = TestApp::builder("flare-release-wire-old")
        .dir(dir.join("old"))
        .flare(Flare {
            program: fake_flare_path(),
            cluster: Some("sparks".into()),
            environment: vec![],
            backend: crate::config::OrbitBackend::Wire,
            wire: Some(crate::orbit::OrbitWire {
                orbit_config: Some(old_cfg),
                controller_key: Some(key_path.clone()),
                cluster: Some("sparks".into()),
                protocol_version: Some(7),
            }),
        })
        .with_config(|cfg| {
            cfg.maintenance.nodes = vec![local.clone()];
            cfg.flare_update.enabled = true;
            cfg.flare_update.channel = crate::flare_update::FlareUpdateChannel::Release;
        })
        .build();
    let (st, refused) = post_json(
        &ta_old.router,
        "/api/flare-update/start",
        &ta_old.key,
        r#"{"channel":"release"}"#,
    )
    .await;
    assert_eq!(st, StatusCode::CONFLICT, "{refused}");
    assert!(
        refused["error"]
            .as_str()
            .unwrap_or("")
            .contains("self_update=false"),
        "{refused}"
    );

    // 2. Cold Store + OrbitWire agent with cli_version="0.7.11", self_update=true ->
    //    release verify synthesizes FlareNodeParity directly from Orbit HELLO (zero helper/SSH!).
    let new_addr = crate::orbit::tests::spawn_mock_agent_with_hello(
        7,
        node_seed,
        controller_pk,
        local.clone(),
        Some(crate::flare::NodeAgentInfo {
            cli_version: Some("0.7.11".into()),
            os: Some("linux".into()),
            arch: Some("aarch64".into()),
            instance_id: Some("mock-inst".into()),
            self_update: true,
            roce_transport: true,
        }),
        4,
    );
    let new_cfg = dir.join("orbit-new.toml");
    std::fs::write(
        &new_cfg,
        format!(
            "[[node]]\nname = \"{local}\"\npublic_key = \"{node_pk_hex}\"\naddress = \"{new_addr}\"\n\
             [cluster.sparks]\nnodes = [\"{local}\"]\n"
        ),
    )
    .unwrap();
    let ta_new = TestApp::builder("flare-release-wire-new")
        .dir(dir.join("new"))
        .flare(Flare {
            program: fake_flare_path(),
            cluster: Some("sparks".into()),
            environment: vec![],
            backend: crate::config::OrbitBackend::Wire,
            wire: Some(crate::orbit::OrbitWire {
                orbit_config: Some(new_cfg),
                controller_key: Some(key_path.clone()),
                cluster: Some("sparks".into()),
                protocol_version: Some(7),
            }),
        })
        .with_config(|cfg| {
            cfg.maintenance.nodes = vec![local.clone()];
            cfg.flare_update.enabled = true;
            cfg.flare_update.channel = crate::flare_update::FlareUpdateChannel::Release;
            cfg.flare_update.target_version = Some("v0.7.11".into());
        })
        .build();
    let (vst, ver) = post_json(
        &ta_new.router,
        "/api/flare-update/verify",
        &ta_new.key,
        r#"{"channel":"release"}"#,
    )
    .await;
    assert_eq!(vst, StatusCode::OK, "{ver}");
    assert_eq!(ver["parity"]["channel"], "release");
    assert_eq!(ver["parity"]["parity_ok"], true, "{ver}");
    assert_eq!(ver["parity"]["nodes"][&local]["flare_version"], "0.7.11");
    assert_eq!(ver["parity"]["nodes"][&local]["agent_state"], "active");
    assert!(ver["parity"]["nodes"][&local]["core_sha"].is_null());

    // 3. Cold Store + empty `[maintenance].nodes` resolves targets directly from `orbit.toml`
    //    (without blind `local_short` injection), and subset `[maintenance].nodes` returns 400.
    let peer_seed = [0x83u8; 32];
    let peer_kp = Ed25519KeyPair::from_seed_unchecked(&peer_seed).unwrap();
    let peer_pk_hex = crate::orbit::tests::hex_bytes(peer_kp.public_key().as_ref());
    let peer_a_addr = crate::orbit::tests::spawn_mock_agent_with_hello(
        7,
        node_seed,
        controller_pk,
        "spark-a".into(),
        Some(crate::flare::NodeAgentInfo {
            cli_version: Some("0.7.11".into()),
            os: Some("linux".into()),
            arch: Some("aarch64".into()),
            instance_id: Some("inst-a".into()),
            self_update: true,
            roce_transport: true,
        }),
        4,
    );
    let peer_b_addr = crate::orbit::tests::spawn_mock_agent_with_hello(
        7,
        peer_seed,
        controller_pk,
        "spark-b".into(),
        Some(crate::flare::NodeAgentInfo {
            cli_version: Some("0.7.11".into()),
            os: Some("linux".into()),
            arch: Some("aarch64".into()),
            instance_id: Some("inst-b".into()),
            self_update: true,
            roce_transport: true,
        }),
        4,
    );
    let two_node_cfg = dir.join("orbit-two.toml");
    std::fs::write(
        &two_node_cfg,
        format!(
            "[[node]]\nname = \"spark-a\"\npublic_key = \"{node_pk_hex}\"\naddress = \"{peer_a_addr}\"\n\
             [[node]]\nname = \"spark-b\"\npublic_key = \"{peer_pk_hex}\"\naddress = \"{peer_b_addr}\"\n\
             [cluster.sparks]\nnodes = [\"spark-a\", \"spark-b\"]\n"
        ),
    )
    .unwrap();
    let wire_two = crate::orbit::OrbitWire {
        orbit_config: Some(two_node_cfg),
        controller_key: Some(key_path.clone()),
        cluster: Some("sparks".into()),
        protocol_version: Some(7),
    };
    assert_eq!(
        wire_two.cluster_node_names().unwrap(),
        vec!["spark-a".to_owned(), "spark-b".to_owned()]
    );

    // 3a. Empty `[maintenance].nodes` verifies both Orbit nodes (never injecting `local`).
    let ta_orbit_derived = TestApp::builder("flare-release-orbit-derived")
        .dir(dir.join("orbit-derived"))
        .flare(Flare {
            program: fake_flare_path(),
            cluster: Some("sparks".into()),
            environment: vec![],
            backend: crate::config::OrbitBackend::Wire,
            wire: Some(wire_two.clone()),
        })
        .with_config(|cfg| {
            cfg.maintenance.nodes.clear();
            cfg.flare_update.enabled = true;
            cfg.flare_update.channel = crate::flare_update::FlareUpdateChannel::Release;
            cfg.flare_update.target_version = Some("v0.7.11".into());
        })
        .build();
    let (vst2, ver2) = post_json(
        &ta_orbit_derived.router,
        "/api/flare-update/verify",
        &ta_orbit_derived.key,
        r#"{"channel":"release"}"#,
    )
    .await;
    assert_eq!(vst2, StatusCode::OK, "{ver2}");
    assert_eq!(ver2["parity"]["parity_ok"], true, "{ver2}");
    assert!(ver2["parity"]["nodes"]["spark-a"].is_object(), "{ver2}");
    assert!(ver2["parity"]["nodes"]["spark-b"].is_object(), "{ver2}");
    assert!(
        ver2["parity"]["nodes"].get(&local).is_none() || local == "spark-a" || local == "spark-b",
        "must not blindly inject local_short when OrbitWire is active: {ver2}"
    );

    // 3b. `[maintenance].nodes` restricting to a subset of `orbit.toml` is rejected with 400.
    let ta_subset = TestApp::builder("flare-release-subset")
        .dir(dir.join("subset"))
        .flare(Flare {
            program: fake_flare_path(),
            cluster: Some("sparks".into()),
            environment: vec![],
            backend: crate::config::OrbitBackend::Wire,
            wire: Some(wire_two.clone()),
        })
        .with_config(|cfg| {
            cfg.maintenance.nodes = vec!["spark-a".into()];
            cfg.flare_update.enabled = true;
            cfg.flare_update.channel = crate::flare_update::FlareUpdateChannel::Release;
        })
        .build();
    let (st_sub, sub_err) = post_json(
        &ta_subset.router,
        "/api/flare-update/start",
        &ta_subset.key,
        r#"{"channel":"release"}"#,
    )
    .await;
    assert_eq!(st_sub, StatusCode::BAD_REQUEST, "{sub_err}");
    assert!(
        sub_err["error"].as_str().unwrap_or("").contains("spark-b"),
        "{sub_err}"
    );

    // 3c. `[maintenance].nodes` listing a ghost node absent from `orbit.toml` fails closed (409).
    let ta_ghost = TestApp::builder("flare-release-ghost")
        .dir(dir.join("ghost"))
        .flare(Flare {
            program: fake_flare_path(),
            cluster: Some("sparks".into()),
            environment: vec![],
            backend: crate::config::OrbitBackend::Wire,
            wire: Some(wire_two),
        })
        .with_config(|cfg| {
            cfg.maintenance.nodes = vec!["spark-a".into(), "spark-b".into(), "spark-ghost".into()];
            cfg.flare_update.enabled = true;
            cfg.flare_update.channel = crate::flare_update::FlareUpdateChannel::Release;
        })
        .build();
    let (st_ghost, ghost_err) = post_json(
        &ta_ghost.router,
        "/api/flare-update/start",
        &ta_ghost.key,
        r#"{"channel":"release"}"#,
    )
    .await;
    assert_eq!(st_ghost, StatusCode::CONFLICT, "{ghost_err}");
    assert!(
        ghost_err["error"]
            .as_str()
            .unwrap_or("")
            .contains("spark-ghost"),
        "{ghost_err}"
    );

    // 4. Post-update restart retry (`collect_release_parity`):
    //    Connection 1 (precheck): 0.7.10 with self_update=true.
    //    Connection 2 (1st verify probe, agent still restarting): 0.7.10.
    //    Connection 3 (2nd verify probe, agent restarted): 0.7.11 -> succeeds & syncs Store!
    let mk_agent = |ver: &str, inst: &str| {
        Some(crate::flare::NodeAgentInfo {
            cli_version: Some(ver.to_owned()),
            os: Some("linux".into()),
            arch: Some("aarch64".into()),
            instance_id: Some(inst.to_owned()),
            self_update: true,
            roce_transport: true,
        })
    };
    let restart_addr = crate::orbit::tests::spawn_mock_agent_sequence(
        7,
        node_seed,
        controller_pk,
        "spark-r".into(),
        vec![
            crate::orbit::tests::MockAgentPhase {
                agent: mk_agent("0.7.10", "pre-inst"),
                max_frames: None,
            },
            crate::orbit::tests::MockAgentPhase {
                agent: mk_agent("0.7.10", "pre-inst"),
                max_frames: None,
            },
            crate::orbit::tests::MockAgentPhase {
                agent: mk_agent("0.7.11", "post-inst"),
                max_frames: None,
            },
            crate::orbit::tests::MockAgentPhase {
                agent: mk_agent("0.7.11", "post-inst"),
                max_frames: None,
            },
        ],
        false,
    );
    let restart_cfg = dir.join("orbit-restart.toml");
    std::fs::write(
        &restart_cfg,
        format!(
            "[[node]]\nname = \"spark-r\"\npublic_key = \"{node_pk_hex}\"\naddress = \"{restart_addr}\"\n\
             [cluster.sparks]\nnodes = [\"spark-r\"]\n"
        ),
    )
    .unwrap();
    let restart_store = Arc::new(crate::metrics::Store::new());
    let ta_restart = TestApp::builder("flare-release-restart")
        .dir(dir.join("restart"))
        .store(restart_store.clone())
        .flare(Flare {
            program: fake_flare_path(),
            cluster: Some("sparks".into()),
            environment: vec![],
            backend: crate::config::OrbitBackend::Wire,
            wire: Some(crate::orbit::OrbitWire {
                orbit_config: Some(restart_cfg),
                controller_key: Some(key_path),
                cluster: Some("sparks".into()),
                protocol_version: Some(7),
            }),
        })
        .with_config(|cfg| {
            cfg.maintenance.nodes.clear();
            cfg.flare_update.enabled = true;
            cfg.flare_update.channel = crate::flare_update::FlareUpdateChannel::Release;
        })
        .build();
    let (st_r, started_r) = post_json(
        &ta_restart.router,
        "/api/flare-update/start",
        &ta_restart.key,
        r#"{"channel":"release","target_version":"v0.7.11"}"#,
    )
    .await;
    assert_eq!(st_r, StatusCode::ACCEPTED, "{started_r}");
    let done_r = wait_for_json(
        &ta_restart.router,
        "/api/flare-update",
        Some(&ta_restart.key),
        |cur| cur["job"]["state"] == "succeeded" || cur["job"]["state"] == "failed",
    )
    .await["job"]
        .clone();
    assert_eq!(done_r["state"], "succeeded", "{done_r}");
    assert_eq!(done_r["parity_ok"], true, "{done_r}");
    assert_eq!(
        done_r["nodes"]["spark-r"]["parity"]["flare_version"],
        "0.7.11"
    );
    let synced_agents = restart_store.node_agents();
    let synced = synced_agents
        .get("spark-r")
        .and_then(|o| o.as_ref())
        .expect("post-verify Orbit HELLO must sync into Store");
    assert_eq!(synced.cli_version.as_deref(), Some("0.7.11"));
    assert_eq!(synced.instance_id.as_deref(), Some("post-inst"));

    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test(flavor = "multi_thread")]
async fn flare_update_release_probe_error_preserves_cached_agents_and_surfaces_probe_failure() {
    let dir = temp_test_dir("flare-release-probe-err");
    let local = crate::sys::hostname_short();
    let store = Arc::new(crate::metrics::Store::new());
    let cached_agent = crate::flare::NodeAgentInfo {
        cli_version: Some("0.7.11".into()),
        os: Some("linux".into()),
        arch: Some("aarch64".into()),
        instance_id: Some("cached-inst".into()),
        self_update: true,
        roce_transport: true,
    };
    store.sync_node_agents(&[(local.clone(), Some(cached_agent.clone()))]);

    // Valid `orbit.toml` + corrupt controller key -> `resolve_release_target_nodes` succeeds and
    // `OrbitWire::is_available()` is true, while `wire.probe_all_hellos()` returns `Err(...)`.
    let orbit_cfg = dir.join("orbit.toml");
    std::fs::write(
        &orbit_cfg,
        format!(
            "[[node]]\nname = \"{local}\"\npublic_key = \"{}\"\naddress = \"127.0.0.1:1\"\n\
             [cluster.sparks]\nnodes = [\"{local}\"]\n",
            "11".repeat(32)
        ),
    )
    .unwrap();
    let bad_key_path = dir.join("controller.key");
    std::fs::write(&bad_key_path, "not-a-valid-ed25519-key").unwrap();

    let ta = TestApp::builder("flare-release-probe-err")
        .dir(dir.clone())
        .store(store.clone())
        .flare(Flare {
            program: fake_flare_path(),
            cluster: Some("sparks".into()),
            environment: vec![("HOME".into(), dir.join("fake-home").display().to_string())],
            backend: crate::config::OrbitBackend::Wire,
            wire: Some(crate::orbit::OrbitWire {
                orbit_config: Some(orbit_cfg),
                controller_key: Some(bad_key_path),
                cluster: Some("sparks".into()),
                protocol_version: Some(7),
            }),
        })
        .with_config(|cfg| {
            cfg.maintenance.nodes = vec![local.clone()];
            cfg.flare_update.enabled = true;
            cfg.flare_update.channel = crate::flare_update::FlareUpdateChannel::Release;
        })
        .build();

    let (st, body) = post_json(
        &ta.router,
        "/api/flare-update/verify",
        &ta.key,
        r#"{"channel":"release"}"#,
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{body}");
    assert_eq!(body["parity"]["parity_ok"], false, "{body}");
    assert_eq!(
        body["parity"]["nodes"][&local]["agent_state"], "probe_error",
        "probe-level failure must not falsely mark peer unreachable: {body}"
    );
    let mismatches = body["parity"]["mismatches"].as_array().unwrap();
    assert!(
        mismatches.iter().any(|m| m
            .as_str()
            .unwrap_or("")
            .contains("Orbit HELLO probe failed")),
        "expected explicit probe failure mismatch: {mismatches:?}"
    );

    // Cached agent metadata MUST remain intact (never wiped on probe-level Err).
    assert_eq!(
        store.node_agents().get(&local),
        Some(&Some(cached_agent)),
        "probe-level error must preserve cached NodeAgentInfo"
    );

    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test(flavor = "multi_thread")]
async fn flare_update_release_writes_markers_on_controller_and_handles_failure_and_cancellation() {
    use std::os::unix::fs::PermissionsExt;

    let dir = temp_test_dir("flare-release-lifecycle");
    let local = crate::sys::hostname_short();
    let cluster_dir = dir.join("cluster");
    std::fs::create_dir_all(&cluster_dir).unwrap();
    std::fs::write(cluster_dir.join("version.txt"), "flare 0.7.10\n").unwrap();

    // Prepare isolated fake HOME with `~/.local/bin/flare` and a stale source-build marker.
    let fake_home = dir.join("home");
    let fake_bin_dir = fake_home.join(".local/bin");
    std::fs::create_dir_all(&fake_bin_dir).unwrap();
    let fake_flare_bin = fake_bin_dir.join("flare");
    std::fs::write(&fake_flare_bin, "#!/bin/sh\necho 'flare 0.7.11'\n").unwrap();
    std::fs::set_permissions(&fake_flare_bin, std::fs::Permissions::from_mode(0o755)).unwrap();
    let marker_path = fake_bin_dir.join(".chaldea-flare-built-sha");
    std::fs::write(
        &marker_path,
        "deadbee 0000000000000000000000000000000000000000000000000000000000000000\n",
    )
    .unwrap();

    let ready_agent = crate::flare::NodeAgentInfo {
        cli_version: Some("0.7.10".into()),
        os: Some("linux".into()),
        arch: Some("aarch64".into()),
        instance_id: Some("inst-1".into()),
        self_update: true,
        roce_transport: true,
    };

    // 1. Successful release update writes `release:0.7.11 <sha256>` on controller even when
    //    `app.flare.program` basename is `fake-flare` (not literally `flare`).
    let store_ok = Arc::new(crate::metrics::Store::new());
    store_ok.sync_node_agents(&[(local.clone(), Some(ready_agent.clone()))]);
    let ta_ok = TestApp::builder("flare-release-marker-ok")
        .dir(dir.join("ok"))
        .store(store_ok)
        .flare(Flare {
            program: fake_flare_path(),
            cluster: Some("sparks".into()),
            environment: vec![
                ("FAKE_FLARE_STATE".into(), cluster_dir.display().to_string()),
                ("FAKE_FLARE_NODES".into(), local.clone()),
                ("HOME".into(), fake_home.display().to_string()),
            ],
            backend: crate::config::OrbitBackend::Cli,
            wire: None,
        })
        .with_config(|cfg| {
            cfg.maintenance.nodes = vec![local.clone()];
            cfg.flare_update.enabled = true;
            cfg.flare_update.channel = crate::flare_update::FlareUpdateChannel::Release;
            cfg.flare_update.skip_ls_remote = true;
        })
        .build();
    let (st, _) = post_json(
        &ta_ok.router,
        "/api/flare-update/start",
        &ta_ok.key,
        r#"{"channel":"release","target_version":"v0.7.11"}"#,
    )
    .await;
    assert_eq!(st, StatusCode::ACCEPTED);
    let done = wait_for_json(
        &ta_ok.router,
        "/api/flare-update",
        Some(&ta_ok.key),
        |cur| cur["job"]["state"] == "succeeded" || cur["job"]["state"] == "failed",
    )
    .await["job"]
        .clone();
    assert_eq!(done["state"], "succeeded", "{done}");
    let written = std::fs::read_to_string(&marker_path).expect("release marker written");
    assert!(
        written.starts_with("release:0.7.11 "),
        "expected release:0.7.11 <sha256> marker, got: {written:?}"
    );

    // 2. `FAKE_FLARE_UPDATE_FAIL=1` transitions the release job cleanly to `failed`.
    let store_fail = Arc::new(crate::metrics::Store::new());
    store_fail.sync_node_agents(&[(local.clone(), Some(ready_agent.clone()))]);
    let ta_fail = TestApp::builder("flare-release-fail")
        .dir(dir.join("fail"))
        .store(store_fail)
        .flare(Flare {
            program: fake_flare_path(),
            cluster: Some("sparks".into()),
            environment: vec![
                ("FAKE_FLARE_STATE".into(), cluster_dir.display().to_string()),
                ("FAKE_FLARE_NODES".into(), local.clone()),
                ("FAKE_FLARE_UPDATE_FAIL".into(), "1".into()),
                ("HOME".into(), fake_home.display().to_string()),
            ],
            backend: crate::config::OrbitBackend::Cli,
            wire: None,
        })
        .with_config(|cfg| {
            cfg.maintenance.nodes = vec![local.clone()];
            cfg.flare_update.enabled = true;
            cfg.flare_update.channel = crate::flare_update::FlareUpdateChannel::Release;
            cfg.flare_update.skip_ls_remote = true;
        })
        .build();
    let (st_f, _) = post_json(
        &ta_fail.router,
        "/api/flare-update/start",
        &ta_fail.key,
        r#"{"channel":"release","target_version":"v0.7.11"}"#,
    )
    .await;
    assert_eq!(st_f, StatusCode::ACCEPTED);
    let failed_job = wait_for_json(
        &ta_fail.router,
        "/api/flare-update",
        Some(&ta_fail.key),
        |cur| cur["job"]["state"] == "succeeded" || cur["job"]["state"] == "failed",
    )
    .await["job"]
        .clone();
    assert_eq!(failed_job["state"], "failed", "{failed_job}");
    assert_eq!(failed_job["any_failed"], true, "{failed_job}");
    assert!(
        failed_job["error"].as_str().is_some_and(|e| !e.is_empty()),
        "{failed_job}"
    );

    // 3. Cancellation while `flare orbit update` is running terminates the subprocess cleanly
    //    and transitions the job to `cancelled`.
    let slow_flare = dir.join("slow-flare");
    std::fs::write(
        &slow_flare,
        "#!/bin/sh\necho 'starting orbit update'\nsleep 30\n",
    )
    .unwrap();
    std::fs::set_permissions(&slow_flare, std::fs::Permissions::from_mode(0o755)).unwrap();

    let store_cancel = Arc::new(crate::metrics::Store::new());
    store_cancel.sync_node_agents(&[(local.clone(), Some(ready_agent))]);
    let ta_cancel = TestApp::builder("flare-release-cancel")
        .dir(dir.join("cancel"))
        .store(store_cancel)
        .flare(Flare {
            program: slow_flare,
            cluster: Some("sparks".into()),
            environment: vec![("HOME".into(), fake_home.display().to_string())],
            backend: crate::config::OrbitBackend::Cli,
            wire: None,
        })
        .with_config(|cfg| {
            cfg.maintenance.nodes = vec![local.clone()];
            cfg.flare_update.enabled = true;
            cfg.flare_update.channel = crate::flare_update::FlareUpdateChannel::Release;
            cfg.flare_update.skip_ls_remote = true;
        })
        .build();
    let (st_c, _) = post_json(
        &ta_cancel.router,
        "/api/flare-update/start",
        &ta_cancel.key,
        r#"{"channel":"release","target_version":"v0.7.11"}"#,
    )
    .await;
    assert_eq!(st_c, StatusCode::ACCEPTED);
    // Wait until the release job enters `installing`, then cancel it.
    let _ = wait_for_json(
        &ta_cancel.router,
        "/api/flare-update",
        Some(&ta_cancel.key),
        |cur| cur["job"]["state"] == "installing",
    )
    .await;
    let (cancel_st, cancel_body) = post_json(
        &ta_cancel.router,
        "/api/flare-update/cancel",
        &ta_cancel.key,
        "{}",
    )
    .await;
    assert_eq!(cancel_st, StatusCode::ACCEPTED, "{cancel_body}");
    let cancelled_job = wait_for_json(
        &ta_cancel.router,
        "/api/flare-update",
        Some(&ta_cancel.key),
        |cur| cur["job"]["state"] == "cancelled" || cur["job"]["state"] == "failed",
    )
    .await["job"]
        .clone();
    assert_eq!(cancelled_job["state"], "cancelled", "{cancelled_job}");
    assert!(
        ta_cancel.app.fleet_lease.current().is_none(),
        "cancelled release update must release FleetLease"
    );

    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test(flavor = "multi_thread")]
async fn flare_update_release_records_markers_on_both_controller_and_peer_via_helper() {
    use std::os::unix::fs::PermissionsExt;

    let dir = temp_test_dir("flare-release-peer-markers");
    let local = crate::sys::hostname_short();
    let cluster_dir = dir.join("cluster");
    std::fs::create_dir_all(&cluster_dir).unwrap();
    std::fs::write(cluster_dir.join("version.txt"), "flare 0.7.10\n").unwrap();

    // Create a mock helper that logs every invocation (used via `helper_cmd` on controller;
    // peer SSH command shape is also verified directly via `build_remote_mark_release_cmdline`).
    let log_file = dir.join("helper-invocations.log");
    let mock_helper = dir.join("mock-helper.sh");
    std::fs::write(
        &mock_helper,
        format!(
            "#!/bin/sh\necho \"$*\" >> \"{}\"\nif [ \"$1\" = \"verify\" ]; then\n  echo 'CHALDEA_VERIFY_CORE_SHA=a1b2c3d'\n  echo 'CHALDEA_VERIFY_BUILT_CORE_SHA=release:0.7.11'\n  echo 'CHALDEA_VERIFY_FLARE_VERSION=flare 0.7.11'\n  echo 'CHALDEA_VERIFY_AGENT_STATE=active'\nfi\nexit 0\n",
            log_file.display()
        ),
    )
    .unwrap();
    std::fs::set_permissions(&mock_helper, std::fs::Permissions::from_mode(0o755)).unwrap();

    let store = Arc::new(crate::metrics::Store::new());
    let ready_agent = crate::flare::NodeAgentInfo {
        cli_version: Some("0.7.10".into()),
        os: Some("linux".into()),
        arch: Some("aarch64".into()),
        instance_id: Some("inst-ctrl".into()),
        self_update: true,
        roce_transport: true,
    };
    store.sync_node_agents(&[(local.clone(), Some(ready_agent))]);

    let ta = TestApp::builder("flare-release-helper-mark")
        .dir(dir.clone())
        .store(store)
        .flare(Flare {
            program: fake_flare_path(),
            cluster: Some("sparks".into()),
            environment: vec![
                ("FAKE_FLARE_STATE".into(), cluster_dir.display().to_string()),
                ("FAKE_FLARE_NODES".into(), local.clone()),
                ("HOME".into(), dir.join("fake-home").display().to_string()),
            ],
            backend: crate::config::OrbitBackend::Cli,
            wire: None,
        })
        .with_config(|cfg| {
            cfg.maintenance.nodes = vec![local.clone()];
            cfg.flare_update.enabled = true;
            cfg.flare_update.channel = crate::flare_update::FlareUpdateChannel::Release;
            cfg.flare_update.build_selene = false;
            cfg.flare_update.update_recipes = false;
            cfg.flare_update.update_diffusion_recipes = false;
            cfg.flare_update.helper_cmd = vec![mock_helper.display().to_string()];
            cfg.flare_update.skip_ls_remote = true;
        })
        .build();

    let (st, _) = post_json(
        &ta.router,
        "/api/flare-update/start",
        &ta.key,
        r#"{"channel":"release","target_version":"v0.7.11"}"#,
    )
    .await;
    assert_eq!(st, StatusCode::ACCEPTED);
    let done = wait_for_json(&ta.router, "/api/flare-update", Some(&ta.key), |cur| {
        cur["job"]["state"] == "succeeded" || cur["job"]["state"] == "failed"
    })
    .await["job"]
        .clone();
    assert_eq!(done["state"], "succeeded", "{done}");

    let invocations = std::fs::read_to_string(&log_file).unwrap();
    assert!(
        invocations.contains("mark-release --version 0.7.11"),
        "expected mark-release --version 0.7.11 invocation, got:\n{invocations}"
    );

    // Subsequent source-mode verify sees `built_core_sha = release:0.7.11` and passes with zero
    // false `binary-modified` mismatches.
    let (vst, vbody) = post_json(
        &ta.router,
        "/api/flare-update/verify",
        &ta.key,
        r#"{"channel":"source","check_remote":false}"#,
    )
    .await;
    assert_eq!(vst, StatusCode::OK, "{vbody}");
    assert_eq!(vbody["parity"]["parity_ok"], true, "{vbody}");
    assert_eq!(
        vbody["parity"]["nodes"][&local]["built_core_sha"],
        "release:0.7.11"
    );

    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test(flavor = "multi_thread")]
async fn flare_update_release_precheck_always_probes_wire_and_refreshes_stale_cli_cache() {
    use ring::signature::{Ed25519KeyPair, KeyPair};

    let dir = temp_test_dir("flare-release-fresh-precheck");
    let local = crate::sys::hostname_short();
    let controller_seed = [0x91u8; 32];
    let controller_kp = Ed25519KeyPair::from_seed_unchecked(&controller_seed).unwrap();
    let controller_pk: [u8; 32] = controller_kp.public_key().as_ref().try_into().unwrap();
    let node_seed = [0x92u8; 32];
    let node_kp = Ed25519KeyPair::from_seed_unchecked(&node_seed).unwrap();
    let node_pk_hex = crate::orbit::tests::hex_bytes(node_kp.public_key().as_ref());
    let key_path = dir.join("controller.key");
    std::fs::write(&key_path, crate::orbit::tests::hex_bytes(&controller_seed)).unwrap();

    let ready_agent = crate::flare::NodeAgentInfo {
        cli_version: Some("0.7.11".into()),
        os: Some("linux".into()),
        arch: Some("aarch64".into()),
        instance_id: Some("cached-ready".into()),
        self_update: true,
        roce_transport: true,
    };

    // 1. OrbitWire mode: a cached `self_update=true` in Store MUST NOT bypass a fresh HELLO probe
    //    when the live agent was downgraded to `self_update=false`.
    let downgraded_addr = crate::orbit::tests::spawn_mock_agent_with_hello(
        7,
        node_seed,
        controller_pk,
        local.clone(),
        None,
        4,
    );
    let orbit_downgraded = dir.join("orbit-downgraded.toml");
    std::fs::write(
        &orbit_downgraded,
        format!(
            "[[node]]\nname = \"{local}\"\npublic_key = \"{node_pk_hex}\"\naddress = \"{downgraded_addr}\"\n\
             [cluster.sparks]\nnodes = [\"{local}\"]\n"
        ),
    )
    .unwrap();
    let wire_store = Arc::new(crate::metrics::Store::new());
    wire_store.sync_node_agents(&[(local.clone(), Some(ready_agent.clone()))]);
    let ta_wire = TestApp::builder("flare-release-wire-downgraded")
        .dir(dir.join("wire-downgraded"))
        .store(wire_store.clone())
        .flare(Flare {
            program: fake_flare_path(),
            cluster: Some("sparks".into()),
            environment: vec![],
            backend: crate::config::OrbitBackend::Wire,
            wire: Some(crate::orbit::OrbitWire {
                orbit_config: Some(orbit_downgraded),
                controller_key: Some(key_path.clone()),
                cluster: Some("sparks".into()),
                protocol_version: Some(7),
            }),
        })
        .with_config(|cfg| {
            cfg.maintenance.nodes = vec![local.clone()];
            cfg.flare_update.enabled = true;
            cfg.flare_update.channel = crate::flare_update::FlareUpdateChannel::Release;
        })
        .build();
    let (st_down, err_down) = post_json(
        &ta_wire.router,
        "/api/flare-update/start",
        &ta_wire.key,
        r#"{"channel":"release"}"#,
    )
    .await;
    assert_eq!(st_down, StatusCode::CONFLICT, "{err_down}");
    assert!(
        err_down["error"]
            .as_str()
            .unwrap_or("")
            .contains("self_update=false"),
        "cached self_update=true must not bypass fresh wire probe: {err_down}"
    );

    // 2. OrbitWire mode: cached `self_update=true` MUST NOT bypass a fresh probe when agent is
    //    unreachable.
    let dead_listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let dead_addr = dead_listener.local_addr().unwrap();
    drop(dead_listener);
    let orbit_dead = dir.join("orbit-dead.toml");
    std::fs::write(
        &orbit_dead,
        format!(
            "[[node]]\nname = \"{local}\"\npublic_key = \"{node_pk_hex}\"\naddress = \"{dead_addr}\"\n\
             [cluster.sparks]\nnodes = [\"{local}\"]\n"
        ),
    )
    .unwrap();
    let dead_store = Arc::new(crate::metrics::Store::new());
    dead_store.sync_node_agents(&[(local.clone(), Some(ready_agent.clone()))]);
    let ta_dead = TestApp::builder("flare-release-wire-dead")
        .dir(dir.join("wire-dead"))
        .store(dead_store)
        .flare(Flare {
            program: fake_flare_path(),
            cluster: Some("sparks".into()),
            environment: vec![],
            backend: crate::config::OrbitBackend::Wire,
            wire: Some(crate::orbit::OrbitWire {
                orbit_config: Some(orbit_dead),
                controller_key: Some(key_path),
                cluster: Some("sparks".into()),
                protocol_version: Some(7),
            }),
        })
        .with_config(|cfg| {
            cfg.maintenance.nodes = vec![local.clone()];
            cfg.flare_update.enabled = true;
            cfg.flare_update.channel = crate::flare_update::FlareUpdateChannel::Release;
        })
        .build();
    let (st_dead, err_dead) = post_json(
        &ta_dead.router,
        "/api/flare-update/start",
        &ta_dead.key,
        r#"{"channel":"release"}"#,
    )
    .await;
    assert_eq!(st_dead, StatusCode::CONFLICT, "{err_dead}");
    assert!(
        err_dead["error"]
            .as_str()
            .unwrap_or("")
            .contains("unreachable"),
        "cached self_update=true must not bypass unreachable wire probe: {err_dead}"
    );

    // 3. CLI-only mode: a stale Store entry older than RELEASE_PRECHECK_CACHE_MAX_AGE triggers a
    //    fresh `flare orbit ls` check and fails closed when agent metadata is unavailable.
    if let Some(stale_ts) = std::time::Instant::now().checked_sub(Duration::from_secs(120)) {
        let cluster_dir = dir.join("cluster");
        std::fs::create_dir_all(&cluster_dir).unwrap();
        let stale_store = Arc::new(crate::metrics::Store::new());
        stale_store.sync_node_agents(&[(local.clone(), Some(ready_agent))]);
        stale_store.set_node_agent_observed_at(&local, stale_ts);
        let ta_stale = TestApp::builder("flare-release-cli-stale")
            .dir(dir.join("cli-stale"))
            .store(stale_store)
            .flare(Flare {
                program: fake_flare_path(),
                cluster: Some("sparks".into()),
                environment: vec![
                    ("FAKE_FLARE_STATE".into(), cluster_dir.display().to_string()),
                    ("FAKE_FLARE_NODES".into(), local.clone()),
                ],
                backend: crate::config::OrbitBackend::Cli,
                wire: None,
            })
            .with_config(|cfg| {
                cfg.maintenance.nodes = vec![local.clone()];
                cfg.flare_update.enabled = true;
                cfg.flare_update.channel = crate::flare_update::FlareUpdateChannel::Release;
            })
            .build();
        let (st_stale, err_stale) = post_json(
            &ta_stale.router,
            "/api/flare-update/start",
            &ta_stale.key,
            r#"{"channel":"release"}"#,
        )
        .await;
        assert_eq!(st_stale, StatusCode::CONFLICT, "{err_stale}");
        assert!(
            err_stale["error"]
                .as_str()
                .unwrap_or("")
                .contains("cannot verify self_update"),
            "stale CLI-mode node_agents must refresh via ls and fail closed: {err_stale}"
        );
    }

    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test(flavor = "multi_thread")]
async fn flare_update_release_skips_marker_on_parity_failure_and_surfaces_marker_and_helper_errors()
{
    use std::os::unix::fs::PermissionsExt;

    let dir = temp_test_dir("flare-release-marker-and-helper-errors");
    let local = crate::sys::hostname_short();
    let ready_agent = crate::flare::NodeAgentInfo {
        cli_version: Some("0.7.10".into()),
        os: Some("linux".into()),
        arch: Some("aarch64".into()),
        instance_id: Some("inst-1".into()),
        self_update: true,
        roce_transport: true,
    };

    // 1. Parity failure (flare stays on 0.7.10 despite requesting v0.7.11):
    //    MUST NOT overwrite or unlink the existing `.chaldea-flare-built-sha` marker!
    let fake_home_fail = dir.join("home-fail");
    let fake_bin_fail = fake_home_fail.join(".local/bin");
    std::fs::create_dir_all(&fake_bin_fail).unwrap();
    let flare_bin_fail = fake_bin_fail.join("flare");
    std::fs::write(&flare_bin_fail, "#!/bin/sh\necho 'flare 0.7.10'\n").unwrap();
    std::fs::set_permissions(&flare_bin_fail, std::fs::Permissions::from_mode(0o755)).unwrap();
    let prior_marker = "deadbee 0000000000000000000000000000000000000000000000000000000000000000\n";
    let marker_fail_path = fake_bin_fail.join(".chaldea-flare-built-sha");
    std::fs::write(&marker_fail_path, prior_marker).unwrap();

    // Custom flare script whose `orbit update` exits 0 without updating version from 0.7.10.
    let noop_flare = dir.join("noop-flare");
    std::fs::write(
        &noop_flare,
        format!(
            "#!/bin/sh\n\
             if [ \"$1\" = \"--version\" ]; then echo 'flare 0.7.10'; exit 0; fi\n\
             if [ \"$1\" = \"orbit\" ] && [ \"$2\" = \"update\" ]; then echo 'noop update'; exit 0; fi\n\
             if [ \"$1\" = \"orbit\" ] && [ \"$2\" = \"ls\" ]; then\n\
               echo '{{\"cluster\":\"sparks\",\"saved\":[],\"nodes\":[{{\"name\":\"{local}\",\"reachable\":true,\"groups\":[]}}]}}'; exit 0;\n\
             fi\n\
             exit 0\n"
        ),
    )
    .unwrap();
    std::fs::set_permissions(&noop_flare, std::fs::Permissions::from_mode(0o755)).unwrap();

    let store_mismatch = Arc::new(crate::metrics::Store::new());
    store_mismatch.sync_node_agents(&[(local.clone(), Some(ready_agent.clone()))]);
    let ta_mismatch = TestApp::builder("flare-release-parity-mismatch")
        .dir(dir.join("mismatch"))
        .store(store_mismatch)
        .flare(Flare {
            program: noop_flare,
            cluster: Some("sparks".into()),
            environment: vec![("HOME".into(), fake_home_fail.display().to_string())],
            backend: crate::config::OrbitBackend::Cli,
            wire: None,
        })
        .with_config(|cfg| {
            cfg.maintenance.nodes = vec![local.clone()];
            cfg.flare_update.enabled = true;
            cfg.flare_update.channel = crate::flare_update::FlareUpdateChannel::Release;
            cfg.flare_update.skip_ls_remote = true;
        })
        .build();
    ta_mismatch.app.flare_update.set_restart_retry_window(
        Duration::from_millis(250),
        Duration::from_millis(50),
        Duration::from_millis(100),
    );
    let (st_m, _) = post_json(
        &ta_mismatch.router,
        "/api/flare-update/start",
        &ta_mismatch.key,
        r#"{"channel":"release","target_version":"v0.7.11"}"#,
    )
    .await;
    assert_eq!(st_m, StatusCode::ACCEPTED);
    let done_m = wait_for_json(
        &ta_mismatch.router,
        "/api/flare-update",
        Some(&ta_mismatch.key),
        |cur| cur["job"]["state"] == "succeeded" || cur["job"]["state"] == "failed",
    )
    .await["job"]
        .clone();
    assert_eq!(done_m["state"], "failed", "{done_m}");
    assert_eq!(done_m["parity_ok"], false, "{done_m}");
    let marker_after =
        std::fs::read_to_string(&marker_fail_path).expect("prior marker must remain untouched");
    assert_eq!(
        marker_after, prior_marker,
        "failed parity node must not have its marker overwritten or removed"
    );

    // 2. Marker write failure on a verified node is surfaced in job logs and job warning instead
    //    of silently swallowed.
    let cluster_dir = dir.join("cluster");
    std::fs::create_dir_all(&cluster_dir).unwrap();
    std::fs::write(cluster_dir.join("version.txt"), "flare 0.7.10\n").unwrap();
    let failing_mark_helper = dir.join("fail-mark-helper.sh");
    std::fs::write(
        &failing_mark_helper,
        "#!/bin/sh\n\
         if [ \"$1\" = \"verify\" ]; then\n\
           echo 'CHALDEA_VERIFY_FLARE_VERSION=flare 0.7.11'\n\
           echo 'CHALDEA_VERIFY_AGENT_STATE=active'\n\
           exit 0\n\
         fi\n\
         if [ \"$1\" = \"mark-release\" ]; then\n\
           echo 'disk full writing release marker' >&2\n\
           exit 1\n\
         fi\n\
         exit 0\n",
    )
    .unwrap();
    std::fs::set_permissions(&failing_mark_helper, std::fs::Permissions::from_mode(0o755)).unwrap();
    let store_mark_err = Arc::new(crate::metrics::Store::new());
    store_mark_err.sync_node_agents(&[(local.clone(), Some(ready_agent))]);
    let ta_mark_err = TestApp::builder("flare-release-mark-err")
        .dir(dir.join("mark-err"))
        .store(store_mark_err)
        .flare(Flare {
            program: fake_flare_path(),
            cluster: Some("sparks".into()),
            environment: vec![
                ("FAKE_FLARE_STATE".into(), cluster_dir.display().to_string()),
                ("FAKE_FLARE_NODES".into(), local.clone()),
                ("HOME".into(), dir.join("empty-home").display().to_string()),
            ],
            backend: crate::config::OrbitBackend::Cli,
            wire: None,
        })
        .with_config(|cfg| {
            cfg.maintenance.nodes = vec![local.clone()];
            cfg.flare_update.enabled = true;
            cfg.flare_update.channel = crate::flare_update::FlareUpdateChannel::Release;
            cfg.flare_update.helper_cmd = vec![failing_mark_helper.display().to_string()];
            cfg.flare_update.skip_ls_remote = true;
        })
        .build();
    let (st_me, _) = post_json(
        &ta_mark_err.router,
        "/api/flare-update/start",
        &ta_mark_err.key,
        r#"{"channel":"release","target_version":"v0.7.11"}"#,
    )
    .await;
    assert_eq!(st_me, StatusCode::ACCEPTED);
    let done_me = wait_for_json(
        &ta_mark_err.router,
        "/api/flare-update",
        Some(&ta_mark_err.key),
        |cur| cur["job"]["state"] == "succeeded" || cur["job"]["state"] == "failed",
    )
    .await["job"]
        .clone();
    assert_eq!(done_me["state"], "succeeded", "{done_me}");
    assert_eq!(done_me["parity_ok"], true, "{done_me}");
    let node_logs = done_me["nodes"][&local]["log"].as_array().unwrap();
    assert!(
        node_logs.iter().any(|l| {
            l.as_str()
                .unwrap_or("")
                .contains("failed to persist release marker")
        }),
        "marker write failure must be logged in job node log: {node_logs:?}"
    );
    assert!(
        done_me["error"]
            .as_str()
            .unwrap_or("")
            .contains("failed to persist release marker"),
        "marker write failure must be surfaced on job warning: {done_me}"
    );

    // 3. Helper verify transport/runtime error is surfaced as `probe_error` instead of masked by
    //    fallback, whereas exit 127 (missing helper) falls back cleanly.
    let err_verify_helper = dir.join("err-verify-helper.sh");
    std::fs::write(
        &err_verify_helper,
        "#!/bin/sh\necho 'ssh transport reset by peer' >&2\nexit 255\n",
    )
    .unwrap();
    std::fs::set_permissions(&err_verify_helper, std::fs::Permissions::from_mode(0o755)).unwrap();
    let ta_helper_err = TestApp::builder("flare-release-helper-err")
        .dir(dir.join("helper-err"))
        .flare(Flare {
            program: fake_flare_path(),
            cluster: Some("sparks".into()),
            environment: vec![
                ("FAKE_FLARE_STATE".into(), cluster_dir.display().to_string()),
                ("FAKE_FLARE_NODES".into(), local.clone()),
            ],
            backend: crate::config::OrbitBackend::Cli,
            wire: None,
        })
        .with_config(|cfg| {
            cfg.maintenance.nodes = vec![local.clone()];
            cfg.flare_update.enabled = true;
            cfg.flare_update.channel = crate::flare_update::FlareUpdateChannel::Release;
            cfg.flare_update.helper_cmd = vec![err_verify_helper.display().to_string()];
        })
        .build();
    let (vst_e, vbody_e) = post_json(
        &ta_helper_err.router,
        "/api/flare-update/verify",
        &ta_helper_err.key,
        r#"{"channel":"release"}"#,
    )
    .await;
    assert_eq!(vst_e, StatusCode::OK, "{vbody_e}");
    assert_eq!(vbody_e["parity"]["parity_ok"], false, "{vbody_e}");
    assert_eq!(
        vbody_e["parity"]["nodes"][&local]["agent_state"], "probe_error",
        "{vbody_e}"
    );
    let mismatches_e = vbody_e["parity"]["mismatches"].as_array().unwrap();
    assert!(
        mismatches_e.iter().any(|m| {
            m.as_str()
                .unwrap_or("")
                .contains("ssh transport reset by peer")
        }),
        "helper transport failure must be surfaced in mismatches: {mismatches_e:?}"
    );

    // Missing helper (exit 127) falls back cleanly to `probe_node_flare_version_fallback`.
    let missing_helper = dir.join("missing-helper.sh");
    std::fs::write(
        &missing_helper,
        "#!/bin/sh\necho 'chaldea-flare-update: command not found' >&2\nexit 127\n",
    )
    .unwrap();
    std::fs::set_permissions(&missing_helper, std::fs::Permissions::from_mode(0o755)).unwrap();
    let ta_missing_helper = TestApp::builder("flare-release-missing-helper")
        .dir(dir.join("missing-helper"))
        .flare(Flare {
            program: fake_flare_path(),
            cluster: Some("sparks".into()),
            environment: vec![
                ("FAKE_FLARE_STATE".into(), cluster_dir.display().to_string()),
                ("FAKE_FLARE_NODES".into(), local.clone()),
            ],
            backend: crate::config::OrbitBackend::Cli,
            wire: None,
        })
        .with_config(|cfg| {
            cfg.maintenance.nodes = vec![local.clone()];
            cfg.flare_update.enabled = true;
            cfg.flare_update.channel = crate::flare_update::FlareUpdateChannel::Release;
            cfg.flare_update.helper_cmd = vec![missing_helper.display().to_string()];
        })
        .build();
    let (vst_m, vbody_m) = post_json(
        &ta_missing_helper.router,
        "/api/flare-update/verify",
        &ta_missing_helper.key,
        r#"{"channel":"release"}"#,
    )
    .await;
    assert_eq!(vst_m, StatusCode::OK, "{vbody_m}");
    assert_eq!(vbody_m["parity"]["parity_ok"], true, "{vbody_m}");
    assert_eq!(
        vbody_m["parity"]["nodes"][&local]["flare_version"],
        "flare 0.7.11"
    );
    assert_eq!(vbody_m["parity"]["nodes"][&local]["agent_state"], "active");

    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test(flavor = "multi_thread")]
async fn flare_update_release_unpinned_drift_preserves_prior_source_markers() {
    use ring::signature::{Ed25519KeyPair, KeyPair};
    use std::os::unix::fs::PermissionsExt;

    let dir = temp_test_dir("flare-release-unpinned-drift");
    let local = crate::sys::hostname_short();
    let controller_seed = [0x95u8; 32];
    let controller_kp = Ed25519KeyPair::from_seed_unchecked(&controller_seed).unwrap();
    let controller_pk: [u8; 32] = controller_kp.public_key().as_ref().try_into().unwrap();
    let key_path = dir.join("controller.key");
    std::fs::write(&key_path, crate::orbit::tests::hex_bytes(&controller_seed)).unwrap();

    let node_a_seed = [0x96u8; 32];
    let node_a_kp = Ed25519KeyPair::from_seed_unchecked(&node_a_seed).unwrap();
    let node_a_pk_hex = crate::orbit::tests::hex_bytes(node_a_kp.public_key().as_ref());
    let node_b_seed = [0x97u8; 32];
    let node_b_kp = Ed25519KeyPair::from_seed_unchecked(&node_b_seed).unwrap();
    let node_b_pk_hex = crate::orbit::tests::hex_bytes(node_b_kp.public_key().as_ref());

    let noop_flare = dir.join("noop-flare");
    std::fs::write(
        &noop_flare,
        "#!/bin/sh\n\
         if [ \"$1\" = \"--version\" ]; then echo 'flare 0.7.11'; exit 0; fi\n\
         if [ \"$1\" = \"orbit\" ] && [ \"$2\" = \"update\" ]; then echo 'partial cluster update'; exit 0; fi\n\
         exit 0\n",
    )
    .unwrap();
    std::fs::set_permissions(&noop_flare, std::fs::Permissions::from_mode(0o755)).unwrap();

    let prior_marker = "deadbee 0000000000000000000000000000000000000000000000000000000000000000\n";

    // Test both orientations of a 2-node unpinned (`target_version: None`) drift where one node
    // upgrades to 0.7.11 and the other stays on 0.7.10:
    //  - `ctrl_upgraded`: controller reports 0.7.11, lagging peer (`spark-1`) stays on 0.7.10
    //  - `ctrl_lagging`: upgraded peer (`spark-0`) reports 0.7.11, lagging controller stays on 0.7.10
    // In both cases `parity_ok` MUST be `false` and prior source markers MUST stay untouched
    // (neither overwritten on the controller nor attempted on the peer).
    let peer_for_upgraded_ctrl = if local == "spark-1" {
        "spark-2"
    } else {
        "spark-1"
    };
    let peer_for_lagging_ctrl = if local == "spark-0" {
        "spark-2"
    } else {
        "spark-0"
    };
    let cases = [
        (
            "ctrl-upgraded",
            local.as_str(),
            "0.7.11",
            peer_for_upgraded_ctrl,
            "0.7.10",
        ),
        (
            "ctrl-lagging",
            peer_for_lagging_ctrl,
            "0.7.11",
            local.as_str(),
            "0.7.10",
        ),
    ];

    for (label, node_0, ver_0, node_1, ver_1) in cases {
        let fake_home = dir.join(format!("home-{label}"));
        let fake_bin = fake_home.join(".local/bin");
        std::fs::create_dir_all(&fake_bin).unwrap();
        let flare_bin = fake_bin.join("flare");
        std::fs::write(&flare_bin, "#!/bin/sh\necho 'flare 0.7.10'\n").unwrap();
        std::fs::set_permissions(&flare_bin, std::fs::Permissions::from_mode(0o755)).unwrap();
        let marker_path = fake_bin.join(".chaldea-flare-built-sha");
        std::fs::write(&marker_path, prior_marker).unwrap();

        let addr_0 = crate::orbit::tests::spawn_mock_agent_with_hello(
            7,
            node_a_seed,
            controller_pk,
            node_0.to_owned(),
            Some(crate::flare::NodeAgentInfo {
                cli_version: Some(ver_0.to_owned()),
                os: Some("linux".into()),
                arch: Some("aarch64".into()),
                instance_id: Some(format!("inst-{label}-0")),
                self_update: true,
                roce_transport: true,
            }),
            6,
        );
        let addr_1 = crate::orbit::tests::spawn_mock_agent_with_hello(
            7,
            node_b_seed,
            controller_pk,
            node_1.to_owned(),
            Some(crate::flare::NodeAgentInfo {
                cli_version: Some(ver_1.to_owned()),
                os: Some("linux".into()),
                arch: Some("aarch64".into()),
                instance_id: Some(format!("inst-{label}-1")),
                self_update: true,
                roce_transport: true,
            }),
            6,
        );

        let orbit_cfg = dir.join(format!("orbit-{label}.toml"));
        std::fs::write(
            &orbit_cfg,
            format!(
                "[[node]]\nname = \"{node_0}\"\npublic_key = \"{node_a_pk_hex}\"\naddress = \"{addr_0}\"\n\
                 [[node]]\nname = \"{node_1}\"\npublic_key = \"{node_b_pk_hex}\"\naddress = \"{addr_1}\"\n\
                 [cluster.sparks]\nnodes = [\"{node_0}\", \"{node_1}\"]\n"
            ),
        )
        .unwrap();

        let ta = TestApp::builder(&format!("flare-release-drift-{label}"))
            .dir(dir.join(format!("app-{label}")))
            .flare(Flare {
                program: noop_flare.clone(),
                cluster: Some("sparks".into()),
                environment: vec![("HOME".into(), fake_home.display().to_string())],
                backend: crate::config::OrbitBackend::Wire,
                wire: Some(crate::orbit::OrbitWire {
                    orbit_config: Some(orbit_cfg),
                    controller_key: Some(key_path.clone()),
                    cluster: Some("sparks".into()),
                    protocol_version: Some(7),
                }),
            })
            .with_config(|cfg| {
                cfg.maintenance.nodes.clear();
                cfg.flare_update.enabled = true;
                cfg.flare_update.channel = crate::flare_update::FlareUpdateChannel::Release;
                cfg.flare_update.target_version = None;
                cfg.flare_update.skip_ls_remote = true;
            })
            .build();
        ta.app.flare_update.set_restart_retry_window(
            Duration::from_millis(250),
            Duration::from_millis(50),
            Duration::from_millis(100),
        );

        let (st, body) = post_json(
            &ta.router,
            "/api/flare-update/start",
            &ta.key,
            r#"{"channel":"release"}"#,
        )
        .await;
        assert_eq!(st, StatusCode::ACCEPTED, "{label}: {body}");
        let done = wait_for_json(&ta.router, "/api/flare-update", Some(&ta.key), |cur| {
            cur["job"]["state"] == "succeeded" || cur["job"]["state"] == "failed"
        })
        .await["job"]
            .clone();

        assert_eq!(done["state"], "failed", "{label}: {done}");
        assert_eq!(done["parity_ok"], false, "{label}: {done}");
        let mismatches = done["parity_mismatches"].as_array().unwrap();
        assert!(
            mismatches
                .iter()
                .any(|m| m.as_str().unwrap_or("").contains("mismatch")),
            "{label}: expected fleet version mismatch, got {mismatches:?}"
        );
        assert_eq!(
            std::fs::read_to_string(&marker_path).unwrap(),
            prior_marker,
            "{label}: prior source marker must remain untouched on unpinned fleet drift"
        );
        assert!(
            !done["error"]
                .as_str()
                .unwrap_or("")
                .contains("failed to persist release marker"),
            "{label}: no marker write should be attempted during unpinned fleet drift: {done}"
        );
    }

    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test(flavor = "multi_thread")]
async fn flare_update_release_verify_enforces_full_cluster_and_target_version_override() {
    use ring::signature::{Ed25519KeyPair, KeyPair};

    let dir = temp_test_dir("flare-release-verify-full-cluster");
    let controller_seed = [0xa1u8; 32];
    let controller_kp = Ed25519KeyPair::from_seed_unchecked(&controller_seed).unwrap();
    let controller_pk: [u8; 32] = controller_kp.public_key().as_ref().try_into().unwrap();
    let key_path = dir.join("controller.key");
    std::fs::write(&key_path, crate::orbit::tests::hex_bytes(&controller_seed)).unwrap();

    let seed_0 = [0xa2u8; 32];
    let kp_0 = Ed25519KeyPair::from_seed_unchecked(&seed_0).unwrap();
    let pk_0 = crate::orbit::tests::hex_bytes(kp_0.public_key().as_ref());
    let seed_1 = [0xa3u8; 32];
    let kp_1 = Ed25519KeyPair::from_seed_unchecked(&seed_1).unwrap();
    let pk_1 = crate::orbit::tests::hex_bytes(kp_1.public_key().as_ref());

    let mk_agent = |ver: &str, inst: &str| {
        Some(crate::flare::NodeAgentInfo {
            cli_version: Some(ver.to_owned()),
            os: Some("linux".into()),
            arch: Some("aarch64".into()),
            instance_id: Some(inst.to_owned()),
            self_update: true,
            roce_transport: true,
        })
    };
    let addr_0 = crate::orbit::tests::spawn_mock_agent_with_hello(
        7,
        seed_0,
        controller_pk,
        "spark-0".into(),
        mk_agent("0.8.0", "inst-0"),
        8,
    );
    let addr_1 = crate::orbit::tests::spawn_mock_agent_with_hello(
        7,
        seed_1,
        controller_pk,
        "spark-1".into(),
        mk_agent("0.8.0", "inst-1"),
        8,
    );

    let orbit_cfg = dir.join("orbit.toml");
    std::fs::write(
        &orbit_cfg,
        format!(
            "[[node]]\nname = \"spark-0\"\npublic_key = \"{pk_0}\"\naddress = \"{addr_0}\"\n\
             [[node]]\nname = \"spark-1\"\npublic_key = \"{pk_1}\"\naddress = \"{addr_1}\"\n\
             [cluster.sparks]\nnodes = [\"spark-0\", \"spark-1\"]\n"
        ),
    )
    .unwrap();

    // `[maintenance].nodes` lists only `spark-0`, while Orbit has `spark-0` and `spark-1`.
    let ta = TestApp::builder("flare-release-verify-subset-cfg")
        .dir(dir.join("app"))
        .flare(Flare {
            program: fake_flare_path(),
            cluster: Some("sparks".into()),
            environment: vec![],
            backend: crate::config::OrbitBackend::Wire,
            wire: Some(crate::orbit::OrbitWire {
                orbit_config: Some(orbit_cfg),
                controller_key: Some(key_path),
                cluster: Some("sparks".into()),
                protocol_version: Some(7),
            }),
        })
        .with_config(|cfg| {
            cfg.maintenance.nodes = vec!["spark-0".into()];
            cfg.flare_update.enabled = true;
            cfg.flare_update.channel = crate::flare_update::FlareUpdateChannel::Release;
            cfg.flare_update.target_version = Some("v0.7.11".into());
        })
        .build();

    // 1. Explicit `nodes` subset in release verify is rejected with 400.
    let (st_sub, sub_err) = post_json(
        &ta.router,
        "/api/flare-update/verify",
        &ta.key,
        r#"{"channel":"release","nodes":["spark-0"]}"#,
    )
    .await;
    assert_eq!(st_sub, StatusCode::BAD_REQUEST, "{sub_err}");

    // 2. Full-cluster release verify inspects BOTH `spark-0` and `spark-1` even though
    //    `[maintenance].nodes` only lists `spark-0`. Saved pin `v0.7.11` fails against `0.8.0`.
    let (st_saved, ver_saved) = post_json(
        &ta.router,
        "/api/flare-update/verify",
        &ta.key,
        r#"{"channel":"release"}"#,
    )
    .await;
    assert_eq!(st_saved, StatusCode::OK, "{ver_saved}");
    assert_eq!(ver_saved["parity"]["parity_ok"], false, "{ver_saved}");
    assert!(ver_saved["parity"]["nodes"]["spark-0"].is_object());
    assert!(ver_saved["parity"]["nodes"]["spark-1"].is_object());

    // 3. One-run `target_version: "v0.8.0"` overrides saved `v0.7.11` and succeeds.
    let (st_ov, ver_ov) = post_json(
        &ta.router,
        "/api/flare-update/verify",
        &ta.key,
        r#"{"channel":"release","target_version":"v0.8.0"}"#,
    )
    .await;
    assert_eq!(st_ov, StatusCode::OK, "{ver_ov}");
    assert_eq!(ver_ov["parity"]["parity_ok"], true, "{ver_ov}");

    // 4. Explicit `target_version: null` clears saved pin for this check and succeeds because
    //    both nodes match each other on `0.8.0`.
    let (st_null, ver_null) = post_json(
        &ta.router,
        "/api/flare-update/verify",
        &ta.key,
        r#"{"channel":"release","target_version":null}"#,
    )
    .await;
    assert_eq!(st_null, StatusCode::OK, "{ver_null}");
    assert_eq!(ver_null["parity"]["parity_ok"], true, "{ver_null}");

    // 5. Invalid `target_version` on verify returns 400.
    let (st_bad, bad_err) = post_json(
        &ta.router,
        "/api/flare-update/verify",
        &ta.key,
        r#"{"channel":"release","target_version":"not-semver"}"#,
    )
    .await;
    assert_eq!(st_bad, StatusCode::BAD_REQUEST, "{bad_err}");

    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test(flavor = "multi_thread")]
async fn flare_update_config_merge_preserves_omitted_fields_and_start_clears_pin_on_null() {
    let dir = temp_test_dir("flare-config-merge-and-null-pin");
    let local = crate::sys::hostname_short();
    let cluster_dir = dir.join("cluster");
    std::fs::create_dir_all(&cluster_dir).unwrap();
    std::fs::write(cluster_dir.join("version.txt"), "flare 0.7.10\n").unwrap();

    let store = Arc::new(crate::metrics::Store::new());
    store.sync_node_agents(&[(
        local.clone(),
        Some(crate::flare::NodeAgentInfo {
            cli_version: Some("0.7.10".into()),
            os: Some("linux".into()),
            arch: Some("aarch64".into()),
            instance_id: Some("inst-0".into()),
            self_update: true,
            roce_transport: true,
        }),
    )]);

    let ta = TestApp::builder("flare-config-merge")
        .dir(dir.join("app"))
        .store(store)
        .flare(Flare {
            program: fake_flare_path(),
            cluster: Some("sparks".into()),
            environment: vec![
                ("FAKE_FLARE_STATE".into(), cluster_dir.display().to_string()),
                ("FAKE_FLARE_NODES".into(), local.clone()),
                ("HOME".into(), dir.join("fake-home").display().to_string()),
            ],
            backend: crate::config::OrbitBackend::Cli,
            wire: None,
        })
        .with_config(|cfg| {
            cfg.maintenance.nodes = vec![local.clone()];
            cfg.flare_update.enabled = true;
            cfg.flare_update.channel = crate::flare_update::FlareUpdateChannel::Release;
            cfg.flare_update.target_version = Some("v0.7.11".into());
            cfg.flare_update.update_diffusion_recipes = true;
            cfg.flare_update.skip_ls_remote = true;
        })
        .build();

    // Legacy client omitting `channel`, `target_version`, and diffusion settings must NOT reset them.
    let legacy_cfg = r#"{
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
        "build_timeout_seconds": 1200
    }"#;
    let (st, saved) = post_json(&ta.router, "/api/flare-update/config", &ta.key, legacy_cfg).await;
    assert_eq!(st, StatusCode::OK, "{saved}");
    assert_eq!(saved["config"]["channel"], "release");
    assert_eq!(saved["config"]["target_version"], "v0.7.11");
    assert_eq!(saved["config"]["update_diffusion_recipes"], true);
    assert_eq!(saved["config"]["build_timeout_seconds"], 1200);

    // Explicit `target_version: null` on `/start` clears the saved `v0.7.11` pin for that run.
    let (st_start, started) = post_json(
        &ta.router,
        "/api/flare-update/start",
        &ta.key,
        r#"{"channel":"release","target_version":null}"#,
    )
    .await;
    assert_eq!(st_start, StatusCode::ACCEPTED, "{started}");
    assert!(
        started["job"]["target"]["target_version"].is_null(),
        "null target_version on start must clear saved pin: {started}"
    );
    let _ = wait_for_json(&ta.router, "/api/flare-update", Some(&ta.key), |cur| {
        cur["job"]["state"] == "succeeded" || cur["job"]["state"] == "failed"
    })
    .await;

    // Explicit `target_version: null` on `/config` clears the persisted pin while keeping `channel`.
    let clear_cfg = r#"{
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
        "build_timeout_seconds": 1200
    }"#;
    let (st_clr, cleared) =
        post_json(&ta.router, "/api/flare-update/config", &ta.key, clear_cfg).await;
    assert_eq!(st_clr, StatusCode::OK, "{cleared}");
    assert_eq!(cleared["config"]["channel"], "release");
    assert!(cleared["config"]["target_version"].is_null(), "{cleared}");

    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test(flavor = "multi_thread")]
async fn flare_update_cancel_during_verify_and_non_wire_restart_retry_behave_cleanly() {
    use std::os::unix::fs::PermissionsExt;

    let dir = temp_test_dir("flare-cancel-verify-and-nonwire-retry");
    let local = crate::sys::hostname_short();
    let fake_home = dir.join("home");
    std::fs::create_dir_all(fake_home.join(".local/bin")).unwrap();

    // 1. Source channel: cancel during Stage 3 `verify` aborts verification and ends `cancelled`
    //    (never `succeeded` with a cancellation error string).
    let slow_verify_helper = dir.join("slow-verify-helper.sh");
    std::fs::write(
        &slow_verify_helper,
        "#!/bin/sh\n\
         if [ \"$1\" = \"verify\" ]; then\n\
           echo 'waiting in verify'\n\
           sleep 30\n\
           exit 0\n\
         fi\n\
         exit 0\n",
    )
    .unwrap();
    std::fs::set_permissions(&slow_verify_helper, std::fs::Permissions::from_mode(0o755)).unwrap();

    let ta_src_cancel = TestApp::builder("flare-src-cancel-verify")
        .dir(dir.join("src-cancel"))
        .with_config(|cfg| {
            cfg.maintenance.nodes = vec![local.clone()];
            cfg.flare_update.enabled = true;
            cfg.flare_update.channel = crate::flare_update::FlareUpdateChannel::Source;
            cfg.flare_update.helper_cmd = vec![slow_verify_helper.display().to_string()];
            cfg.flare_update.skip_ls_remote = true;
        })
        .build();
    let (st_sc, _) = post_json(
        &ta_src_cancel.router,
        "/api/flare-update/start",
        &ta_src_cancel.key,
        "{}",
    )
    .await;
    assert_eq!(st_sc, StatusCode::ACCEPTED);
    let _ = wait_for_json(
        &ta_src_cancel.router,
        "/api/flare-update",
        Some(&ta_src_cancel.key),
        |cur| cur["job"]["state"] == "verifying",
    )
    .await;
    let (cst, _) = post_json(
        &ta_src_cancel.router,
        "/api/flare-update/cancel",
        &ta_src_cancel.key,
        "{}",
    )
    .await;
    assert_eq!(cst, StatusCode::ACCEPTED);
    let cancelled_src = wait_for_json(
        &ta_src_cancel.router,
        "/api/flare-update",
        Some(&ta_src_cancel.key),
        |cur| {
            matches!(
                cur["job"]["state"].as_str(),
                Some("cancelled" | "succeeded" | "failed")
            )
        },
    )
    .await["job"]
        .clone();
    assert_eq!(cancelled_src["state"], "cancelled", "{cancelled_src}");

    // 2. Non-wire release restart backoff: first two `verify` probes report old version `0.7.10`,
    //    third probe reports upgraded `0.7.11` -> retry loop waits and succeeds with `error: null`.
    let counter_file = dir.join("verify-attempts.txt");
    let retrying_helper = dir.join("retrying-helper.sh");
    std::fs::write(
        &retrying_helper,
        format!(
            "#!/bin/sh\n\
             if [ \"$1\" = \"verify\" ]; then\n\
               count=0\n\
               if [ -f \"{cf}\" ]; then count=\"$(cat \"{cf}\")\"; fi\n\
               count=$((count + 1))\n\
               echo \"$count\" > \"{cf}\"\n\
               if [ \"$count\" -lt 3 ]; then\n\
                 echo 'CHALDEA_VERIFY_FLARE_VERSION=flare 0.7.10'\n\
                 echo 'CHALDEA_VERIFY_AGENT_STATE=activating'\n\
               else\n\
                 echo 'CHALDEA_VERIFY_FLARE_VERSION=flare 0.7.11'\n\
                 echo 'CHALDEA_VERIFY_AGENT_STATE=active'\n\
               fi\n\
               exit 0\n\
             fi\n\
             exit 0\n",
            cf = counter_file.display()
        ),
    )
    .unwrap();
    std::fs::set_permissions(&retrying_helper, std::fs::Permissions::from_mode(0o755)).unwrap();

    let cluster_dir = dir.join("cluster");
    std::fs::create_dir_all(&cluster_dir).unwrap();
    std::fs::write(cluster_dir.join("version.txt"), "flare 0.7.10\n").unwrap();
    let store_retry = Arc::new(crate::metrics::Store::new());
    store_retry.sync_node_agents(&[(
        local.clone(),
        Some(crate::flare::NodeAgentInfo {
            cli_version: Some("0.7.10".into()),
            os: Some("linux".into()),
            arch: Some("aarch64".into()),
            instance_id: Some("inst-retry".into()),
            self_update: true,
            roce_transport: true,
        }),
    )]);
    let ta_retry = TestApp::builder("flare-nonwire-restart-retry")
        .dir(dir.join("nonwire-retry"))
        .store(store_retry)
        .flare(Flare {
            program: fake_flare_path(),
            cluster: Some("sparks".into()),
            environment: vec![
                ("FAKE_FLARE_STATE".into(), cluster_dir.display().to_string()),
                ("FAKE_FLARE_NODES".into(), local.clone()),
                ("HOME".into(), fake_home.display().to_string()),
            ],
            backend: crate::config::OrbitBackend::Cli,
            wire: None,
        })
        .with_config(|cfg| {
            cfg.maintenance.nodes = vec![local.clone()];
            cfg.flare_update.enabled = true;
            cfg.flare_update.channel = crate::flare_update::FlareUpdateChannel::Release;
            cfg.flare_update.helper_cmd = vec![retrying_helper.display().to_string()];
            cfg.flare_update.skip_ls_remote = true;
        })
        .build();
    ta_retry.app.flare_update.set_restart_retry_window(
        Duration::from_secs(5),
        Duration::from_millis(50),
        Duration::from_millis(100),
    );
    let (st_r, _) = post_json(
        &ta_retry.router,
        "/api/flare-update/start",
        &ta_retry.key,
        r#"{"channel":"release","target_version":"v0.7.11"}"#,
    )
    .await;
    assert_eq!(st_r, StatusCode::ACCEPTED);
    let done_retry = wait_for_json(
        &ta_retry.router,
        "/api/flare-update",
        Some(&ta_retry.key),
        |cur| {
            matches!(
                cur["job"]["state"].as_str(),
                Some("succeeded" | "failed" | "cancelled")
            )
        },
    )
    .await["job"]
        .clone();
    assert_eq!(done_retry["state"], "succeeded", "{done_retry}");
    assert_eq!(done_retry["parity_ok"], true, "{done_retry}");
    assert!(done_retry["error"].is_null(), "{done_retry}");
    let attempts: u32 = std::fs::read_to_string(&counter_file)
        .unwrap()
        .trim()
        .parse()
        .unwrap();
    assert!(
        attempts >= 3,
        "expected at least 3 non-wire verify attempts, got {attempts}"
    );

    let _ = std::fs::remove_dir_all(&dir);
}
