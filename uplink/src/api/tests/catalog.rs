use super::*;

#[tokio::test(flavor = "multi_thread")]
async fn catalog_diffs_forks_tracks_local_revisions_downloads_and_deletes_safely() {
    use std::os::unix::fs::PermissionsExt;

    let dir = std::env::temp_dir().join(format!("chaldea-catalog-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let models_dir = dir.join("models");
    let main_repo = dir.join("recipes-main");
    let fork_repo = dir.join("recipes-fork");
    std::fs::create_dir_all(&models_dir).unwrap();
    std::fs::create_dir_all(main_repo.join("hyperflare_recipes/recipes/glm53")).unwrap();
    std::fs::create_dir_all(fork_repo.join("hyperflare_recipes/recipes/glm53")).unwrap();
    std::fs::create_dir_all(fork_repo.join("hyperflare_recipes/recipes/custom_exp")).unwrap();

    std::fs::write(
        main_repo.join("hyperflare_recipes/recipes/glm53/recipe.py"),
        r#"
RECIPE = Recipe(
    name="glm53",
    served_model_name="GLM-5.3-Flash",
    checkpoints=(
        Checkpoint(
            alias="glm-5.3-flash",
            repository="nvidia/GLM-5.3-Flash-FP4-Local",
            revision="1111111111111111111111111111111111111111",
            stored_bytes=1024,
            device_bytes=1024,
        ),
    ),
    context=1048576,
    ranks={1: _c(), 2: _c(), 4: _c()},
)
"#,
    )
    .unwrap();
    // Fork overrides glm53 revision AND adds a brand-new recipe.
    std::fs::write(
        fork_repo.join("hyperflare_recipes/recipes/glm53/recipe.py"),
        r#"
RECIPE = Recipe(
    name="glm53",
    served_model_name="GLM-5.3-Flash",
    checkpoints=(
        Checkpoint(
            alias="glm-5.3-flash",
            repository="nvidia/GLM-5.3-Flash-FP4-Local",
            revision="2222222222222222222222222222222222222222",
            stored_bytes=1024,
            device_bytes=1024,
        ),
    ),
    context=1048576,
    ranks={2: _c(), 4: _c()},
)
"#,
    )
    .unwrap();
    std::fs::write(
        fork_repo.join("hyperflare_recipes/recipes/custom_exp/recipe.py"),
        r#"
RECIPE = Recipe(
    name="custom_exp",
    served_model_name="Custom-Exp",
    checkpoints=(
        Checkpoint(
            alias="custom-exp",
            repository="myorg/Custom-Exp-NVFP4",
            revision="3333333333333333333333333333333333333333",
            stored_bytes=2048,
            device_bytes=2048,
        ),
    ),
    context=262144,
    ranks={1: _c(), 2: _c()},
)
"#,
    )
    .unwrap();

    // Fake `hf` CLI that writes a dummy file into `--local-dir`.
    let fake_hf = dir.join("fake-hf");
    std::fs::write(
        &fake_hf,
        "#!/bin/sh\n\
             # hf download REPO --revision REV --local-dir DIR\n\
             echo \"downloading $2 @ $4 into $6\"\n\
             mkdir -p \"$6\"\n\
             echo '{\"arch\":\"glm\"}' > \"$6/config.json\"\n\
             mkdir -p \"$6/.cache/huggingface/download\"\n\
             printf 'aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa\\netag\\n1712345678.0\\n' > \"$6/.cache/huggingface/download/config.json.metadata\"\n\
             exit 0\n",
    )
    .unwrap();
    std::fs::set_permissions(&fake_hf, std::fs::Permissions::from_mode(0o755)).unwrap();

    let cores_dir = dir.join("local-cores");
    std::fs::create_dir_all(&cores_dir).unwrap();
    let ta = TestApp::builder("catalog")
        .dir(dir.clone())
        .with_config(|config| {
            config.catalog.models_dir = models_dir.clone();
            config.catalog.cores_dir = Some(cores_dir.clone());
            config.catalog.hf_program = fake_hf;
            config.catalog.recipes = vec![
                crate::config::RecipeSourceConfig {
                    name: "main".into(),
                    repo: None,
                    branch: "main".into(),
                    local_path: Some(main_repo),
                    baseline: Some(true),
                },
                crate::config::RecipeSourceConfig {
                    name: "my-fork".into(),
                    repo: None,
                    branch: "main".into(),
                    local_path: Some(fork_repo),
                    baseline: None,
                },
            ];
        })
        .build();
    let (router, secret) = (ta.router.clone(), ta.key.clone());

    let (status, cat) = get_json(&router, "/api/catalog/recipes?refresh=1", Some(&secret)).await;
    assert_eq!(status, StatusCode::OK);
    let recipes = cat["recipes"].as_array().unwrap();
    assert_eq!(recipes.len(), 3, "{cat}");
    let main_glm = recipes
        .iter()
        .find(|r| r["source_kind"] == "main" && r["alias"] == "glm-5.3-flash")
        .unwrap();
    assert_eq!(main_glm["local_status"], "not_downloaded");
    assert!(
            main_glm["hf_command"]
                .as_str()
                .unwrap()
                .contains("hf download nvidia/GLM-5.3-Flash-FP4-Local --revision 1111111111111111111111111111111111111111 --local-dir")
        );
    let fork_glm = recipes
        .iter()
        .find(|r| r["source_kind"] == "fork_override" && r["alias"] == "glm-5.3-flash")
        .unwrap();
    assert_eq!(fork_glm["source_name"], "my-fork");
    assert_eq!(
        fork_glm["overrides_revision"],
        "1111111111111111111111111111111111111111"
    );
    let fork_custom = recipes
        .iter()
        .find(|r| r["source_kind"] == "fork_new" && r["alias"] == "custom-exp")
        .unwrap();
    assert_eq!(fork_custom["source_name"], "my-fork");

    // Download the main revision via POST /api/downloads.
    let (status, dl) = post_json(
            &router,
            "/api/downloads",
            &secret,
            r#"{"repository":"nvidia/GLM-5.3-Flash-FP4-Local","revision":"1111111111111111111111111111111111111111","source":"main"}"#,
        )
        .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{dl}");

    wait_for_json(&router, "/api/downloads", Some(&secret), |st| {
        st["current"]["state"] == "succeeded"
    })
    .await;

    // Catalog now sees main as `up_to_date` and fork_override as `update_available`!
    let (_, cat2) = get_json(&router, "/api/catalog/recipes", Some(&secret)).await;
    let r2 = cat2["recipes"].as_array().unwrap();
    let main2 = r2
        .iter()
        .find(|r| r["source_kind"] == "main" && r["alias"] == "glm-5.3-flash")
        .unwrap();
    let fork2 = r2
        .iter()
        .find(|r| r["source_kind"] == "fork_override" && r["alias"] == "glm-5.3-flash")
        .unwrap();
    assert_eq!(main2["local_status"], "up_to_date", "{cat2}");
    assert_eq!(fork2["local_status"], "update_available", "{cat2}");
    assert_eq!(cat2["local_dirs"].as_array().unwrap().len(), 1);
    // Successful HF downloads record both the requested revision and HF's resolved commit hash.
    let sidecar_text = std::fs::read_to_string(
        models_dir
            .join("GLM-5.3-Flash-FP4-Local")
            .join(".chaldea-source.json"),
    )
    .expect("download sidecar");
    let sidecar: serde_json::Value = serde_json::from_str(&sidecar_text).unwrap();
    assert_eq!(
        sidecar["revision"],
        "1111111111111111111111111111111111111111"
    );
    assert_eq!(
        sidecar["commit"],
        "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
    );

    // Path traversal is rejected; missing confirm is rejected; confirm=true deletes cleanly.
    let (status, _) = post_json(
        &router,
        "/api/models/delete",
        &secret,
        r#"{"dir_name":"../escape","confirm":true}"#,
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);

    let (status, _) = post_json(
        &router,
        "/api/models/delete",
        &secret,
        r#"{"dir_name":"GLM-5.3-Flash-FP4-Local","confirm":false}"#,
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);

    let (status, del) = post_json(
        &router,
        "/api/models/delete",
        &secret,
        r#"{"dir_name":"GLM-5.3-Flash-FP4-Local","confirm":true}"#,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{del}");
    assert_eq!(del["deleted"], "GLM-5.3-Flash-FP4-Local");
    assert_eq!(del["target"], "models");
    assert!(!models_dir.join("GLM-5.3-Flash-FP4-Local").exists());

    // HF download of a FLARE core repo auto-routes to local `cores_dir` (never NFS `models_dir`)
    // and `POST /api/models/delete` with `target: "cores"` safely removes it.
    let (status, core_dl) = post_json(
            &router,
            "/api/downloads",
            &secret,
            r#"{"repository":"JMNI-Labs/Qwen3.8-Flash-Next-CSF-QAD-FLARE","revision":"gb10-tp2","mode":"hf"}"#,
        )
        .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{core_dl}");
    assert_eq!(core_dl["job"]["target"], "cores");
    assert_eq!(
        core_dl["job"]["dir_name"],
        "Qwen3.8-Flash-Next-CSF-QAD-FLARE-gb10-tp2"
    );
    let st = wait_for_json(&router, "/api/downloads", Some(&secret), |st| {
        st["current"]["state"] != "running"
    })
    .await;
    assert_eq!(st["current"]["state"], "succeeded", "{st}");
    assert!(
        cores_dir
            .join("Qwen3.8-Flash-Next-CSF-QAD-FLARE-gb10-tp2")
            .is_dir()
    );
    assert!(
        !models_dir
            .join("Qwen3.8-Flash-Next-CSF-QAD-FLARE-gb10-tp2")
            .exists()
    );

    let (status, del_core) = post_json(
            &router,
            "/api/models/delete",
            &secret,
            r#"{"dir_name":"Qwen3.8-Flash-Next-CSF-QAD-FLARE-gb10-tp2","target":"cores","confirm":true}"#,
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{del_core}");
    assert_eq!(del_core["target"], "cores");
    assert!(
        !cores_dir
            .join("Qwen3.8-Flash-Next-CSF-QAD-FLARE-gb10-tp2")
            .exists()
    );

    // Inspect rejects invalid HF links with 400.
    let (status, _) = get_json(
        &router,
        "/api/catalog/cores/inspect?url=not-a-repo",
        Some(&secret),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);

    // Download mode "flare" runs `flare download <repo> --revision <rev>` cleanly.
    let fake_flare_dl = dir.join("fake-flare-dl");
    std::fs::write(
        &fake_flare_dl,
        "#!/bin/sh\n\
             if [ \"$1\" = \"download\" ]; then\n\
               echo \"downloading core $2 @ $4\" >&2\n\
               echo \"/cache/cores/$2-$4\"\n\
               exit 0\n\
             fi\n\
             exit 1\n",
    )
    .unwrap();
    std::fs::set_permissions(&fake_flare_dl, std::fs::Permissions::from_mode(0o755)).unwrap();
    let ta2 = TestApp::builder("catalog-2")
        .dir(dir.join("k2"))
        .state_dir(dir.join("state2"))
        .flare(Flare::cli(fake_flare_dl, Some("sparks".into()), Vec::new()))
        .build();
    let (router2, secret2) = (&ta2.router, &ta2.key);
    let (status, dl2) = post_json(
            router2,
            "/api/downloads",
            secret2,
            r#"{"repository":"JMNI-Labs/Qwen3.8-Flash-Next-CSF-QAD-FLARE","revision":"gb10-tp2","mode":"flare"}"#,
        )
        .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{dl2}");
    assert_eq!(dl2["job"]["mode"], "flare");
    assert_eq!(dl2["job"]["target"], "flare_cache");
    let finished_dl = wait_for_json(router2, "/api/downloads", Some(secret2), |st| {
        st["current"]["state"] != "running"
    })
    .await["current"]
        .clone();
    assert_eq!(finished_dl["state"], "succeeded", "{finished_dl}");
    assert!(
        finished_dl["log"]
            .as_array()
            .unwrap()
            .iter()
            .any(|l| l.as_str().is_some_and(|s| s.contains("/cache/cores/")))
    );

    // `POST /api/cores/push` stages cores directly onto target Sparks' local NVMe caches
    // via `flare orbit push`, validating ring topology (rejects diagonal, auto-adds --roce-chain).
    let fake_push = dir.join("fake-flare-push");
    std::fs::write(
        &fake_push,
        "#!/bin/sh\n\
             if [ \"$1\" = \"orbit\" ] && [ \"$2\" = \"push\" ]; then\n\
               echo \"PUSH_ARGS: $*\"\n\
               exit 0\n\
             fi\n\
             if [ \"$1\" = \"orbit\" ] && [ \"$2\" = \"cores\" ]; then\n\
               cat \"$(dirname \"$0\")/cores.json\"\n\
               exit 0\n\
             fi\n\
             exit 1\n",
    )
    .unwrap();
    std::fs::set_permissions(&fake_push, std::fs::Permissions::from_mode(0o755)).unwrap();
    std::fs::write(
            dir.join("cores.json"),
            r#"{"cluster":"sparks","nodes":[{"name":"spark-0","reachable":true,"free_bytes":1000,"cores":[]},{"name":"spark-2","reachable":true,"free_bytes":2000,"cores":[{"name":"qwen38-gb10-tp2","files":[{"name":"qwen38-gb10-tp2.safetensors","size":500}],"verified":true,"bytes":500}]},{"name":"spark-3","reachable":true,"free_bytes":2000,"cores":[{"name":"qwen38-gb10-tp2","files":[{"name":"qwen38-gb10-tp2.safetensors","size":250}],"verified":true,"bytes":250}]}]}"#,
        )
        .unwrap();
    let cold_dir = dir.join("cold-nfs");
    let cold_ckpt = cold_dir.join("Qwen3-32B-Source");
    let cold_core = cold_dir.join("Qwen3-32B-FLARE");
    std::fs::create_dir_all(&cold_ckpt).unwrap();
    std::fs::create_dir_all(&cold_core).unwrap();
    std::fs::write(cold_ckpt.join("config.json"), "{}").unwrap();
    std::fs::write(cold_core.join("model.safetensors"), "fake-core").unwrap();
    std::fs::write(cold_core.join("publisher.json"), "{}").unwrap();

    let ta3 = TestApp::builder("catalog-3")
        .dir(dir.join("k3"))
        .state_dir(dir.join("state3"))
        .flare(Flare::cli(fake_push, Some("sparks".into()), Vec::new()))
        .with_config(|cfg3| {
            cfg3.catalog.models_dir = cold_dir.clone();
            cfg3.catalog.cores_dir = Some(dir.join("hot-cores"));
            cfg3.topology.kind = crate::config::TopologyKind::Ring;
            cfg3.topology.nodes = vec![
                "spark-0".into(),
                "spark-1".into(),
                "spark-2".into(),
                "spark-3".into(),
            ];
        })
        .build();
    let (router3, secret3) = (&ta3.router, &ta3.key);

    // Diagonal TP2 push on ring is rejected.
    let (status, _) = post_json(
        router3,
        "/api/cores/push",
        secret3,
        r#"{"core":"JMNI-Labs/Qwen3.8-FLARE","nodes":["spark-0","spark-2"],"revision":"gb10-tp2"}"#,
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);

    // Valid TP2 push onto spark-2,spark-3 runs `flare orbit push` cleanly.
    let (status, pushed) = post_json(
            router3,
            "/api/cores/push",
            secret3,
            r#"{"core":"JMNI-Labs/Qwen3.8-FLARE","nodes":["spark-2","spark-3"],"revision":"gb10-tp2","transfer_streams":8}"#,
        )
        .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{pushed}");
    assert_eq!(pushed["job"]["mode"], "orbit_push");
    assert_eq!(pushed["job"]["target"], "orbit_nodes");
    assert_eq!(pushed["job"]["target_nodes"], json!(["spark-2", "spark-3"]));
    let finished_push = wait_for_json(router3, "/api/downloads", Some(secret3), |st| {
        st["current"]["state"] != "running"
    })
    .await["current"]
        .clone();
    assert_eq!(finished_push["state"], "succeeded", "{finished_push}");
    let log_joined: String = finished_push["log"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(Value::as_str)
        .collect::<Vec<_>>()
        .join("\n");
    assert!(
            log_joined.contains("orbit push JMNI-Labs/Qwen3.8-FLARE --to spark-2,spark-3 --transfer-streams 8 --revision gb10-tp2"),
            "{log_joined}"
        );

    // `GET /api/catalog/inventory` returns cold storage classification + per-node NVMe caches + `by_core` matrix.
    let (status, inv) = get_json(router3, "/api/catalog/inventory", Some(secret3)).await;
    assert_eq!(status, StatusCode::OK, "{inv}");
    let cold_items = inv["cold_storage"]["items"].as_array().unwrap();
    assert_eq!(cold_items.len(), 2);
    let ckpt_item = cold_items
        .iter()
        .find(|i| i["dir_name"] == "Qwen3-32B-Source")
        .unwrap();
    assert_eq!(ckpt_item["kind"], "ignition_checkpoint");
    let core_item = cold_items
        .iter()
        .find(|i| i["dir_name"] == "Qwen3-32B-FLARE")
        .unwrap();
    assert_eq!(core_item["kind"], "flare_core");
    assert!(
        core_item["promotable_core_path"]
            .as_str()
            .unwrap()
            .ends_with("Qwen3-32B-FLARE/model.safetensors")
    );
    assert_eq!(inv["nodes"].as_array().unwrap().len(), 3);
    let by_core = inv["by_core"].as_array().unwrap();
    assert_eq!(by_core.len(), 1);
    assert_eq!(by_core[0]["name"], "qwen38-gb10-tp2");
    assert_eq!(by_core[0]["display_name"], "qwen38-gb10-tp2.safetensors");
    assert_eq!(by_core[0]["nodes"], json!(["spark-2", "spark-3"]));

    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn audit_hardening_ephemeral_running_group_blocks_delete_and_relocate() {
    use std::os::unix::fs::PermissionsExt;

    let dir = std::env::temp_dir().join(format!("chaldea-api-h4-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let cores_dir = dir.join("cores");
    let models_dir = dir.join("models");
    let core_path = cores_dir.join("ephemeral-model");
    std::fs::create_dir_all(&core_path).unwrap();
    std::fs::create_dir_all(&models_dir).unwrap();
    std::fs::write(core_path.join("model.safetensors"), "weights").unwrap();

    // Fake flare reporting an UNSAVED (ephemeral) running group `adhoc-run` on spark-0.
    let fake_flare = dir.join("fake-flare");
    let ls_json = json!({
        "cluster": "sparks",
        "saved": [],
        "nodes": [
            {
                "name": "spark-0",
                "reachable": true,
                "groups": [{"id": "g-eph", "name": "adhoc-run", "running": true, "rank": 0}]
            }
        ]
    });
    std::fs::write(
        &fake_flare,
        format!("#!/bin/sh\nif [ \"$2\" = \"ls\" ]; then\n  cat <<'EOF'\n{ls_json}\nEOF\n  exit 0\nfi\nexit 0\n"),
    )
    .unwrap();
    let mut perms = std::fs::metadata(&fake_flare).unwrap().permissions();
    perms.set_mode(0o755);
    std::fs::set_permissions(&fake_flare, perms).unwrap();

    let ta = TestApp::builder("api-h4")
        .dir(dir.clone())
        .flare(Flare::cli(fake_flare, Some("sparks".into()), Vec::new()))
        .with_config(|config| {
            config.catalog.cores_dir = Some(cores_dir.clone());
            config.catalog.models_dir = models_dir.clone();
        })
        .build();
    let (app_arc, r, secret) = (ta.app.clone(), ta.router.clone(), ta.key.clone());

    // Case 1: externally launched unsaved group (unknown core path) -> fails closed with 409!
    let (st, body) = post_json(
        &r,
        "/api/models/delete",
        &secret,
        r#"{"dir_name":"ephemeral-model","target":"cores","confirm":true}"#,
    )
    .await;
    assert_eq!(
        st,
        StatusCode::CONFLICT,
        "external unsaved group must fail closed: {body}"
    );
    assert!(core_path.exists());

    // Case 2: tracked ephemeral launch pointing at this exact core -> also blocked with 409.
    app_arc.record_ephemeral_core(
        "adhoc-run",
        &core_path.join("model.safetensors").display().to_string(),
    );
    let (st, body) = post_json(
        &r,
        "/api/cores/relocate",
        &secret,
        r#"{"dir_name":"ephemeral-model","destination":"cold_storage","delete_source":true}"#,
    )
    .await;
    assert_eq!(
        st,
        StatusCode::CONFLICT,
        "tracked ephemeral core must block relocate: {body}"
    );
    assert!(core_path.exists());

    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn audit_hardening_inspect_trust_containment_and_relocate_existing_dest_guard() {
    let dir = std::env::temp_dir().join(format!("chaldea-api-m1m2-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let cores_dir = dir.join("cores");
    let models_dir = dir.join("models");
    let outside_dir = dir.join("outside");
    let src_core = cores_dir.join("qwen-core");
    let existing_dest = models_dir.join("qwen-core");
    std::fs::create_dir_all(&src_core).unwrap();
    std::fs::create_dir_all(&existing_dest).unwrap();
    std::fs::create_dir_all(&outside_dir).unwrap();
    std::fs::write(src_core.join("model.safetensors"), "hot-copy").unwrap();
    std::fs::write(
        src_core.join("publisher.json"),
        r#"{"publisher":"lab","signature_status":"verified"}"#,
    )
    .unwrap();
    std::fs::write(src_core.join("publisher.keys.json"), r#"{"keys":[]}"#).unwrap();
    std::fs::write(existing_dest.join("marker.txt"), "pre-existing-cold-copy").unwrap();
    std::fs::write(outside_dir.join("secret.txt"), "top-secret").unwrap();

    let ta = TestApp::builder("api-m1m2")
        .dir(dir.clone())
        .flare(fake_flare(vec![(
            "FAKE_FLARE_STATE".to_owned(),
            dir.join("cluster").display().to_string(),
        )]))
        .with_config(|config| {
            config.catalog.cores_dir = Some(cores_dir.clone());
            config.catalog.models_dir = models_dir.clone();
        })
        .build();
    let (r, secret) = (ta.router.clone(), ta.key.clone());

    // M1: paths outside configured storage roots (and `..` traversal) are rejected with 400.
    let outside_q = format!(
        "/api/cores/inspect-trust?core={}",
        outside_dir.join("secret.txt").display()
    );
    let (st, body) = get_json(&r, &outside_q, Some(&secret)).await;
    assert_eq!(
        st,
        StatusCode::BAD_REQUEST,
        "outside path must be rejected: {body}"
    );

    let (st, body) = get_json(
        &r,
        "/api/cores/inspect-trust?core=/etc/passwd",
        Some(&secret),
    )
    .await;
    assert_eq!(
        st,
        StatusCode::BAD_REQUEST,
        "/etc/passwd must be rejected: {body}"
    );

    let trav_q = format!(
        "/api/cores/inspect-trust?core={}/../outside/secret.txt",
        cores_dir.display()
    );
    let (st, body) = get_json(&r, &trav_q, Some(&secret)).await;
    assert_eq!(
        st,
        StatusCode::BAD_REQUEST,
        "traversal must be rejected: {body}"
    );

    // M1: legitimate in-root core succeeds and exposes its publisher_keys_path for CommandBuilderModal.
    let valid_q = format!(
        "/api/cores/inspect-trust?core={}",
        src_core.join("model.safetensors").display()
    );
    let (st, body) = get_json(&r, &valid_q, Some(&secret)).await;
    assert_eq!(st, StatusCode::OK, "in-root core should succeed: {body}");
    assert!(
        body["publisher_keys_path"]
            .as_str()
            .unwrap_or("")
            .ends_with("publisher.json"),
        "expected publisher.json path: {body}"
    );

    // M2: relocate to an already-existing cold-storage destination refuses with 409 and deletes nothing.
    let (st, body) = post_json(
        &r,
        "/api/cores/relocate",
        &secret,
        r#"{"dir_name":"qwen-core","destination":"cold_storage","delete_source":true}"#,
    )
    .await;
    assert_eq!(
        st,
        StatusCode::CONFLICT,
        "existing dest must refuse with 409: {body}"
    );
    assert!(
        src_core.join("model.safetensors").exists(),
        "source must remain untouched"
    );
    assert!(
        !existing_dest.join("qwen-core").exists(),
        "must not nest qwen-core inside existing dest"
    );
    assert_eq!(
        std::fs::read_to_string(existing_dest.join("marker.txt")).unwrap(),
        "pre-existing-cold-copy"
    );

    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn inventory_fingerprints_detect_duplicates_cold_hot_mirrors_incomplete_and_cross_node_mismatches()
 {
    use std::os::unix::fs::PermissionsExt;

    let dir = std::env::temp_dir().join(format!("chaldea-inv-fp-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let cold = dir.join("cold");
    let local_cores = dir.join("cores");
    std::fs::create_dir_all(&cold).unwrap();
    std::fs::create_dir_all(&local_cores).unwrap();

    // 1. Identical model present in both cold_storage and local_cores_dir -> redundant_local + cold_hot_mirror (no double-count!).
    let cold_ds4 = cold.join("ds4-cold");
    let local_ds4 = local_cores.join("ds4-staged");
    for d in [&cold_ds4, &local_ds4] {
        std::fs::create_dir_all(d).unwrap();
        std::fs::write(d.join("config.json"), r#"{"model":"ds4"}"#).unwrap();
        std::fs::write(d.join("ds4.safetensors"), vec![0u8; 4096]).unwrap();
    }

    // 2. Staged-only core in local_cores_dir that matches Orbit's verified hot cache -> staged_also_in_orbit.
    let local_qwen = local_cores.join("qwen-staged");
    std::fs::create_dir_all(&local_qwen).unwrap();
    std::fs::write(local_qwen.join("config.json"), r#"{"model":"qwen"}"#).unwrap();
    std::fs::write(local_qwen.join("qwen.safetensors"), vec![0u8; 2048]).unwrap();

    // 3. Incomplete download in cold_storage.
    let cold_broken = cold.join("broken-dl");
    std::fs::create_dir_all(&cold_broken).unwrap();
    std::fs::write(cold_broken.join("partial.safetensors"), vec![0u8; 1024]).unwrap();
    std::fs::write(cold_broken.join("partial.safetensors.incomplete"), b"wip").unwrap();

    // Fake flare CLI emitting:
    // - `ds4-core`: consistent & verified on spark-0 and spark-1 (matches cold_ds4 & local_ds4)
    // - `qwen-core`: consistent & verified on spark-0 and spark-1 (matches local_qwen)
    // - `drift-core`: MISMATCH between spark-0 (4096B verified) and spark-1 (2048B unverified)
    let fake_bin = dir.join("fake-flare-inv");
    let script = r#"#!/bin/sh
if [ "$1" = "orbit" ] && [ "$2" = "cores" ]; then
  cat <<'EOF'
{
  "cluster": "sparks",
  "nodes": [
    {
      "name": "spark-0",
      "reachable": true,
      "free_bytes": 1000000,
      "cores": [
        {"name": "ds4-core", "files": [{"name": "ds4.safetensors", "size": 4096}], "verified": true, "bytes": 4096},
        {"name": "qwen-core", "files": [{"name": "qwen.safetensors", "size": 2048}], "verified": true, "bytes": 2048},
        {"name": "drift-core", "files": [{"name": "drift.safetensors", "size": 4096}], "verified": true, "bytes": 4096}
      ]
    },
    {
      "name": "spark-1",
      "reachable": true,
      "free_bytes": 1000000,
      "cores": [
        {"name": "ds4-core", "files": [{"name": "ds4.safetensors", "size": 4096}], "verified": true, "bytes": 4096},
        {"name": "qwen-core", "files": [{"name": "qwen.safetensors", "size": 2048}], "verified": true, "bytes": 2048},
        {"name": "drift-core", "files": [{"name": "drift.safetensors", "size": 2048}], "verified": false, "bytes": 2048}
      ]
    }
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
    std::fs::write(&fake_bin, script).unwrap();
    let mut perms = std::fs::metadata(&fake_bin).unwrap().permissions();
    perms.set_mode(0o755);
    std::fs::set_permissions(&fake_bin, perms).unwrap();

    let ta = TestApp::builder("inv-fp")
        .dir(dir.clone())
        .state_dir(dir.clone())
        .scoped_key("reader", KeyScope::Read)
        .flare(Flare::cli(fake_bin, Some("sparks".into()), Vec::new()))
        .with_config(|cfg| {
            cfg.catalog.models_dir = cold.clone();
            cfg.catalog.cores_dir = Some(local_cores.clone());
        })
        .build();
    let (r, read_secret) = (&ta.router, ta.key("reader"));

    let (st, inv) = get_json(r, "/api/catalog/inventory", Some(read_secret)).await;
    assert_eq!(st, StatusCode::OK, "{inv}");

    let diag = &inv["diagnostics"];
    // 1 cross-node mismatch (`drift-core`).
    assert_eq!(diag["summary"]["cross_node_mismatches"], 1, "{diag}");
    assert_eq!(diag["cross_node_mismatches"][0]["core"], "drift-core");

    // 2 redundant duplicates (`ds4` cold+local AND `qwen` local+orbit) and 1 cold_hot_mirror (`ds4`).
    assert_eq!(diag["summary"]["redundant_duplicates"], 2, "{diag}");
    assert_eq!(diag["summary"]["cold_hot_mirrors"], 1, "{diag}");
    // Reclaimable bytes = local_ds4 (4096 + config) + local_qwen (2048 + config), NOT double-counting local_ds4!
    let expected_reclaim =
        (4096 + r#"{"model":"ds4"}"#.len() as u64) + (2048 + r#"{"model":"qwen"}"#.len() as u64);
    assert_eq!(
        diag["reclaimable_bytes"].as_u64(),
        Some(expected_reclaim),
        "{diag}"
    );

    // 2 incomplete items: `broken-dl` in cold_storage AND unverified `drift-core` on spark-1.
    assert_eq!(diag["summary"]["incomplete_items"], 2, "{diag}");
    let incomplete = diag["incomplete"].as_array().unwrap();
    assert!(
        incomplete
            .iter()
            .any(|it| it["tier"] == "cold_storage" && it["dir_name"] == "broken-dl")
    );
    assert!(incomplete.iter().any(|it| it["tier"] == "orbit_cache"
        && it["node"] == "spark-1"
        && it["core"] == "drift-core"));

    // `by_core` marks `ds4-core` consistent with consensus shard_fingerprint, and `drift-core` inconsistent.
    let by_core = inv["by_core"].as_array().unwrap();
    let ds4_row = by_core.iter().find(|c| c["name"] == "ds4-core").unwrap();
    assert_eq!(ds4_row["consistent"], true);
    assert!(ds4_row["shard_fingerprint"].as_str().is_some());
    let drift_row = by_core.iter().find(|c| c["name"] == "drift-core").unwrap();
    assert_eq!(drift_row["consistent"], false);
    assert!(drift_row["shard_fingerprint"].is_null());

    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn storage_dry_run_previews_enforce_guards_without_mutating_disk_or_holding_lease() {
    use std::os::unix::fs::PermissionsExt;

    let dir = std::env::temp_dir().join(format!("chaldea-dry-run-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let cold = dir.join("cold");
    let local_cores = dir.join("cores");
    let state_dir = dir.join("state");
    let exec_marker = dir.join("mutated.marker");
    std::fs::create_dir_all(&cold).unwrap();
    std::fs::create_dir_all(&local_cores).unwrap();
    std::fs::create_dir_all(&state_dir).unwrap();

    // Seed a cold model directory and a local core directory.
    let cold_model = cold.join("alpha-model");
    std::fs::create_dir_all(&cold_model).unwrap();
    std::fs::write(cold_model.join("config.json"), r#"{"arch":"test"}"#).unwrap();
    std::fs::write(cold_model.join("model.safetensors"), vec![7u8; 4096]).unwrap();

    let local_core = local_cores.join("beta-core");
    std::fs::create_dir_all(&local_core).unwrap();
    std::fs::write(local_core.join("config.json"), r#"{"arch":"beta"}"#).unwrap();
    std::fs::write(local_core.join("beta.safetensors"), vec![9u8; 2048]).unwrap();

    // Fake flare CLI that writes `mutated.marker` if `models remove` or `models gc` is ever executed!
    let fake_bin = dir.join("fake-flare-dry");
    let running_flag = dir.join("running.flag");
    let script = format!(
        r#"#!/bin/sh
if [ "$1" = "orbit" ] && [ "$2" = "ls" ]; then
  if [ -f "{running_flag}" ]; then
    echo '{{"cluster":"sparks","saved":[],"nodes":[{{"name":"spark-0","reachable":true,"groups":[{{"id":"g1","name":"ds4","rank":0,"core":"{cold_core}","gpus":[],"running":true,"exit":null,"uptime_seconds":10,"model":"ds4"}}]}}]}}'
  else
    echo '{{"cluster":"sparks","saved":[],"nodes":[{{"name":"spark-0","reachable":true,"groups":[]}},{{"name":"spark-1","reachable":true,"groups":[]}}]}}'
  fi
  exit 0
fi
if [ "$1" = "orbit" ] && [ "$2" = "cores" ]; then
  echo '{{"cluster":"sparks","nodes":[{{"name":"spark-0","reachable":true,"free_bytes":900000,"cores":[{{"name":"Qwen3.8-gb10-tp2","files":[{{"name":"qwen.safetensors","size":8192}}],"verified":true,"bytes":8192}}]}},{{"name":"spark-1","reachable":true,"free_bytes":800000,"cores":[{{"name":"Qwen3.8-gb10-tp2","files":[{{"name":"qwen.safetensors","size":8192}}],"verified":false,"bytes":8192}}]}}]}}'
  exit 0
fi
if [ "$1" = "models" ] && ( [ "$2" = "remove" ] || [ "$2" = "gc" ] ); then
  echo "CALLED:$*" > "{exec_marker}"
  exit 0
fi
exit 1
"#,
        running_flag = running_flag.display(),
        cold_core = cold_model.join("model.safetensors").display(),
        exec_marker = exec_marker.display(),
    );
    std::fs::write(&fake_bin, script).unwrap();
    let mut perms = std::fs::metadata(&fake_bin).unwrap().permissions();
    perms.set_mode(0o755);
    std::fs::set_permissions(&fake_bin, perms).unwrap();

    let store = Arc::new(Store::new());
    store.ingest(&crate::flare::Sample {
        cluster: "sparks".into(),
        at: 1000,
        nodes: vec![
            crate::flare::SampleNode {
                name: "spark-0".into(),
                reachable: true,
                error: None,
                gpus: Vec::new(),
                groups: Vec::new(),
                agent: None,
            },
            crate::flare::SampleNode {
                name: "spark-1".into(),
                reachable: true,
                error: None,
                gpus: Vec::new(),
                groups: Vec::new(),
                agent: None,
            },
        ],
    });
    let ta = TestApp::builder("dry-run")
        .dir(state_dir.clone())
        .state_dir(state_dir.clone())
        .scoped_key("reader", KeyScope::Read)
        .scoped_key("admin", KeyScope::Admin)
        .store(store)
        .flare(Flare::cli(fake_bin, Some("sparks".into()), Vec::new()))
        .with_config(|cfg| {
            cfg.catalog.models_dir = cold.clone();
            cfg.catalog.cores_dir = Some(local_cores.clone());
            cfg.topology.nodes = vec!["spark-0".into(), "spark-1".into()];
            cfg.ssh.nodes.insert("spark-1".into(), "192.0.2.11".into());
        })
        .build();
    let (app, r) = (ta.app.clone(), ta.router.clone());
    let read_secret = ta.key("reader").to_owned();
    let admin_secret = ta.key("admin").to_owned();

    // 1. Auth scope stays Admin even with `dry_run: true`.
    let (st, _) = post_json(
        &r,
        "/api/models/delete",
        &read_secret,
        r#"{"dir_name":"alpha-model","dry_run":true}"#,
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN);

    // 2. Hold a FleetLease externally: dry-run previews MUST succeed with a fleet-busy warning
    //    (without taking/stealing the lease or failing 409).
    let held_lease = app.fleet_lease.try_acquire("test", "external op").unwrap();

    // 2a. POST /api/models/delete dry_run: succeeds without confirm=true, preserves directory, no audit.
    let (st, del_prev) = post_json(
        &r,
        "/api/models/delete",
        &admin_secret,
        r#"{"dir_name":"alpha-model","target":"models","dry_run":true}"#,
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{del_prev}");
    assert_eq!(del_prev["dry_run"], true);
    assert_eq!(del_prev["action"], "models_delete");
    assert_eq!(del_prev["file_count"], 2);
    assert_eq!(del_prev["weight_files"], 1);
    assert_eq!(
        del_prev["would_free_bytes"],
        4096 + r#"{"arch":"test"}"#.len() as u64
    );
    assert!(del_prev["fingerprint"].as_str().is_some());
    assert!(
        del_prev["warnings"]
            .as_array()
            .unwrap()
            .iter()
            .any(|w| w.as_str().unwrap_or("").contains("fleet is currently busy"))
    );
    assert!(cold_model.exists(), "dry_run delete must not remove files");

    // 2b. POST /api/cores/relocate dry_run (cold_storage & node): previews commands without copying/deleting.
    let (st, rel_cold) = post_json(
        &r,
        "/api/cores/relocate",
        &admin_secret,
        r#"{"dir_name":"beta-core","destination":"cold_storage","delete_source":true,"dry_run":true}"#,
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{rel_cold}");
    assert_eq!(rel_cold["dry_run"], true);
    assert_eq!(rel_cold["action"], "cores_relocate");
    assert_eq!(rel_cold["destination"], "cold_storage");
    assert_eq!(
        rel_cold["would_free_source_bytes"],
        2048 + r#"{"arch":"beta"}"#.len() as u64
    );
    assert_eq!(rel_cold["commands"].as_array().unwrap().len(), 2);
    assert!(
        !cold.join("beta-core").exists(),
        "dry_run relocate must not copy"
    );
    assert!(
        local_core.exists(),
        "dry_run relocate must not delete source"
    );

    let (st, rel_node) = post_json(
        &r,
        "/api/cores/relocate",
        &admin_secret,
        r#"{"dir_name":"beta-core","destination":"node","target_node":"spark-1","delete_source":false,"dry_run":true}"#,
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{rel_node}");
    assert_eq!(rel_node["dry_run"], true);
    assert_eq!(rel_node["target_node"], "spark-1");
    assert_eq!(rel_node["would_free_source_bytes"], 0);
    assert!(
        rel_node["commands"].as_array().unwrap()[1]
            .as_str()
            .unwrap()
            .contains("rsync")
    );

    // 2c. POST /api/cores/remove dry_run: succeeds without confirm=true, does not invoke flare CLI.
    let (st, rm_prev) = post_json(
        &r,
        "/api/cores/remove",
        &admin_secret,
        r#"{"spec":"Qwen3.8@gb10-tp2","nodes":["spark-0","spark-1"],"dry_run":true}"#,
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{rm_prev}");
    assert_eq!(rm_prev["dry_run"], true);
    assert_eq!(rm_prev["action"], "cores_remove");
    assert_eq!(rm_prev["would_free_bytes"], 16384);
    assert_eq!(rm_prev["targets"].as_array().unwrap().len(), 2);

    // 2d. POST /api/cores/gc dry_run: does not invoke flare CLI, reports per-node cache summary.
    let (st, gc_prev) = post_json(
        &r,
        "/api/cores/gc",
        &admin_secret,
        r#"{"prune":true,"downloads":true,"nodes":["spark-0","spark-1"],"dry_run":true}"#,
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{gc_prev}");
    assert_eq!(gc_prev["dry_run"], true);
    assert_eq!(gc_prev["action"], "cores_gc");
    assert_eq!(gc_prev["targets"][0]["cached_bytes"], 8192);
    assert_eq!(gc_prev["targets"][1]["unverified_cores"], 1);
    assert!(
        gc_prev["targets"][0]["command"]
            .as_str()
            .unwrap()
            .contains("--prune")
    );

    assert!(
        !exec_marker.exists(),
        "dry_run must NEVER invoke flare models remove/gc"
    );
    let audit_text = std::fs::read_to_string(state_dir.join("audit.jsonl")).unwrap_or_default();
    for forbidden in [
        "model_deleted",
        "core_relocated",
        "cores_removed",
        "cores_gc",
    ] {
        assert!(
            !audit_text.contains(forbidden),
            "dry_run must not write destructive audit event '{forbidden}': {audit_text}"
        );
    }

    drop(held_lease);

    // 3. Safety guards STILL reject on `dry_run: true`:
    // 3a. Existing cold-storage destination rejects with 409.
    std::fs::create_dir_all(cold.join("beta-core")).unwrap();
    let (st, _) = post_json(
        &r,
        "/api/cores/relocate",
        &admin_secret,
        r#"{"dir_name":"beta-core","destination":"cold_storage","dry_run":true}"#,
    )
    .await;
    assert_eq!(st, StatusCode::CONFLICT);
    let _ = std::fs::remove_dir_all(cold.join("beta-core"));

    // 3b. Running group using the model/fleet rejects delete, remove, and gc --prune with 409!
    std::fs::write(&running_flag, "1").unwrap();
    app.invalidate().await;
    let (st, _) = post_json(
        &r,
        "/api/models/delete",
        &admin_secret,
        r#"{"dir_name":"alpha-model","target":"models","dry_run":true}"#,
    )
    .await;
    assert_eq!(st, StatusCode::CONFLICT);
    let (st, _) = post_json(
        &r,
        "/api/cores/remove",
        &admin_secret,
        r#"{"spec":"Qwen3.8@gb10-tp2","dry_run":true}"#,
    )
    .await;
    assert_eq!(st, StatusCode::CONFLICT);
    let (st, _) = post_json(
        &r,
        "/api/cores/gc",
        &admin_secret,
        r#"{"prune":true,"dry_run":true}"#,
    )
    .await;
    assert_eq!(st, StatusCode::CONFLICT);

    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn models_delete_reports_exact_freed_bytes_past_preview_depth_cap() {
    let dir = std::env::temp_dir().join(format!("chaldea-r2-exact-bytes-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let models_dir = dir.join("models");
    let state_dir = dir.join("state");
    std::fs::create_dir_all(&models_dir).unwrap();
    std::fs::create_dir_all(&state_dir).unwrap();

    // Create a 12-level nested directory with 10,000 bytes at each level (120,000 bytes total).
    // Preview caps at depth 8 (< 120,000 + truncated=true), whereas confirm delete must
    // report the exact 120,000 bytes with truncated=false in both HTTP response and audit.jsonl.
    let mut cur = models_dir.join("deeponly");
    for level in 0..12 {
        std::fs::create_dir_all(&cur).unwrap();
        std::fs::write(cur.join(format!("f{level}.bin")), vec![1u8; 10_000]).unwrap();
        cur = cur.join(format!("d{level}"));
    }

    let ta = TestApp::builder("r2-exact-bytes")
        .dir(state_dir.clone())
        .state_dir(state_dir.clone())
        .with_config(|cfg| cfg.catalog.models_dir = models_dir.clone())
        .build();
    let (router, admin_key) = (&ta.router, &ta.key);

    let (dry_st, dry_body) = post_json(
        router,
        "/api/models/delete",
        admin_key,
        r#"{"dir_name":"deeponly","dry_run":true}"#,
    )
    .await;
    assert_eq!(dry_st, StatusCode::OK, "{dry_body}");
    assert_eq!(dry_body["truncated"], true);
    assert!(
        dry_body["would_free_bytes"].as_u64().unwrap_or(0) < 120_000,
        "preview should be depth-capped lower bound: {dry_body}"
    );

    let (del_st, del_body) = post_json(
        router,
        "/api/models/delete",
        admin_key,
        r#"{"dir_name":"deeponly","confirm":true}"#,
    )
    .await;
    assert_eq!(del_st, StatusCode::OK, "{del_body}");
    assert_eq!(
        del_body["freed_bytes"], 120_000,
        "r-2: confirm delete must report exact freed_bytes: {del_body}"
    );
    assert_eq!(del_body["truncated"], false);

    let audit_text = std::fs::read_to_string(state_dir.join("audit.jsonl")).unwrap();
    assert!(
        audit_text.contains("\"freed_bytes\":120000"),
        "r-2: audit.jsonl must record exact freed_bytes: {audit_text}"
    );

    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn catalog_local_dirs_and_inventory_report_exact_bytes_past_preview_cap() {
    let dir = std::env::temp_dir().join(format!("chaldea-u2-catalog-bytes-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let models_dir = dir.join("models");
    let cores_dir = dir.join("cores");
    let state_dir = dir.join("state");
    std::fs::create_dir_all(&models_dir).unwrap();
    std::fs::create_dir_all(&cores_dir).unwrap();
    std::fs::create_dir_all(&state_dir).unwrap();

    // Create a visible core directory whose bytes live across 12 nested levels (past preview
    // depth cap 8) inside a `.git` subtree (which fingerprint walker skips). Both
    // `/api/catalog/cores` local_dirs[].bytes and `/api/catalog/inventory` bytes must report
    // the exact 120,000 bytes (u-2).
    let mut cur = cores_dir.join("vis").join(".git");
    for level in 0..12 {
        std::fs::create_dir_all(&cur).unwrap();
        std::fs::write(cur.join(format!("obj{level}.bin")), vec![2u8; 10_000]).unwrap();
        cur = cur.join(format!("d{level}"));
    }

    let ta = TestApp::builder("u2-catalog-bytes")
        .dir(state_dir.clone())
        .state_dir(state_dir.clone())
        .with_config(|cfg| {
            cfg.catalog.models_dir = models_dir.clone();
            cfg.catalog.cores_dir = Some(cores_dir.clone());
        })
        .build();
    let (router, admin) = (&ta.router, &ta.key);

    let (cores_st, cores_body) = get_json(router, "/api/catalog/cores", Some(admin)).await;
    assert_eq!(cores_st, StatusCode::OK, "{cores_body}");
    let vis_local = cores_body["local_dirs"]
        .as_array()
        .unwrap()
        .iter()
        .find(|d| d["dir_name"] == "vis")
        .expect("vis listed in local_dirs");
    assert_eq!(
        vis_local["bytes"], 120_000,
        "u-2: local_dirs[].bytes must be exact past preview depth cap: {vis_local}"
    );

    let (inv_st, inv_body) = get_json(router, "/api/catalog/inventory", Some(admin)).await;
    assert_eq!(inv_st, StatusCode::OK, "{inv_body}");
    let vis_inv = inv_body["local_cores_dir"]["items"]
        .as_array()
        .unwrap()
        .iter()
        .find(|d| d["dir_name"] == "vis")
        .expect("vis listed in inventory local_cores_dir");
    assert_eq!(
        vis_inv["bytes"], 120_000,
        "u-2: inventory bytes must be exact past preview depth cap: {vis_inv}"
    );

    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test(flavor = "multi_thread")]
async fn start_only_service_does_not_block_maintenance_and_relocate_returns_202_job() {
    let dir = std::env::temp_dir().join(format!("chaldea-svc-reloc-reg-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let cores_dir = dir.join("cores");
    let cold_dir = dir.join("cold");
    std::fs::create_dir_all(cores_dir.join("demo-core")).unwrap();
    std::fs::write(cores_dir.join("demo-core/weights.bin"), b"weights").unwrap();
    std::fs::create_dir_all(&cold_dir).unwrap();

    let svc_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let svc_addr = svc_listener.local_addr().unwrap();
    let svc_router = axum::Router::new().route(
        "/health",
        axum::routing::get(|| async { (StatusCode::OK, "ok") }),
    );
    let svc_srv = tokio::spawn(async move {
        let _ = axum::serve(svc_listener, svc_router).await;
    });

    std::fs::create_dir_all(dir.join("cluster")).unwrap();
    let ta = TestApp::builder("svc-reloc-reg")
        .dir(dir.clone())
        .flare(fake_flare(vec![(
            "FAKE_FLARE_STATE".into(),
            dir.join("cluster").display().to_string(),
        )]))
        .with_config(|cfg| {
            cfg.flare = fake_flare_path();
            cfg.orbit_backend = crate::config::OrbitBackend::Cli;
            cfg.ups.enabled = false;
            cfg.catalog.cores_dir = Some(cores_dir.clone());
            cfg.catalog.models_dir = cold_dir.clone();
            cfg.services = vec![ServiceConfig {
                id: "start-only-svc".into(),
                name: Some("Start Only".into()),
                kind: crate::config::ServiceKind::Http,
                driver: crate::config::ServiceDriver::Command,
                node: Some("localhost".into()),
                url: format!("http://{svc_addr}"),
                health_path: Some("/health".into()),
                start: vec!["true".into()],
                stop: vec![],
                ..ServiceConfig::default()
            }];
        })
        .build();
    let (app, r, admin_key) = (ta.app.clone(), ta.router.clone(), ta.key.clone());

    // Probe the start-only command service so its status is `ready`.
    let svc = app.services.list_configs().into_iter().next().unwrap();
    let st = crate::services::probe_once(&svc, &std::collections::HashMap::new()).await;
    assert_eq!(st.state, "ready");
    app.services.set_status(st);

    // 1. Unified workload walker classifies start-only service as unmanageable, NOT stoppable,
    //    so maintenance idle check succeeds rather than telling the operator to stop it.
    let cached = crate::workload::snapshot_cached(&app);
    assert!(cached.stoppable_services.is_empty());
    assert_eq!(cached.unmanageable_services, vec!["start-only-svc"]);
    assert!(
        crate::maint::check_cluster_idle(&app, false, "running OS/firmware maintenance").is_ok()
    );

    // 2. POST /api/cores/relocate (dry_run: false) returns 202 Accepted with an async DownloadJob.
    let (status, body) = post_json(
        &r,
        "/api/cores/relocate",
        &admin_key,
        r#"{"dir_name":"demo-core","destination":"cold_storage","delete_source":true,"dry_run":false}"#,
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    assert_eq!(body["ok"], true);
    assert_eq!(body["job"]["mode"], "relocate");
    let job_id = body["job"]["id"].as_u64().unwrap();
    let done = wait_for(
        Duration::from_secs(5),
        DEFAULT_POLL_INTERVAL,
        "relocate job completion",
        || async {
            let (cur, _) = app.catalog.download_snapshot();
            cur.filter(|j| j.id == job_id && j.state != crate::catalog::DownloadState::Running)
        },
    )
    .await;
    assert_eq!(
        done.state,
        crate::catalog::DownloadState::Succeeded,
        "{done:?}"
    );
    assert!(app.fleet_lease.current().is_none());
    assert!(!cores_dir.join("demo-core").exists());
    assert_eq!(
        std::fs::read(cold_dir.join("demo-core/weights.bin")).unwrap(),
        b"weights"
    );

    svc_srv.abort();
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn ignition_validate_help_build_cancel_and_busy_node_guard() {
    use std::os::unix::fs::PermissionsExt;

    let dir = std::env::temp_dir().join(format!(
        "chaldea-ignition-api-{}",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    let models_dir = dir.join("models");
    let recipes_repo = dir.join("recipes-main");
    let recipe_dir = recipes_repo.join("hyperflare_recipes/recipes/qwen38");
    let state_dir = dir.join("state");
    std::fs::create_dir_all(&models_dir).unwrap();
    std::fs::create_dir_all(&recipe_dir).unwrap();
    std::fs::create_dir_all(&state_dir).unwrap();

    // Seed one local TP1 recipe in a local recipe source (no network needed).
    std::fs::write(
        recipe_dir.join("recipe.py"),
        r#"
Recipe(
    name="qwen3.8-27b",
    served_model_name="Qwen3.8-27B",
    context=131072,
    ranks={1: None},
    checkpoints=[
        Checkpoint(
            alias="qwen3.8-27b",
            repository="Qwen/Qwen3.8-27B",
            revision="abc12345",
            stored_bytes=18 << 30,
            device_bytes=20 << 30,
        )
    ],
)
"#,
    )
    .unwrap();

    let local_node = crate::sys::hostname_short();
    let running_flag = dir.join("node-busy.flag");
    let fake_flare = dir.join("fake-flare.sh");
    let flare_script = format!(
        r#"#!/bin/sh
if [ "$1" = "orbit" ] && [ "$2" = "ls" ]; then
  if [ -f "{busy}" ]; then
    echo '{{"cluster":"sparks","saved":[{{"name":"grp-a","core":"c1","state":"running","nodes":["{node}"]}}],"nodes":[{{"name":"{node}","reachable":true,"groups":[{{"id":"l1","name":"grp-a","rank":0,"running":true,"exit":null,"uptime_seconds":10,"model":"M"}}]}}]}}'
  else
    echo '{{"cluster":"sparks","saved":[{{"name":"grp-a","core":"c1","state":"stopped","nodes":["{node}"]}}],"nodes":[{{"name":"{node}","reachable":true,"groups":[]}}]}}'
  fi
  exit 0
fi
if [ "$1" = "orbit" ] && [ "$2" = "status" ]; then
  echo '{{"cluster":"sparks","nodes":[{{"name":"{node}","reachable":true,"free_bytes":500000000000}}]}}'
  exit 0
fi
if [ "$1" = "orbit" ] && [ "$2" = "cores" ]; then
  echo '{{"cluster":"sparks","nodes":[{{"name":"{node}","reachable":true,"free_bytes":500000000000,"cores":[]}}]}}'
  exit 0
fi
exit 0
"#,
        busy = running_flag.display(),
        node = local_node,
    );
    std::fs::write(&fake_flare, flare_script).unwrap();
    let mut fp = std::fs::metadata(&fake_flare).unwrap().permissions();
    fp.set_mode(0o755);
    std::fs::set_permissions(&fake_flare, fp).unwrap();

    // Fake ignition binary supporting `--help`, fast success, and slow sleep for cancel test.
    let slow_flag = dir.join("slow.flag");
    let fake_ignition = dir.join("fake-ignition.sh");
    let ign_script = format!(
        r#"#!/bin/sh
for arg in "$@"; do
  if [ "$arg" = "--help" ]; then
    echo "usage: ignition export $2 [--mtp-draft-tokens N]"
    exit 0
  fi
done
echo "phase 1: loading $2"
if [ -f "{slow}" ]; then
  sleep 30
fi
echo "phase 2: exported $2"
exit 0
"#,
        slow = slow_flag.display()
    );
    std::fs::write(&fake_ignition, ign_script).unwrap();
    let mut ip = std::fs::metadata(&fake_ignition).unwrap().permissions();
    ip.set_mode(0o755);
    std::fs::set_permissions(&fake_ignition, ip).unwrap();

    let store = Arc::new(Store::new());
    store.ingest(&crate::flare::Sample {
        cluster: "sparks".into(),
        at: 1000,
        nodes: vec![crate::flare::SampleNode {
            name: local_node.clone(),
            reachable: true,
            error: None,
            gpus: vec![crate::flare::Gpu {
                index: 0,
                name: "GB10".into(),
                revision: "gb10".into(),
                memory_total: 128u64 << 30,
                memory_free: 124u64 << 30,
                utilization: Some(0),
                memory_utilization: None,
                temperature: Some(35),
                clock_mhz: None,
                group: None,
                integrated: Some(true),
            }],
            groups: Vec::new(),
            agent: None,
        }],
    });

    let ta = TestApp::builder("ignition-api")
        .dir(state_dir.clone())
        .state_dir(state_dir.clone())
        .scoped_key("reader", KeyScope::Read)
        .scoped_key("admin", KeyScope::Admin)
        .store(store)
        .flare(Flare::cli(fake_flare, Some("sparks".into()), Vec::new()))
        .with_config(|cfg| {
            cfg.catalog.models_dir = models_dir.clone();
            cfg.catalog.recipes = vec![crate::config::RecipeSourceConfig {
                name: "main".into(),
                repo: None,
                branch: "main".into(),
                local_path: Some(recipes_repo.clone()),
                baseline: Some(true),
            }];
            cfg.topology.nodes = vec![local_node.clone()];
        })
        .build();
    ta.app
        .catalog
        .ignition
        .set_bin_override_for_test(fake_ignition);
    let (app, r) = (ta.app.clone(), ta.router.clone());
    let read_key = ta.key("reader").to_owned();
    let admin_key = ta.key("admin").to_owned();

    // 1. Validate matches recipe, computes VRAM fit, and produces a TP1 command preview.
    let (st, val) = post_json(
        &r,
        "/api/catalog/ignition/validate",
        &read_key,
        r#"{"model":"Qwen/Qwen3.8-27B@abc12345"}"#,
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{val}");
    assert_eq!(val["status"], "ready");
    assert_eq!(val["ignitable"], true);
    assert_eq!(val["single_node_managed"], true);
    assert_eq!(val["recommended_tp"], 1);
    assert_eq!(val["fit_verdict"], "fits_single_node");
    assert_eq!(val["primary_match"]["alias"], "qwen3.8-27b");

    // 2. Per-recipe `--help` probe succeeds with read scope.
    let (st, help) = get_json(
        &r,
        "/api/catalog/ignition/help?model=qwen3.8-27b&kind=llm",
        Some(&read_key),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{help}");
    assert!(
        help["output"]
            .as_str()
            .unwrap_or("")
            .contains("--mtp-draft-tokens")
    );

    // 3. Build requires Admin scope.
    let (st, _) = post_json(
        &r,
        "/api/catalog/ignition/build",
        &read_key,
        r#"{"model":"qwen3.8-27b"}"#,
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN);

    // 4. Busy target node refuses build with 409 Conflict.
    std::fs::write(&running_flag, b"1").unwrap();
    let (st, busy_body) = post_json(
        &r,
        "/api/catalog/ignition/build",
        &admin_key,
        &format!(r#"{{"node":"{local_node}","model":"qwen3.8-27b","verbose":true}}"#),
    )
    .await;
    assert_eq!(st, StatusCode::CONFLICT, "{busy_body}");
    let _ = std::fs::remove_file(&running_flag);

    // 5. Fast build runs to completion and records log lines + history.
    let (st, started) = post_json(
        &r,
        "/api/catalog/ignition/build",
        &admin_key,
        &format!(r#"{{"node":"{local_node}","model":"qwen3.8-27b","verbose":true}}"#),
    )
    .await;
    assert_eq!(st, StatusCode::ACCEPTED, "{started}");
    let job_id = started["job"]["id"].as_u64().unwrap();
    let done = wait_for(
        Duration::from_secs(5),
        DEFAULT_POLL_INTERVAL,
        "ignition build completion",
        || async {
            app.catalog
                .ignition
                .get_job(job_id)
                .filter(|j| j.state != crate::catalog::IgnitionStateKind::Running)
        },
    )
    .await;
    assert_eq!(done.state, crate::catalog::IgnitionStateKind::Succeeded);
    assert!(done.log.iter().any(|l| l.contains("exported qwen3.8-27b")));

    // 6. Slow build using a local checkpoint under `models_dir` blocks `control::start`,
    //    `maint::check_cluster_idle`, `POST /api/models/delete`, and `POST /api/cores/remove`
    //    on the same node, while `GET /api/catalog/ignition/help` enforces its 2-slot cap (429),
    //    and cancels cleanly.
    let local_ckpt = models_dir.join("Qwen3.8-27B");
    std::fs::create_dir_all(&local_ckpt).unwrap();
    std::fs::write(local_ckpt.join("config.json"), b"{}").unwrap();

    std::fs::write(&slow_flag, b"1").unwrap();
    let (st, slow_started) = post_json(
        &r,
        "/api/catalog/ignition/build",
        &admin_key,
        &format!(
            r#"{{"node":"{local_node}","model":"{}"}}"#,
            local_ckpt.display()
        ),
    )
    .await;
    assert_eq!(st, StatusCode::ACCEPTED, "{slow_started}");
    let slow_id = slow_started["job"]["id"].as_u64().unwrap();

    // Attempting to start a group on `local_node` must be refused while Ignition is active there.
    let start_err = crate::control::start(&app, "grp-a", "test")
        .await
        .expect_err("control::start on active Ignition node must refuse");
    assert!(
        matches!(start_err, crate::control::Refusal::State(ref m) if m.contains("Ignition")),
        "expected Ignition refusal, got {start_err:?}"
    );

    // Non-forced maintenance cluster-idle check must refuse while Ignition is active.
    let idle_err = crate::maint::check_cluster_idle(&app, false, "upgrade")
        .expect_err("check_cluster_idle must refuse while Ignition is running");
    assert!(
        format!("{idle_err:?}").contains("Ignition"),
        "expected Ignition idle refusal, got {idle_err:?}"
    );

    // Deleting the local checkpoint directory being read by Ignition must refuse with 409.
    let (st, del_busy) = post_json(
        &r,
        "/api/models/delete",
        &admin_key,
        r#"{"dir_name":"Qwen3.8-27B","target":"models","confirm":true}"#,
    )
    .await;
    assert_eq!(st, StatusCode::CONFLICT, "{del_busy}");

    // Removing a core on the node running Ignition must refuse with 409 (case-insensitively).
    let (st, rm_busy) = post_json(
        &r,
        "/api/cores/remove",
        &admin_key,
        &format!(
            r#"{{"spec":"org/sample@main","nodes":["{}"],"confirm":true}}"#,
            local_node.to_ascii_uppercase()
        ),
    )
    .await;
    assert_eq!(st, StatusCode::CONFLICT, "{rm_busy}");

    // Starting a controller flare download or pushing a core onto the active Ignition Spark
    // must also refuse with 409.
    let (st, dl_busy) = post_json(
        &r,
        "/api/downloads",
        &admin_key,
        r#"{"repository":"Qwen/Qwen3.8-27B","revision":"main","mode":"flare"}"#,
    )
    .await;
    assert_eq!(st, StatusCode::CONFLICT, "{dl_busy}");

    let (st, push_busy) = post_json(
        &r,
        "/api/cores/push",
        &admin_key,
        &format!(
            r#"{{"core":"org/sample@main","nodes":["{}"]}}"#,
            local_node.to_ascii_uppercase()
        ),
    )
    .await;
    assert_eq!(st, StatusCode::CONFLICT, "{push_busy}");

    // Ignition SSE subscriber count is surfaced on `/api/self-metrics?format=json`.
    let _ign_sub = app.catalog.ignition.subscribe();
    let (st, self_metrics) = get_json(&r, "/api/self-metrics?format=json", Some(&read_key)).await;
    assert_eq!(st, StatusCode::OK, "{self_metrics}");
    assert_eq!(self_metrics["sse_subscribers"]["ignition"], 1);
    drop(_ign_sub);

    // Concurrent `--help` cap returns 429 Too Many Requests when all permits are held.
    {
        let _p1 = app.catalog.ignition.help_semaphore().try_acquire().unwrap();
        let _p2 = app.catalog.ignition.help_semaphore().try_acquire().unwrap();
        let (st, body) = get_json(
            &r,
            "/api/catalog/ignition/help?model=qwen3.8-27b&kind=llm",
            Some(&read_key),
        )
        .await;
        assert_eq!(st, StatusCode::TOO_MANY_REQUESTS, "{body}");
    }

    let (st, _) = post_json(&r, "/api/catalog/ignition/cancel", &admin_key, "{}").await;
    assert_eq!(st, StatusCode::ACCEPTED);
    let cancelled = wait_for(
        Duration::from_secs(5),
        DEFAULT_POLL_INTERVAL,
        "ignition cancel completion",
        || async {
            app.catalog
                .ignition
                .get_job(slow_id)
                .filter(|j| j.state != crate::catalog::IgnitionStateKind::Running)
        },
    )
    .await;
    assert_eq!(
        cancelled.state,
        crate::catalog::IgnitionStateKind::Cancelled
    );

    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ignition_and_control_start_multithread_race_never_deadlocks() {
    use std::os::unix::fs::PermissionsExt;

    let dir = std::env::temp_dir().join(format!(
        "chaldea-ignition-mt-race-{}",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    let state_dir = dir.join("state");
    let models_dir = dir.join("models");
    std::fs::create_dir_all(&state_dir).unwrap();
    std::fs::create_dir_all(&models_dir).unwrap();
    let local_node = crate::sys::hostname_short();

    let fake_flare = dir.join("fake-flare.sh");
    std::fs::write(
        &fake_flare,
        format!(
            "#!/bin/sh\n\
             if [ \"$1\" = \"orbit\" ] && [ \"$2\" = \"ls\" ]; then\n\
               echo '{{\"cluster\":\"sparks\",\"saved\":[{{\"name\":\"grp-a\",\"core\":\"c1\",\"state\":\"stopped\",\"nodes\":[\"{node}\"]}}],\"nodes\":[{{\"name\":\"{node}\",\"reachable\":true,\"groups\":[]}}]}}'\n\
               exit 0\n\
             fi\n\
             if [ \"$1\" = \"orbit\" ] && [ \"$2\" = \"cores\" ]; then\n\
               echo '{{\"cluster\":\"sparks\",\"nodes\":[{{\"name\":\"{node}\",\"reachable\":true,\"free_bytes\":500000000000,\"cores\":[]}}]}}'\n\
               exit 0\n\
             fi\n\
             exit 1\n",
            node = local_node,
        ),
    )
    .unwrap();
    let mut fp = std::fs::metadata(&fake_flare).unwrap().permissions();
    fp.set_mode(0o755);
    std::fs::set_permissions(&fake_flare, fp).unwrap();

    let fake_ignition = dir.join("fake-ignition.sh");
    std::fs::write(&fake_ignition, "#!/bin/sh\necho ok\nexit 0\n").unwrap();
    let mut ip = std::fs::metadata(&fake_ignition).unwrap().permissions();
    ip.set_mode(0o755);
    std::fs::set_permissions(&fake_ignition, ip).unwrap();

    let ta = TestApp::builder("ignition-mt-race")
        .dir(state_dir.clone())
        .state_dir(state_dir.clone())
        .flare(Flare::cli(fake_flare, Some("sparks".into()), Vec::new()))
        .with_config(|cfg| {
            cfg.catalog.models_dir = models_dir.clone();
            cfg.topology.nodes = vec![local_node.clone()];
        })
        .build();
    ta.app
        .catalog
        .ignition
        .set_bin_override_for_test(fake_ignition);
    let app = ta.app.clone();

    tokio::time::timeout(Duration::from_secs(10), async {
        for _ in 0..12 {
            let app_a = app.clone();
            let app_b = app.clone();
            let node_a = local_node.clone();
            let task_a = tokio::spawn(async move {
                crate::catalog::start_ignition_build(
                    &app_a,
                    "test",
                    crate::catalog::IgnitionBuildRequest {
                        node: Some(node_a),
                        nodes: None,
                        tp_size: None,
                        spec: crate::catalog::IgnitionCommandSpec {
                            model: "qwen3.8-27b".into(),
                            ..crate::catalog::IgnitionCommandSpec::default()
                        },
                    },
                )
                .await
            });
            let task_b = tokio::spawn(async move {
                crate::control::start(&app_b, "grp-a", "test").await
            });
            let (res_a, res_b) = tokio::join!(task_a, task_b);
            let res_a = res_a.expect("ignition task panicked");
            let res_b = res_b.expect("control task panicked");

            assert!(
                !(res_a.is_ok() && res_b.is_ok()),
                "Ignition build and control::start must never both succeed simultaneously on the same node"
            );
            if let Ok(job) = res_a {
                let _ = wait_for(
                    Duration::from_secs(3),
                    DEFAULT_POLL_INTERVAL,
                    "race ignition completion",
                    || async {
                        app.catalog
                            .ignition
                            .get_job(job.id)
                            .filter(|j| j.state != crate::catalog::IgnitionStateKind::Running)
                    },
                )
                .await;
            }
            if let Ok(op) = res_b {
                let _ = wait_for(
                    Duration::from_secs(3),
                    DEFAULT_POLL_INTERVAL,
                    "race control completion",
                    || async {
                        app.control.snapshot().filter(|cur| {
                            cur.id == op.id && cur.state != crate::control::OperationState::Running
                        })
                    },
                )
                .await;
            }
        }
    })
    .await
    .expect("multi-thread concurrent Ignition + control::start race must complete without deadlock");

    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn ignition_remote_peer_local_path_honors_shared_models_mount() {
    use std::os::unix::fs::PermissionsExt;

    let dir = std::env::temp_dir().join(format!(
        "chaldea-ignition-remote-shared-{}",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    let state_dir = dir.join("state");
    let models_dir = dir.join("models");
    let recipes_repo = dir.join("recipes");
    let recipe_dir = recipes_repo.join("hyperflare_recipes/recipes/qwen38");
    let local_ckpt = models_dir.join("Qwen3.8-27B");
    std::fs::create_dir_all(&state_dir).unwrap();
    std::fs::create_dir_all(&local_ckpt).unwrap();
    std::fs::create_dir_all(&recipe_dir).unwrap();
    std::fs::write(local_ckpt.join("config.json"), b"{}").unwrap();
    std::fs::write(
        recipe_dir.join("recipe.py"),
        r#"
Recipe(
    name="qwen3.8-27b",
    served_model_name="Qwen3.8-27B",
    context=131072,
    ranks={1: None},
    checkpoints=[
        Checkpoint(
            alias="qwen3.8-27b",
            repository="Qwen/Qwen3.8-27B",
            revision="abc12345",
            stored_bytes=18 << 30,
            device_bytes=20 << 30,
        )
    ],
)
"#,
    )
    .unwrap();

    let local_node = crate::sys::hostname_short();
    let peer_node = "spark-peer";
    let fake_flare = dir.join("fake-flare.sh");
    std::fs::write(
        &fake_flare,
        format!(
            "#!/bin/sh\n\
             if [ \"$1\" = \"orbit\" ] && [ \"$2\" = \"ls\" ]; then\n\
               echo '{{\"cluster\":\"sparks\",\"nodes\":[{{\"name\":\"{local}\",\"reachable\":true,\"groups\":[]}}]}}'\n\
               exit 0\n\
             fi\n\
             exit 0\n",
            local = local_node,
        ),
    )
    .unwrap();
    let mut fp = std::fs::metadata(&fake_flare).unwrap().permissions();
    fp.set_mode(0o755);
    std::fs::set_permissions(&fake_flare, fp).unwrap();

    // 1. Without `topology.shared_models_mount` on a local filesystem, targeting a peer Spark
    //    with an absolute `models_dir` path is rejected with 400 Bad Request.
    let ta_local = TestApp::builder("ignition-remote-local-only")
        .dir(state_dir.join("local"))
        .state_dir(state_dir.join("local"))
        .scoped_key("admin", KeyScope::Admin)
        .flare(Flare::cli(
            fake_flare.clone(),
            Some("sparks".into()),
            Vec::new(),
        ))
        .with_config(|cfg| {
            cfg.catalog.models_dir = models_dir.clone();
            cfg.catalog.recipes = vec![crate::config::RecipeSourceConfig {
                name: "main".into(),
                repo: None,
                branch: "main".into(),
                local_path: Some(recipes_repo.clone()),
                baseline: Some(true),
            }];
            cfg.topology.nodes = vec![local_node.clone(), peer_node.to_owned()];
            cfg.topology.shared_models_mount = None;
        })
        .build();
    let admin_local = ta_local.key("admin").to_owned();
    let (st, body) = post_json(
        &ta_local.router,
        "/api/catalog/ignition/build",
        &admin_local,
        &format!(
            r#"{{"node":"{peer_node}","model":"{}"}}"#,
            local_ckpt.display()
        ),
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST, "{body}");
    assert!(
        body["error"]
            .as_str()
            .unwrap_or("")
            .contains("only mounted on the controller"),
        "{body}"
    );

    // 2. With `topology.shared_models_mount` covering `models_dir`, `validate` advertises
    //    `models_dir_shared: true` and `build` accepts the absolute path for the peer Spark
    //    (advancing past the shared-mount check to the Orbit idle/liveness check -> 409).
    let ta_shared = TestApp::builder("ignition-remote-shared-mount")
        .dir(state_dir.join("shared"))
        .state_dir(state_dir.join("shared"))
        .scoped_key("admin", KeyScope::Admin)
        .flare(Flare::cli(fake_flare, Some("sparks".into()), Vec::new()))
        .with_config(|cfg| {
            cfg.catalog.models_dir = models_dir.clone();
            cfg.catalog.recipes = vec![crate::config::RecipeSourceConfig {
                name: "main".into(),
                repo: None,
                branch: "main".into(),
                local_path: Some(recipes_repo.clone()),
                baseline: Some(true),
            }];
            cfg.topology.nodes = vec![local_node.clone(), peer_node.to_owned()];
            cfg.topology.shared_models_mount = Some(models_dir.clone());
        })
        .build();
    let admin_shared = ta_shared.key("admin").to_owned();
    let (st, val) = post_json(
        &ta_shared.router,
        "/api/catalog/ignition/validate",
        &admin_shared,
        r#"{"model":"qwen3.8-27b"}"#,
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{val}");
    assert_eq!(val["models_dir_shared"], true, "{val}");

    let (st, body) = post_json(
        &ta_shared.router,
        "/api/catalog/ignition/build",
        &admin_shared,
        &format!(
            r#"{{"node":"{peer_node}","model":"{}"}}"#,
            local_ckpt.display()
        ),
    )
    .await;
    assert_eq!(st, StatusCode::CONFLICT, "{body}");
    assert!(
        body["error"]
            .as_str()
            .unwrap_or("")
            .contains("absent from Orbit listing"),
        "{body}"
    );

    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn ignition_multislot_disjoint_parallel_overlap_guard_and_selective_cancel() {
    use std::os::unix::fs::PermissionsExt;

    let dir = std::env::temp_dir().join(format!(
        "chaldea-ignition-multislot-{}",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    let state_dir = dir.join("state");
    let models_dir = dir.join("models");
    std::fs::create_dir_all(&state_dir).unwrap();
    std::fs::create_dir_all(&models_dir).unwrap();
    let local_node = crate::sys::hostname_short();

    let fake_flare = dir.join("fake-flare.sh");
    std::fs::write(
        &fake_flare,
        format!(
            "#!/bin/sh\n\
             if [ \"$1\" = \"orbit\" ] && [ \"$2\" = \"ls\" ]; then\n\
               echo '{{\"cluster\":\"sparks\",\"nodes\":[{{\"name\":\"{local}\",\"reachable\":true,\"groups\":[]}},{{\"name\":\"spark-1\",\"reachable\":true,\"groups\":[]}},{{\"name\":\"spark-2\",\"reachable\":true,\"groups\":[]}},{{\"name\":\"spark-3\",\"reachable\":true,\"groups\":[]}}]}}'\n\
               exit 0\n\
             fi\n\
             exit 0\n",
            local = local_node,
        ),
    )
    .unwrap();
    let mut fp = std::fs::metadata(&fake_flare).unwrap().permissions();
    fp.set_mode(0o755);
    std::fs::set_permissions(&fake_flare, fp).unwrap();

    let fake_ignition = dir.join("fake-ignition-slow.sh");
    std::fs::write(&fake_ignition, "#!/bin/sh\necho started $@\nsleep 30\n").unwrap();
    let mut ip = std::fs::metadata(&fake_ignition).unwrap().permissions();
    ip.set_mode(0o755);
    std::fs::set_permissions(&fake_ignition, ip).unwrap();

    let ta = TestApp::builder("ignition-multislot")
        .dir(state_dir.clone())
        .state_dir(state_dir.clone())
        .scoped_key("admin", KeyScope::Admin)
        .flare(Flare::cli(fake_flare, Some("sparks".into()), Vec::new()))
        .with_config(|cfg| {
            cfg.catalog.models_dir = models_dir.clone();
            cfg.topology.kind = crate::config::TopologyKind::Ring;
            cfg.topology.nodes = vec![
                local_node.clone(),
                "spark-1".into(),
                "spark-2".into(),
                "spark-3".into(),
            ];
        })
        .build();
    ta.app
        .catalog
        .ignition
        .set_bin_override_for_test(fake_ignition);
    let (app, r) = (ta.app.clone(), ta.router.clone());
    let admin = ta.key("admin").to_owned();

    // 1. Diagonal non-adjacent TP2 pair on a 4-node ring is rejected with 400.
    let (st, diag) = post_json(
        &r,
        "/api/catalog/ignition/build",
        &admin,
        r#"{"nodes":["spark-1","spark-3"],"tp_size":2,"model":"deepseek-v4-flash"}"#,
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST, "{diag}");

    // 2. Two disjoint TP1 builds start concurrently on `local_node` and `spark-2`.
    let (st, b1) = post_json(
        &r,
        "/api/catalog/ignition/build",
        &admin,
        &format!(r#"{{"nodes":["{local_node}"],"tp_size":1,"model":"qwen3.8-27b"}}"#),
    )
    .await;
    assert_eq!(st, StatusCode::ACCEPTED, "{b1}");
    let id1 = b1["job"]["id"].as_u64().unwrap();

    let (st, b2) = post_json(
        &r,
        "/api/catalog/ignition/build",
        &admin,
        r#"{"nodes":["spark-2"],"tp_size":1,"model":"gemma-4-12b"}"#,
    )
    .await;
    assert_eq!(st, StatusCode::ACCEPTED, "{b2}");
    let id2 = b2["job"]["id"].as_u64().unwrap();
    assert_ne!(id1, id2);

    // 3. Status reports both active jobs, 2 free idle Sparks, and overlapping build refuses 409.
    let (st, status) = get_json(&r, "/api/catalog/ignition", Some(&admin)).await;
    assert_eq!(st, StatusCode::OK, "{status}");
    assert_eq!(status["active"].as_array().unwrap().len(), 2, "{status}");
    assert_eq!(status["free_idle_nodes"], 2, "{status}");

    let (st, overlap) = post_json(
        &r,
        "/api/catalog/ignition/build",
        &admin,
        r#"{"nodes":["spark-1","spark-2"],"tp_size":2,"model":"deepseek-v4-flash"}"#,
    )
    .await;
    assert_eq!(st, StatusCode::CONFLICT, "{overlap}");

    // 4. Selective cancel stops ONLY job #1 while job #2 stays running.
    let (st, c1) = post_json(
        &r,
        "/api/catalog/ignition/cancel",
        &admin,
        &format!(r#"{{"job_id":{id1}}}"#),
    )
    .await;
    assert_eq!(st, StatusCode::ACCEPTED, "{c1}");
    let done1 = wait_for(
        Duration::from_secs(5),
        DEFAULT_POLL_INTERVAL,
        "slot 1 cancel",
        || async {
            app.catalog
                .ignition
                .get_job(id1)
                .filter(|j| j.state != crate::catalog::IgnitionStateKind::Running)
        },
    )
    .await;
    assert_eq!(done1.state, crate::catalog::IgnitionStateKind::Cancelled);
    assert_eq!(
        app.catalog.ignition.get_job(id2).unwrap().state,
        crate::catalog::IgnitionStateKind::Running,
        "selective cancel of slot 1 must not cancel disjoint slot 2"
    );

    // 5. Cancel with empty body stops remaining active slot #2.
    let (st, _) = post_json(&r, "/api/catalog/ignition/cancel", &admin, "{}").await;
    assert_eq!(st, StatusCode::ACCEPTED);
    let done2 = wait_for(
        Duration::from_secs(5),
        DEFAULT_POLL_INTERVAL,
        "slot 2 cancel",
        || async {
            app.catalog
                .ignition
                .get_job(id2)
                .filter(|j| j.state != crate::catalog::IgnitionStateKind::Running)
        },
    )
    .await;
    assert_eq!(done2.state, crate::catalog::IgnitionStateKind::Cancelled);

    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn ignition_multinode_tp2_orchestration_and_fail_fast_rank_cancellation() {
    use std::os::unix::fs::PermissionsExt;

    let dir = std::env::temp_dir().join(format!(
        "chaldea-ignition-tp2-{}",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    let state_dir = dir.join("state");
    let models_dir = dir.join("models");
    let fail_peer_flag = dir.join("fail-peer.flag");
    let argv_log = dir.join("argv.log");
    std::fs::create_dir_all(&state_dir).unwrap();
    std::fs::create_dir_all(&models_dir).unwrap();
    let local_node = crate::sys::hostname_short();

    let fake_flare = dir.join("fake-flare.sh");
    std::fs::write(
        &fake_flare,
        format!(
            "#!/bin/sh\n\
             if [ \"$1\" = \"orbit\" ] && [ \"$2\" = \"ls\" ]; then\n\
               echo '{{\"cluster\":\"sparks\",\"nodes\":[{{\"name\":\"{local}\",\"reachable\":true,\"groups\":[]}},{{\"name\":\"spark-1\",\"reachable\":true,\"groups\":[]}},{{\"name\":\"spark-2\",\"reachable\":true,\"groups\":[]}},{{\"name\":\"spark-3\",\"reachable\":true,\"groups\":[]}}]}}'\n\
               exit 0\n\
             fi\n\
             exit 0\n",
            local = local_node,
        ),
    )
    .unwrap();
    let mut fp = std::fs::metadata(&fake_flare).unwrap().permissions();
    fp.set_mode(0o755);
    std::fs::set_permissions(&fake_flare, fp).unwrap();

    // Fake ignition supporting both `export` (rank 0) and `join` (peer), plus fail-fast trigger.
    let fake_ignition = dir.join("fake-ignition-tp2.sh");
    std::fs::write(
        &fake_ignition,
        format!(
            "#!/bin/sh\n\
             if [ \"$2\" = \"--help\" ]; then\n\
               exit 0\n\
             fi\n\
             echo \"$@\" >> \"{log}\"\n\
             if [ \"$1\" = \"join\" ] && [ -f \"{fail}\" ]; then\n\
               echo \"peer join exploded\" >&2\n\
               exit 2\n\
             fi\n\
             if [ \"$1\" = \"export\" ] && [ -f \"{fail}\" ]; then\n\
               echo \"rank0 waiting for peers\"\n\
               sleep 30\n\
             fi\n\
             echo \"ok $1\"\n\
             exit 0\n",
            log = argv_log.display(),
            fail = fail_peer_flag.display(),
        ),
    )
    .unwrap();
    let mut ip = std::fs::metadata(&fake_ignition).unwrap().permissions();
    ip.set_mode(0o755);
    std::fs::set_permissions(&fake_ignition, ip).unwrap();

    let ta = TestApp::builder("ignition-tp2")
        .dir(state_dir.clone())
        .state_dir(state_dir.clone())
        .scoped_key("admin", KeyScope::Admin)
        .flare(Flare::cli(fake_flare, Some("sparks".into()), Vec::new()))
        .with_config(|cfg| {
            cfg.catalog.models_dir = models_dir.clone();
            cfg.topology.kind = crate::config::TopologyKind::Ring;
            cfg.topology.nodes = vec![
                local_node.clone(),
                "spark-1".into(),
                "spark-2".into(),
                "spark-3".into(),
            ];
        })
        .build();
    ta.app
        .catalog
        .ignition
        .set_bin_override_for_test(fake_ignition);
    let (app, r) = (ta.app.clone(), ta.router.clone());
    let admin = ta.key("admin").to_owned();

    // 1. Auto-placed TP2 build succeeds across both ranks and invokes exact `export` + `join` flags.
    let (st, started) = post_json(
        &r,
        "/api/catalog/ignition/build",
        &admin,
        r#"{"tp_size":2,"model":"deepseek-v4-flash","transfer_streams":12,"verbose":true}"#,
    )
    .await;
    assert_eq!(st, StatusCode::ACCEPTED, "{started}");
    let job_id = started["job"]["id"].as_u64().unwrap();
    assert_eq!(started["job"]["tp_size"], 2);
    assert_eq!(started["job"]["nodes"].as_array().unwrap().len(), 2);

    let done = wait_for(
        Duration::from_secs(5),
        DEFAULT_POLL_INTERVAL,
        "tp2 completion",
        || async {
            app.catalog
                .ignition
                .get_job(job_id)
                .filter(|j| j.state != crate::catalog::IgnitionStateKind::Running)
        },
    )
    .await;
    assert_eq!(
        done.state,
        crate::catalog::IgnitionStateKind::Succeeded,
        "{done:?}"
    );
    assert_eq!(done.ranks.len(), 2);
    assert!(
        done.ranks
            .iter()
            .all(|rk| rk.state == crate::catalog::IgnitionStateKind::Succeeded)
    );

    let invocations = std::fs::read_to_string(&argv_log).unwrap();
    assert!(
        invocations.contains("--ranks 2") && invocations.contains("--transfer-streams 12"),
        "rank 0 argv missing expected flags: {invocations}"
    );
    assert!(
        invocations.contains("join --rank 1 --ranks 2"),
        "peer argv missing exact join flags: {invocations}"
    );

    // 2. Peer rank failure immediately aborts sleeping Rank 0 (fail-fast cross-rank teardown).
    std::fs::write(&fail_peer_flag, b"1").unwrap();
    let (st, started2) = post_json(
        &r,
        "/api/catalog/ignition/build",
        &admin,
        r#"{"nodes":["spark-2","spark-3"],"tp_size":2,"model":"deepseek-v4-flash"}"#,
    )
    .await;
    assert_eq!(st, StatusCode::ACCEPTED, "{started2}");
    let job_id2 = started2["job"]["id"].as_u64().unwrap();
    let failed = wait_for(
        Duration::from_secs(5),
        DEFAULT_POLL_INTERVAL,
        "tp2 fail-fast abort",
        || async {
            app.catalog
                .ignition
                .get_job(job_id2)
                .filter(|j| j.state != crate::catalog::IgnitionStateKind::Running)
        },
    )
    .await;
    assert_eq!(
        failed.state,
        crate::catalog::IgnitionStateKind::Failed,
        "{failed:?}"
    );
    assert!(
        failed
            .error
            .as_deref()
            .unwrap_or("")
            .contains("rank 1 (spark-3)"),
        "{failed:?}"
    );

    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn ignition_multinode_stages_0600_checkpoint_token_and_cleans_up_on_finish_cancel_and_legacy()
{
    use std::os::unix::fs::PermissionsExt;

    let dir = std::env::temp_dir().join(format!(
        "chaldea-ignition-token-{}",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    let state_dir = dir.join("state");
    let models_dir = dir.join("models");
    let obs_log = dir.join("obs.log");
    let slow_flag = dir.join("slow.flag");
    let legacy_flag = dir.join("legacy.flag");
    std::fs::create_dir_all(&state_dir).unwrap();
    std::fs::create_dir_all(&models_dir).unwrap();
    let local_node = crate::sys::hostname_short();

    let fake_flare = dir.join("fake-flare.sh");
    std::fs::write(
        &fake_flare,
        format!(
            "#!/bin/sh\n\
             if [ \"$1\" = \"orbit\" ] && [ \"$2\" = \"ls\" ]; then\n\
               echo '{{\"cluster\":\"sparks\",\"nodes\":[{{\"name\":\"{local}\",\"reachable\":true,\"groups\":[]}},{{\"name\":\"spark-1\",\"reachable\":true,\"groups\":[]}}]}}'\n\
               exit 0\n\
             fi\n\
             exit 0\n",
            local = local_node,
        ),
    )
    .unwrap();
    std::fs::set_permissions(&fake_flare, std::fs::Permissions::from_mode(0o755)).unwrap();

    // Fake ignition supporting `export --help` capability advertisement, recording token file
    // path, octal mode, and contents for both `export` (rank 0) and `join` (peer).
    let fake_ignition = dir.join("fake-ignition-token.sh");
    std::fs::write(
        &fake_ignition,
        format!(
            "#!/bin/sh\n\
             if [ \"$1\" = \"export\" ] && [ \"$2\" = \"--help\" ]; then\n\
               if [ -f \"{legacy}\" ]; then\n\
                 echo \"usage: ignition export [--ranks N] [--rendezvous ADDR:PORT]\"\n\
               else\n\
                 echo \"usage: ignition export [--ranks N] [--rendezvous ADDR:PORT] [--checkpoint-token-file PATH]\"\n\
               fi\n\
               exit 0\n\
             fi\n\
             role=\"$1\"\n\
             tok_path=\"\"\n\
             prev=\"\"\n\
             for a in \"$@\"; do\n\
               if [ \"$prev\" = \"--checkpoint-token-file\" ]; then\n\
                 tok_path=\"$a\"\n\
                 break\n\
               fi\n\
               prev=\"$a\"\n\
             done\n\
             if [ -n \"$tok_path\" ]; then\n\
               mode=$(stat -c '%a' \"$tok_path\" 2>/dev/null || echo missing)\n\
               val=$(cat \"$tok_path\" 2>/dev/null || echo missing)\n\
               echo \"$role|$tok_path|$mode|$val\" >> \"{obs}\"\n\
             else\n\
               echo \"$role|NONE|NONE|NONE\" >> \"{obs}\"\n\
             fi\n\
             if [ -f \"{slow}\" ]; then\n\
               sleep 30\n\
             fi\n\
             exit 0\n",
            obs = obs_log.display(),
            slow = slow_flag.display(),
            legacy = legacy_flag.display(),
        ),
    )
    .unwrap();
    std::fs::set_permissions(&fake_ignition, std::fs::Permissions::from_mode(0o755)).unwrap();

    let ta = TestApp::builder("ignition-token")
        .dir(state_dir.clone())
        .state_dir(state_dir.clone())
        .scoped_key("admin", KeyScope::Admin)
        .flare(Flare::cli(fake_flare, Some("sparks".into()), Vec::new()))
        .with_config(|cfg| {
            cfg.catalog.models_dir = models_dir.clone();
            cfg.topology.kind = crate::config::TopologyKind::Ring;
            cfg.topology.nodes = vec![local_node.clone(), "spark-1".into()];
        })
        .build();
    ta.app
        .catalog
        .ignition
        .set_bin_override_for_test(fake_ignition);
    let (app, r) = (ta.app.clone(), ta.router.clone());
    let admin = ta.key("admin").to_owned();

    // 1. v0.7.10+ cluster: stages 0600 64-hex token identically across Rank 0 and Rank 1,
    //    never logs the token secret, and deletes the staged file upon completion.
    let (st, started) = post_json(
        &r,
        "/api/catalog/ignition/build",
        &admin,
        r#"{"tp_size":2,"model":"deepseek-v4-flash"}"#,
    )
    .await;
    assert_eq!(st, StatusCode::ACCEPTED, "{started}");
    let job_id = started["job"]["id"].as_u64().unwrap();
    let done = wait_for(
        Duration::from_secs(5),
        DEFAULT_POLL_INTERVAL,
        "tp2 token build finish",
        || async {
            app.catalog
                .ignition
                .get_job(job_id)
                .filter(|j| j.state != crate::catalog::IgnitionStateKind::Running)
        },
    )
    .await;
    assert_eq!(
        done.state,
        crate::catalog::IgnitionStateKind::Succeeded,
        "{done:?}"
    );

    let obs = std::fs::read_to_string(&obs_log).unwrap();
    let rows: Vec<Vec<&str>> = obs.lines().map(|l| l.split('|').collect()).collect();
    assert_eq!(
        rows.len(),
        2,
        "expected rank0 + peer observations, got: {obs}"
    );
    let r0 = rows.iter().find(|r| r[0] == "export").expect("export row");
    let r1 = rows.iter().find(|r| r[0] == "join").expect("join row");
    assert_ne!(r0[1], "NONE", "expected --checkpoint-token-file on rank0");
    assert_ne!(r1[1], "NONE", "expected --checkpoint-token-file on peer");
    assert_eq!(r0[2], "600", "rank0 token file must be 0600");
    assert_eq!(r1[2], "600", "peer token file must be 0600");
    assert_eq!(r0[3].len(), 64);
    assert!(
        r0[3]
            .bytes()
            .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
    );
    assert_eq!(
        r0[3], r1[3],
        "rank0 and peer must receive the exact same token"
    );
    assert!(
        !std::path::Path::new(r0[1]).exists(),
        "token file {} must be cleaned up after completion",
        r0[1]
    );
    // Token value must never appear in job logs or commands.
    let token_val = r0[3];
    assert!(!done.command.contains(token_val));
    assert!(!done.log.iter().any(|line| line.contains(token_val)));
    assert!(
        !done
            .ranks
            .iter()
            .any(|rk| rk.command.as_deref().unwrap_or("").contains(token_val))
    );

    // 2. Cancellation cleans up the staged token file.
    let _ = std::fs::remove_file(&obs_log);
    std::fs::write(&slow_flag, b"1").unwrap();
    let (st, started_cancel) = post_json(
        &r,
        "/api/catalog/ignition/build",
        &admin,
        r#"{"tp_size":2,"model":"deepseek-v4-flash"}"#,
    )
    .await;
    assert_eq!(st, StatusCode::ACCEPTED, "{started_cancel}");
    let cancel_job_id = started_cancel["job"]["id"].as_u64().unwrap();
    let observed_path = wait_for(
        Duration::from_secs(5),
        DEFAULT_POLL_INTERVAL,
        "slow tp2 ranks observe token file",
        || async {
            let content = std::fs::read_to_string(&obs_log).ok()?;
            let mut lines = content.lines();
            let first = lines.next()?;
            let _second = lines.next()?;
            let path = first.split('|').nth(1)?.to_owned();
            (path != "NONE").then_some(path)
        },
    )
    .await;
    assert!(std::path::Path::new(&observed_path).exists());
    let (st, _) = post_json(&r, "/api/catalog/ignition/cancel", &admin, "{}").await;
    assert_eq!(st, StatusCode::ACCEPTED);
    let cancelled = wait_for(
        Duration::from_secs(5),
        DEFAULT_POLL_INTERVAL,
        "slow tp2 cancel finish",
        || async {
            app.catalog
                .ignition
                .get_job(cancel_job_id)
                .filter(|j| j.state != crate::catalog::IgnitionStateKind::Running)
        },
    )
    .await;
    assert_eq!(
        cancelled.state,
        crate::catalog::IgnitionStateKind::Cancelled
    );
    assert!(
        !std::path::Path::new(&observed_path).exists(),
        "token file {observed_path} must be cleaned up on cancellation"
    );

    // 3. Pre-v0.7.10 cluster (`--help` lacks `--checkpoint-token-file`): omits flag cleanly.
    let _ = std::fs::remove_file(&obs_log);
    let _ = std::fs::remove_file(&slow_flag);
    std::fs::write(&legacy_flag, b"1").unwrap();
    let (st, started_legacy) = post_json(
        &r,
        "/api/catalog/ignition/build",
        &admin,
        r#"{"tp_size":2,"model":"deepseek-v4-flash"}"#,
    )
    .await;
    assert_eq!(st, StatusCode::ACCEPTED, "{started_legacy}");
    let legacy_job_id = started_legacy["job"]["id"].as_u64().unwrap();
    let legacy_done = wait_for(
        Duration::from_secs(5),
        DEFAULT_POLL_INTERVAL,
        "legacy tp2 finish",
        || async {
            app.catalog
                .ignition
                .get_job(legacy_job_id)
                .filter(|j| j.state != crate::catalog::IgnitionStateKind::Running)
        },
    )
    .await;
    assert_eq!(
        legacy_done.state,
        crate::catalog::IgnitionStateKind::Succeeded
    );
    let legacy_obs = std::fs::read_to_string(&obs_log).unwrap();
    assert!(
        legacy_obs.lines().count() == 2
            && legacy_obs.lines().all(|l| l.ends_with("|NONE|NONE|NONE")),
        "legacy ignition must not receive --checkpoint-token-file: {legacy_obs}"
    );

    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test(flavor = "multi_thread")]
async fn hf_download_does_not_hold_fleet_lease_or_block_start_stop_benchmark() {
    use std::os::unix::fs::PermissionsExt;

    let dir = temp_test_dir("hf-dl-decoupled");
    let models_dir = dir.join("models");
    let cores_dir = dir.join("cores");
    std::fs::create_dir_all(&models_dir).unwrap();
    std::fs::create_dir_all(&cores_dir).unwrap();
    let ready_flag = dir.join("hf.ready");
    let release_flag = dir.join("hf.release");

    let fake_hf = dir.join("fake-hf-slow");
    std::fs::write(
        &fake_hf,
        format!(
            "#!/bin/sh\n\
             mkdir -p \"$6\"\n\
             echo \"downloading $2 @ $4 into $6\"\n\
             touch '{}'\n\
             while [ ! -f '{}' ]; do sleep 0.05; done\n\
             echo '{{\"arch\":\"slow\"}}' > \"$6/config.json\"\n\
             exit 0\n",
            ready_flag.display(),
            release_flag.display()
        ),
    )
    .unwrap();
    std::fs::set_permissions(&fake_hf, std::fs::Permissions::from_mode(0o755)).unwrap();

    let fake_astrolabe = dir.join("fake-astrolabe");
    std::fs::write(
        &fake_astrolabe,
        "#!/bin/sh\n\
         if [ \"$1\" = \"--version\" ]; then echo 'astrolabe 0.1.6'; exit 0; fi\n\
         if [ \"$1\" = \"discord\" ]; then echo '## Summary'; exit 0; fi\n\
         if [ \"$1\" = \"run\" ]; then\n\
           out=''\n\
           while [ $# -gt 0 ]; do\n\
             if [ \"$1\" = \"--json\" ]; then shift; out=\"$1\"; fi\n\
             shift\n\
           done\n\
           echo '{\"smoke\":{\"passed\":1,\"total\":1}}' > \"$out\"\n\
           exit 0\n\
         fi\n\
         exit 1\n",
    )
    .unwrap();
    std::fs::set_permissions(&fake_astrolabe, std::fs::Permissions::from_mode(0o755)).unwrap();

    let ta = TestApp::builder("hf-dl-decoupled")
        .dir(dir.clone())
        .state_dir(dir.join("state"))
        .supervised_cluster(&[])
        .with_config(|cfg| {
            cfg.catalog.models_dir = models_dir.clone();
            cfg.catalog.cores_dir = Some(cores_dir.clone());
            cfg.catalog.hf_program = fake_hf;
            cfg.astrolabe.program = fake_astrolabe;
            cfg.pre_start = vec!["/bin/true".into()];
        })
        .build();
    let (app, router, secret) = (ta.app.clone(), ta.router.clone(), ta.key.clone());

    let (status, dl) = post_json(
        &router,
        "/api/downloads",
        &secret,
        r#"{"repository":"org/slow-model","revision":"main","mode":"hf","target":"models"}"#,
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{dl}");
    let dl_id = dl["job"]["id"].as_u64().unwrap();
    wait_for(
        Duration::from_secs(5),
        DEFAULT_POLL_INTERVAL,
        "hf download ready",
        || {
            let ready = ready_flag.exists();
            async move { ready.then_some(()) }
        },
    )
    .await;
    assert!(
        app.fleet_lease.current().is_none(),
        "hf download must not hold the global FleetLease"
    );

    assert!(app.catalog.active_download().is_some());

    // Maintenance idle checks still refuse directly because a download is active.
    let maint_err = crate::maint::check_cluster_idle(&app, false, "rebooting")
        .expect_err("maintenance must refuse while an hf download is running");
    assert!(
        format!("{maint_err:?}").contains("download"),
        "{maint_err:?}"
    );

    // HTTP reboot request is also refused with 409 while a download is active.
    let (st, reboot_busy) = post_json(&router, "/api/maintenance/reboot", &secret, r#"{}"#).await;
    assert_eq!(st, StatusCode::CONFLICT, "{reboot_busy}");
    assert!(
        reboot_busy["error"]
            .as_str()
            .is_some_and(|e| e.contains("download")),
        "{reboot_busy}"
    );

    // Deleting the directory currently being downloaded into is still refused.
    let (status, del_busy) = post_json(
        &router,
        "/api/models/delete",
        &secret,
        r#"{"dir_name":"slow-model","target":"models","confirm":true}"#,
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{del_busy}");

    // Starting a saved group succeeds while the download is running.
    let (status, started) = post_json(&router, "/api/groups/glm53f/start", &secret, "").await;
    assert_eq!(status, StatusCode::ACCEPTED, "{started}");
    let op = finished(&router, &secret).await;
    assert_eq!(op["state"], "succeeded", "{op}");
    wait_for(
        Duration::from_secs(10),
        DEFAULT_POLL_INTERVAL,
        "glm53f serving",
        || {
            let serving = app
                .store
                .serving_launches()
                .into_iter()
                .any(|(n, _)| n == "glm53f");
            async move { serving.then_some(()) }
        },
    )
    .await;

    // Benchmarking a serving group also succeeds during the download.
    let (status, bench) = post_json(
        &router,
        "/api/benchmark",
        &secret,
        r#"{"group":"glm53f","profile":"quick","suites":["smoke"]}"#,
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{bench}");
    wait_for_json(&router, "/api/benchmark", Some(&secret), |b| {
        b["current"]["state"] != "running"
    })
    .await;
    assert!(
        app.catalog.active_download().is_some(),
        "download should still be running while start/benchmark ran"
    );

    // Stopping the group succeeds during the download too.
    let (status, stopped) = post_json(&router, "/api/groups/glm53f/stop", &secret, "{}").await;
    assert_eq!(status, StatusCode::ACCEPTED, "{stopped}");
    let op = finished(&router, &secret).await;
    assert_eq!(op["state"], "succeeded", "{op}");

    // Cleanly finish and cancel the download.
    std::fs::write(&release_flag, "go").unwrap();
    let done = wait_for_json(&router, "/api/downloads", Some(&secret), |st| {
        st["current"]["id"].as_u64() == Some(dl_id) && st["current"]["state"] != "running"
    })
    .await;
    assert_eq!(done["current"]["state"], "succeeded", "{done}");
    assert!(app.fleet_lease.current().is_none());

    // While an hf upgrade slot is held, starting a new hf download is refused with 409.
    app.tool_cache.set_tool_upgrading_for_test("hf", true);
    let (st, busy) = post_json(
        &router,
        "/api/downloads",
        &secret,
        r#"{"repository":"org/second","revision":"main","mode":"hf","target":"models"}"#,
    )
    .await;
    assert_eq!(st, StatusCode::CONFLICT, "{busy}");
    assert!(
        busy["error"]
            .as_str()
            .is_some_and(|e| e.contains("hf upgrade")),
        "{busy}"
    );
    app.tool_cache.set_tool_upgrading_for_test("hf", false);

    ta.cleanup();
}

#[tokio::test(flavor = "multi_thread")]
async fn ignition_build_refuses_checkpoint_dir_while_hf_download_writes_it() {
    use std::os::unix::fs::PermissionsExt;

    let dir = std::env::temp_dir().join(format!("chaldea-ign-dl-race-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let models_dir = dir.join("models");
    let recipes_repo = dir.join("recipes");
    let download_dir = models_dir.join("Still-Downloading");
    std::fs::create_dir_all(&download_dir).unwrap();
    std::fs::create_dir_all(models_dir.join("Other-Checkpoint")).unwrap();
    std::fs::write(models_dir.join("Other-Checkpoint/model.safetensors"), b"ok").unwrap();
    std::fs::create_dir_all(recipes_repo.join("hyperflare_recipes/recipes/other")).unwrap();
    std::fs::write(
        recipes_repo.join("hyperflare_recipes/recipes/other/recipe.py"),
        r#"
RECIPE = Recipe(
    name="other",
    served_model_name="Other",
    checkpoints=(
        Checkpoint(alias="other", repository="org/other", revision="main", stored_bytes=1024, device_bytes=1024),
    ),
    context=131072,
    ranks={1: _c()},
)
"#,
    )
    .unwrap();

    let ready_flag = dir.join("hf.ready");
    let release_flag = dir.join("hf.release");
    let fake_hf = dir.join("fake-hf-race");
    std::fs::write(
        &fake_hf,
        format!(
            "#!/bin/sh\n\
             mkdir -p \"$6\"\n\
             echo partial > \"$6/partial.safetensors\"\n\
             touch '{}'\n\
             while [ ! -f '{}' ]; do sleep 0.05; done\n\
             exit 0\n",
            ready_flag.display(),
            release_flag.display()
        ),
    )
    .unwrap();
    std::fs::set_permissions(&fake_hf, std::fs::Permissions::from_mode(0o755)).unwrap();

    let local_node = crate::sys::hostname_short();
    let fake_flare = dir.join("fake-flare.sh");
    std::fs::write(
        &fake_flare,
        format!(
            "#!/bin/sh\n\
             if [ \"$1\" = \"orbit\" ] && [ \"$2\" = \"ls\" ]; then\n\
               echo '{{\"cluster\":\"sparks\",\"saved\":[],\"nodes\":[{{\"name\":\"{node}\",\"reachable\":true,\"groups\":[]}}]}}'\n\
               exit 0\n\
             fi\n\
             exit 0\n",
            node = local_node
        ),
    )
    .unwrap();
    std::fs::set_permissions(&fake_flare, std::fs::Permissions::from_mode(0o755)).unwrap();

    let fake_ignition = dir.join("fake-ignition.sh");
    std::fs::write(&fake_ignition, "#!/bin/sh\necho exported\nexit 0\n").unwrap();
    std::fs::set_permissions(&fake_ignition, std::fs::Permissions::from_mode(0o755)).unwrap();

    let store = Arc::new(Store::new());
    store.ingest(&crate::flare::Sample {
        cluster: "sparks".into(),
        at: 1000,
        nodes: vec![crate::flare::SampleNode {
            name: local_node.clone(),
            reachable: true,
            error: None,
            gpus: vec![crate::flare::Gpu {
                index: 0,
                name: "GB10".into(),
                revision: "gb10".into(),
                memory_total: 128u64 << 30,
                memory_free: 124u64 << 30,
                utilization: Some(0),
                memory_utilization: None,
                temperature: Some(35),
                clock_mhz: None,
                group: None,
                integrated: Some(true),
            }],
            groups: Vec::new(),
            agent: None,
        }],
    });

    let ta = TestApp::builder("ign-dl-race")
        .dir(dir.clone())
        .state_dir(dir.join("state"))
        .store(store)
        .flare(Flare::cli(fake_flare, Some("sparks".into()), Vec::new()))
        .with_config(|cfg| {
            cfg.catalog.models_dir = models_dir.clone();
            cfg.catalog.hf_program = fake_hf;
            cfg.catalog.recipes = vec![crate::config::RecipeSourceConfig {
                name: "main".into(),
                repo: None,
                branch: "main".into(),
                local_path: Some(recipes_repo.clone()),
                baseline: Some(true),
            }];
            cfg.topology.nodes = vec![local_node.clone()];
        })
        .build();
    ta.app
        .catalog
        .ignition
        .set_bin_override_for_test(fake_ignition);
    let (app, router, secret) = (ta.app.clone(), ta.router.clone(), ta.key.clone());

    let (st, dl) = post_json(
        &router,
        "/api/downloads",
        &secret,
        r#"{"repository":"org/model","revision":"main","mode":"hf","target":"models","dir_name":"Still-Downloading"}"#,
    )
    .await;
    assert_eq!(st, StatusCode::ACCEPTED, "{dl}");
    wait_for(
        Duration::from_secs(5),
        DEFAULT_POLL_INTERVAL,
        "hf download ready",
        || {
            let ready = ready_flag.exists();
            async move { ready.then_some(()) }
        },
    )
    .await;

    // Building from the actively-downloaded directory is refused with 409.
    let (st, body) = post_json(
        &router,
        "/api/catalog/ignition/build",
        &secret,
        &format!(
            r#"{{"node":"{local_node}","model":"{}"}}"#,
            download_dir.display()
        ),
    )
    .await;
    assert_eq!(st, StatusCode::CONFLICT, "{body}");
    assert!(
        body["error"]
            .as_str()
            .is_some_and(|e| e.contains("still writing")),
        "{body}"
    );

    // An unrelated directory remains buildable while the download runs.
    let (st, ok_body) = post_json(
        &router,
        "/api/catalog/ignition/build",
        &secret,
        &format!(
            r#"{{"node":"{local_node}","model":"{}"}}"#,
            models_dir.join("Other-Checkpoint").display()
        ),
    )
    .await;
    assert_eq!(st, StatusCode::ACCEPTED, "{ok_body}");
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while std::time::Instant::now() < deadline && !app.catalog.ignition.active_nodes().is_empty() {
        tokio::time::sleep(DEFAULT_POLL_INTERVAL).await;
    }
    std::fs::write(&release_flag, "go").unwrap();
    let _ = wait_for_json(&router, "/api/downloads", Some(&secret), |s| {
        s["current"]["state"] != "running"
    })
    .await;
    ta.cleanup();
}

#[tokio::test]
async fn ignition_validate_endpoint_reports_architecture_match_and_ambiguous_architecture() {
    use crate::catalog::HfProbeSummary;

    let dir = temp_test_dir("ign-arch-validate");
    let models_dir = dir.join("models");
    let recipes_repo = dir.join("recipes");
    std::fs::create_dir_all(&models_dir).unwrap();
    std::fs::create_dir_all(recipes_repo.join("hyperflare_recipes/recipes/z_image")).unwrap();
    std::fs::write(
        recipes_repo.join("hyperflare_recipes/recipes/z_image/recipe.py"),
        r#"
RECIPE = Recipe(
    name="z-image",
    served_model_name="Z-Image-Turbo",
    page_tokens=0,
    checkpoints=(
        Checkpoint(
            alias="z-image-turbo",
            repository="Tongyi-MAI/Z-Image-Turbo",
            revision="1112223334",
            architecture="ZImagePipeline",
            stored_bytes=14 << 30,
            device_bytes=16 << 30,
        ),
    ),
    ranks={1: _c()},
)
"#,
    )
    .unwrap();

    let ta = TestApp::builder("ign-arch-validate")
        .dir(dir.clone())
        .state_dir(dir.join("state"))
        .recorded_metrics()
        .with_config(|cfg| {
            cfg.catalog.models_dir = models_dir.clone();
            cfg.catalog.recipes = vec![crate::config::RecipeSourceConfig {
                name: "diffusion".into(),
                repo: None,
                branch: "main".into(),
                local_path: Some(recipes_repo.clone()),
                baseline: Some(true),
            }];
        })
        .build();

    ta.app
        .catalog
        .set_hf_probe_for_test(|repo, _rev| HfProbeSummary {
            repository: repo.to_owned(),
            resolved_sha: Some("abcdef1234".into()),
            model_type: None,
            architectures: Vec::new(),
            pipeline_class: Some("ZImagePipeline".into()),
            weight_bytes: Some(16 << 30),
            error: None,
        });

    // 1. Single matching Diffusers pipeline class -> 200 OK, status == "architecture_match", ignitable == false.
    let (status, single) = post_json(
        &ta.router,
        "/api/catalog/ignition/validate",
        &ta.key,
        r#"{"model":"Example-Org/Custom-Z-Image","refresh":true}"#,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{single}");
    assert_eq!(single["status"], "architecture_match", "{single}");
    assert_eq!(single["ignitable"], false, "{single}");
    assert!(single["primary_match"].is_null(), "{single}");
    assert_eq!(single["matches"].as_array().unwrap().len(), 1, "{single}");
    assert_eq!(single["matches"][0]["alias"], "z-image-turbo", "{single}");
    assert_eq!(single["hf_probe"]["pipeline_class"], "ZImagePipeline");

    // 2. Multiple matching Diffusers pipeline classes -> 200 OK, status == "ambiguous_architecture", ignitable == false.
    std::fs::create_dir_all(recipes_repo.join("hyperflare_recipes/recipes/z_image_alt")).unwrap();
    std::fs::write(
        recipes_repo.join("hyperflare_recipes/recipes/z_image_alt/recipe.py"),
        r#"
RECIPE = Recipe(
    name="z-image-alt",
    served_model_name="Z-Image-Alt",
    page_tokens=0,
    checkpoints=(
        Checkpoint(
            alias="z-image-alt",
            repository="Example-Org/Z-Image-Alt",
            revision="5556667778",
            architecture="ZImagePipeline",
            stored_bytes=14 << 30,
            device_bytes=16 << 30,
        ),
    ),
    ranks={1: _c()},
)
"#,
    )
    .unwrap();

    let (status, ambig) = post_json(
        &ta.router,
        "/api/catalog/ignition/validate",
        &ta.key,
        r#"{"model":"Example-Org/Custom-Z-Image","refresh":true}"#,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{ambig}");
    assert_eq!(ambig["status"], "ambiguous_architecture", "{ambig}");
    assert_eq!(ambig["ignitable"], false, "{ambig}");
    assert!(ambig["primary_match"].is_null(), "{ambig}");
    assert_eq!(ambig["matches"].as_array().unwrap().len(), 2, "{ambig}");

    ta.cleanup();
}

#[tokio::test]
async fn catalog_cores_describe_parses_reasoning_effort_legacy_null_multi_deployment_and_containment()
 {
    use std::os::unix::fs::PermissionsExt;

    let dir = temp_test_dir("cores-describe");
    let cores_dir = dir.join("cores");
    let local_core = cores_dir.join("qwen-local");
    let outside_dir = dir.join("outside");
    std::fs::create_dir_all(&local_core).unwrap();
    std::fs::create_dir_all(&outside_dir).unwrap();
    std::fs::write(local_core.join("model.safetensors"), b"stub").unwrap();
    std::fs::write(outside_dir.join("secret.txt"), b"secret").unwrap();
    let escape_link = cores_dir.join("escape-link");
    std::os::unix::fs::symlink(&outside_dir, &escape_link).unwrap();

    let fake_flare = dir.join("fake-flare-inspect.sh");
    let local_node = crate::sys::hostname_short();
    std::fs::write(
        &fake_flare,
        r#"#!/bin/sh
if [ "$1" = "inspect" ]; then
  core="$2"
  shift 2
  has_frontend=0
  dep=""
  prev=""
  for a in "$@"; do
    if [ "$a" = "--frontend" ]; then
      has_frontend=1
    elif [ "$prev" = "--deployment" ]; then
      dep="$a"
    fi
    prev="$a"
  done
  case "$core" in
    *legacy*)
      echo '{"deployment":"gb10-tp1","deployments":["gb10-tp1"],"frontend":{"reasoning":{"parser":"deepseek_r1"},"reasoning_effort":null,"speech":null}}'
      exit 0
      ;;
    *multi*)
      if [ "$has_frontend" = "1" ] && [ -z "$dep" ]; then
        echo "error: core has multiple deployments; pass --deployment <ID>" >&2
        exit 2
      fi
      if [ "$has_frontend" = "0" ]; then
        echo '{"deployments":["gb10-tp1","gb10-tp2"]}'
        exit 0
      fi
      echo "{\"deployment\":\"$dep\",\"deployments\":[\"gb10-tp1\",\"gb10-tp2\"],\"frontend\":{\"reasoning\":{\"parser\":\"qwen3\"},\"reasoning_effort\":{\"values\":[\"low\",\"high\"],\"default_value\":\"low\"},\"speech\":null}}"
      exit 0
      ;;
    *)
      echo '{"deployment":"gb10-tp1","deployments":["gb10-tp1"],"frontend":{"reasoning":{"parser":"qwen3"},"reasoning_effort":{"values":["low","high","xhigh","max"],"default_value":"high"},"speech":{"voices":false}}}'
      exit 0
      ;;
  esac
fi
exit 0
"#,
    )
    .unwrap();
    std::fs::set_permissions(&fake_flare, std::fs::Permissions::from_mode(0o755)).unwrap();

    let ta = TestApp::builder("cores-describe")
        .dir(dir.clone())
        .flare(Flare::cli(fake_flare, Some("sparks".into()), Vec::new()))
        .scoped_key("reader", KeyScope::Read)
        .with_config(|cfg| {
            cfg.catalog.cores_dir = Some(cores_dir.clone());
            cfg.topology.nodes = vec![local_node.clone()];
        })
        .build();
    let read_key = ta.key("reader").to_owned();

    // 1. Declared reasoning_effort + Read scope succeeds for ORG/MODEL@REV and contained path.
    let (st, resp) = post_json(
        &ta.router,
        "/api/catalog/cores/describe",
        &read_key,
        r#"{"core":"nvidia/Qwen3.8-Flash-Next@gb10-tp1"}"#,
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{resp}");
    assert_eq!(resp["core"], "nvidia/Qwen3.8-Flash-Next@gb10-tp1");
    assert_eq!(resp["node"], local_node);
    assert_eq!(resp["deployment"], "gb10-tp1");
    assert_eq!(resp["deployments"], json!(["gb10-tp1"]));
    assert_eq!(resp["reasoning"]["parser"], "qwen3");
    assert_eq!(
        resp["reasoning_effort"],
        json!({"values": ["low", "high", "xhigh", "max"], "default_value": "high"})
    );
    assert_eq!(resp["speech"], json!({"voices": false}));
    assert!(resp["raw"].is_object());

    // Valid absolute path contained under configured `cores_dir` succeeds.
    let (st, local_resp) = post_json(
        &ta.router,
        "/api/catalog/cores/describe",
        &read_key,
        &json!({"core": local_core.display().to_string()}).to_string(),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{local_resp}");
    assert_eq!(local_resp["reasoning_effort"]["default_value"], "high");

    // 2. Legacy core without reasoning_effort returns `reasoning_effort: null`.
    let (st, legacy) = post_json(
        &ta.router,
        "/api/catalog/cores/describe",
        &read_key,
        r#"{"core":"acme/legacy-llm@gb10"}"#,
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{legacy}");
    assert!(legacy.as_object().unwrap().contains_key("reasoning_effort"));
    assert!(legacy["reasoning_effort"].is_null());
    assert_eq!(legacy["reasoning"]["parser"], "deepseek_r1");

    // 3. Multi-deployment core auto-selects first deployment when omitted and honors explicit `--deployment`.
    let (st, auto_multi) = post_json(
        &ta.router,
        "/api/catalog/cores/describe",
        &read_key,
        r#"{"core":"acme/multi-core@unified"}"#,
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{auto_multi}");
    assert_eq!(auto_multi["deployment"], "gb10-tp1");
    assert_eq!(auto_multi["deployments"], json!(["gb10-tp1", "gb10-tp2"]));
    assert_eq!(auto_multi["reasoning_effort"]["default_value"], "low");

    let (st, explicit_multi) = post_json(
        &ta.router,
        "/api/catalog/cores/describe",
        &read_key,
        r#"{"core":"acme/multi-core@unified","deployment":"gb10-tp2"}"#,
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{explicit_multi}");
    assert_eq!(explicit_multi["deployment"], "gb10-tp2");
    assert_eq!(
        explicit_multi["deployments"],
        json!(["gb10-tp1", "gb10-tp2"])
    );

    // 4. Path containment and strict identifier rejections return 400 Bad Request.
    for bad_core in [
        "/etc/passwd".to_owned(),
        outside_dir.display().to_string(),
        escape_link.display().to_string(),
        format!("{}/../outside", cores_dir.display()),
        "-flag".to_owned(),
        "org/model;id".to_owned(),
        "org\\model".to_owned(),
        "relative/path/too/deep".to_owned(),
    ] {
        let (st, err) = post_json(
            &ta.router,
            "/api/catalog/cores/describe",
            &read_key,
            &json!({"core": bad_core}).to_string(),
        )
        .await;
        assert_eq!(
            st,
            StatusCode::BAD_REQUEST,
            "expected 400 for core {bad_core:?}, got {st} {err}"
        );
    }

    // 5. Missing auth fails with 401.
    let unauth = ta
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/api/catalog/cores/describe")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(r#"{"core":"nvidia/Qwen3.8@gb10"}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(unauth.status(), StatusCode::UNAUTHORIZED);

    ta.cleanup();
}

#[tokio::test(flavor = "multi_thread")]
async fn catalog_models_search_enforces_hardware_defaults_guards_flag_injection_and_v0711_fallback()
{
    let dir = temp_test_dir("models-search");
    let args_log = dir.join("args.json");

    let mk_gpu = |idx: u32, rev: &str| crate::flare::Gpu {
        index: idx,
        name: "NVIDIA GPU".into(),
        revision: rev.into(),
        memory_total: 128 << 30,
        memory_free: 120 << 30,
        utilization: Some(0),
        memory_utilization: Some(0),
        temperature: Some(42),
        clock_mhz: Some(2100),
        group: None,
        integrated: None,
    };

    // 1. 2-node 2-GPU cluster: auto-fills platform=gb10, tp=2, topology=multi-host;
    //    flag-injection `q=--all` is passed strictly after `--`; empty `q` omits `--`.
    let store_2n = Arc::new(crate::metrics::Store::new());
    store_2n.ingest(&crate::flare::Sample {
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
    let ta = TestApp::builder("models-search-2n")
        .dir(dir.clone())
        .store(store_2n)
        .scoped_key("reader", KeyScope::Read)
        .flare(Flare::cli(
            fake_flare_path(),
            Some("sparks".into()),
            vec![("FAKE_FLARE_ARGS_LOG".into(), args_log.display().to_string())],
        ))
        .build();
    let read_key = ta.key("reader").to_owned();

    // Empty `q` omits `--` and auto-fills platform/tp/topology.
    let (st, empty_resp) =
        get_json(&ta.router, "/api/catalog/models/search", Some(&read_key)).await;
    assert_eq!(st, StatusCode::OK, "{empty_resp}");
    assert_eq!(empty_resp["supported"], true, "{empty_resp}");
    assert_eq!(empty_resp["platform"], "gb10");
    assert_eq!(empty_resp["tensor_parallel"], 2);
    assert_eq!(empty_resp["topology"], "multi-host");
    let logged: Vec<String> =
        serde_json::from_str(&std::fs::read_to_string(&args_log).unwrap()).unwrap();
    assert!(
        !logged.contains(&"--".to_owned()),
        "empty q must omit '--': {logged:?}"
    );

    // Flag-like query `q=--all` MUST be passed strictly after `--` (never toggling `--all`).
    let (st, flag_resp) = get_json(
        &ta.router,
        "/api/catalog/models/search?q=--all",
        Some(&read_key),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{flag_resp}");
    assert_eq!(flag_resp["supported"], true);
    assert_eq!(
        flag_resp["filtered"], true,
        "q=--all must NOT act as --all flag: {flag_resp}"
    );
    assert_eq!(flag_resp["query"], "--all");
    let logged_flag: Vec<String> =
        serde_json::from_str(&std::fs::read_to_string(&args_log).unwrap()).unwrap();
    let dd = logged_flag
        .iter()
        .position(|a| a == "--")
        .expect("non-empty q must pass '--'");
    assert_eq!(logged_flag.get(dd + 1).map(String::as_str), Some("--all"));

    // Explicit `tp=1` on a 2-node cluster MUST NOT auto-pass `--topology multi-host`.
    let (st, tp1_resp) = get_json(
        &ta.router,
        "/api/catalog/models/search?tp=1",
        Some(&read_key),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{tp1_resp}");
    assert_eq!(tp1_resp["tensor_parallel"], 1);
    assert_eq!(tp1_resp["topology"], "single-host");

    // Explicit `tp=1&topology=multi-host` returns 400 Bad Request.
    let (st, bad_combo) = get_json(
        &ta.router,
        "/api/catalog/models/search?tp=1&topology=multi-host",
        Some(&read_key),
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST, "{bad_combo}");

    // Strict validation rejects bad platform, tp=0, tp=65, bad topology, control chars.
    for bad_uri in [
        "/api/catalog/models/search?platform=-gb10",
        "/api/catalog/models/search?platform=gb10;id",
        "/api/catalog/models/search?tp=0",
        "/api/catalog/models/search?tp=65",
        "/api/catalog/models/search?topology=ring",
        "/api/catalog/models/search?q=bad%00char",
    ] {
        let (st, err) = get_json(&ta.router, bad_uri, Some(&read_key)).await;
        assert_eq!(st, StatusCode::BAD_REQUEST, "{bad_uri}: {err}");
    }

    // 2. 1-node 4-GPU host infers `single-host` (NOT `multi-host`).
    let store_1x4 = Arc::new(crate::metrics::Store::new());
    store_1x4.ingest(&crate::flare::Sample {
        cluster: "ws".into(),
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
    let ta_1x4 = TestApp::builder("models-search-1x4")
        .dir(dir.join("ws"))
        .store(store_1x4)
        .flare(Flare::cli(fake_flare_path(), None, vec![]))
        .build();
    let (st, ws_resp) = get_json(
        &ta_1x4.router,
        "/api/catalog/models/search",
        Some(&ta_1x4.key),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{ws_resp}");
    assert_eq!(ws_resp["platform"], "gb202");
    assert_eq!(ws_resp["tensor_parallel"], 4);
    assert_eq!(ws_resp["topology"], "single-host");

    // 3. 0 GPUs detected omits `--tp` completely (NEVER passes `--tp 0`).
    let args_log_0 = dir.join("args-0gpu.json");
    let ta_0 = TestApp::builder("models-search-0gpu")
        .dir(dir.join("zero"))
        .flare(Flare::cli(
            fake_flare_path(),
            None,
            vec![(
                "FAKE_FLARE_ARGS_LOG".into(),
                args_log_0.display().to_string(),
            )],
        ))
        .build();
    let (st, zero_resp) = get_json(
        &ta_0.router,
        "/api/catalog/models/search?q=qwen",
        Some(&ta_0.key),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{zero_resp}");
    assert!(zero_resp["tensor_parallel"].is_null());
    let logged_0: Vec<String> =
        serde_json::from_str(&std::fs::read_to_string(&args_log_0).unwrap()).unwrap();
    assert!(
        !logged_0.contains(&"--tp".to_owned()),
        "0 GPUs must omit --tp: {logged_0:?}"
    );
    assert!(
        !logged_0.contains(&"--topology".to_owned()),
        "0 GPUs must omit --topology: {logged_0:?}"
    );

    // 3b. On a 0-GPU store, `?topology=multi-host` and `?tp=2` (without `platform`) return 400.
    for bad_0gpu_uri in [
        "/api/catalog/models/search?topology=multi-host",
        "/api/catalog/models/search?tp=2",
        "/api/catalog/models/search?tp=2&topology=multi-host",
    ] {
        let (st, err) = get_json(&ta_0.router, bad_0gpu_uri, Some(&ta_0.key)).await;
        assert_eq!(st, StatusCode::BAD_REQUEST, "{bad_0gpu_uri}: {err}");
    }
    // Specifying `platform` alongside `tp=2` on a 0-GPU store succeeds.
    let (st, ok_0gpu) = get_json(
        &ta_0.router,
        "/api/catalog/models/search?platform=ad102&tp=2",
        Some(&ta_0.key),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{ok_0gpu}");
    assert_eq!(ok_0gpu["platform"], "ad102");
    assert_eq!(ok_0gpu["tensor_parallel"], 2);

    // 4. Pre-v0.7.11 fallback (`unrecognized subcommand 'search'`) returns 200 `{ supported: false }`.
    let ta_old = TestApp::builder("models-search-old")
        .dir(dir.join("old"))
        .flare(Flare::cli(
            fake_flare_path(),
            None,
            vec![("FAKE_FLARE_NO_MODELS_SEARCH".into(), "1".into())],
        ))
        .build();
    let (st, old_resp) = get_json(
        &ta_old.router,
        "/api/catalog/models/search?q=qwen",
        Some(&ta_old.key),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{old_resp}");
    assert_eq!(old_resp["supported"], false);
    assert_eq!(old_resp["reason"], "requires HyperFlare v0.8.0+");
    assert_eq!(old_resp["models"], json!([]));

    // 5. Real subprocess failure (network/hub error) returns 502 Bad Gateway (NEVER masked as supported: false).
    let ta_fail = TestApp::builder("models-search-fail")
        .dir(dir.join("fail"))
        .flare(Flare::cli(
            fake_flare_path(),
            None,
            vec![("FAKE_FLARE_SEARCH_FAIL".into(), "1".into())],
        ))
        .build();
    let (st, fail_resp) = get_json(
        &ta_fail.router,
        "/api/catalog/models/search?q=qwen",
        Some(&ta_fail.key),
    )
    .await;
    assert_eq!(st, StatusCode::BAD_GATEWAY, "{fail_resp}");

    // 6. Unauthenticated request returns 401.
    let (st, _) = get_json(&ta.router, "/api/catalog/models/search", None).await;
    assert_eq!(st, StatusCode::UNAUTHORIZED);

    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test(flavor = "multi_thread")]
async fn catalog_models_search_single_host_tp_cap_and_concurrency_limit() {
    use std::os::unix::fs::PermissionsExt;

    let dir = temp_test_dir("catalog-models-search-single-host-and-cap");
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
        integrated: Some(false),
    };

    // 1. 2-node cluster with 4 GPUs per node (8 total GPUs, max_node_gpus = 4):
    //    `?topology=single-host` defaults `tp` to 4 (NOT 8), and `?topology=single-host&tp=8`
    //    is rejected with 400 Bad Request.
    let store_2x4 = Arc::new(crate::metrics::Store::new());
    store_2x4.ingest(&crate::flare::Sample {
        cluster: "sparks".into(),
        at: 1000,
        nodes: vec![
            crate::flare::SampleNode {
                name: "spark-0".into(),
                reachable: true,
                error: None,
                gpus: (0..4).map(|i| mk_gpu(i, "gb202")).collect(),
                groups: vec![],
                agent: None,
            },
            crate::flare::SampleNode {
                name: "spark-1".into(),
                reachable: true,
                error: None,
                gpus: (0..4).map(|i| mk_gpu(i, "gb202")).collect(),
                groups: vec![],
                agent: None,
            },
        ],
    });
    let ta_2x4 = TestApp::builder("models-search-2x4")
        .dir(dir.join("2x4"))
        .store(store_2x4)
        .scoped_key("reader", KeyScope::Read)
        .flare(Flare::cli(fake_flare_path(), Some("sparks".into()), vec![]))
        .build();
    let read_key = ta_2x4.key("reader").to_owned();

    let (st_sh, resp_sh) = get_json(
        &ta_2x4.router,
        "/api/catalog/models/search?topology=single-host",
        Some(&read_key),
    )
    .await;
    assert_eq!(st_sh, StatusCode::OK, "{resp_sh}");
    assert_eq!(resp_sh["topology"], "single-host");
    assert_eq!(
        resp_sh["tensor_parallel"], 4,
        "single-host search must default tp to max_node_gpus (4), not cluster total (8): {resp_sh}"
    );

    let (st_ok_tp2, resp_tp2) = get_json(
        &ta_2x4.router,
        "/api/catalog/models/search?topology=single-host&tp=2",
        Some(&read_key),
    )
    .await;
    assert_eq!(st_ok_tp2, StatusCode::OK, "{resp_tp2}");
    assert_eq!(resp_tp2["tensor_parallel"], 2);

    let (st_bad_tp8, err_tp8) = get_json(
        &ta_2x4.router,
        "/api/catalog/models/search?topology=single-host&tp=8",
        Some(&read_key),
    )
    .await;
    assert_eq!(st_bad_tp8, StatusCode::BAD_REQUEST, "{err_tp8}");

    // 2. Concurrency cap: 4 simultaneous searches hold all permits; a 5th concurrent search gets
    //    429 Too Many Requests with Retry-After, and permits release cleanly once they finish.
    let started_dir = dir.join("started");
    std::fs::create_dir_all(&started_dir).unwrap();
    let release_flag = dir.join("release");
    let slow_flare = dir.join("slow-search-flare");
    std::fs::write(
        &slow_flare,
        format!(
            "#!/bin/sh\n\
             touch \"{sd}/slot-$$\"\n\
             i=0\n\
             while [ ! -f \"{rf}\" ] && [ \"$i\" -lt 200 ]; do sleep 0.02; i=$((i + 1)); done\n\
             printf '{{\"query\":\"\",\"platform\":\"gb202\",\"single_gpu_only\":false,\"tensor_parallel\":4,\"topology\":\"single-host\",\"filtered\":true,\"models\":[]}}\\n'\n",
            sd = started_dir.display(),
            rf = release_flag.display()
        ),
    )
    .unwrap();
    std::fs::set_permissions(&slow_flare, std::fs::Permissions::from_mode(0o755)).unwrap();

    let ta_cap = TestApp::builder("models-search-cap")
        .dir(dir.join("cap"))
        .scoped_key("reader", KeyScope::Read)
        .flare(Flare::cli(slow_flare, None, vec![]))
        .build();
    let cap_key = ta_cap.key("reader").to_owned();

    let mut in_flight = Vec::new();
    for _ in 0..MAX_MODELS_SEARCH_CONCURRENCY {
        let r = ta_cap.router.clone();
        let k = cap_key.clone();
        in_flight.push(tokio::spawn(async move {
            get_json(&r, "/api/catalog/models/search?q=qwen", Some(&k)).await
        }));
    }

    // Wait until all 4 subprocesses have started and hold all permits.
    let wait_deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let count = std::fs::read_dir(&started_dir)
            .map(|d| d.count())
            .unwrap_or(0);
        if count >= MAX_MODELS_SEARCH_CONCURRENCY {
            break;
        }
        assert!(
            Instant::now() < wait_deadline,
            "timed out waiting for {MAX_MODELS_SEARCH_CONCURRENCY} search subprocesses to start (saw {count})"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    let extra_req = axum::http::Request::builder()
        .uri("/api/catalog/models/search?q=qwen")
        .header(header::AUTHORIZATION, format!("Bearer {cap_key}"))
        .body(Body::empty())
        .unwrap();
    let extra_resp = ta_cap.router.clone().oneshot(extra_req).await.unwrap();
    assert_eq!(extra_resp.status(), StatusCode::TOO_MANY_REQUESTS);
    assert!(extra_resp.headers().contains_key(header::RETRY_AFTER));

    // Release the 4 in-flight searches and confirm they all succeed and free permits.
    std::fs::write(&release_flag, "go").unwrap();
    for h in in_flight {
        let (st, body) = h.await.unwrap();
        assert_eq!(st, StatusCode::OK, "{body}");
    }

    let (st_after, body_after) = get_json(
        &ta_cap.router,
        "/api/catalog/models/search?q=qwen",
        Some(&cap_key),
    )
    .await;
    assert_eq!(st_after, StatusCode::OK, "{body_after}");

    let _ = std::fs::remove_dir_all(&dir);
}
