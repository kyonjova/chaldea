use super::discover::{
    RenderedComfyParams, RenderedConfigParams, RenderedServiceParams, render_uplink_toml,
};
use super::doctor::{
    check_api_keys, check_config_and_features, check_mode_0600, check_openai_and_gateways,
    check_storage_dirs, check_tls,
};
use super::helpers::{
    encode_base64, orbit_host_for_node, parse_node_selection, render_drop_caches_sudoers,
    render_spark_update_sudoers,
};
use super::wizard::{UnsetFeature, inspect_config_upgrade, validate_upgrade_flags};
use super::*;

#[test]
fn renders_valid_uplink_toml_and_runs_noninteractive_init_and_doctor() {
    let dir = std::env::temp_dir().join(format!("chaldea-init-test-{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    let cfg_dir = dir.join("config");
    let state_dir = dir.join("state");
    let models_dir = dir.join("models");
    let cores_dir = dir.join("flare-cores");
    fs::create_dir_all(&models_dir).unwrap();
    fs::create_dir_all(&cores_dir).unwrap();

    // 1. Rendered TOML parses cleanly under strict validation with zero warnings.
    let rendered = render_uplink_toml(&RenderedConfigParams {
        flare: "/usr/local/bin/flare".into(),
        cluster: Some("sparks".into()),
        listen: "0.0.0.0:7575".into(),
        public_host: Some("192.0.2.10".into()),
        pre_start: vec!["/usr/local/bin/chaldea-purge-all".into()],
        ssh_enabled: true,
        topology_kind: TopologyKind::Ring,
        topology_nodes: vec![
            "spark-0".into(),
            "spark-1".into(),
            "spark-2".into(),
            "spark-3".into(),
        ],
        models_dir: models_dir.clone(),
        cores_dir: Some(cores_dir.clone()),
        shared_models_mount: Some(models_dir.clone()),
        tls_cert: Some(cfg_dir.join("tls/cert.pem")),
        tls_key: Some(cfg_dir.join("tls/key.pem")),
        astrolabe: Some("astrolabe".into()),
        hf: Some("hf".into()),
        notify_url: Some("https://ntfy.sh/example-chaldea".into()),
        comfy: Some(RenderedComfyParams {
            url: "http://127.0.0.1:7676".into(),
            public_url: Some("http://192.0.2.10:7676".into()),
            start: vec!["/home/operator/.local/bin/comfy".into(), "start".into()],
            stop: vec![
                "/home/operator/.local/bin/comfy".into(),
                "-y".into(),
                "stop".into(),
            ],
            log: PathBuf::from("/home/operator/ComfyUI/comfyui.log"),
            pid_file: PathBuf::from("/home/operator/ComfyUI/comfyui.pid"),
        }),
        services: vec![RenderedServiceParams {
            id: "comfy-spark-1".into(),
            name: "ComfyUI (spark-1)".into(),
            kind: "comfy".into(),
            category: "media".into(),
            driver: "command".into(),
            node: "spark-1".into(),
            url: "http://198.51.100.12:7676".into(),
            start: vec!["/home/operator/.local/bin/comfy".into(), "start".into()],
            stop: vec![
                "/home/operator/.local/bin/comfy".into(),
                "-y".into(),
                "stop".into(),
            ],
            log: PathBuf::from("/home/operator/ComfyUI/comfyui.log"),
            pid_file: PathBuf::from("/home/operator/ComfyUI/comfyui.pid"),
            warn_on_flare_overlap: true,
        }],
    });
    fs::create_dir_all(&cfg_dir).unwrap();
    fs::write(cfg_dir.join("uplink.toml"), &rendered).unwrap();
    let parsed = Config::load_strict(&cfg_dir).unwrap();
    assert_eq!(
        parsed.schema_version,
        Some(crate::config::CURRENT_SCHEMA_VERSION)
    );
    assert_eq!(parsed.cluster.as_deref(), Some("sparks"));
    assert_eq!(parsed.topology.kind, TopologyKind::Ring);
    assert_eq!(parsed.topology.nodes.len(), 4);
    assert_eq!(
        parsed.topology.shared_models_mount,
        Some(models_dir.clone())
    );
    assert_eq!(parsed.catalog.cores_dir, Some(cores_dir.clone()));
    assert!(parsed.ssh.enabled);
    assert!(parsed.tls.is_some());
    assert_eq!(
        parsed.notify.ntfy_url.as_deref(),
        Some("https://ntfy.sh/example-chaldea")
    );
    assert_eq!(parsed.comfy.as_ref().unwrap().url, "http://127.0.0.1:7676");
    assert_eq!(parsed.services.len(), 1);
    assert_eq!(parsed.services[0].id, "comfy-spark-1");
    assert!(parsed.services[0].warn_on_flare_overlap);

    // Verify node selector, Orbit host extractor, sudoers generator & base64 encoder.
    let all_nodes = vec![
        "spark-0".into(),
        "spark-1".into(),
        "spark-2".into(),
        "spark-3".into(),
    ];
    assert_eq!(
        parse_node_selection("all", &all_nodes, "spark-0"),
        all_nodes
    );
    assert_eq!(
        parse_node_selection("spark-0, spark-2 spark-0", &all_nodes, "spark-0"),
        vec!["spark-0", "spark-2"]
    );
    assert_eq!(
        orbit_host_for_node(
            &[("spark-1".into(), "198.51.100.12:7770".into())],
            "spark-1"
        ),
        "198.51.100.12"
    );
    assert!(
        render_drop_caches_sudoers("operator")
            .unwrap()
            .contains("NOPASSWD: /usr/local/sbin/chaldea-drop-caches")
    );
    let sudoers = render_spark_update_sudoers("operator").unwrap();
    assert!(sudoers.contains("/usr/local/bin/chaldea-spark-update reboot"));
    assert!(sudoers.contains("/usr/local/bin/chaldea-spark-update shutdown"));
    assert!(render_drop_caches_sudoers("bad user; rm -rf /").is_err());
    assert_eq!(encode_base64(b"hello"), "aGVsbG8=");
    assert_eq!(encode_base64(b"hi"), "aGk=");

    // 2. Non-interactive `chaldea init --yes --force --tls` writes config, key, and TLS certs.
    run_init(
        &cfg_dir,
        InitOptions {
            yes: true,
            force: true,
            tls: true,
            install_systemd: false,
            install_purge: false,
            install_spark_update: false,
            install_comfy: false,
            comfy_nodes: None,
            notify_url: None,
            listen: Some("0.0.0.0:7575".into()),
            cluster: Some("ring".into()),
            topology: Some("ring".into()),
            models_dir: Some(models_dir.clone()),
            cores_dir: Some(cores_dir.clone()),
            public_host: Some("192.0.2.10".into()),
        },
    )
    .unwrap();
    assert!(cfg_dir.join("uplink.toml").is_file());
    assert!(cfg_dir.join("keys.toml").is_file());
    assert!(cfg_dir.join("tls/ca.pem").is_file());
    assert!(cfg_dir.join("tls/cert.pem").is_file());
    assert!(cfg_dir.join("tls/key.pem").is_file());

    // 3. `collect_doctor_report` validates config, keys, TLS, and models_dir cleanly.
    let report = collect_doctor_report(&cfg_dir, &state_dir, false, None);
    assert_eq!(
        report
            .checks
            .iter()
            .find(|c| c.name == "config")
            .unwrap()
            .status,
        "pass"
    );
    assert_eq!(
        report
            .checks
            .iter()
            .find(|c| c.name == "api_keys")
            .unwrap()
            .status,
        "pass"
    );
    assert_eq!(
        report
            .checks
            .iter()
            .find(|c| c.name == "tls")
            .unwrap()
            .status,
        "pass"
    );
    assert_eq!(
        report
            .checks
            .iter()
            .find(|c| c.name == "models_dir")
            .unwrap()
            .status,
        "pass"
    );
    assert_eq!(
        report
            .checks
            .iter()
            .find(|c| c.name == "cores_dir")
            .unwrap()
            .status,
        "pass"
    );

    // 3b. Unknown fields or newer schema_version surface as a doctor `warn` (not `fail`).
    let mut with_unknown = fs::read_to_string(cfg_dir.join("uplink.toml")).unwrap();
    with_unknown.push_str("\n[future_section]\nenabled = true\n");
    fs::write(cfg_dir.join("uplink.toml"), with_unknown).unwrap();
    let warn_report = collect_doctor_report(&cfg_dir, &state_dir, false, None);
    let cfg_check = warn_report
        .checks
        .iter()
        .find(|c| c.name == "config")
        .unwrap();
    assert_eq!(cfg_check.status, "warn");
    assert!(cfg_check.detail.contains("future_section"));

    // 4. Uninstall without `--purge-config` removes state_dir while preserving config_dir;
    //    with `--purge-config`, removes config_dir too.
    fs::create_dir_all(&state_dir).unwrap();
    fs::write(state_dir.join("audit.jsonl"), "{}\n").unwrap();
    run_uninstall(
        &cfg_dir,
        &state_dir,
        UninstallOptions {
            purge_config: false,
            yes: true,
        },
    )
    .unwrap();
    assert!(!state_dir.exists());
    assert!(cfg_dir.join("uplink.toml").is_file());

    run_uninstall(
        &cfg_dir,
        &state_dir,
        UninstallOptions {
            purge_config: true,
            yes: true,
        },
    )
    .unwrap();
    assert!(!cfg_dir.exists());

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn init_auto_upgrades_existing_config_preserving_secrets_and_doctor_reports_unset_features() {
    let dir = std::env::temp_dir().join(format!("chaldea-init-upgrade-{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    let cfg_dir = dir.join("config");
    let state_dir = dir.join("state");
    fs::create_dir_all(&cfg_dir).unwrap();

    // 1. Legacy uplink.toml missing `schema_version` and optional sections, but containing
    //    secrets (`[openai].api_keys`, `[[gateway_hook]].token`) and an unknown `[future_section]`.
    let legacy = r#"# keep-this-comment-mark
listen = "127.0.0.1:7575"
cluster = "sparks"

[openai]
enabled = true
listen = "127.0.0.1:7979"
api_keys = ["sk-keep-me-secret"]

[[gateway_hook]]
name = "bifrost"
url = "http://127.0.0.1:8080/refresh"
token = "gw-secret-token"

[future_section]
keep_unknown = true
"#;
    let cfg_path = cfg_dir.join("uplink.toml");
    fs::write(&cfg_path, legacy).unwrap();
    fs::set_permissions(&cfg_path, fs::Permissions::from_mode(0o600)).unwrap();

    // Doctor reports `config_features` as `info` (never failing) listing missing schema_version & unset blocks.
    let before_doc = collect_doctor_report(&cfg_dir, &state_dir, false, None);
    let feat_chk = before_doc
        .checks
        .iter()
        .find(|c| c.name == "config_features")
        .expect("config_features doctor check missing");
    assert_eq!(feat_chk.status, "info");
    assert!(feat_chk.detail.contains("schema_version"));
    assert!(feat_chk.detail.contains("[quiet_hours]"));
    assert!(feat_chk.detail.contains("[retention]"));

    // 2. Running `chaldea init --yes` WITHOUT `--force` auto-detects the existing file,
    //    upgrades it non-destructively (bumping schema_version + applying unset --notify-url & --topology),
    //    and preserves every existing setting, secret, and `[future_section]`.
    run_init(
        &cfg_dir,
        InitOptions {
            yes: true,
            force: false,
            tls: false,
            notify_url: Some("https://ntfy.sh/chaldea-upgrade-test".into()),
            topology: Some("ring".into()),
            ..InitOptions::default()
        },
    )
    .unwrap();

    let upgraded_text = fs::read_to_string(&cfg_path).unwrap();
    assert!(
        upgraded_text.contains("schema_version = 1"),
        "{upgraded_text}"
    );
    assert!(
        upgraded_text.contains("# keep-this-comment-mark"),
        "upgrade must preserve existing comments: {upgraded_text}"
    );
    assert!(
        upgraded_text.contains("sk-keep-me-secret"),
        "{upgraded_text}"
    );
    assert!(upgraded_text.contains("gw-secret-token"), "{upgraded_text}");
    assert!(
        upgraded_text.contains("keep_unknown = true"),
        "{upgraded_text}"
    );
    assert!(
        upgraded_text.contains("https://ntfy.sh/chaldea-upgrade-test"),
        "{upgraded_text}"
    );

    let parsed = Config::load_with_report(&cfg_dir).unwrap().config;
    assert_eq!(
        parsed.schema_version,
        Some(crate::config::CURRENT_SCHEMA_VERSION)
    );
    assert_eq!(parsed.listen, "127.0.0.1:7575");
    assert_eq!(parsed.cluster.as_deref(), Some("sparks"));
    assert_eq!(parsed.topology.kind, TopologyKind::Ring);
    assert_eq!(parsed.openai.api_keys, vec!["sk-keep-me-secret"]);
    assert_eq!(
        parsed.notify.ntfy_url.as_deref(),
        Some("https://ntfy.sh/chaldea-upgrade-test")
    );

    // Both uplink.toml and uplink.toml.bak must remain mode 0600 because secrets exist.
    assert_eq!(check_mode_0600(&cfg_path), Some(0o600));
    assert_eq!(
        check_mode_0600(&cfg_dir.join("uplink.toml.bak")),
        Some(0o600)
    );

    // 3. Re-running `init --yes --notify-url https://other` must NOT overwrite the already-set `[notify]`.
    run_init(
        &cfg_dir,
        InitOptions {
            yes: true,
            force: false,
            notify_url: Some("https://ntfy.sh/should-not-clobber".into()),
            ..InitOptions::default()
        },
    )
    .unwrap();
    let after_second = Config::load_with_report(&cfg_dir).unwrap().config;
    assert_eq!(
        after_second.notify.ntfy_url.as_deref(),
        Some("https://ntfy.sh/chaldea-upgrade-test")
    );

    // 4. Unsupported fresh-setup/installer flags are rejected explicitly (not silently ignored)
    //    before any file or TLS side effects occur.
    let before_err_text = fs::read_to_string(&cfg_path).unwrap();
    let err = run_init(
        &cfg_dir,
        InitOptions {
            yes: true,
            force: false,
            listen: Some("0.0.0.0:9999".into()),
            install_purge: true,
            ..InitOptions::default()
        },
    )
    .unwrap_err();
    assert!(err.to_string().contains("--listen"), "{err}");
    assert!(err.to_string().contains("--install-purge"), "{err}");
    assert_eq!(fs::read_to_string(&cfg_path).unwrap(), before_err_text);

    // 4b. Non-destructive upgrade with `--tls` refuses to overwrite pre-existing cert files.
    fs::create_dir_all(cfg_dir.join("tls")).unwrap();
    fs::write(cfg_dir.join("tls/cert.pem"), "existing-cert").unwrap();
    fs::write(cfg_dir.join("tls/key.pem"), "existing-key").unwrap();
    let tls_err = run_init(
        &cfg_dir,
        InitOptions {
            yes: true,
            force: false,
            tls: true,
            ..InitOptions::default()
        },
    )
    .unwrap_err();
    assert!(
        tls_err.to_string().contains("already exist"),
        "unexpected tls error: {tls_err}"
    );
    assert_eq!(
        fs::read_to_string(cfg_dir.join("tls/cert.pem")).unwrap(),
        "existing-cert"
    );

    // 5. Future `schema_version = 99` is NEVER downgraded by `inspect_config_upgrade`,
    //    and doctor reports "newer than supported" rather than claiming "current".
    let future_tbl: toml::Table =
        toml::from_str("schema_version = 99\nlisten = \"127.0.0.1:7575\"\n").unwrap();
    let future_rep = inspect_config_upgrade(&future_tbl);
    assert_eq!(future_rep.existing_schema_version, Some(99));
    assert!(!future_rep.needs_schema_bump);

    let complete_future = r#"
schema_version = 99
listen = "127.0.0.1:7575"
[topology]
kind = "ring"
[tls]
cert = "/tmp/cert.pem"
key = "/tmp/key.pem"
[notify]
ntfy_url = "https://ntfy.sh/test"
[openai]
enabled = false
[quiet_hours]
enabled = false
[ups]
enabled = false
[flare_update]
enabled = false
[retention]
audit_keep_files = 3
"#;
    fs::write(&cfg_path, complete_future).unwrap();
    let future_doc = collect_doctor_report(&cfg_dir, &state_dir, false, None);
    let future_chk = future_doc
        .checks
        .iter()
        .find(|c| c.name == "config_features")
        .unwrap();
    assert_eq!(future_chk.status, "pass");
    assert!(
        future_chk.detail.contains("newer than supported"),
        "{}",
        future_chk.detail
    );
    assert!(!future_chk.detail.contains("current"));

    // 6. When all optional blocks are present and schema_version is current, doctor reports `pass`.
    let complete = r#"
schema_version = 1
listen = "127.0.0.1:7575"
[topology]
kind = "ring"
[tls]
cert = "/tmp/cert.pem"
key = "/tmp/key.pem"
[notify]
ntfy_url = "https://ntfy.sh/test"
[openai]
enabled = false
[quiet_hours]
enabled = false
[ups]
enabled = false
[flare_update]
enabled = false
[retention]
audit_keep_files = 3
"#;
    fs::write(&cfg_path, complete).unwrap();
    let full_doc = collect_doctor_report(&cfg_dir, &state_dir, false, None);
    let full_chk = full_doc
        .checks
        .iter()
        .find(|c| c.name == "config_features")
        .unwrap();
    assert_eq!(full_chk.status, "pass");

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn validate_upgrade_flags_rejects_fresh_setup_flags_and_invalid_topology() {
    assert!(validate_upgrade_flags(&InitOptions::default()).is_ok());
    assert!(
        validate_upgrade_flags(&InitOptions {
            topology: Some("ring".into()),
            notify_url: Some("https://ntfy.sh/test".into()),
            tls: true,
            ..InitOptions::default()
        })
        .is_ok()
    );

    let err = validate_upgrade_flags(&InitOptions {
        listen: Some("0.0.0.0:7575".into()),
        models_dir: Some(PathBuf::from("/mnt/models")),
        cores_dir: Some(PathBuf::from("/tmp/cores")),
        install_purge: true,
        install_spark_update: true,
        install_comfy: true,
        comfy_nodes: Some("all".into()),
        ..InitOptions::default()
    })
    .unwrap_err()
    .to_string();
    for flag in [
        "--listen",
        "--models-dir",
        "--cores-dir",
        "--install-purge",
        "--install-spark-update",
        "--install-comfy",
        "--comfy-nodes",
    ] {
        assert!(err.contains(flag), "missing {flag} in error: {err}");
    }

    let topo_err = validate_upgrade_flags(&InitOptions {
        topology: Some("mesh".into()),
        ..InitOptions::default()
    })
    .unwrap_err()
    .to_string();
    assert!(topo_err.contains("invalid topology"), "{topo_err}");
}

#[test]
fn inspect_config_upgrade_reports_partial_sections_and_schema_versions() {
    let empty: toml::Table = toml::from_str("").unwrap();
    let rep = inspect_config_upgrade(&empty);
    assert_eq!(rep.existing_schema_version, None);
    assert!(rep.needs_schema_bump);
    assert!(rep.needs_upgrade());
    assert_eq!(rep.unset_features.len(), 8);

    let partial: toml::Table = toml::from_str(
        r#"
schema_version = 1
[topology]
kind = "ring"
[ups]
enabled = true
[flare_update]
enabled = false
"#,
    )
    .unwrap();
    let rep2 = inspect_config_upgrade(&partial);
    assert_eq!(rep2.existing_schema_version, Some(1));
    assert!(!rep2.needs_schema_bump);
    assert!(rep2.needs_upgrade());
    assert!(!rep2.unset_features.contains(&UnsetFeature::Topology));
    assert!(!rep2.unset_features.contains(&UnsetFeature::Ups));
    assert!(!rep2.unset_features.contains(&UnsetFeature::FlareUpdate));
    assert!(rep2.unset_features.contains(&UnsetFeature::Tls));
    assert!(rep2.unset_features.contains(&UnsetFeature::QuietHours));
}

#[test]
fn doctor_check_builders_cover_missing_config_tls_modes_and_storage_warnings() {
    let dir = std::env::temp_dir().join(format!("chaldea-doctor-unit-{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    let cfg_dir = dir.join("config");
    fs::create_dir_all(&cfg_dir).unwrap();

    // Missing uplink.toml -> warn (using built-in defaults)
    let mut checks = Vec::new();
    let cfg = check_config_and_features(&cfg_dir, &mut checks);
    assert_eq!(checks.len(), 1);
    assert_eq!(checks[0].name, "config");
    assert_eq!(checks[0].status, "warn");

    // Empty keys.toml -> warn; permissive 0644 keys.toml -> warn
    let mut key_checks = Vec::new();
    check_api_keys(&cfg_dir, &mut key_checks);
    assert_eq!(key_checks[0].status, "warn");
    let mut keys = Keys::open(&cfg_dir).unwrap();
    let _ = keys.create("test").unwrap();
    fs::set_permissions(keys.path(), fs::Permissions::from_mode(0o644)).unwrap();
    let mut key_checks2 = Vec::new();
    check_api_keys(&cfg_dir, &mut key_checks2);
    assert_eq!(key_checks2[0].status, "warn");
    assert!(key_checks2[0].detail.contains("0644"));

    // Broken uplink.toml -> fail
    fs::write(cfg_dir.join("uplink.toml"), "listen = [broken").unwrap();
    let mut bad_checks = Vec::new();
    let _ = check_config_and_features(&cfg_dir, &mut bad_checks);
    assert_eq!(bad_checks[0].status, "fail");

    // TLS checks: loopback info, non-loopback warn, missing cert/key fail, permissive key warn
    let mut tls_checks = Vec::new();
    let mut tls_cfg = cfg.clone();
    tls_cfg.listen = "127.0.0.1:7575".into();
    check_tls(&tls_cfg, &mut tls_checks);
    assert_eq!(tls_checks.last().unwrap().status, "info");

    tls_cfg.listen = "0.0.0.0:7575".into();
    check_tls(&tls_cfg, &mut tls_checks);
    assert_eq!(tls_checks.last().unwrap().status, "warn");

    let cert_p = dir.join("cert.pem");
    let key_p = dir.join("key.pem");
    tls_cfg.tls = Some(crate::config::TlsConfig {
        cert: cert_p.clone(),
        key: key_p.clone(),
    });
    check_tls(&tls_cfg, &mut tls_checks);
    assert_eq!(tls_checks.last().unwrap().status, "fail");

    fs::write(&cert_p, "cert").unwrap();
    fs::write(&key_p, "key").unwrap();
    fs::set_permissions(&key_p, fs::Permissions::from_mode(0o644)).unwrap();
    check_tls(&tls_cfg, &mut tls_checks);
    assert_eq!(tls_checks.last().unwrap().status, "warn");
    assert!(tls_checks.last().unwrap().detail.contains("0644"));

    // Storage checks: missing models_dir -> warn, cores_dir == models_dir -> warn, missing cores_dir -> info
    let mut st_cfg = cfg;
    st_cfg.catalog.models_dir = dir.join("missing-models");
    st_cfg.catalog.cores_dir = Some(dir.join("missing-models"));
    let mut st_checks = Vec::new();
    check_storage_dirs(&st_cfg, &mut st_checks);
    assert_eq!(st_checks[0].name, "models_dir");
    assert_eq!(st_checks[0].status, "warn");
    assert_eq!(st_checks[1].name, "cores_dir");
    assert_eq!(st_checks[1].status, "warn");
    assert!(st_checks[1].detail.contains("same path as models_dir"));

    st_cfg.catalog.cores_dir = Some(dir.join("future-cores"));
    let mut st_checks2 = Vec::new();
    check_storage_dirs(&st_cfg, &mut st_checks2);
    assert_eq!(st_checks2[1].status, "info");

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn doctor_checks_openai_uplink_env_and_gateway_header_envs_and_init_preserves_tls() {
    use std::os::unix::fs::PermissionsExt;

    let dir = std::env::temp_dir().join(format!("chaldea-init-v11-{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    let cfg_dir = dir.join("config");
    fs::create_dir_all(&cfg_dir).unwrap();

    // 1. OpenAI enabled + require_auth with missing env var -> fail.
    let mut cfg = Config::default();
    cfg.openai.enabled = true;
    cfg.openai.require_auth = true;
    cfg.openai.api_key_env = Some("CHALDEA_DOCTOR_TEST_OPENAI_KEY".into());
    let mut hook = crate::config::GatewayHookConfig {
        name: "bifrost".into(),
        enabled: true,
        url: Some("http://192.0.2.20:8080/refresh".into()),
        ..Default::default()
    };
    hook.header_envs.insert(
        "Authorization".into(),
        "CHALDEA_DOCTOR_TEST_BIFROST_AUTH".into(),
    );
    cfg.gateway_hooks.push(hook);

    let mut checks = Vec::new();
    check_openai_and_gateways(&cfg_dir, &cfg, &mut checks);
    let oa_chk = checks.iter().find(|c| c.name == "openai_router").unwrap();
    assert_eq!(oa_chk.status, "fail");
    let gw_chk = checks.iter().find(|c| c.name == "gateway_hooks").unwrap();
    assert_eq!(gw_chk.status, "warn");
    assert!(gw_chk.detail.contains("CHALDEA_DOCTOR_TEST_BIFROST_AUTH"));

    // 2. Writing both vars to mode-0600 uplink.env makes both checks pass.
    let env_path = cfg_dir.join("uplink.env");
    fs::write(
        &env_path,
        "CHALDEA_DOCTOR_TEST_OPENAI_KEY=sk-chaldea-test\nCHALDEA_DOCTOR_TEST_BIFROST_AUTH=Basic abc\n",
    )
    .unwrap();
    fs::set_permissions(&env_path, fs::Permissions::from_mode(0o600)).unwrap();

    let mut checks2 = Vec::new();
    check_openai_and_gateways(&cfg_dir, &cfg, &mut checks2);
    assert_eq!(
        checks2
            .iter()
            .find(|c| c.name == "openai_router")
            .unwrap()
            .status,
        "pass"
    );
    assert_eq!(
        checks2
            .iter()
            .find(|c| c.name == "gateway_hooks")
            .unwrap()
            .status,
        "pass"
    );

    // 3. Re-running `run_init --force --yes --tls` preserves existing TLS certs instead of
    //    silently rotating CA/leaf and breaking `chaldea top` / Aurora trust.
    let initial = tls::generate_self_signed(&cfg_dir, &["spark-0".into()], 825, false).unwrap();
    let initial_ca = fs::read_to_string(&initial.ca_path).unwrap();
    run_init(
        &cfg_dir,
        InitOptions {
            yes: true,
            force: true,
            tls: true,
            models_dir: Some(dir.join("models")),
            cores_dir: Some(dir.join("cores")),
            ..InitOptions::default()
        },
    )
    .unwrap();
    let after_ca = fs::read_to_string(&initial.ca_path).unwrap();
    assert_eq!(
        initial_ca, after_ca,
        "re-running init must preserve existing TLS CA/cert by default"
    );

    let _ = fs::remove_dir_all(&dir);
}
