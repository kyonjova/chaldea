use super::*;

pub(super) fn parse_publisher_json(raw: &str, branch: &str) -> Option<Value> {
    let val: Value = serde_json::from_str(raw).ok()?;
    let obj = val.as_object()?;
    let name = obj
        .get("name")
        .or_else(|| obj.get("publisher"))
        .or_else(|| obj.get("display_name"))
        .and_then(Value::as_str)
        .map(str::to_owned);
    let namespace = obj
        .get("namespace")
        .or_else(|| obj.get("id"))
        .and_then(Value::as_str)
        .map(str::to_owned);
    let official_source = obj
        .get("official_source")
        .or_else(|| obj.get("source"))
        .or_else(|| obj.get("url"))
        .and_then(Value::as_str)
        .map(str::to_owned);
    let license = obj
        .get("license")
        .and_then(Value::as_str)
        .map(str::to_owned);
    let fingerprint = obj
        .get("fingerprint")
        .or_else(|| obj.get("key_fingerprint"))
        .and_then(Value::as_str)
        .or_else(|| {
            obj.get("keys")
                .and_then(Value::as_array)
                .and_then(|arr| arr.first())
                .and_then(|k| {
                    k.get("fingerprint")
                        .or_else(|| k.get("sha256"))
                        .or_else(|| k.get("key_id"))
                        .and_then(Value::as_str)
                })
        })
        .map(str::to_owned);
    Some(json!({
        "name": name,
        "namespace": namespace,
        "fingerprint": fingerprint,
        "official_source": official_source,
        "license": license,
        "branch": branch,
    }))
}

pub(super) fn normalize_sha256_fingerprint(raw: &str) -> Option<String> {
    let trimmed = raw.trim();
    let hex = if trimmed
        .as_bytes()
        .get(..7)
        .is_some_and(|p| p.eq_ignore_ascii_case(b"sha256:"))
    {
        &trimmed[7..]
    } else {
        trimmed
    };
    if hex.len() == 64 && hex.bytes().all(|b| b.is_ascii_hexdigit()) {
        Some(hex.to_ascii_lowercase())
    } else {
        None
    }
}

pub(super) fn is_revoked_or_untrusted_table(tbl: &toml::map::Map<String, toml::Value>) -> bool {
    tbl.get("revoked").and_then(toml::Value::as_bool) == Some(true)
        || tbl.get("trusted").and_then(toml::Value::as_bool) == Some(false)
}

pub(super) fn is_denylist_key(key_lower: &str) -> bool {
    key_lower.contains("revoked")
        || key_lower.contains("blocked")
        || key_lower.contains("untrusted")
        || key_lower.contains("denied")
}

pub(super) fn is_fingerprint_key(key_lower: &str) -> bool {
    matches!(
        key_lower,
        "fingerprint"
            | "fingerprints"
            | "key"
            | "keys"
            | "sha256"
            | "trusted_keys"
            | "approved_keys"
    )
}

#[derive(Default)]
pub(super) struct TrustManifest {
    /// Publisher namespace -> pinned 64-hex signing key fingerprints.
    /// An empty set means the namespace was explicitly trusted without key pinning.
    by_namespace: HashMap<String, std::collections::HashSet<String>>,
    /// Top-level fingerprints not scoped to a publisher namespace table.
    unscoped_fingerprints: std::collections::HashSet<String>,
}

pub(super) fn collect_fingerprints_in(
    val: &toml::Value,
    parent_key: Option<&str>,
    out: &mut std::collections::HashSet<String>,
) {
    match val {
        toml::Value::String(s) => {
            if parent_key.is_some_and(is_fingerprint_key)
                && let Some(fp) = normalize_sha256_fingerprint(s)
            {
                out.insert(fp);
            }
        }
        toml::Value::Array(arr) => {
            for item in arr {
                collect_fingerprints_in(item, parent_key, out);
            }
        }
        toml::Value::Table(tbl) => {
            if is_revoked_or_untrusted_table(tbl) {
                return;
            }
            for (k, v) in tbl {
                let key_lower = k.to_ascii_lowercase();
                if is_denylist_key(&key_lower) {
                    continue;
                }
                collect_fingerprints_in(v, Some(key_lower.as_str()), out);
            }
        }
        _ => {}
    }
}

pub(super) fn collect_table_namespaces(tbl: &toml::map::Map<String, toml::Value>) -> Vec<String> {
    let mut out = Vec::new();
    for (k, v) in tbl {
        let key_lower = k.to_ascii_lowercase();
        if !matches!(key_lower.as_str(), "namespace" | "namespaces" | "publisher") {
            continue;
        }
        match v {
            toml::Value::String(s) => {
                let ns = s.trim();
                if !ns.is_empty() {
                    out.push(ns.to_owned());
                }
            }
            toml::Value::Array(arr) => {
                for item in arr {
                    if let Some(s) = item.as_str().map(str::trim).filter(|s| !s.is_empty()) {
                        out.push(s.to_owned());
                    }
                }
            }
            _ => {}
        }
    }
    out
}

pub(super) fn collect_publisher_table(
    slug: Option<&str>,
    tbl: &toml::map::Map<String, toml::Value>,
    manifest: &mut TrustManifest,
) {
    if is_revoked_or_untrusted_table(tbl) {
        return;
    }
    let mut nss = collect_table_namespaces(tbl);
    if nss.is_empty()
        && let Some(s) = slug.map(str::trim).filter(|s| !s.is_empty())
    {
        nss.push(s.to_owned());
    }
    let mut fps = std::collections::HashSet::new();
    collect_fingerprints_in(&toml::Value::Table(tbl.clone()), None, &mut fps);
    if nss.is_empty() {
        manifest.unscoped_fingerprints.extend(fps);
    } else {
        for ns in nss {
            manifest
                .by_namespace
                .entry(ns)
                .or_default()
                .extend(fps.iter().cloned());
        }
    }
}

pub(super) fn collect_trust_manifest(
    val: &toml::Value,
    parent_key: Option<&str>,
    manifest: &mut TrustManifest,
) {
    match val {
        toml::Value::String(s) => {
            if parent_key.is_some_and(is_fingerprint_key)
                && let Some(fp) = normalize_sha256_fingerprint(s)
            {
                manifest.unscoped_fingerprints.insert(fp);
            } else if matches!(
                parent_key,
                Some("namespace" | "namespaces" | "publisher" | "publishers")
            ) {
                let ns = s.trim();
                if !ns.is_empty() {
                    manifest.by_namespace.entry(ns.to_owned()).or_default();
                }
            }
        }
        toml::Value::Array(arr) => {
            for item in arr {
                if let toml::Value::Table(sub) = item {
                    collect_publisher_table(None, sub, manifest);
                } else {
                    collect_trust_manifest(item, parent_key, manifest);
                }
            }
        }
        toml::Value::Table(tbl) => {
            if is_revoked_or_untrusted_table(tbl) {
                return;
            }
            let has_nested_tables = tbl.values().any(|v| {
                v.is_table()
                    || v.as_array()
                        .is_some_and(|a| a.iter().any(toml::Value::is_table))
            });
            if parent_key.is_none()
                && !has_nested_tables
                && tbl
                    .keys()
                    .any(|k| matches!(k.to_ascii_lowercase().as_str(), "namespace" | "publisher"))
            {
                collect_publisher_table(None, tbl, manifest);
                return;
            }
            for (k, v) in tbl {
                let key_lower = k.to_ascii_lowercase();
                if is_denylist_key(&key_lower) {
                    continue;
                }
                if let toml::Value::Table(sub) = v {
                    if matches!(parent_key, Some("publishers" | "namespaces")) {
                        collect_publisher_table(Some(k), sub, manifest);
                    } else if !collect_table_namespaces(sub).is_empty() {
                        collect_publisher_table(None, sub, manifest);
                    } else {
                        collect_trust_manifest(v, Some(key_lower.as_str()), manifest);
                    }
                } else {
                    collect_trust_manifest(v, Some(key_lower.as_str()), manifest);
                }
            }
        }
        _ => {}
    }
}

/// Parse `~/.config/flare/trust.toml` with `toml::Value` and match exact 64-hex SHA-256
/// fingerprints bound per publisher namespace (never raw substring matching, comment hits,
/// cross-publisher spoofing, or key-pinning bypass by omitting `"fingerprint"`).
pub(super) fn trust_toml_mentions(
    trust_raw: &str,
    namespace: Option<&str>,
    fingerprint: Option<&str>,
) -> bool {
    let Ok(parsed) = toml::from_str::<toml::Value>(trust_raw) else {
        return false;
    };
    let mut manifest = TrustManifest::default();
    collect_trust_manifest(&parsed, None, &mut manifest);

    let ns_opt = namespace.map(str::trim).filter(|s| !s.is_empty());
    if let Some(raw_fp) = fingerprint {
        let Some(fp) = normalize_sha256_fingerprint(raw_fp) else {
            return false;
        };
        if let Some(ns) = ns_opt {
            return match manifest.by_namespace.get(ns) {
                Some(fps) => fps.contains(&fp),
                None => manifest.unscoped_fingerprints.contains(&fp),
            };
        }
        return manifest.unscoped_fingerprints.contains(&fp)
            || manifest.by_namespace.values().any(|fps| fps.contains(&fp));
    }
    if let Some(ns) = ns_opt {
        return manifest
            .by_namespace
            .get(ns)
            .is_some_and(std::collections::HashSet::is_empty);
    }
    false
}

/// Check whether `dir_name` / `canon_target` is in use by ANY running Orbit group —
/// both saved groups (`ls.saved`) AND unsaved/ephemeral launches (`ls.nodes[*].groups`).
pub(super) async fn check_dir_unused_by_running_groups(
    app: &App,
    ls: &crate::flare::Ls,
    dir_name: &str,
    candidate: &Path,
    canon_target: &Path,
    verb: &str,
) -> Result<(), CatalogError> {
    let core_matches = |raw: &str, core_canon: Option<&Path>| -> bool {
        let path_str = raw
            .split_once(':')
            .filter(|(_, p)| p.starts_with('/'))
            .map_or(raw, |(_, p)| p);
        let core_path = Path::new(path_str);
        core_path.starts_with(canon_target)
            || core_path.starts_with(candidate)
            || core_canon.is_some_and(|p| p.starts_with(canon_target))
    };

    // Only record names of *running* saved groups so a stopped saved group never masks a
    // live ephemeral group launched under the same name.
    let mut running_saved_names = std::collections::HashSet::new();
    for saved in &ls.saved {
        if saved.state != "running" {
            continue;
        }
        running_saved_names.insert(saved.name.as_str());
        let path_str = saved
            .core
            .split_once(':')
            .filter(|(_, p)| p.starts_with('/'))
            .map_or(saved.core.as_str(), |(_, p)| p);
        let core_canon = tokio::fs::canonicalize(Path::new(path_str)).await.ok();
        if core_matches(&saved.core, core_canon.as_deref()) {
            return Err(CatalogError::Conflict(format!(
                "cannot {verb} '{dir_name}': running group '{}' uses it",
                saved.name
            )));
        }
    }

    // Also inspect all live groups reported on every node (catching ephemeral `persistent: false`
    // launches even when they share a name with a stopped saved group, H4 / M-1).
    for node in &ls.nodes {
        for run in &node.groups {
            if !run.running {
                continue;
            }
            if let Some(tracked_core) = app.ephemeral_core_for(&run.name) {
                let path_str = tracked_core
                    .split_once(':')
                    .filter(|(_, p)| p.starts_with('/'))
                    .map_or(tracked_core.as_str(), |(_, p)| p);
                let core_canon = tokio::fs::canonicalize(Path::new(path_str)).await.ok();
                if core_matches(&tracked_core, core_canon.as_deref()) {
                    return Err(CatalogError::Conflict(format!(
                        "cannot {verb} '{dir_name}': unsaved running group '{}' uses it",
                        run.name
                    )));
                }
                continue;
            }
            if running_saved_names.contains(run.name.as_str()) {
                continue;
            }
            // Externally launched (or name-shadowed) running group whose core path Orbit `ls`
            // does not expose: fail closed so weights are never removed out from under a live model.
            return Err(CatalogError::Conflict(format!(
                "cannot {verb} '{dir_name}': running group '{}' is active with an unverified core path (stop it first)",
                run.name
            )));
        }
    }
    Ok(())
}

/// Detected modality & diffusion capabilities from a local core's `manifest.json` or diffusers
/// `model_index.json` metadata (HyperFlare `#952`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub(super) struct CoreModalityInfo {
    /// `"diffusion"`, `"omni"`, or `"text"`.
    pub modality: &'static str,
    /// Metadata file that provided this capability classification
    /// (`"manifest.json"`, `"rank0/manifest.json"`, or `"model_index.json"`).
    pub source: &'static str,
    pub zero_kv: bool,
    pub image_editing: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub resolutions: Vec<String>,
}

pub(super) fn read_small_json_file(path: &Path) -> Option<Value> {
    const MAX_JSON_BYTES: u64 = 2 * 1024 * 1024;
    let file = fs::File::open(path).ok()?;
    let meta = file.metadata().ok()?;
    if !meta.is_file() || meta.len() > MAX_JSON_BYTES {
        return None;
    }
    let mut raw = String::new();
    file.take(MAX_JSON_BYTES).read_to_string(&mut raw).ok()?;
    serde_json::from_str(&raw).ok()
}

pub(super) fn parse_manifest_capabilities(
    v: &Value,
    source: &'static str,
) -> Option<CoreModalityInfo> {
    let mut has_diffusion = false;
    let mut has_text = false;
    let mut explicit_zero_kv: Option<bool> = None;
    let mut image_editing = false;
    let mut resolutions: Vec<String> = Vec::new();

    if let Some(mod_str) = v
        .get("architecture")
        .and_then(|a| a.get("modality"))
        .and_then(Value::as_str)
        .or_else(|| v.get("modality").and_then(Value::as_str))
        && let Some((_, rhs)) = mod_str.split_once("->")
    {
        let parts: Vec<&str> = rhs.split('+').map(str::trim).collect();
        if parts.iter().any(|p| p.eq_ignore_ascii_case("image")) {
            has_diffusion = true;
        }
        if parts.iter().any(|p| p.eq_ignore_ascii_case("text")) {
            has_text = true;
        }
    }

    if let Some(graphs) = v.get("graphs") {
        let iter_graphs: Vec<&Value> = if let Some(arr) = graphs.as_array() {
            arr.iter().collect()
        } else if let Some(obj) = graphs.as_object() {
            obj.values().collect()
        } else {
            Vec::new()
        };
        for g in iter_graphs {
            if let Some(op) = g
                .get("operation")
                .or_else(|| g.get("kind"))
                .and_then(Value::as_str)
            {
                let up = op.to_ascii_uppercase();
                if matches!(
                    up.as_str(),
                    "DIFFUSION_ENCODE" | "DIFFUSION_DENOISE" | "DIFFUSION_DECODE"
                ) {
                    has_diffusion = true;
                } else if matches!(
                    up.as_str(),
                    "PREFILL"
                        | "TERMINAL_PREFILL"
                        | "SCORED_PREFILL"
                        | "DECODE"
                        | "SPECULATIVE"
                        | "MIXED"
                        | "RESUME"
                ) {
                    has_text = true;
                }
            }
            if let Some(outputs) = g
                .get("outputs")
                .or_else(|| g.get("output_bindings"))
                .and_then(Value::as_array)
            {
                for out in outputs {
                    if let Some(kind) = out.get("kind").and_then(Value::as_str) {
                        let up = kind.to_ascii_uppercase();
                        if matches!(
                            up.as_str(),
                            "IMAGE_RGB_U8" | "IMAGE_RGBA_U8" | "IMAGE_PREVIEW_RGB_U8"
                        ) {
                            has_diffusion = true;
                        } else if up == "TEXT_TOKENS" {
                            has_text = true;
                        }
                    }
                }
            }
        }
    }

    if let Some(flag) = v.get("zero_kv").and_then(Value::as_bool) {
        explicit_zero_kv = Some(flag);
    } else if let Some(count) = v
        .get("kv_cache")
        .and_then(|kv| kv.get("layers").or_else(|| kv.get("blocks")))
        .and_then(Value::as_u64)
    {
        explicit_zero_kv = Some(count == 0);
    }

    if v.get("image_editing").and_then(Value::as_bool) == Some(true)
        || v.get("capabilities")
            .and_then(|c| c.get("image_editing"))
            .and_then(Value::as_bool)
            == Some(true)
    {
        image_editing = true;
    }

    if let Some(arr) = v.get("resolutions").and_then(Value::as_array) {
        for item in arr {
            if let Some(s) = item.as_str().map(str::trim).filter(|s| !s.is_empty()) {
                let owned = s.to_owned();
                if !resolutions.contains(&owned) {
                    resolutions.push(owned);
                }
            }
        }
    }
    if let Some(arr) = v
        .get("image_outputs")
        .or_else(|| v.get("capabilities").and_then(|c| c.get("image_outputs")))
        .and_then(Value::as_array)
    {
        for item in arr {
            if let (Some(w), Some(h)) = (
                item.get("width").and_then(Value::as_u64),
                item.get("height").and_then(Value::as_u64),
            ) && w > 0
                && h > 0
            {
                let res = format!("{w}x{h}");
                if !resolutions.contains(&res) {
                    resolutions.push(res);
                }
            }
        }
    }

    if has_diffusion && has_text {
        Some(CoreModalityInfo {
            modality: "omni",
            source,
            zero_kv: explicit_zero_kv.unwrap_or(false),
            image_editing,
            resolutions,
        })
    } else if has_diffusion {
        Some(CoreModalityInfo {
            modality: "diffusion",
            source,
            zero_kv: explicit_zero_kv.unwrap_or(true),
            image_editing,
            resolutions,
        })
    } else if has_text {
        Some(CoreModalityInfo {
            modality: "text",
            source,
            zero_kv: explicit_zero_kv.unwrap_or(false),
            image_editing,
            resolutions: Vec::new(),
        })
    } else {
        None
    }
}

/// Inspect a local core directory for diffusion/omni capability metadata without reading weights.
pub fn inspect_core_manifest_capabilities(dir: &Path) -> Option<CoreModalityInfo> {
    for rel in ["manifest.json", "rank0/manifest.json"] {
        if let Some(val) = read_small_json_file(&dir.join(rel))
            && let Some(info) = parse_manifest_capabilities(&val, rel)
        {
            return Some(info);
        }
    }
    if let Some(val) = read_small_json_file(&dir.join("model_index.json"))
        && let Some(class_name) = val.get("_class_name").and_then(Value::as_str)
    {
        let lower = class_name.to_ascii_lowercase();
        let has_diffusers_layout = dir.join("scheduler").is_dir() || dir.join("vae").is_dir();
        let is_known_image_pipeline = [
            "diffusion",
            "flux",
            "zimage",
            "qwenimage",
            "cosmos",
            "sdxl",
            "sd3",
        ]
        .iter()
        .any(|kw| lower.contains(kw));
        if lower.contains("pipeline") && (has_diffusers_layout || is_known_image_pipeline) {
            return Some(CoreModalityInfo {
                modality: "diffusion",
                source: "model_index.json",
                zero_kv: true,
                image_editing: false,
                resolutions: Vec::new(),
            });
        }
    }
    None
}

/// Inspect a local FLARE core path for `publisher.json` and check whether its publisher/key is
/// already trusted in `~/.config/flare/trust.toml`.
///
/// Restricted strictly to canonical paths inside configured storage roots (`cores_dir`,
/// `models_dir`, or Flare's local core cache) so `read`-scope keys cannot probe arbitrary
/// filesystem locations.
pub async fn inspect_core_trust(app: &App, raw_core: &str) -> Result<Value, CatalogError> {
    let trimmed = raw_core.trim();
    if trimmed.is_empty() {
        return Err(CatalogError::BadRequest(
            "core query param is required".into(),
        ));
    }
    if trimmed.contains('\0') {
        return Err(CatalogError::BadRequest("invalid core path".into()));
    }
    // Strip optional `<node>:` prefix if present.
    let path_str = trimmed
        .split_once(':')
        .filter(|(_, p)| p.starts_with('/'))
        .map_or(trimmed, |(_, p)| p);
    let path = Path::new(path_str);
    if !path.is_absolute()
        || path
            .components()
            .any(|c| matches!(c, std::path::Component::ParentDir))
    {
        return Err(CatalogError::BadRequest(
            "core path must be an absolute path inside configured storage roots".into(),
        ));
    }
    let dir = if path_str.ends_with(".safetensors") {
        path.parent().unwrap_or(path)
    } else {
        path
    };
    let mut allowed_roots = Vec::new();
    for root in [
        app.config.catalog.effective_cores_dir(),
        app.config.catalog.models_dir.clone(),
        CatalogConfig::flare_core_cache_dir(),
    ] {
        if let Ok(canon) = tokio::fs::canonicalize(&root).await {
            allowed_roots.push(canon);
        }
    }
    let canon_dir = tokio::fs::canonicalize(dir).await.map_err(|_| {
        CatalogError::BadRequest(
            "core path must live inside configured cores_dir, models_dir, or Flare core cache"
                .into(),
        )
    })?;
    let canon_dir = if tokio::fs::metadata(&canon_dir)
        .await
        .is_ok_and(|m| m.is_file())
    {
        canon_dir.parent().unwrap_or(&canon_dir).to_path_buf()
    } else {
        canon_dir
    };
    if !allowed_roots.iter().any(|root| canon_dir.starts_with(root)) {
        return Err(CatalogError::BadRequest(
            "core path must live inside configured cores_dir, models_dir, or Flare core cache"
                .into(),
        ));
    }

    let pub_path = canon_dir.join("publisher.json");
    let pub_exists = tokio::fs::metadata(&pub_path).await.is_ok();
    let profile = if pub_exists {
        tokio::fs::read_to_string(&pub_path)
            .await
            .ok()
            .and_then(|raw| parse_publisher_json(&raw, "local"))
    } else {
        None
    };

    let trust_path =
        std::env::var_os("HOME").map(|h| PathBuf::from(h).join(".config/flare/trust.toml"));
    let trust_raw = match &trust_path {
        Some(p) => tokio::fs::read_to_string(p).await.unwrap_or_default(),
        None => String::new(),
    };
    let namespace = profile.as_ref().and_then(|p| p["namespace"].as_str());
    let fingerprint = profile.as_ref().and_then(|p| p["fingerprint"].as_str());
    // Fail closed when `publisher.json` is present on disk but fails to parse, rather than
    // implicitly treating malformed trust metadata as trusted.
    let (trusted, trust_warning) = match (pub_exists, &profile) {
        (false, _) => (true, None),
        (true, Some(_)) => (
            trust_toml_mentions(&trust_raw, namespace, fingerprint),
            None,
        ),
        (true, None) => (
            false,
            Some("publisher.json exists but could not be parsed; explicit trust approval required"),
        ),
    };

    let capabilities = tokio::task::spawn_blocking({
        let dir = canon_dir.clone();
        move || inspect_core_manifest_capabilities(&dir)
    })
    .await
    .ok()
    .flatten();

    let mut out = json!({
        "core": trimmed,
        "has_publisher_json": pub_exists,
        "publisher_keys_path": pub_exists.then(|| pub_path.display().to_string()),
        "publisher": profile.as_ref().and_then(|p| p["name"].clone().into()),
        "namespace": profile.as_ref().and_then(|p| p["namespace"].clone().into()),
        "fingerprint": profile.as_ref().and_then(|p| p["fingerprint"].clone().into()),
        "official_source": profile.as_ref().and_then(|p| p["official_source"].clone().into()),
        "license": profile.as_ref().and_then(|p| p["license"].clone().into()),
        "trusted": trusted,
        "needs_approval": pub_exists && !trusted,
    });
    if let Some(w) = trust_warning {
        out["warning"] = json!(w);
    }
    if let Some(caps) = capabilities {
        out["capabilities"] = json!(caps);
    }
    Ok(out)
}
