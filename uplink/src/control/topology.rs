use super::*;

// ---- Structured `flare orbit run` builder, dynamic node launch, and `flare orbit rm` -----------

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct CoreParameterSpec {
    pub name: String,
    pub value: f64,
}

#[derive(Clone, Debug, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct OrbitRunSpec {
    /// HF repo (`ORG/MODEL[@REV]`), absolute path (`/path/to/core`), or `NODE:/absolute/path`.
    pub core: String,
    /// Optional explicit ordered target nodes (e.g. `["spark-2", "spark-3"]`; first is rank 0).
    pub nodes: Vec<String>,
    /// Optional group name; required when `persistent = true`.
    pub name: Option<String>,
    /// When true, passes `--persistent` so `flare orbit run` itself saves the group into `orbit.toml`.
    pub persistent: bool,
    /// When true, passes `--dry-run` to preview placement without launching.
    pub dry_run: bool,
    /// When `core` is an absolute path under `topology.shared_models_mount` (e.g. NFS `/mnt/models`):
    /// - `false` (default): leave path unprefixed so Orbit stages the core into each node's fast
    ///   local NVMe cache (`~/.cache/flare/cores`) instead of streaming over NFS on every launch.
    /// - `true`: prefix `<rank0>:` so Orbit reads directly in place from the shared mount without
    ///   using local NVMe cache space.
    pub read_in_place: bool,
    /// Fabric transport override: `"auto"` (default, uses `[topology]`), `"direct"`, `"ring"`
    /// (`--roce-ring`), or `"chain"` (`--roce-chain`).
    pub roce_topology: Option<String>,
    /// Use host CPU proxy relaying instead of NIC hardware hairpin (`--roce-proxy`; requires `--roce-ring` or `--roce-chain`).
    pub roce_proxy: Option<bool>,
    pub host: Option<String>,
    pub port: Option<u16>,
    pub served_model_name: Option<String>,
    pub embedding_table_storage: Option<String>,
    pub embedding_table_cache_size: Option<String>,
    pub embedding_table_workers: Option<u32>,
    pub embedding_table_resident_scales: Option<bool>,
    pub mtp_draft_tokens: Option<u32>,
    pub mtp_adaptive_verification: Option<bool>,
    pub mtp_adaptive_verification_alpha: Option<f64>,
    pub lossless_kv_compression: Option<String>,
    pub memory_limit: Option<String>,
    /// Optional absolute directory for uploaded `/v1/audio/voices` reference audio
    /// (`--audio-voices-dir`).
    pub audio_voices_dir: Option<String>,
    /// Optional Helios idle sleep duration (`--sleep-on-idle`): `off` or a duration such as
    /// `30s`, `5m`, or `1h`.
    pub sleep_on_idle: Option<String>,
    /// Idle sleep level: `auto`, `1`, or `2` (`--sleep-on-idle-level`).
    pub sleep_on_idle_level: Option<String>,
    /// Wake a sleeping Helios server when an inference request arrives (`--wake-on-request`).
    pub wake_on_request: bool,
    /// Optional path to a local `publisher.json` bundle (`--publisher-keys`).
    pub publisher_keys: Option<String>,
    /// Explicit operator opt-in namespace for first-use third-party trust (`--dangerously-accept-publisher`).
    pub approve_publisher: Option<String>,
    /// Explicit operator opt-in SHA-256 key fingerprint (`--dangerously-approve-key`).
    pub approve_key_fingerprint: Option<String>,
    /// Optional runtime core parameter overrides (`--core-parameter NAME=VALUE`).
    #[serde(default)]
    pub core_parameters: Vec<CoreParameterSpec>,
    /// Optional browser origins allowed by Helios CORS/origin checks (`--allow-origin <origin>`).
    #[serde(default)]
    pub allow_origins: Vec<String>,
    /// Optional extra `flare orbit run` CLI flags (validated `--flag [value]` tokens; blocks
    /// shell metacharacters and security-sensitive overrides).
    #[serde(default)]
    pub extra_args: Vec<String>,
}

#[derive(Clone, Debug, Serialize)]
pub struct BuiltFlarePlan {
    pub args: Vec<String>,
    pub command: String,
    pub node: Option<String>,
    /// True when `--offline` was omitted to read remote HF core metadata over HTTP Range.
    #[serde(skip_serializing)]
    pub remote: bool,
}

#[derive(Clone, Debug, Serialize)]
pub struct BuiltOrbitRun {
    pub args: Vec<String>,
    pub command: String,
    pub persistent: bool,
    pub dry_run: bool,
    pub nodes: Vec<String>,
    pub roce_flag: Option<String>,
    pub transport: String,
    pub warnings: Vec<String>,
}

#[derive(Clone, Debug, Serialize, PartialEq, Eq)]
pub struct PlacementOption {
    pub nodes: Vec<String>,
    pub roce_flag: Option<String>,
    pub transport: String,
    pub port_suggestion: u16,
}

/// Choose the first free serving port starting at 7777 (avoiding any port currently in use).
pub fn suggest_serving_port(used_ports: &[u16]) -> u16 {
    (7777u16..=7899)
        .find(|p| !used_ports.contains(p))
        .unwrap_or(8000)
}

/// Ordered ring/chain node sequence from `[topology].nodes`, falling back to `cluster_nodes`.
pub fn ordered_topology_nodes(topology: &TopologyConfig, cluster_nodes: &[String]) -> Vec<String> {
    if !topology.nodes.is_empty() {
        topology.nodes.clone()
    } else {
        cluster_nodes.to_vec()
    }
}

/// Compute all physically valid free node placements of size `tp_size` for the configured
/// interconnect topology (`switched`, `ring`, or `chain`), along with the required RoCE flag.
pub fn compute_placements(
    topology: &TopologyConfig,
    cluster_nodes: &[String],
    busy_nodes: &[String],
    tp_size: usize,
    used_ports: &[u16],
) -> Vec<PlacementOption> {
    if tp_size == 0 {
        return Vec::new();
    }
    let ordered = ordered_topology_nodes(topology, cluster_nodes);
    let n = ordered.len();
    if n < tp_size {
        return Vec::new();
    }
    let is_free = |node: &str| !busy_nodes.iter().any(|b| b == node);
    let port_suggestion = suggest_serving_port(used_ports);
    let mut out = Vec::new();

    if tp_size == 1 {
        for node in &ordered {
            if is_free(node) {
                out.push(PlacementOption {
                    nodes: vec![node.clone()],
                    roce_flag: None,
                    transport: "local".into(),
                    port_suggestion,
                });
            }
        }
        return out;
    }

    match topology.kind {
        TopologyKind::Switched => {
            let free: Vec<String> = ordered
                .iter()
                .filter(|node| is_free(node))
                .cloned()
                .collect();
            if free.len() < tp_size {
                return out;
            }
            for start in 0..=free.len() - tp_size {
                out.push(PlacementOption {
                    nodes: free[start..start + tp_size].to_vec(),
                    roce_flag: None,
                    transport: "direct".into(),
                    port_suggestion,
                });
            }
        }
        TopologyKind::Ring => {
            if tp_size == n {
                if ordered.iter().all(|node| is_free(node)) {
                    out.push(PlacementOption {
                        nodes: ordered,
                        roce_flag: Some("--roce-ring".into()),
                        transport: "roce-ring".into(),
                        port_suggestion,
                    });
                }
            } else {
                // Any contiguous arc around the closed ring (including wrap-around `N-1 -> 0`).
                let (roce_flag, transport) = if tp_size == 2 {
                    (None, "direct")
                } else {
                    (Some("--roce-chain".into()), "roce-chain")
                };
                for start in 0..n {
                    let slice: Vec<String> = (0..tp_size)
                        .map(|offset| ordered[(start + offset) % n].clone())
                        .collect();
                    if slice.iter().all(|node| is_free(node)) {
                        out.push(PlacementOption {
                            nodes: slice,
                            roce_flag: roce_flag.clone(),
                            transport: transport.into(),
                            port_suggestion,
                        });
                    }
                }
            }
        }
        TopologyKind::Chain => {
            let (roce_flag, transport) = if tp_size == 2 {
                (None, "direct")
            } else {
                (Some("--roce-chain".into()), "roce-chain")
            };
            for start in 0..=n - tp_size {
                let slice = ordered[start..start + tp_size].to_vec();
                if slice.iter().all(|node| is_free(node)) {
                    out.push(PlacementOption {
                        nodes: slice,
                        roce_flag: roce_flag.clone(),
                        transport: transport.into(),
                        port_suggestion,
                    });
                }
            }
        }
    }
    out
}

/// Check whether `selected` forms a contiguous arc (clockwise or counter-clockwise) in `ring`
/// (with wrap-around when `closed == true`).
fn is_contiguous_in_order(order: &[String], selected: &[String], closed: bool) -> bool {
    let n = order.len();
    let k = selected.len();
    if k <= 1 {
        return true;
    }
    if n < k {
        return false;
    }
    let Some(positions): Option<Vec<usize>> = selected
        .iter()
        .map(|s| order.iter().position(|o| o == s))
        .collect()
    else {
        return false;
    };
    // Ensure all selected nodes are unique.
    let mut uniq = positions.clone();
    uniq.sort_unstable();
    uniq.dedup();
    if uniq.len() != k {
        return false;
    }
    let step_matches = |dir: isize| -> bool {
        positions.windows(2).all(|w| {
            let a = w[0] as isize;
            let b = w[1] as isize;
            if closed {
                (a + dir).rem_euclid(n as isize) == b
            } else {
                a + dir == b
            }
        })
    };
    step_matches(1) || step_matches(-1)
}

/// Validate `nodes` and `roce_topology` against `[topology]`, returning
/// `(optional_cli_flag, transport_label, warnings)`.
pub(crate) fn resolve_roce_transport(
    topology: &TopologyConfig,
    nodes: &[String],
    requested: Option<&str>,
) -> Result<(Option<&'static str>, &'static str, Vec<String>), String> {
    let mode = requested
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("auto");
    if !matches!(mode, "auto" | "direct" | "ring" | "chain") {
        return Err(format!(
            "invalid roce_topology '{mode}' (expected 'auto', 'direct', 'ring', or 'chain')"
        ));
    }

    let k = nodes.len();
    let mut warnings = Vec::new();
    if k <= 1 {
        return Ok((None, "local", warnings));
    }

    let has_order = !topology.nodes.is_empty();
    let n = topology.nodes.len();

    if has_order && matches!(topology.kind, TopologyKind::Ring | TopologyKind::Chain) {
        let closed = topology.kind == TopologyKind::Ring;
        if !is_contiguous_in_order(&topology.nodes, nodes, closed) {
            let valid = compute_placements(topology, &topology.nodes, &[], k, &[]);
            let examples: Vec<String> = valid.iter().take(4).map(|p| p.nodes.join(",")).collect();
            let hint = if examples.is_empty() {
                String::new()
            } else {
                format!("; valid adjacent placements: {}", examples.join(" | "))
            };
            if mode == "auto" || mode == "ring" || mode == "chain" {
                return Err(format!(
                    "nodes [{}] are not contiguous on the {} topology [{}]{hint}",
                    nodes.join(", "),
                    topology.kind.as_str(),
                    topology.nodes.join(", ")
                ));
            }
            warnings.push(format!(
                "Selected nodes [{}] are non-adjacent in {} topology; direct override requested.",
                nodes.join(", "),
                topology.kind.as_str()
            ));
        }
    }

    match mode {
        "direct" => Ok((None, "direct", warnings)),
        "ring" => {
            if topology.kind == TopologyKind::Ring && has_order && k > 2 && k < n {
                return Err(format!(
                    "cannot use --roce-ring for {k} nodes of a {n}-node ring (the two ends have no direct cable); use roce_topology='chain' (--roce-chain)"
                ));
            }
            if topology.kind == TopologyKind::Chain && k > 2 {
                return Err(
                    "cannot use --roce-ring on an open chain topology; use roce_topology='chain' (--roce-chain)"
                        .into(),
                );
            }
            Ok((Some("--roce-ring"), "roce-ring", warnings))
        }
        "chain" => Ok((Some("--roce-chain"), "roce-chain", warnings)),
        _ => {
            // "auto": pick the exact transport for this slice size & topology.
            match topology.kind {
                TopologyKind::Switched => Ok((None, "direct", warnings)),
                TopologyKind::Ring => {
                    if k == 2 {
                        Ok((None, "direct", warnings))
                    } else if has_order && k == n {
                        Ok((Some("--roce-ring"), "roce-ring", warnings))
                    } else if has_order && k < n {
                        Ok((Some("--roce-chain"), "roce-chain", warnings))
                    } else {
                        Ok((Some("--roce-ring"), "roce-ring", warnings))
                    }
                }
                TopologyKind::Chain => {
                    if k == 2 {
                        Ok((None, "direct", warnings))
                    } else {
                        Ok((Some("--roce-chain"), "roce-chain", warnings))
                    }
                }
            }
        }
    }
}

pub(crate) fn is_safe_token(s: &str, allow_slash_colon_at: bool) -> bool {
    !s.is_empty()
        && s.len() <= 256
        && !s.starts_with('-')
        && !s.contains("..")
        && s.bytes().all(|b| {
            b.is_ascii_alphanumeric()
                || b"-_.".contains(&b)
                || (allow_slash_colon_at && b"/:@".contains(&b))
        })
}

fn is_safe_size_spec(s: &str) -> bool {
    let trimmed = s.trim();
    let rest = trimmed.strip_prefix('-').unwrap_or(trimmed);
    !rest.is_empty()
        && rest.len() <= 32
        && rest.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'.')
}

fn is_safe_sleep_duration(raw: &str) -> bool {
    let trimmed = raw.trim();
    if trimmed.eq_ignore_ascii_case("off") {
        return true;
    }
    let (digits, unit_secs) = match trimmed.as_bytes().last().copied() {
        Some(b's' | b'S') => (&trimmed[..trimmed.len() - 1], 1u64),
        Some(b'm' | b'M') => (&trimmed[..trimmed.len() - 1], 60u64),
        Some(b'h' | b'H') => (&trimmed[..trimmed.len() - 1], 3600u64),
        Some(_) => (trimmed, 1u64),
        None => return false,
    };
    if digits.is_empty() || digits.len() > 9 || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return false;
    }
    digits
        .parse::<u64>()
        .ok()
        .and_then(|value| value.checked_mul(unit_secs))
        .is_some_and(|seconds| seconds > 0)
}

fn is_valid_core_parameter_name(name: &str) -> bool {
    let bytes = name.as_bytes();
    !bytes.is_empty()
        && bytes.len() <= 64
        && (bytes[0].is_ascii_alphanumeric() || bytes[0] == b'_')
        && bytes[1..]
            .iter()
            .all(|&b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'.' | b'-'))
}

fn validate_and_append_core_parameters(
    params: &[CoreParameterSpec],
    args: &mut Vec<String>,
) -> Result<(), String> {
    if params.len() > 64 {
        return Err("too many core_parameters (max 64 entries)".into());
    }
    let mut deduped = std::collections::BTreeMap::<String, f32>::new();
    for param in params {
        let name = param.name.trim();
        if !is_valid_core_parameter_name(name) {
            return Err(format!(
                "invalid core_parameter name '{name}' (expected 1..=64 ASCII chars matching [A-Za-z0-9_][A-Za-z0-9_.-]*)"
            ));
        }
        if !param.value.is_finite() {
            return Err(format!(
                "invalid core_parameter '{name}' value (must be finite)"
            ));
        }
        let mut narrowed = param.value as f32;
        if !narrowed.is_finite() {
            return Err(format!(
                "core_parameter '{name}' value overflows finite f32 range"
            ));
        }
        if narrowed == 0.0 {
            narrowed = 0.0;
        }
        deduped.insert(name.to_owned(), narrowed);
    }
    for (name, val) in deduped {
        args.push("--core-parameter".into());
        args.push(format!("{name}={val}"));
    }
    Ok(())
}

fn is_valid_hostname(host: &str) -> bool {
    if host.is_empty() || host.len() > 253 {
        return false;
    }
    for label in host.split('.') {
        if label.is_empty() || label.len() > 63 {
            return false;
        }
        let bytes = label.as_bytes();
        if bytes[0] == b'-' || bytes[bytes.len() - 1] == b'-' {
            return false;
        }
        if !bytes
            .iter()
            .all(|b| b.is_ascii_alphanumeric() || *b == b'-')
        {
            return false;
        }
    }
    true
}

fn validate_and_canonicalize_origin(raw: &str) -> Result<String, String> {
    let trimmed = raw.trim();
    if trimmed.is_empty()
        || trimmed.eq_ignore_ascii_case("null")
        || trimmed.len() > 256
        || raw
            .chars()
            .any(|c| c.is_control() || (c.is_whitespace() && !matches!(c, ' ' | '\t')))
        || trimmed.chars().any(char::is_whitespace)
    {
        return Err(format!("invalid allow_origin '{raw}'"));
    }
    let Some((scheme, authority)) = trimmed.split_once("://") else {
        return Err(format!(
            "invalid allow_origin '{trimmed}' (expected http://host[:port] or https://host[:port])"
        ));
    };
    let scheme_lower = scheme.to_ascii_lowercase();
    if !matches!(scheme_lower.as_str(), "http" | "https") {
        return Err(format!(
            "invalid allow_origin '{trimmed}' (scheme must be http or https)"
        ));
    }
    if authority.is_empty()
        || authority
            .bytes()
            .any(|b| matches!(b, b'/' | b'?' | b'#' | b'@' | b'*' | b'\\'))
    {
        return Err(format!(
            "invalid allow_origin '{trimmed}' (must not include path, query, fragment, userinfo, or wildcards)"
        ));
    }

    let (host_canonical, port_opt) = if let Some(after_open) = authority.strip_prefix('[') {
        let Some((ipv6_raw, rest)) = after_open.split_once(']') else {
            return Err(format!(
                "invalid allow_origin '{trimmed}' (unclosed IPv6 bracket)"
            ));
        };
        if ipv6_raw.parse::<std::net::Ipv6Addr>().is_err() {
            return Err(format!(
                "invalid allow_origin '{trimmed}' (invalid bracketed IPv6 host)"
            ));
        }
        let port = if rest.is_empty() {
            None
        } else if let Some(p) = rest.strip_prefix(':') {
            Some(p)
        } else {
            return Err(format!("invalid allow_origin '{trimmed}'"));
        };
        (format!("[{}]", ipv6_raw.to_ascii_lowercase()), port)
    } else {
        if authority.contains('[') || authority.contains(']') {
            return Err(format!("invalid allow_origin '{trimmed}'"));
        }
        let (host, port) = match authority.split_once(':') {
            Some((h, p)) => (h, Some(p)),
            None => (authority, None),
        };
        let host_ok = host.parse::<std::net::Ipv4Addr>().is_ok() || is_valid_hostname(host);
        if !host_ok {
            return Err(format!(
                "invalid allow_origin '{trimmed}' (invalid hostname or IPv4 address)"
            ));
        }
        (host.to_ascii_lowercase(), port)
    };

    let port_suffix = if let Some(port_raw) = port_opt {
        if port_raw.is_empty() || !port_raw.bytes().all(|b| b.is_ascii_digit()) {
            return Err(format!("invalid port in allow_origin '{trimmed}'"));
        }
        let port: u16 = port_raw
            .parse()
            .map_err(|_| format!("invalid port in allow_origin '{trimmed}'"))?;
        if port == 0 {
            return Err(format!(
                "port must be 1..=65535 in allow_origin '{trimmed}'"
            ));
        }
        format!(":{port}")
    } else {
        String::new()
    };

    Ok(format!("{scheme_lower}://{host_canonical}{port_suffix}"))
}

fn validate_and_append_allow_origins(
    origins: &[String],
    args: &mut Vec<String>,
) -> Result<(), String> {
    if origins.len() > 16 {
        return Err("too many allow_origins (max 16 entries)".into());
    }
    let mut seen = std::collections::BTreeSet::<String>::new();
    for raw in origins {
        let canonical = validate_and_canonicalize_origin(raw)?;
        if !seen.insert(canonical.clone()) {
            return Err(format!("duplicate allow_origin '{canonical}'"));
        }
        args.push("--allow-origin".into());
        args.push(canonical);
    }
    Ok(())
}

fn validate_plan_gpus(raw: &str) -> Result<String, String> {
    let trimmed = raw.trim();
    if trimmed.is_empty()
        || trimmed.len() > 32
        || !trimmed
            .bytes()
            .all(|b| b.is_ascii_digit() || b == b',' || b == b'-')
        || trimmed.starts_with(',')
        || trimmed.ends_with(',')
        || trimmed.starts_with('-')
        || trimmed.ends_with('-')
    {
        return Err(format!(
            "invalid gpus '{trimmed}' (expected GPU indices such as 0 or 0,1)"
        ));
    }
    Ok(trimmed.to_owned())
}

fn validate_and_append_placement_policy_flags(
    spec: &OrbitRunSpec,
    args: &mut Vec<String>,
) -> Result<(), String> {
    if let Some(storage) = spec.embedding_table_storage.as_deref() {
        if !matches!(storage, "disk" | "ram") {
            return Err(format!(
                "invalid embedding_table_storage '{storage}' (expected 'disk' or 'ram')"
            ));
        }
        args.push("--embedding-table-storage".into());
        args.push(storage.to_owned());
    }
    if let Some(sz) = spec
        .embedding_table_cache_size
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        if sz.starts_with('-') || !is_safe_size_spec(sz) {
            return Err(format!("invalid embedding_table_cache_size '{sz}'"));
        }
        args.push("--embedding-table-cache-size".into());
        args.push(sz.to_owned());
    }
    if let Some(w) = spec.embedding_table_workers {
        if !matches!(w, 1 | 2 | 4 | 8) {
            return Err(format!(
                "embedding_table_workers must be 1, 2, 4, or 8 (got {w})"
            ));
        }
        args.push("--embedding-table-workers".into());
        args.push(w.to_string());
    }
    match spec.embedding_table_resident_scales {
        Some(true) => args.push("--embedding-table-resident-scales".into()),
        Some(false) => args.push("--no-embedding-table-resident-scales".into()),
        None => {}
    }
    if let Some(n) = spec.mtp_draft_tokens {
        if n > 16 {
            return Err(format!("mtp_draft_tokens must be 0..=16 (got {n})"));
        }
        args.push("--mtp-draft-tokens".into());
        args.push(n.to_string());
    }
    match spec.mtp_adaptive_verification {
        Some(true) => args.push("--mtp-adaptive-verification".into()),
        Some(false) => args.push("--no-mtp-adaptive-verification".into()),
        None => {}
    }
    if let Some(alpha) = spec.mtp_adaptive_verification_alpha {
        if !alpha.is_finite() || alpha <= 0.0 || alpha > 10.0 {
            return Err("mtp_adaptive_verification_alpha must be between 0 and 10".into());
        }
        args.push("--mtp-adaptive-verification-alpha".into());
        args.push(format!("{alpha}"));
    }
    if let Some(codec) = spec.lossless_kv_compression.as_deref() {
        if !matches!(codec, "off" | "cpu" | "gpu") {
            return Err(format!(
                "invalid lossless_kv_compression '{codec}' (expected 'off', 'cpu', or 'gpu')"
            ));
        }
        args.push("--lossless-kv-compression".into());
        args.push(codec.to_owned());
    }
    if let Some(limit) = spec
        .memory_limit
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        if !is_safe_size_spec(limit) {
            return Err(format!("invalid memory_limit '{limit}'"));
        }
        args.push(format!("--memory-limit={limit}"));
    }
    if let Some(duration) = spec
        .sleep_on_idle
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        if !is_safe_sleep_duration(duration) {
            return Err(format!(
                "invalid sleep_on_idle '{duration}' (expected off or a positive duration such as 30s, 5m, or 1h)"
            ));
        }
        args.push("--sleep-on-idle".into());
        args.push(duration.to_owned());
    }
    if let Some(level) = spec
        .sleep_on_idle_level
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        let level = level.to_ascii_lowercase();
        if !matches!(level.as_str(), "auto" | "1" | "2") {
            return Err(format!(
                "invalid sleep_on_idle_level '{level}' (expected auto, 1, or 2)"
            ));
        }
        args.push("--sleep-on-idle-level".into());
        args.push(level);
    }
    if spec.wake_on_request {
        args.push("--wake-on-request".into());
    }
    validate_and_append_core_parameters(&spec.core_parameters, args)?;
    Ok(())
}

/// Build allowlisted single-host `flare plan <CORE> [--offline] --json ...` arguments from an
/// [`OrbitRunSpec`], filtering out all launch-only, peer, and trust flags.
///
/// Omits `--offline` only when `allow_remote` is `true` and the normalized core reference is a
/// non-local repository identifier (not a `/` filesystem path).
pub fn build_flare_plan_args(
    spec: &OrbitRunSpec,
    node_override: Option<&str>,
    gpus: Option<&str>,
    allow_remote: bool,
) -> Result<BuiltFlarePlan, String> {
    let raw_core = spec.core.trim();
    if !is_safe_token(raw_core, true) {
        return Err(format!("invalid core reference '{raw_core}'"));
    }

    let mut clean_nodes = Vec::with_capacity(spec.nodes.len());
    for n in &spec.nodes {
        let t = n.trim();
        if t.is_empty() {
            continue;
        }
        if !is_safe_token(t, false) {
            return Err(format!("invalid node name '{t}'"));
        }
        clean_nodes.push(t.to_owned());
    }
    if clean_nodes.len() > 1 {
        return Err(
            "flare plan previews single-host deployments only; use Dry Run for multi-host Orbit placement"
                .into(),
        );
    }

    let override_node = node_override
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|s| {
            if !is_safe_token(s, false) {
                return Err(format!("invalid node name '{s}'"));
            }
            Ok(s.to_owned())
        })
        .transpose()?;

    let target_node = match (clean_nodes.into_iter().next(), override_node) {
        (Some(a), Some(b)) if !a.eq_ignore_ascii_case(&b) => {
            return Err(format!(
                "conflicting target nodes: node='{b}' and nodes=['{a}']"
            ));
        }
        (Some(a), _) => Some(a),
        (None, Some(b)) => Some(b),
        (None, None) => None,
    };

    // Strip any `<node>:` prefix if present (single-host `flare plan` expects a local path or repo).
    // Reject `//` immediately after `:` so URL schemes like `file:///...` or `https://...` are
    // never misread as `<node>:`. Local filesystem resolution (e.g. resolving a bare directory to
    // `model.safetensors`) is performed asynchronously by the API handler only after containment
    // validation and only when targeting the local controller.
    let mut core = raw_core.to_owned();
    if let Some((prefix, rest)) = raw_core.split_once(':')
        && rest.starts_with('/')
        && !rest.starts_with("//")
        && is_safe_token(prefix, false)
    {
        core = rest.to_owned();
    }

    let remote = allow_remote && crate::catalog::is_valid_hf_core_ref(&core);
    let mut args = vec!["plan".to_owned(), core];
    if !remote {
        args.push("--offline".to_owned());
    }
    if let Some(raw_gpus) = gpus.map(str::trim).filter(|s| !s.is_empty()) {
        let valid_gpus = validate_plan_gpus(raw_gpus)?;
        args.push("--gpus".to_owned());
        args.push(valid_gpus);
    }
    validate_and_append_placement_policy_flags(spec, &mut args)?;
    args.push("--json".to_owned());

    let command = format!("flare {}", crate::util::shell_join(&args));
    Ok(BuiltFlarePlan {
        args,
        command,
        node: target_node,
        remote,
    })
}

/// Validate an [`OrbitRunSpec`] and assemble the exact allowlisted `flare orbit run` arguments,
/// applying `[topology]` RoCE transport rules and shared-mount `<rank0>:` prefixing.
pub fn build_orbit_run(
    spec: &OrbitRunSpec,
    default_cluster: Option<&str>,
    topology: &TopologyConfig,
) -> Result<BuiltOrbitRun, String> {
    let raw_core = spec.core.trim();
    if !is_safe_token(raw_core, true) {
        return Err(format!("invalid core reference '{raw_core}'"));
    }
    if spec.persistent && spec.name.as_deref().map(str::trim).unwrap_or("").is_empty() {
        return Err("name is required when persistent=true".into());
    }

    let mut clean_nodes = Vec::with_capacity(spec.nodes.len());
    for n in &spec.nodes {
        let t = n.trim();
        if !is_safe_token(t, false) {
            return Err(format!("invalid node name '{t}'"));
        }
        clean_nodes.push(t.to_owned());
    }

    let (roce_flag, transport, mut warnings) =
        resolve_roce_transport(topology, &clean_nodes, spec.roce_topology.as_deref())?;

    // If `raw_core` is an absolute path inside `topology.shared_models_mount` (e.g. NFS `/mnt/models/...`)
    // and we know the rank-zero node:
    // - By default (`read_in_place == false`), keep it unprefixed so Orbit stages the core once
    //   into local NVMe cache (`~/.cache/flare/cores`) rather than streaming over NFS on every start.
    // - When `read_in_place == true`, prefix `<rank0>:` so Orbit reads directly in place from NFS.
    // Defense-in-depth: if a local core path points at a bare directory containing
    // `model.safetensors`, resolve it to the file path expected by `flare orbit run`.
    let mut core = raw_core.to_owned();
    if raw_core.starts_with('/')
        && !raw_core.contains(':')
        && let Ok(meta) = std::fs::metadata(raw_core)
        && meta.is_dir()
    {
        let candidate = std::path::Path::new(raw_core).join("model.safetensors");
        if candidate.is_file() {
            core = candidate.to_string_lossy().into_owned();
            warnings.push(format!(
                "resolved local core directory {raw_core} to {}",
                core
            ));
        }
    }
    if let (Some(mount), Some(rank0)) = (&topology.shared_models_mount, clean_nodes.first())
        && !core.contains(':')
        && core.starts_with('/')
    {
        let mount_str = mount.to_string_lossy();
        let mount_prefix = mount_str.trim_end_matches('/');
        if !mount_prefix.is_empty()
            && (core == mount_prefix
                || core
                    .strip_prefix(mount_prefix)
                    .is_some_and(|rest| rest.starts_with('/')))
        {
            if spec.read_in_place {
                core = format!("{rank0}:{core}");
                warnings.push(format!(
                    "read_in_place=true: {rank0} will read directly from {mount_prefix} (no local NVMe caching); pre-stage with POST /api/cores/push for full NVMe/Engram speed"
                ));
            } else {
                warnings.push(format!(
                    "core resides in cold storage ({mount_prefix}); Orbit will stage it to local NVMe on launch (pre-stage with POST /api/cores/push, or set read_in_place=true to stream directly from {rank0}:)"
                ));
            }
        }
    }

    let mut args = vec![core];

    if !clean_nodes.is_empty() {
        args.push("--nodes".into());
        args.push(clean_nodes.join(","));
    } else if let Some(cluster) = default_cluster {
        args.push("--cluster".into());
        args.push(cluster.to_owned());
    }

    if let Some(flag) = roce_flag {
        args.push(flag.into());
        if spec.roce_proxy == Some(true) {
            args.push("--roce-proxy".into());
        }
    } else if spec.roce_proxy == Some(true) {
        return Err("roce_proxy requires --roce-ring or --roce-chain transport".into());
    }

    if let Some(name) = spec
        .name
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        if !is_safe_token(name, false) {
            return Err(format!("invalid group name '{name}'"));
        }
        args.push("--name".into());
        args.push(name.to_owned());
    }
    if spec.persistent {
        args.push("--persistent".into());
    } else {
        warnings.push(
            "Ephemeral launch: will not be saved to orbit.toml (toggle persistent=true to save)."
                .into(),
        );
    }
    if spec.dry_run {
        args.push("--dry-run".into());
    } else {
        args.push("--detach".into());
    }

    if let Some(host) = spec
        .host
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        if !is_safe_token(host, true) {
            return Err(format!("invalid host '{host}'"));
        }
        args.push("--host".into());
        args.push(host.to_owned());
    }
    if let Some(port) = spec.port {
        if port == 0 {
            return Err("port must be 1..=65535".into());
        }
        args.push("--port".into());
        args.push(port.to_string());
    }
    if let Some(model) = spec
        .served_model_name
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        if !is_safe_token(model, true) {
            return Err(format!("invalid served_model_name '{model}'"));
        }
        args.push("--served-model-name".into());
        args.push(model.to_owned());
    }
    if let Some(storage) = spec.embedding_table_storage.as_deref() {
        if !matches!(storage, "disk" | "ram") {
            return Err(format!(
                "invalid embedding_table_storage '{storage}' (expected 'disk' or 'ram')"
            ));
        }
        args.push("--embedding-table-storage".into());
        args.push(storage.to_owned());
    }
    if let Some(sz) = spec
        .embedding_table_cache_size
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        if sz.starts_with('-') || !is_safe_size_spec(sz) {
            return Err(format!("invalid embedding_table_cache_size '{sz}'"));
        }
        args.push("--embedding-table-cache-size".into());
        args.push(sz.to_owned());
    }
    if let Some(w) = spec.embedding_table_workers {
        if !matches!(w, 1 | 2 | 4 | 8) {
            return Err(format!(
                "embedding_table_workers must be 1, 2, 4, or 8 (got {w})"
            ));
        }
        args.push("--embedding-table-workers".into());
        args.push(w.to_string());
    }
    match spec.embedding_table_resident_scales {
        Some(true) => args.push("--embedding-table-resident-scales".into()),
        Some(false) => args.push("--no-embedding-table-resident-scales".into()),
        None => {}
    }
    if let Some(n) = spec.mtp_draft_tokens {
        if n > 16 {
            return Err(format!("mtp_draft_tokens must be 0..=16 (got {n})"));
        }
        args.push("--mtp-draft-tokens".into());
        args.push(n.to_string());
    }
    match spec.mtp_adaptive_verification {
        Some(true) => args.push("--mtp-adaptive-verification".into()),
        Some(false) => args.push("--no-mtp-adaptive-verification".into()),
        None => {}
    }
    if let Some(alpha) = spec.mtp_adaptive_verification_alpha {
        if !alpha.is_finite() || alpha <= 0.0 || alpha > 10.0 {
            return Err("mtp_adaptive_verification_alpha must be between 0 and 10".into());
        }
        args.push("--mtp-adaptive-verification-alpha".into());
        args.push(format!("{alpha}"));
    }
    if let Some(codec) = spec.lossless_kv_compression.as_deref() {
        if !matches!(codec, "off" | "cpu" | "gpu") {
            return Err(format!(
                "invalid lossless_kv_compression '{codec}' (expected 'off', 'cpu', or 'gpu')"
            ));
        }
        args.push("--lossless-kv-compression".into());
        args.push(codec.to_owned());
    }
    if let Some(limit) = spec
        .memory_limit
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        if !is_safe_size_spec(limit) {
            return Err(format!("invalid memory_limit '{limit}'"));
        }
        args.push(format!("--memory-limit={limit}"));
    }
    if let Some(dir) = spec
        .audio_voices_dir
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        if !dir.starts_with('/') || !is_safe_token(dir, true) {
            return Err(format!(
                "invalid audio_voices_dir '{dir}' (must be an absolute path without '..')"
            ));
        }
        args.push("--audio-voices-dir".into());
        args.push(dir.to_owned());
    }
    if let Some(duration) = spec
        .sleep_on_idle
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        if !is_safe_sleep_duration(duration) {
            return Err(format!(
                "invalid sleep_on_idle '{duration}' (expected off or a positive duration such as 30s, 5m, or 1h)"
            ));
        }
        args.push("--sleep-on-idle".into());
        args.push(duration.to_owned());
    }
    if let Some(level) = spec
        .sleep_on_idle_level
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        let level = level.to_ascii_lowercase();
        if !matches!(level.as_str(), "auto" | "1" | "2") {
            return Err(format!(
                "invalid sleep_on_idle_level '{level}' (expected auto, 1, or 2)"
            ));
        }
        args.push("--sleep-on-idle-level".into());
        args.push(level);
    }
    if spec.wake_on_request {
        args.push("--wake-on-request".into());
    }

    if let Some(pk) = spec
        .publisher_keys
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        if !pk.starts_with('/') || !is_safe_token(pk, true) || pk.contains("..") {
            return Err(format!(
                "invalid publisher_keys path '{pk}' (must be an absolute path without '..')"
            ));
        }
        args.push("--publisher-keys".into());
        args.push(pk.to_owned());
    }
    if let Some(pub_ns) = spec
        .approve_publisher
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        if !is_safe_token(pub_ns, false) {
            return Err(format!("invalid approve_publisher namespace '{pub_ns}'"));
        }
        args.push("--dangerously-accept-publisher".into());
        args.push(pub_ns.to_owned());
    }
    if let Some(fp) = spec
        .approve_key_fingerprint
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        let clean = fp.strip_prefix("sha256:").unwrap_or(fp);
        let valid_fp = !clean.is_empty()
            && clean.len() <= 128
            && clean
                .bytes()
                .all(|b| b.is_ascii_hexdigit() || b == b':' || b == b'-');
        if !valid_fp {
            return Err(format!("invalid approve_key_fingerprint '{fp}'"));
        }
        args.push("--dangerously-approve-key".into());
        args.push(fp.to_owned());
    }

    validate_and_append_core_parameters(&spec.core_parameters, &mut args)?;
    validate_and_append_allow_origins(&spec.allow_origins, &mut args)?;
    validate_and_append_extra_args(&spec.extra_args, &mut args)?;

    let command = format!("flare orbit run {}", args.join(" "));
    Ok(BuiltOrbitRun {
        args,
        command,
        persistent: spec.persistent,
        dry_run: spec.dry_run,
        nodes: clean_nodes,
        roce_flag: roce_flag.map(str::to_owned),
        transport: transport.to_owned(),
        warnings,
    })
}

fn validate_and_append_extra_args(extra: &[String], args: &mut Vec<String>) -> Result<(), String> {
    if extra.len() > 64 {
        return Err("too many extra_args (max 64 tokens)".into());
    }
    const BLOCKED_FLAGS: &[&str] = &[
        "--nodes",
        "--cluster",
        "--name",
        "--persistent",
        "--detach",
        "--dry-run",
        "--publisher-keys",
        "--dangerously-accept-publisher",
        "--dangerously-approve-key",
        "--core-parameter",
        "--allow-origin",
        "--orbit-file",
        "--key-file",
        "--config",
        "--help",
        "--version",
    ];
    let mut expect_value_allowed = false;
    for raw in extra {
        let tok = raw.trim();
        if tok.is_empty() {
            continue;
        }
        if let Some(rest) = tok.strip_prefix("--") {
            let (flag_name, inline_val) = match rest.split_once('=') {
                Some((k, v)) => (k, Some(v)),
                None => (rest, None),
            };
            if flag_name.is_empty()
                || flag_name.len() > 64
                || !flag_name
                    .bytes()
                    .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
            {
                return Err(format!("invalid custom flag '{tok}'"));
            }
            let full_flag = format!("--{flag_name}");
            if BLOCKED_FLAGS.contains(&full_flag.as_str())
                || full_flag.starts_with("--dangerously-")
            {
                return Err(format!(
                    "flag '{full_flag}' cannot be passed via extra_args (use its dedicated field)"
                ));
            }
            if let Some(val) = inline_val {
                if val.is_empty() || !is_safe_token(val, true) {
                    return Err(format!("invalid value in custom flag '{tok}'"));
                }
                expect_value_allowed = false;
            } else {
                expect_value_allowed = true;
            }
            args.push(tok.to_owned());
        } else {
            if !expect_value_allowed {
                return Err(format!(
                    "unexpected positional token '{tok}' in extra_args (custom args must start with --flag)"
                ));
            }
            if !is_safe_token(tok, true) {
                return Err(format!("invalid custom flag value '{tok}'"));
            }
            args.push(tok.to_owned());
            expect_value_allowed = false;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn build_orbit_run_resolves_bare_local_core_directory_to_model_safetensors() {
        let root = std::env::temp_dir().join(format!(
            "chaldea-topology-dir-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = std::fs::remove_dir_all(&root);
        let core_dir = root.join("local-core");
        std::fs::create_dir_all(&core_dir).unwrap();
        std::fs::write(core_dir.join("model.safetensors"), b"weights").unwrap();

        let topology = TopologyConfig::default();
        let spec = OrbitRunSpec {
            core: core_dir.display().to_string(),
            nodes: vec!["spark-0".into()],
            dry_run: true,
            ..OrbitRunSpec::default()
        };
        let built = build_orbit_run(&spec, None, &topology).unwrap();
        assert_eq!(
            built.args[0],
            core_dir.join("model.safetensors").display().to_string()
        );
        // An ordinary file path is kept as-is.
        let file_spec = OrbitRunSpec {
            core: core_dir.join("model.safetensors").display().to_string(),
            nodes: vec!["spark-0".into()],
            dry_run: true,
            ..OrbitRunSpec::default()
        };
        let built_file = build_orbit_run(&file_spec, None, &topology).unwrap();
        assert_eq!(built_file.args[0], file_spec.core);
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn extra_args_rejects_orbit_config_and_info_flags() {
        for flag in [
            "--orbit-file=/tmp/other.toml",
            "--key-file=/tmp/other.key",
            "--config=/tmp/other.toml",
            "--help",
            "--version",
        ] {
            let mut out = Vec::new();
            assert!(
                validate_and_append_extra_args(&[flag.to_owned()], &mut out).is_err(),
                "expected '{flag}' to be rejected"
            );
        }
        let mut ok_out = Vec::new();
        assert!(
            validate_and_append_extra_args(&["--max-concurrency".into(), "16".into()], &mut ok_out)
                .is_ok()
        );
    }
}
