//! Whitelisted, validated runtime settings for `uplink.toml`.
//!
//! The settings API edits only the keys listed here, validates each value against its field
//! schema, writes the whole file atomically with mode `0600`, and never returns secrets. Runtime
//! components continue using the configuration loaded at startup; changes take effect after an
//! Uplink restart.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::path::Path;

use serde::Deserialize;
use serde_json::{Value, json};

use crate::config::{CURRENT_SCHEMA_VERSION, Config, GatewayHookKind};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SettingsErrorKind {
    BadRequest,
    Internal,
}

#[derive(Debug)]
pub struct SettingsError {
    pub kind: SettingsErrorKind,
    pub message: String,
}

impl SettingsError {
    fn bad(message: impl Into<String>) -> Self {
        Self {
            kind: SettingsErrorKind::BadRequest,
            message: message.into(),
        }
    }

    fn internal(message: impl Into<String>) -> Self {
        Self {
            kind: SettingsErrorKind::Internal,
            message: message.into(),
        }
    }
}

impl fmt::Display for SettingsError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.message)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StringFormat {
    Any,
    HhMm,
    UpsName,
    NtfyTopicUrl,
    BearerToken,
    AbsolutePath,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SettingsKind {
    Bool,
    Int { min: i64, max: i64 },
    String { format: StringFormat },
    OptionalString,
    OptionalAbsolutePath,
    StringList,
    StringMap,
    Enum(&'static [&'static str]),
    Secret { format: StringFormat },
    TableList(&'static TableListSchema),
    GatewayHooks,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum TableColumnKind {
    Text,
    OptionalText,
    TriStateBool,
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) struct TableColumn {
    key: &'static str,
    label: &'static str,
    help: &'static str,
    kind: TableColumnKind,
    required: bool,
    default: Option<&'static str>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum TableRowRule {
    RecipeSource,
    CoreSource,
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) struct TableListSchema {
    columns: &'static [TableColumn],
    max_items: usize,
    row_rule: TableRowRule,
}

static RECIPE_SOURCE_COLUMNS: &[TableColumn] = &[
    TableColumn {
        key: "name",
        label: "Name",
        help: "Short badge label; must be unique (for example main or fork).",
        kind: TableColumnKind::Text,
        required: true,
        default: None,
    },
    TableColumn {
        key: "repo",
        label: "GitHub repo",
        help: "owner/repo (or repository URL); leave empty when local_path is set.",
        kind: TableColumnKind::OptionalText,
        required: false,
        default: None,
    },
    TableColumn {
        key: "branch",
        label: "Branch",
        help: "Git branch or tag to read.",
        kind: TableColumnKind::Text,
        required: true,
        default: Some("main"),
    },
    TableColumn {
        key: "local_path",
        label: "Local path",
        help: "Optional local checkout path; skips GitHub fetch when set.",
        kind: TableColumnKind::OptionalText,
        required: false,
        default: None,
    },
    TableColumn {
        key: "baseline",
        label: "Baseline",
        help: "auto uses the first source or name main; true/false forces the diff baseline role.",
        kind: TableColumnKind::TriStateBool,
        required: false,
        default: None,
    },
];

static RECIPE_SOURCES_SCHEMA: TableListSchema = TableListSchema {
    columns: RECIPE_SOURCE_COLUMNS,
    max_items: 64,
    row_rule: TableRowRule::RecipeSource,
};

static CORE_SOURCE_COLUMNS: &[TableColumn] = &[
    TableColumn {
        key: "name",
        label: "Name",
        help: "Short badge label; must be unique.",
        kind: TableColumnKind::Text,
        required: true,
        default: None,
    },
    TableColumn {
        key: "org",
        label: "Hugging Face org",
        help: "Org/author scanned for *-FLARE repositories.",
        kind: TableColumnKind::OptionalText,
        required: false,
        default: None,
    },
    TableColumn {
        key: "repo",
        label: "Explicit HF repo",
        help: "owner/repo included directly; leave empty when org is set.",
        kind: TableColumnKind::OptionalText,
        required: false,
        default: None,
    },
];

static CORE_SOURCES_SCHEMA: TableListSchema = TableListSchema {
    columns: CORE_SOURCE_COLUMNS,
    max_items: 64,
    row_rule: TableRowRule::CoreSource,
};

#[derive(Clone, Copy, Debug)]
pub struct SettingsField {
    pub key: &'static str,
    pub group: &'static str,
    pub label: &'static str,
    pub help: &'static str,
    pub kind: SettingsKind,
}

const fn int(min: i64, max: i64) -> SettingsKind {
    SettingsKind::Int { min, max }
}

const fn text(format: StringFormat) -> SettingsKind {
    SettingsKind::String { format }
}

const IDLE_UNLOAD_ACTIONS: &[&str] = &["stop", "sleep"];
const SLEEP_LEVELS: &[&str] = &["auto", "1", "2"];
const RESUME_MODES: &[&str] = &["none", "last_running", "saved_groups"];
const UPS_RESTORE_MODES: &[&str] = &["stay_idle", "resume_last"];

const GROUPS: &[&str] = &[
    "General",
    "Notifications",
    "OpenAI Router",
    "Hotswap & Idle",
    "Gateway Hooks",
    "Catalog",
    "Astrolabe Benchmarks",
    "SSH Telemetry",
    "Quiet Hours",
    "UPS",
    "Retention",
];

const FIELDS: &[SettingsField] = &[
    SettingsField {
        key: "cluster",
        group: "General",
        label: "Orbit cluster",
        help: "Optional cluster name passed to flare orbit. Empty leaves the choice to Orbit.",
        kind: SettingsKind::OptionalString,
    },
    SettingsField {
        key: "public_host",
        group: "General",
        label: "Public host",
        help: "Optional host shown in served model URLs instead of the Spark node name.",
        kind: SettingsKind::OptionalString,
    },
    SettingsField {
        key: "start_timeout_seconds",
        group: "General",
        label: "Start timeout (s)",
        help: "Maximum time for a group start operation.",
        kind: int(10, 3600),
    },
    SettingsField {
        key: "notify.ntfy_url",
        group: "Notifications",
        label: "ntfy topic URL",
        help: "Write-only ntfy topic URL including the topic path (for example https://ntfy.example/chaldea); leave unchanged to keep, or clear to disable alerts.",
        kind: SettingsKind::Secret {
            format: StringFormat::NtfyTopicUrl,
        },
    },
    SettingsField {
        key: "notify.token",
        group: "Notifications",
        label: "ntfy bearer token",
        help: "Write-only raw ntfy access token without a leading 'Bearer ' prefix; never returned by the API.",
        kind: SettingsKind::Secret {
            format: StringFormat::BearerToken,
        },
    },
    SettingsField {
        key: "notify.on_start_failure",
        group: "Notifications",
        label: "On start failure",
        help: "Alert when a start or switch operation fails.",
        kind: SettingsKind::Bool,
    },
    SettingsField {
        key: "notify.on_unexpected_exit",
        group: "Notifications",
        label: "On unexpected exit",
        help: "Alert when a serving group exits outside an operator stop or switch.",
        kind: SettingsKind::Bool,
    },
    SettingsField {
        key: "notify.on_download_complete",
        group: "Notifications",
        label: "On download complete",
        help: "Alert when a model or core download finishes.",
        kind: SettingsKind::Bool,
    },
    SettingsField {
        key: "notify.on_maintenance_ready",
        group: "Notifications",
        label: "On maintenance ready",
        help: "Alert when fleet maintenance pauses for reboot review or fails.",
        kind: SettingsKind::Bool,
    },
    SettingsField {
        key: "notify.on_thermal_throttle",
        group: "Notifications",
        label: "On thermal throttling",
        help: "Debounced alert when a GPU reports active thermal throttling.",
        kind: SettingsKind::Bool,
    },
    SettingsField {
        key: "notify.on_node_unreachable",
        group: "Notifications",
        label: "On node unreachable",
        help: "Alert when a node stays unreachable beyond the threshold.",
        kind: SettingsKind::Bool,
    },
    SettingsField {
        key: "notify.node_unreachable_after_seconds",
        group: "Notifications",
        label: "Node unreachable after (s)",
        help: "Seconds a node must remain unreachable before alerting.",
        kind: int(1, 3600),
    },
    SettingsField {
        key: "notify.on_low_memory",
        group: "Notifications",
        label: "On low memory",
        help: "Debounced alert when unified memory stays below the threshold.",
        kind: SettingsKind::Bool,
    },
    SettingsField {
        key: "notify.low_memory_gib",
        group: "Notifications",
        label: "Low memory threshold (GiB)",
        help: "Free-memory threshold for on_low_memory alerts.",
        kind: int(1, 1024),
    },
    SettingsField {
        key: "notify.on_quiet_hours",
        group: "Notifications",
        label: "On Quiet Hours",
        help: "Low-priority alert when Quiet Hours unloads or resumes workloads.",
        kind: SettingsKind::Bool,
    },
    SettingsField {
        key: "notify.on_ups",
        group: "Notifications",
        label: "On UPS events",
        help: "Alert when the UPS enters battery mode, restores mains, or triggers shutdown.",
        kind: SettingsKind::Bool,
    },
    SettingsField {
        key: "openai.enabled",
        group: "OpenAI Router",
        label: "Enable OpenAI router",
        help: "Expose the dedicated /v1 inference listener.",
        kind: SettingsKind::Bool,
    },
    SettingsField {
        key: "openai.public_url",
        group: "OpenAI Router",
        label: "Public router URL",
        help: "Optional operator-facing base URL shown in GET /api/gateway and Aurora.",
        kind: SettingsKind::OptionalString,
    },
    SettingsField {
        key: "openai.require_auth",
        group: "OpenAI Router",
        label: "Require bearer auth",
        help: "Require an inference API key on /v1/* routes.",
        kind: SettingsKind::Bool,
    },
    SettingsField {
        key: "openai.active_model_alias",
        group: "OpenAI Router",
        label: "Active model alias",
        help: "Optional virtual model name that routes to the currently serving model.",
        kind: SettingsKind::OptionalString,
    },
    SettingsField {
        key: "openai.include_http_services",
        group: "OpenAI Router",
        label: "Include HTTP services",
        help: "Also advertise and route kind=http auxiliary services.",
        kind: SettingsKind::Bool,
    },
    SettingsField {
        key: "openai.max_body_bytes",
        group: "OpenAI Router",
        label: "Max request body (bytes)",
        help: "Maximum incoming inference request body size.",
        kind: int(1024, 1_073_741_824),
    },
    SettingsField {
        key: "openai.connect_timeout_seconds",
        group: "OpenAI Router",
        label: "Upstream connect timeout (s)",
        help: "Seconds allowed to connect to a rank-0 Flare server.",
        kind: int(1, 600),
    },
    SettingsField {
        key: "openai.hotswap.enabled",
        group: "Hotswap & Idle",
        label: "Enable hotswap",
        help: "Allow on-demand loading of dormant saved groups.",
        kind: SettingsKind::Bool,
    },
    SettingsField {
        key: "openai.hotswap.include_saved_groups",
        group: "Hotswap & Idle",
        label: "Auto-include saved groups",
        help: "Expose every saved group except exclude_groups as hotswappable.",
        kind: SettingsKind::Bool,
    },
    SettingsField {
        key: "openai.hotswap.allowed_groups",
        group: "Hotswap & Idle",
        label: "Allowed groups",
        help: "Saved group names eligible for hotswap when include_saved_groups is false.",
        kind: SettingsKind::StringList,
    },
    SettingsField {
        key: "openai.hotswap.exclude_groups",
        group: "Hotswap & Idle",
        label: "Excluded groups",
        help: "Saved groups excluded from hotswap discovery and idle auto-unload.",
        kind: SettingsKind::StringList,
    },
    SettingsField {
        key: "openai.hotswap.model_map",
        group: "Hotswap & Idle",
        label: "Model alias map",
        help: "Requested model ID to saved Orbit group name, one key = group pair per line.",
        kind: SettingsKind::StringMap,
    },
    SettingsField {
        key: "openai.hotswap.drain_timeout_seconds",
        group: "Hotswap & Idle",
        label: "Drain timeout (s)",
        help: "Seconds to wait for conflicting groups to drain before 503.",
        kind: int(0, 1800),
    },
    SettingsField {
        key: "openai.hotswap.swap_timeout_seconds",
        group: "Hotswap & Idle",
        label: "Swap timeout (s)",
        help: "Maximum time a caller waits for a cold-swap target to start.",
        kind: int(10, 1800),
    },
    SettingsField {
        key: "openai.hotswap.max_waiters",
        group: "Hotswap & Idle",
        label: "Max coalesced waiters",
        help: "Maximum concurrent callers queued behind one cold-swap leader.",
        kind: int(1, 1024),
    },
    SettingsField {
        key: "openai.hotswap.min_dwell_seconds",
        group: "Hotswap & Idle",
        label: "Minimum dwell (s)",
        help: "Anti-thrash cooldown before a freshly started group can be replaced or unloaded.",
        kind: int(0, 86_400),
    },
    SettingsField {
        key: "openai.hotswap.idle_return_group",
        group: "Hotswap & Idle",
        label: "Idle-return group",
        help: "Optional saved group restored after idle_return_seconds of no traffic.",
        kind: SettingsKind::OptionalString,
    },
    SettingsField {
        key: "openai.hotswap.idle_return_seconds",
        group: "Hotswap & Idle",
        label: "Idle-return delay (s)",
        help: "Zero disables automatic idle-return restoration.",
        kind: int(0, 86_400),
    },
    SettingsField {
        key: "openai.hotswap.idle_unload_minutes",
        group: "Hotswap & Idle",
        label: "Idle unload (minutes)",
        help: "Zero disables standalone per-group idle auto-unload; 30 is the default. A live Models override (state/openai-idle-unload.json) takes precedence.",
        kind: int(0, 10_080),
    },
    SettingsField {
        key: "openai.hotswap.idle_unload_action",
        group: "Hotswap & Idle",
        label: "Idle unload action",
        help: "Stop the group, or put it into Helios GPU sleep (requires --wake-on-request).",
        kind: SettingsKind::Enum(IDLE_UNLOAD_ACTIONS),
    },
    SettingsField {
        key: "openai.hotswap.idle_unload_sleep_level",
        group: "Hotswap & Idle",
        label: "Idle sleep level",
        help: "Auto resolves to level 2 on unified-memory nodes and level 1 on discrete GPUs.",
        kind: SettingsKind::Enum(SLEEP_LEVELS),
    },
    SettingsField {
        key: "openai.hotswap.wake_sleeping_groups",
        group: "Hotswap & Idle",
        label: "Wake sleeping groups on request",
        help: "Automatically wake sleeping groups via flare orbit wake before routing inference requests.",
        kind: SettingsKind::Bool,
    },
    SettingsField {
        key: "openai.hotswap.max_loaded_groups",
        group: "Hotswap & Idle",
        label: "Max loaded groups",
        help: "Zero means unlimited (topology-overlap eviction only).",
        kind: int(0, 256),
    },
    SettingsField {
        key: "gateway_hooks",
        group: "Gateway Hooks",
        label: "Webhook gateway hooks",
        help: "Outbound HTTP webhooks fired when serving models change. Command hooks and env-backed headers remain config-file-only and are preserved.",
        kind: SettingsKind::GatewayHooks,
    },
    SettingsField {
        key: "quiet_hours.enabled",
        group: "Quiet Hours",
        label: "Enable Quiet Hours",
        help: "Unload inference groups during the configured quiet window.",
        kind: SettingsKind::Bool,
    },
    SettingsField {
        key: "quiet_hours.start_time",
        group: "Quiet Hours",
        label: "Start time",
        help: "Local 24-hour HH:MM start time.",
        kind: text(StringFormat::HhMm),
    },
    SettingsField {
        key: "quiet_hours.end_time",
        group: "Quiet Hours",
        label: "End time",
        help: "Local 24-hour HH:MM end time.",
        kind: text(StringFormat::HhMm),
    },
    SettingsField {
        key: "quiet_hours.stop_services",
        group: "Quiet Hours",
        label: "Stop services",
        help: "Also stop configured ComfyUI and auxiliary GPU services.",
        kind: SettingsKind::Bool,
    },
    SettingsField {
        key: "quiet_hours.purge_caches",
        group: "Quiet Hours",
        label: "Purge caches",
        help: "Run the configured pre_start page-cache helper after unloading.",
        kind: SettingsKind::Bool,
    },
    SettingsField {
        key: "quiet_hours.drain_timeout_seconds",
        group: "Quiet Hours",
        label: "Drain timeout (s)",
        help: "Graceful inference drain timeout before stopping a busy group.",
        kind: int(5, 1800),
    },
    SettingsField {
        key: "quiet_hours.force_after_drain",
        group: "Quiet Hours",
        label: "Force after drain",
        help: "Force-stop a group still busy after the drain timeout.",
        kind: SettingsKind::Bool,
    },
    SettingsField {
        key: "quiet_hours.resume_mode",
        group: "Quiet Hours",
        label: "Resume mode",
        help: "What to restart when the quiet window ends.",
        kind: SettingsKind::Enum(RESUME_MODES),
    },
    SettingsField {
        key: "quiet_hours.resume_groups",
        group: "Quiet Hours",
        label: "Resume groups",
        help: "Saved groups to start when resume_mode is saved_groups.",
        kind: SettingsKind::StringList,
    },
    SettingsField {
        key: "quiet_hours.resume_services",
        group: "Quiet Hours",
        label: "Resume services",
        help: "Also restart services stopped during Quiet Hours.",
        kind: SettingsKind::Bool,
    },
    SettingsField {
        key: "ups.enabled",
        group: "UPS",
        label: "Enable UPS protection",
        help: "Poll NUT upsd and unload on battery power.",
        kind: SettingsKind::Bool,
    },
    SettingsField {
        key: "ups.host",
        group: "UPS",
        label: "NUT host",
        help: "Hostname or IP of the NUT upsd server.",
        kind: text(StringFormat::Any),
    },
    SettingsField {
        key: "ups.port",
        group: "UPS",
        label: "NUT port",
        help: "TCP port of the NUT upsd server.",
        kind: int(1, 65_535),
    },
    SettingsField {
        key: "ups.ups_name",
        group: "UPS",
        label: "UPS device name",
        help: "Device name defined in ups.conf.",
        kind: text(StringFormat::UpsName),
    },
    SettingsField {
        key: "ups.poll_interval_seconds",
        group: "UPS",
        label: "Poll interval (s)",
        help: "Seconds between NUT LIST VAR polls.",
        kind: int(2, 60),
    },
    SettingsField {
        key: "ups.debounce_seconds",
        group: "UPS",
        label: "Battery debounce (s)",
        help: "Continuous on-battery seconds required before unloading.",
        kind: int(0, 300),
    },
    SettingsField {
        key: "ups.unload_on_battery",
        group: "UPS",
        label: "Unload on battery",
        help: "Unload running groups and services once the battery debounce expires.",
        kind: SettingsKind::Bool,
    },
    SettingsField {
        key: "ups.shutdown_after_seconds",
        group: "UPS",
        label: "Shutdown delay (s)",
        help: "Zero disables automatic fleet shutdown.",
        kind: int(0, 86_400),
    },
    SettingsField {
        key: "ups.low_battery_pct",
        group: "UPS",
        label: "Low battery threshold (%)",
        help: "Trigger immediate shutdown at or below this charge; zero disables.",
        kind: int(0, 100),
    },
    SettingsField {
        key: "ups.on_restore",
        group: "UPS",
        label: "On power restore",
        help: "Action when mains power returns before shutdown.",
        kind: SettingsKind::Enum(UPS_RESTORE_MODES),
    },
    SettingsField {
        key: "ups.restore_settle_seconds",
        group: "UPS",
        label: "Restore settle time (s)",
        help: "Stable mains seconds before resume_last restarts groups.",
        kind: int(0, 3600),
    },
    SettingsField {
        key: "retention.audit_max_bytes",
        group: "Retention",
        label: "Audit max bytes",
        help: "Rotate audit.jsonl once it reaches this size.",
        kind: int(65_536, 1_073_741_824),
    },
    SettingsField {
        key: "retention.audit_keep_files",
        group: "Retention",
        label: "Audit keep files",
        help: "Number of rotated audit archives to retain.",
        kind: int(1, 1000),
    },
    SettingsField {
        key: "retention.audit_retention_days",
        group: "Retention",
        label: "Audit retention (days)",
        help: "Zero keeps archives by size/count only.",
        kind: int(0, 3650),
    },
    SettingsField {
        key: "retention.benchmark_keep_files",
        group: "Retention",
        label: "Benchmark keep files",
        help: "Maximum saved benchmark reports retained on disk.",
        kind: int(1, 10000),
    },
    SettingsField {
        key: "retention.benchmark_retention_days",
        group: "Retention",
        label: "Benchmark retention (days)",
        help: "Zero keeps benchmark reports by count only.",
        kind: int(0, 3650),
    },
    SettingsField {
        key: "retention.log_max_bytes",
        group: "Retention",
        label: "Uplink log max bytes",
        help: "Rotate the detached uplink.log once it reaches this size.",
        kind: int(65_536, 1_073_741_824),
    },
    SettingsField {
        key: "retention.log_keep_files",
        group: "Retention",
        label: "Uplink log keep files",
        help: "Number of rotated uplink.log archives to keep.",
        kind: int(1, 1000),
    },
    SettingsField {
        key: "catalog.models_dir",
        group: "Catalog",
        label: "Models directory",
        help: "Absolute local models directory scanned for checkpoints.",
        kind: text(StringFormat::AbsolutePath),
    },
    SettingsField {
        key: "catalog.cores_dir",
        group: "Catalog",
        label: "Cores directory",
        help: "Optional absolute local core directory; empty uses the default.",
        kind: SettingsKind::OptionalAbsolutePath,
    },
    SettingsField {
        key: "catalog.cache_ttl_seconds",
        group: "Catalog",
        label: "Catalog cache TTL (s)",
        help: "Seconds before cached recipe/core catalog metadata is refreshed.",
        kind: int(0, 86_400),
    },
    SettingsField {
        key: "catalog.timeout_seconds",
        group: "Catalog",
        label: "Catalog command timeout (s)",
        help: "Maximum time for catalog helper commands.",
        kind: int(1, 86_400),
    },
    SettingsField {
        key: "catalog.recipes",
        group: "Catalog",
        label: "Recipe sources",
        help: "Recipe repositories or local checkouts. Baseline sources (default: first source or `main`) define the diff baseline for fork entries.",
        kind: SettingsKind::TableList(&RECIPE_SOURCES_SCHEMA),
    },
    SettingsField {
        key: "catalog.cores",
        group: "Catalog",
        label: "Core sources",
        help: "Hugging Face orgs or explicit `owner/repo` entries scanned for `*-FLARE` cores.",
        kind: SettingsKind::TableList(&CORE_SOURCES_SCHEMA),
    },
    SettingsField {
        key: "astrolabe.output_dir",
        group: "Astrolabe Benchmarks",
        label: "Artifact output directory",
        help: "Optional absolute directory for Astrolabe suite artifacts (e.g. Tetris HTML); empty uses <state_dir>/benchmarks/artifacts.",
        kind: SettingsKind::OptionalAbsolutePath,
    },
    SettingsField {
        key: "astrolabe.timeout_seconds",
        group: "Astrolabe Benchmarks",
        label: "Benchmark timeout (s)",
        help: "Maximum time an astrolabe run may execute before termination.",
        kind: int(10, 86_400),
    },
    SettingsField {
        key: "ssh.enabled",
        group: "SSH Telemetry",
        label: "Enable SSH telemetry",
        help: "Collect supplemental peer telemetry over SSH.",
        kind: SettingsKind::Bool,
    },
    SettingsField {
        key: "ssh.user",
        group: "SSH Telemetry",
        label: "SSH user",
        help: "Optional default SSH username for nodes without a user@ prefix.",
        kind: SettingsKind::OptionalString,
    },
    SettingsField {
        key: "ssh.interval_seconds",
        group: "SSH Telemetry",
        label: "Poll interval (s)",
        help: "Seconds between SSH telemetry polls.",
        kind: int(1, 3600),
    },
    SettingsField {
        key: "ssh.orbit_config",
        group: "SSH Telemetry",
        label: "Orbit config path",
        help: "Optional absolute path to orbit.toml for node address resolution.",
        kind: SettingsKind::OptionalAbsolutePath,
    },
    SettingsField {
        key: "ssh.nodes",
        group: "SSH Telemetry",
        label: "SSH nodes",
        help: "Orbit node name to SSH destination, one name = destination pair per line.",
        kind: SettingsKind::StringMap,
    },
];

fn field(key: &str) -> Option<&'static SettingsField> {
    FIELDS.iter().find(|field| field.key == key)
}

fn kind_name(kind: SettingsKind) -> &'static str {
    match kind {
        SettingsKind::Bool => "bool",
        SettingsKind::Int { .. } => "int",
        SettingsKind::String { .. } => "string",
        SettingsKind::OptionalString => "optional_string",
        SettingsKind::OptionalAbsolutePath => "optional_string",
        SettingsKind::StringList => "string_list",
        SettingsKind::StringMap => "string_map",
        SettingsKind::Enum(_) => "enum",
        SettingsKind::Secret { .. } => "secret",
        SettingsKind::TableList(_) => "table_list",
        SettingsKind::GatewayHooks => "gateway_hooks",
    }
}

fn toml_key_for_field(key: &str) -> &str {
    match key {
        "gateway_hooks" => "gateway_hook",
        other => other,
    }
}

fn string_format_name(format: StringFormat) -> Option<&'static str> {
    match format {
        StringFormat::Any => None,
        StringFormat::HhMm => Some("hhmm"),
        StringFormat::UpsName => Some("ups_name"),
        StringFormat::NtfyTopicUrl => Some("ntfy_topic_url"),
        StringFormat::BearerToken => Some("bearer_token"),
        StringFormat::AbsolutePath => Some("absolute_path"),
    }
}

fn clean_optional_text(raw: &str, label: &str) -> Result<String, SettingsError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(SettingsError::bad(format!("{label} must not be empty")));
    }
    if trimmed.len() > 512 || trimmed.chars().any(|ch| ch.is_control()) {
        return Err(SettingsError::bad(format!(
            "{label} must be at most 512 characters without control characters"
        )));
    }
    Ok(trimmed.to_owned())
}

fn validate_string(
    field: &SettingsField,
    format: StringFormat,
    raw: &str,
) -> Result<String, SettingsError> {
    let value = clean_optional_text(raw, field.label)?;
    match format {
        StringFormat::Any => {}
        StringFormat::HhMm => {
            if crate::quiet_hours::parse_hhmm(&value).is_err() {
                return Err(SettingsError::bad(format!(
                    "{} must be HH:MM in 24-hour local time",
                    field.label
                )));
            }
        }
        StringFormat::UpsName => {
            if !crate::ups::UpsConfig::is_valid_ups_name(&value) {
                return Err(SettingsError::bad(format!(
                    "{} may only contain letters, digits, '-', '_', and '.'",
                    field.label
                )));
            }
        }
        StringFormat::NtfyTopicUrl => {
            return crate::notify::validate_ntfy_topic_url(&value).map_err(SettingsError::bad);
        }
        StringFormat::BearerToken => {
            if crate::notify::has_bearer_prefix(&value) {
                return Err(SettingsError::bad(crate::notify::BEARER_PREFIX_ERROR));
            }
        }
        StringFormat::AbsolutePath => {
            if !value.starts_with('/')
                || value.split('/').any(|part| part == "..")
                || value.contains('\0')
            {
                return Err(SettingsError::bad(format!(
                    "{} must be an absolute path without '..'",
                    field.label
                )));
            }
        }
    }
    Ok(value)
}

fn clean_table_text(
    field: &SettingsField,
    column: &TableColumn,
    raw: &str,
) -> Result<String, SettingsError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(SettingsError::bad(format!(
            "{} {} must not be empty",
            field.label, column.label
        )));
    }
    if trimmed.len() > 512 || trimmed.chars().any(|ch| ch.is_control()) {
        return Err(SettingsError::bad(format!(
            "{} {} must be at most 512 characters without control characters",
            field.label, column.label
        )));
    }
    if matches!(column.key, "name" | "branch" | "repo" | "org")
        && trimmed.chars().any(char::is_whitespace)
    {
        return Err(SettingsError::bad(format!(
            "{} {} must not contain whitespace",
            field.label, column.label
        )));
    }
    Ok(trimmed.to_owned())
}

fn table_list_toml(
    field: &SettingsField,
    schema: &TableListSchema,
    value: &Value,
) -> Result<Option<toml::Value>, SettingsError> {
    let items = value.as_array().ok_or_else(|| {
        SettingsError::bad(format!("{} must be an array of objects", field.label))
    })?;
    if items.len() > schema.max_items {
        return Err(SettingsError::bad(format!(
            "{} may contain at most {} entries",
            field.label, schema.max_items
        )));
    }
    let mut rows = Vec::with_capacity(items.len());
    let mut names = BTreeMap::new();
    for (index, item) in items.iter().enumerate() {
        let object = item.as_object().ok_or_else(|| {
            SettingsError::bad(format!(
                "{} item {} must be an object",
                field.label,
                index + 1
            ))
        })?;
        for key in object.keys() {
            if !schema.columns.iter().any(|column| column.key == key) {
                return Err(SettingsError::bad(format!(
                    "{} item {} has unknown field '{key}'",
                    field.label,
                    index + 1
                )));
            }
        }
        let mut table = toml::Table::new();
        for column in schema.columns {
            let raw = object.get(column.key);
            let converted = match column.kind {
                TableColumnKind::Text => {
                    let raw_text = match raw {
                        Some(Value::String(text)) => text.trim().to_owned(),
                        None | Some(Value::Null) if column.default.is_some() => {
                            column.default.unwrap_or_default().to_owned()
                        }
                        Some(Value::Null) | None => String::new(),
                        _ => {
                            return Err(SettingsError::bad(format!(
                                "{} {} must be a string",
                                field.label, column.label
                            )));
                        }
                    };
                    if raw_text.is_empty() {
                        if column.required {
                            return Err(SettingsError::bad(format!(
                                "{} item {} requires {}",
                                field.label,
                                index + 1,
                                column.label
                            )));
                        }
                        None
                    } else {
                        Some(toml::Value::String(clean_table_text(
                            field, column, &raw_text,
                        )?))
                    }
                }
                TableColumnKind::OptionalText => match raw {
                    None | Some(Value::Null) => None,
                    Some(Value::String(text)) => {
                        let trimmed = text.trim();
                        if trimmed.is_empty() {
                            None
                        } else {
                            Some(toml::Value::String(clean_table_text(
                                field, column, trimmed,
                            )?))
                        }
                    }
                    _ => {
                        return Err(SettingsError::bad(format!(
                            "{} {} must be a string or null",
                            field.label, column.label
                        )));
                    }
                },
                TableColumnKind::TriStateBool => match raw {
                    None | Some(Value::Null) => None,
                    Some(Value::Bool(flag)) => Some(toml::Value::Boolean(*flag)),
                    _ => {
                        return Err(SettingsError::bad(format!(
                            "{} {} must be true, false, or null",
                            field.label, column.label
                        )));
                    }
                },
            };
            if let Some(converted) = converted {
                table.insert(column.key.to_owned(), converted);
            }
        }
        let name = table
            .get("name")
            .and_then(toml::Value::as_str)
            .ok_or_else(|| {
                SettingsError::bad(format!(
                    "{} item {} requires a name",
                    field.label,
                    index + 1
                ))
            })?;
        if names.insert(name.to_owned(), index).is_some() {
            return Err(SettingsError::bad(format!(
                "{} source name '{name}' is duplicated",
                field.label
            )));
        }
        match schema.row_rule {
            TableRowRule::RecipeSource
                if !table.contains_key("repo") && !table.contains_key("local_path") =>
            {
                return Err(SettingsError::bad(format!(
                    "{} item {} ('{name}') must set repo or local_path",
                    field.label,
                    index + 1
                )));
            }
            TableRowRule::CoreSource
                if !table.contains_key("org") && !table.contains_key("repo") =>
            {
                return Err(SettingsError::bad(format!(
                    "{} item {} ('{name}') must set org or repo",
                    field.label,
                    index + 1
                )));
            }
            _ => {}
        }
        rows.push(toml::Value::Table(table));
    }
    Ok(Some(toml::Value::Array(rows)))
}

const MAX_WEBHOOK_HOOKS: usize = 32;

fn default_hook_enabled() -> bool {
    true
}

fn default_hook_method() -> String {
    "POST".to_owned()
}

fn default_hook_payload() -> String {
    "chaldea".to_owned()
}

fn default_hook_timeout() -> u64 {
    10
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct WebhookHookInput {
    #[serde(default)]
    original_name: Option<String>,
    name: String,
    #[serde(default = "default_hook_enabled")]
    enabled: bool,
    url: String,
    #[serde(default = "default_hook_method")]
    method: String,
    #[serde(default = "default_hook_payload")]
    payload: String,
    #[serde(default = "default_hook_timeout")]
    timeout_seconds: u64,
    #[serde(default)]
    token: Option<String>,
    #[serde(default)]
    clear_token: bool,
}

fn gateway_hooks_toml(
    existing_table: &toml::Table,
    value: &Value,
) -> Result<Option<toml::Value>, SettingsError> {
    let inputs: Vec<WebhookHookInput> = serde_json::from_value(value.clone()).map_err(|error| {
        SettingsError::bad(format!("Webhook gateway hooks payload is invalid: {error}"))
    })?;
    if inputs.len() > MAX_WEBHOOK_HOOKS {
        return Err(SettingsError::bad(format!(
            "Webhook gateway hooks may contain at most {MAX_WEBHOOK_HOOKS} entries"
        )));
    }

    let mut existing_webhooks: Vec<(String, toml::Table)> = Vec::new();
    let mut existing_commands: Vec<(String, toml::Table)> = Vec::new();
    if let Some(toml::Value::Array(existing_rows)) = existing_table.get("gateway_hook") {
        let tables: Vec<&toml::Table> = existing_rows
            .iter()
            .filter_map(toml::Value::as_table)
            .collect();
        let eff_names = crate::gateway::disambiguate_hook_names(
            tables
                .iter()
                .map(|tbl| tbl.get("name").and_then(toml::Value::as_str)),
        );
        for (tbl, eff_name) in tables.into_iter().zip(eff_names) {
            let is_command = tbl
                .get("kind")
                .and_then(toml::Value::as_str)
                .is_some_and(|k| k.trim().eq_ignore_ascii_case("command"));
            if is_command {
                existing_commands.push((eff_name, tbl.clone()));
            } else {
                existing_webhooks.push((eff_name, tbl.clone()));
            }
        }
    }

    let mut used_names: BTreeSet<String> = existing_commands
        .iter()
        .map(|(name, _)| name.clone())
        .collect();
    let mut matched_existing = vec![false; existing_webhooks.len()];
    let mut out_rows: Vec<toml::Value> = Vec::with_capacity(inputs.len() + existing_commands.len());

    for (index, input) in inputs.into_iter().enumerate() {
        let item_label = format!("Webhook gateway hook {}", index + 1);
        let name = input.name.trim().to_owned();
        if name.is_empty() || name.len() > 64 || name.chars().any(char::is_control) {
            return Err(SettingsError::bad(format!(
                "{item_label} name must be 1–64 characters without control characters"
            )));
        }
        if name.contains('#') {
            return Err(SettingsError::bad(
                "gateway hook name must not contain '#' (reserved for duplicate disambiguation)",
            ));
        }
        if !used_names.insert(name.clone()) {
            return Err(SettingsError::bad(format!(
                "gateway hook name '{name}' is duplicated or conflicts with an existing command hook"
            )));
        }

        let url = input.url.trim().to_owned();
        if url.is_empty()
            || url.len() > 512
            || url.chars().any(|ch| ch.is_control() || ch.is_whitespace())
        {
            return Err(SettingsError::bad(format!(
                "{item_label} ('{name}') URL must be a non-empty http:// or https:// URL without whitespace"
            )));
        }
        crate::http::ensure_http_url(&url, &format!("{item_label} ('{name}') URL"))
            .map_err(SettingsError::bad)?;
        let parsed_url = reqwest::Url::parse(&url).map_err(|_| {
            SettingsError::bad(format!("{item_label} ('{name}') URL is not a valid URL"))
        })?;
        if parsed_url.host_str().is_none() {
            return Err(SettingsError::bad(format!(
                "{item_label} ('{name}') URL must include a host"
            )));
        }

        let method = input.method.trim().to_ascii_uppercase();
        if method != "POST" && method != "PUT" {
            return Err(SettingsError::bad(format!(
                "{item_label} ('{name}') method must be POST or PUT"
            )));
        }

        let payload = input.payload.trim().to_ascii_lowercase();
        if payload != "chaldea" && payload != "empty" {
            return Err(SettingsError::bad(format!(
                "{item_label} ('{name}') payload must be 'chaldea' or 'empty'"
            )));
        }

        if !(1..=60).contains(&input.timeout_seconds) {
            return Err(SettingsError::bad(format!(
                "{item_label} ('{name}') timeout_seconds must be between 1 and 60"
            )));
        }

        let next_token = match input.token.as_deref() {
            Some(raw) if !raw.trim().is_empty() => {
                let cleaned = clean_optional_text(raw, &format!("{item_label} token"))?;
                Some(cleaned)
            }
            _ => None,
        };

        let lookup_name = input
            .original_name
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or(name.as_str());
        let prev_table = existing_webhooks
            .iter()
            .enumerate()
            .find(|(idx, (existing_name, _))| {
                !matched_existing[*idx] && existing_name == lookup_name
            })
            .map(|(idx, (_, tbl))| {
                matched_existing[idx] = true;
                tbl
            });

        let mut row = toml::Table::new();
        row.insert("name".into(), toml::Value::String(name));
        row.insert("enabled".into(), toml::Value::Boolean(input.enabled));
        row.insert("kind".into(), toml::Value::String("webhook".into()));
        row.insert("url".into(), toml::Value::String(url));
        row.insert("method".into(), toml::Value::String(method));
        row.insert("payload".into(), toml::Value::String(payload));
        row.insert(
            "timeout_seconds".into(),
            toml::Value::Integer(input.timeout_seconds as i64),
        );

        if !input.clear_token {
            if let Some(tok) = next_token {
                row.insert("token".into(), toml::Value::String(tok));
            } else if let Some(prev) = prev_table
                && let Some(existing_tok) = prev.get("token")
            {
                row.insert("token".into(), existing_tok.clone());
            }
        }
        if let Some(prev) = prev_table {
            for preserved_key in ["token_env", "headers", "header_envs"] {
                if let Some(val) = prev.get(preserved_key) {
                    row.insert(preserved_key.to_owned(), val.clone());
                }
            }
        }
        out_rows.push(toml::Value::Table(row));
    }

    // Preserve all config-file-only `kind = "command"` hooks untouched.
    for (_, cmd_table) in existing_commands {
        out_rows.push(toml::Value::Table(cmd_table));
    }

    if out_rows.is_empty() {
        Ok(None)
    } else {
        Ok(Some(toml::Value::Array(out_rows)))
    }
}

fn toml_for_value(
    field: &SettingsField,
    existing_table: &toml::Table,
    value: &Value,
) -> Result<Option<toml::Value>, SettingsError> {
    match field.kind {
        SettingsKind::Bool => value
            .as_bool()
            .map(|value| Some(toml::Value::Boolean(value)))
            .ok_or_else(|| SettingsError::bad(format!("{} must be a boolean", field.label))),
        SettingsKind::Int { min, max } => {
            let number = value
                .as_i64()
                .or_else(|| value.as_u64().and_then(|v| i64::try_from(v).ok()))
                .ok_or_else(|| SettingsError::bad(format!("{} must be an integer", field.label)))?;
            if number < min || number > max {
                return Err(SettingsError::bad(format!(
                    "{} must be between {min} and {max}",
                    field.label
                )));
            }
            Ok(Some(toml::Value::Integer(number)))
        }
        SettingsKind::String { format } => {
            let raw = value
                .as_str()
                .ok_or_else(|| SettingsError::bad(format!("{} must be a string", field.label)))?;
            Ok(Some(toml::Value::String(validate_string(
                field, format, raw,
            )?)))
        }
        SettingsKind::OptionalString => {
            if value.is_null() {
                Ok(None)
            } else {
                let raw = value.as_str().ok_or_else(|| {
                    SettingsError::bad(format!("{} must be a string or null", field.label))
                })?;
                let trimmed = raw.trim();
                if trimmed.is_empty() {
                    Ok(None)
                } else {
                    Ok(Some(toml::Value::String(clean_optional_text(
                        trimmed,
                        field.label,
                    )?)))
                }
            }
        }
        SettingsKind::OptionalAbsolutePath => {
            if value.is_null() {
                Ok(None)
            } else {
                let raw = value.as_str().ok_or_else(|| {
                    SettingsError::bad(format!("{} must be a string or null", field.label))
                })?;
                let trimmed = raw.trim();
                if trimmed.is_empty() {
                    Ok(None)
                } else {
                    Ok(Some(toml::Value::String(validate_string(
                        field,
                        StringFormat::AbsolutePath,
                        trimmed,
                    )?)))
                }
            }
        }
        SettingsKind::StringList => {
            let items = value.as_array().ok_or_else(|| {
                SettingsError::bad(format!("{} must be an array of strings", field.label))
            })?;
            let mut out = Vec::with_capacity(items.len());
            for item in items {
                let raw = item.as_str().ok_or_else(|| {
                    SettingsError::bad(format!("{} must contain only strings", field.label))
                })?;
                let cleaned = clean_optional_text(raw, field.label)?;
                if !out.contains(&cleaned) {
                    out.push(cleaned);
                }
            }
            Ok(Some(toml::Value::Array(
                out.into_iter().map(toml::Value::String).collect(),
            )))
        }
        SettingsKind::StringMap => {
            let entries = value.as_object().ok_or_else(|| {
                SettingsError::bad(format!("{} must be an object of strings", field.label))
            })?;
            if entries.len() > 512 {
                return Err(SettingsError::bad(format!(
                    "{} may contain at most 512 entries",
                    field.label
                )));
            }
            let mut out = toml::Table::new();
            for (key, item) in entries {
                let clean_key = clean_optional_text(key, field.label)?;
                let raw = item.as_str().ok_or_else(|| {
                    SettingsError::bad(format!("{} values must be strings", field.label))
                })?;
                let clean_value = clean_optional_text(raw, field.label)?;
                out.insert(clean_key, toml::Value::String(clean_value));
            }
            Ok(Some(toml::Value::Table(out)))
        }
        SettingsKind::Enum(options) => {
            let raw = value
                .as_str()
                .ok_or_else(|| SettingsError::bad(format!("{} must be a string", field.label)))?;
            if !options.contains(&raw) {
                return Err(SettingsError::bad(format!(
                    "{} must be one of: {}",
                    field.label,
                    options.join(", ")
                )));
            }
            Ok(Some(toml::Value::String(raw.to_owned())))
        }
        SettingsKind::Secret { format } => {
            if value.is_null() {
                return Ok(None);
            }
            let raw = value.as_str().ok_or_else(|| {
                SettingsError::bad(format!("{} must be a string or null", field.label))
            })?;
            if raw.trim().is_empty() {
                return Ok(None);
            }
            Ok(Some(toml::Value::String(validate_string(
                field, format, raw,
            )?)))
        }
        SettingsKind::TableList(schema) => table_list_toml(field, schema, value),
        SettingsKind::GatewayHooks => gateway_hooks_toml(existing_table, value),
    }
}

fn read_table(path: &Path) -> Result<toml::Table, SettingsError> {
    match std::fs::read_to_string(path) {
        Ok(text) => text.parse::<toml::Table>().map_err(|error| {
            SettingsError::bad(format!("cannot parse {}: {error}", path.display()))
        }),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(toml::Table::new()),
        Err(error) => Err(SettingsError::internal(format!(
            "cannot read {}: {error}",
            path.display()
        ))),
    }
}

fn table_value<'a>(table: &'a toml::Table, key: &str) -> Option<&'a toml::Value> {
    let mut parts = key.split('.');
    let first = parts.next()?;
    let mut current = table.get(first)?;
    for part in parts {
        current = current.as_table()?.get(part)?;
    }
    Some(current)
}

fn set_table_value(table: &mut toml::Table, key: &str, value: Option<toml::Value>) {
    let parts: Vec<&str> = key.split('.').collect();
    let Some((last, parents)) = parts.split_last() else {
        return;
    };
    let mut current = table;
    for part in parents {
        let next = current
            .entry((*part).to_owned())
            .or_insert_with(|| toml::Value::Table(toml::Table::new()));
        if !next.is_table() {
            *next = toml::Value::Table(toml::Table::new());
        }
        current = next.as_table_mut().expect("table inserted above");
    }
    match value {
        Some(value) => {
            current.insert((*last).to_owned(), value);
        }
        None => {
            current.remove(*last);
        }
    }
}

fn current_values(config: &Config) -> BTreeMap<String, Value> {
    let mut values = BTreeMap::new();
    values.insert("cluster".into(), json!(config.cluster));
    values.insert("public_host".into(), json!(config.public_host));
    values.insert(
        "start_timeout_seconds".into(),
        json!(config.start_timeout_seconds),
    );
    values.insert("openai.enabled".into(), json!(config.openai.enabled));
    values.insert("openai.public_url".into(), json!(config.openai.public_url));
    values.insert(
        "openai.require_auth".into(),
        json!(config.openai.require_auth),
    );
    values.insert(
        "openai.active_model_alias".into(),
        json!(config.openai.active_model_alias),
    );
    values.insert(
        "openai.include_http_services".into(),
        json!(config.openai.include_http_services),
    );
    values.insert(
        "openai.max_body_bytes".into(),
        json!(config.openai.max_body_bytes),
    );
    values.insert(
        "openai.connect_timeout_seconds".into(),
        json!(config.openai.connect_timeout_seconds),
    );
    let hotswap = &config.openai.hotswap;
    values.insert("openai.hotswap.enabled".into(), json!(hotswap.enabled));
    values.insert(
        "openai.hotswap.include_saved_groups".into(),
        json!(hotswap.include_saved_groups),
    );
    values.insert(
        "openai.hotswap.allowed_groups".into(),
        json!(hotswap.allowed_groups),
    );
    values.insert(
        "openai.hotswap.exclude_groups".into(),
        json!(hotswap.exclude_groups),
    );
    values.insert("openai.hotswap.model_map".into(), json!(hotswap.model_map));
    values.insert(
        "openai.hotswap.drain_timeout_seconds".into(),
        json!(hotswap.drain_timeout_seconds),
    );
    values.insert(
        "openai.hotswap.swap_timeout_seconds".into(),
        json!(hotswap.swap_timeout_seconds),
    );
    values.insert(
        "openai.hotswap.max_waiters".into(),
        json!(hotswap.max_waiters),
    );
    values.insert(
        "openai.hotswap.min_dwell_seconds".into(),
        json!(hotswap.min_dwell_seconds),
    );
    values.insert(
        "openai.hotswap.idle_return_group".into(),
        json!(hotswap.idle_return_group),
    );
    values.insert(
        "openai.hotswap.idle_return_seconds".into(),
        json!(hotswap.idle_return_seconds),
    );
    values.insert(
        "openai.hotswap.idle_unload_minutes".into(),
        json!(hotswap.idle_unload_minutes),
    );
    values.insert(
        "openai.hotswap.idle_unload_action".into(),
        json!(hotswap.idle_unload_action.as_str()),
    );
    values.insert(
        "openai.hotswap.idle_unload_sleep_level".into(),
        serde_json::to_value(hotswap.idle_unload_sleep_level).unwrap_or(Value::Null),
    );
    values.insert(
        "openai.hotswap.wake_sleeping_groups".into(),
        json!(hotswap.wake_sleeping_groups),
    );
    values.insert(
        "openai.hotswap.max_loaded_groups".into(),
        json!(hotswap.max_loaded_groups),
    );
    let hook_views: Vec<Value> = config
        .gateway_hooks
        .iter()
        .zip(crate::gateway::effective_hook_names(&config.gateway_hooks))
        .map(|(hook, name)| match hook.kind {
            GatewayHookKind::Webhook => {
                let mut header_envs: Vec<String> = hook.header_envs.keys().cloned().collect();
                header_envs.sort();
                let mut inline_headers: Vec<String> = hook.headers.keys().cloned().collect();
                inline_headers.sort();
                let method = if hook.method.trim().is_empty() {
                    "POST".to_owned()
                } else {
                    hook.method.trim().to_ascii_uppercase()
                };
                json!({
                    "name": name,
                    "enabled": hook.enabled,
                    "kind": "webhook",
                    "readonly": false,
                    "url": hook.url.as_deref().map(str::trim).filter(|s| !s.is_empty()),
                    "method": method,
                    "payload": hook.payload.as_str(),
                    "timeout_seconds": hook.timeout_seconds,
                    "has_token": hook.token.as_deref().is_some_and(|t| !t.trim().is_empty()),
                    "token_env": hook
                        .token_env
                        .as_deref()
                        .map(crate::util::sanitize_env_var_display),
                    "header_envs": header_envs,
                    "inline_headers": inline_headers,
                    "command_summary": Value::Null,
                })
            }
            GatewayHookKind::Command => {
                let prog = hook
                    .command
                    .first()
                    .map(String::as_str)
                    .unwrap_or("(empty)");
                let args = hook.command.len().saturating_sub(1);
                json!({
                    "name": name,
                    "enabled": hook.enabled,
                    "kind": "command",
                    "readonly": true,
                    "url": Value::Null,
                    "method": Value::Null,
                    "payload": Value::Null,
                    "timeout_seconds": hook.timeout_seconds,
                    "has_token": false,
                    "token_env": Value::Null,
                    "header_envs": [],
                    "inline_headers": [],
                    "command_summary": format!("{prog} ({args} args)"),
                })
            }
        })
        .collect();
    values.insert("gateway_hooks".into(), Value::Array(hook_views));
    values.insert(
        "astrolabe.output_dir".into(),
        json!(config.astrolabe.configured_output_dir()),
    );
    values.insert(
        "astrolabe.timeout_seconds".into(),
        json!(config.astrolabe.timeout_seconds),
    );
    let notify = &config.notify;
    values.insert(
        "notify.on_start_failure".into(),
        json!(notify.on_start_failure),
    );
    values.insert(
        "notify.on_unexpected_exit".into(),
        json!(notify.on_unexpected_exit),
    );
    values.insert(
        "notify.on_download_complete".into(),
        json!(notify.on_download_complete),
    );
    values.insert(
        "notify.on_maintenance_ready".into(),
        json!(notify.on_maintenance_ready),
    );
    values.insert(
        "notify.on_thermal_throttle".into(),
        json!(notify.on_thermal_throttle),
    );
    values.insert(
        "notify.on_node_unreachable".into(),
        json!(notify.on_node_unreachable),
    );
    values.insert(
        "notify.node_unreachable_after_seconds".into(),
        json!(notify.node_unreachable_after_seconds),
    );
    values.insert("notify.on_low_memory".into(), json!(notify.on_low_memory));
    values.insert("notify.low_memory_gib".into(), json!(notify.low_memory_gib));
    values.insert("notify.on_quiet_hours".into(), json!(notify.on_quiet_hours));
    values.insert("notify.on_ups".into(), json!(notify.on_ups));
    let catalog = &config.catalog;
    values.insert("catalog.models_dir".into(), json!(catalog.models_dir));
    values.insert("catalog.cores_dir".into(), json!(catalog.cores_dir));
    values.insert(
        "catalog.cache_ttl_seconds".into(),
        json!(catalog.cache_ttl_seconds),
    );
    values.insert(
        "catalog.timeout_seconds".into(),
        json!(catalog.timeout_seconds),
    );
    let recipe_sources: Vec<Value> = catalog
        .recipes
        .iter()
        .map(|source| {
            json!({
                "name": source.name.clone(),
                "repo": source.repo.clone(),
                "branch": source.branch.clone(),
                "local_path": source.local_path.clone(),
                "baseline": source.baseline,
            })
        })
        .collect();
    values.insert("catalog.recipes".into(), Value::Array(recipe_sources));
    let core_sources: Vec<Value> = catalog
        .cores
        .iter()
        .map(|source| {
            json!({
                "name": source.name.clone(),
                "org": source.org.clone(),
                "repo": source.repo.clone(),
            })
        })
        .collect();
    values.insert("catalog.cores".into(), Value::Array(core_sources));
    let ssh = &config.ssh;
    values.insert("ssh.enabled".into(), json!(ssh.enabled));
    values.insert("ssh.user".into(), json!(ssh.user));
    values.insert("ssh.interval_seconds".into(), json!(ssh.interval_seconds));
    values.insert("ssh.orbit_config".into(), json!(ssh.orbit_config));
    values.insert("ssh.nodes".into(), json!(ssh.nodes));
    let quiet = &config.quiet_hours;
    values.insert("quiet_hours.enabled".into(), json!(quiet.enabled));
    values.insert("quiet_hours.start_time".into(), json!(quiet.start_time));
    values.insert("quiet_hours.end_time".into(), json!(quiet.end_time));
    values.insert(
        "quiet_hours.stop_services".into(),
        json!(quiet.stop_services),
    );
    values.insert("quiet_hours.purge_caches".into(), json!(quiet.purge_caches));
    values.insert(
        "quiet_hours.drain_timeout_seconds".into(),
        json!(quiet.drain_timeout_seconds),
    );
    values.insert(
        "quiet_hours.force_after_drain".into(),
        json!(quiet.force_after_drain),
    );
    values.insert(
        "quiet_hours.resume_mode".into(),
        json!(quiet.resume_mode.as_str()),
    );
    values.insert(
        "quiet_hours.resume_groups".into(),
        json!(quiet.resume_groups),
    );
    values.insert(
        "quiet_hours.resume_services".into(),
        json!(quiet.resume_services),
    );
    let ups = &config.ups;
    values.insert("ups.enabled".into(), json!(ups.enabled));
    values.insert("ups.host".into(), json!(ups.host));
    values.insert("ups.port".into(), json!(ups.port));
    values.insert("ups.ups_name".into(), json!(ups.ups_name));
    values.insert(
        "ups.poll_interval_seconds".into(),
        json!(ups.poll_interval_seconds),
    );
    values.insert("ups.debounce_seconds".into(), json!(ups.debounce_seconds));
    values.insert("ups.unload_on_battery".into(), json!(ups.unload_on_battery));
    values.insert(
        "ups.shutdown_after_seconds".into(),
        json!(ups.shutdown_after_seconds),
    );
    values.insert("ups.low_battery_pct".into(), json!(ups.low_battery_pct));
    values.insert("ups.on_restore".into(), json!(ups.on_restore.as_str()));
    values.insert(
        "ups.restore_settle_seconds".into(),
        json!(ups.restore_settle_seconds),
    );
    values.insert(
        "retention.audit_max_bytes".into(),
        json!(config.retention.audit_max_bytes),
    );
    values.insert(
        "retention.audit_keep_files".into(),
        json!(config.retention.audit_keep_files),
    );
    values.insert(
        "retention.audit_retention_days".into(),
        json!(config.retention.audit_retention_days),
    );
    values.insert(
        "retention.benchmark_keep_files".into(),
        json!(config.retention.benchmark_keep_files),
    );
    values.insert(
        "retention.benchmark_retention_days".into(),
        json!(config.retention.benchmark_retention_days),
    );
    values.insert(
        "retention.log_max_bytes".into(),
        json!(config.retention.log_max_bytes),
    );
    values.insert(
        "retention.log_keep_files".into(),
        json!(config.retention.log_keep_files),
    );
    values
}

fn build_view(config_dir: &Path, config: &Config, raw: &toml::Table, warnings: &[String]) -> Value {
    let values = current_values(config);
    let groups: Vec<Value> = GROUPS
        .iter()
        .map(|group| {
            let fields: Vec<Value> = FIELDS
                .iter()
                .filter(|field| field.group == *group)
                .map(|field| {
                    let mut out = json!({
                        "key": field.key,
                        "label": field.label,
                        "help": field.help,
                        "kind": kind_name(field.kind),
                        "value": values.get(field.key),
                        "configured": table_value(raw, toml_key_for_field(field.key)).is_some(),
                    });
                    if matches!(field.kind, SettingsKind::Secret { .. }) {
                        out["value"] = Value::Null;
                        out["secret"] = json!(true);
                        out["write_only"] = json!(true);
                    }
                    match field.kind {
                        SettingsKind::Int { min, max } => {
                            out["min"] = json!(min);
                            out["max"] = json!(max);
                        }
                        SettingsKind::Enum(options) => {
                            out["options"] = json!(options);
                        }
                        SettingsKind::String { format } => {
                            if let Some(format) = string_format_name(format) {
                                out["format"] = json!(format);
                            }
                        }
                        SettingsKind::OptionalAbsolutePath => {
                            out["format"] = json!("absolute_path");
                        }
                        SettingsKind::Secret { format } => {
                            if let Some(format) = string_format_name(format) {
                                out["format"] = json!(format);
                            }
                        }
                        SettingsKind::TableList(schema) => {
                            let columns: Vec<Value> = schema
                                .columns
                                .iter()
                                .map(|column| {
                                    json!({
                                        "key": column.key,
                                        "label": column.label,
                                        "help": column.help,
                                        "kind": match column.kind {
                                            TableColumnKind::Text => "text",
                                            TableColumnKind::OptionalText => "optional_text",
                                            TableColumnKind::TriStateBool => "tri_state_bool",
                                        },
                                        "required": column.required,
                                        "default": column.default,
                                    })
                                })
                                .collect();
                            out["columns"] = Value::Array(columns);
                            out["max_items"] = json!(schema.max_items);
                        }
                        SettingsKind::GatewayHooks => {
                            out["max_items"] = json!(MAX_WEBHOOK_HOOKS);
                        }
                        _ => {}
                    }
                    out
                })
                .collect();
            json!({"name": group, "fields": fields})
        })
        .collect();
    json!({
        "settings_path": config_dir.join("uplink.toml"),
        "groups": groups,
        "warnings": warnings,
        "restart_required": true,
    })
}

pub fn read_settings(config_dir: &Path) -> Result<Value, SettingsError> {
    let path = config_dir.join("uplink.toml");
    let raw = read_table(&path)?;
    let report = Config::load_with_report(config_dir)
        .map_err(|error| SettingsError::bad(format!("cannot load uplink.toml: {error}")))?;
    Ok(build_view(
        config_dir,
        &report.config,
        &raw,
        &report.warnings,
    ))
}

#[derive(Debug)]
pub struct SettingsUpdate {
    pub changed_keys: Vec<String>,
    pub view: Value,
}

pub fn update_settings(
    config_dir: &Path,
    changes: &BTreeMap<String, Value>,
) -> Result<SettingsUpdate, SettingsError> {
    if changes.is_empty() {
        return Err(SettingsError::bad("no settings changes supplied"));
    }
    let path = config_dir.join("uplink.toml");
    let mut table = read_table(&path)?;
    let original = table.clone();
    if !table.contains_key("schema_version") {
        table.insert(
            "schema_version".into(),
            toml::Value::Integer(i64::from(CURRENT_SCHEMA_VERSION)),
        );
    }
    let mut changed_keys = Vec::new();
    for (key, value) in changes {
        let Some(spec) = field(key) else {
            return Err(SettingsError::bad(format!(
                "setting '{key}' is not editable through this API"
            )));
        };
        let next = toml_for_value(spec, &table, value)?;
        let storage_key = toml_key_for_field(key);
        let previous = table_value(&table, storage_key).cloned();
        if previous == next {
            continue;
        }
        set_table_value(&mut table, storage_key, next);
        changed_keys.push(key.clone());
    }
    if changed_keys.is_empty() {
        let report = Config::load_with_report(config_dir)
            .map_err(|error| SettingsError::bad(format!("cannot load uplink.toml: {error}")))?;
        let raw = read_table(&path)?;
        return Ok(SettingsUpdate {
            changed_keys,
            view: build_view(config_dir, &report.config, &raw, &report.warnings),
        });
    }
    let report = crate::init::config_doc::save_with_comments(config_dir, &original, &table, true)
        .map_err(|error| match error {
        crate::init::config_doc::ConfigDocError::Validation(msg) => SettingsError::bad(msg),
        crate::init::config_doc::ConfigDocError::Io(msg) => SettingsError::internal(msg),
    })?;
    let raw = read_table(&path)?;
    Ok(SettingsUpdate {
        changed_keys,
        view: build_view(config_dir, &report.config, &raw, &report.warnings),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::PermissionsExt;
    use std::path::PathBuf;

    fn temp_dir(tag: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "chaldea-settings-{tag}-{}-{}",
            std::process::id(),
            crate::util::now_millis()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[test]
    fn updates_whitelisted_settings_atomically_preserving_unknown_keys() {
        let dir = temp_dir("update");
        let path = dir.join("uplink.toml");
        let original = r#"schema_version = 1
cluster = "old"

[notify]
ntfy_url = "http://192.0.2.10:8080/chaldea"
unknown_future = true

[openai]
enabled = false
"#;
        std::fs::write(&path, original).unwrap();

        let changes = BTreeMap::from([
            ("openai.enabled".to_owned(), json!(true)),
            (
                "openai.hotswap.idle_unload_action".to_owned(),
                json!("sleep"),
            ),
            (
                "openai.hotswap.allowed_groups".to_owned(),
                json!(["qwen-a", "glm-b", "qwen-a"]),
            ),
            (
                "openai.hotswap.idle_unload_sleep_level".to_owned(),
                json!("2"),
            ),
            ("cluster".to_owned(), json!("sparks")),
            ("public_host".to_owned(), json!(null)),
            ("quiet_hours.start_time".to_owned(), json!("23:15")),
            ("ups.port".to_owned(), json!(3494)),
            (
                "notify.ntfy_url".to_owned(),
                json!("https://ntfy.sh/chaldea-demo"),
            ),
            ("notify.token".to_owned(), json!("secret-token")),
        ]);
        let update = update_settings(&dir, &changes).unwrap();
        assert_eq!(
            update.changed_keys,
            vec![
                "cluster",
                "notify.ntfy_url",
                "notify.token",
                "openai.enabled",
                "openai.hotswap.allowed_groups",
                "openai.hotswap.idle_unload_action",
                "openai.hotswap.idle_unload_sleep_level",
                "quiet_hours.start_time",
                "ups.port",
            ]
        );

        let parsed = Config::load(&dir).unwrap();
        assert!(parsed.openai.enabled);
        assert_eq!(parsed.openai.hotswap.idle_unload_action.as_str(), "sleep");
        assert_eq!(
            parsed.openai.hotswap.idle_unload_sleep_level,
            crate::control::SleepLevel::Level2
        );
        assert_eq!(
            parsed.openai.hotswap.allowed_groups,
            vec!["qwen-a".to_owned(), "glm-b".to_owned()]
        );
        assert_eq!(parsed.cluster.as_deref(), Some("sparks"));
        assert_eq!(parsed.public_host, None);
        assert_eq!(parsed.quiet_hours.start_time, "23:15");
        assert_eq!(parsed.ups.port, 3494);
        assert_eq!(
            parsed.notify.ntfy_url.as_deref(),
            Some("https://ntfy.sh/chaldea-demo")
        );
        assert_eq!(parsed.notify.token.as_deref(), Some("secret-token"));

        let written = std::fs::read_to_string(&path).unwrap();
        assert!(written.contains("ntfy_url = \"https://ntfy.sh/chaldea-demo\""));
        assert!(written.contains("token = \"secret-token\""));
        assert!(written.contains("unknown_future = true"));
        assert!(!written.contains("public_host"));
        assert_eq!(
            std::fs::metadata(&path).unwrap().permissions().mode() & 0o777,
            0o600
        );
        let backup = dir.join("uplink.toml.bak");
        assert_eq!(std::fs::read_to_string(&backup).unwrap(), original);
        assert_eq!(
            std::fs::metadata(&backup).unwrap().permissions().mode() & 0o777,
            0o600
        );

        // Re-applying the same values reports no changed keys and keeps the file intact.
        let repeat = BTreeMap::from([("openai.enabled".to_owned(), json!(true))]);
        let again = update_settings(&dir, &repeat).unwrap();
        assert!(again.changed_keys.is_empty());
        assert_eq!(std::fs::read_to_string(&path).unwrap(), written);
        let view = read_settings(&dir).unwrap();
        assert_eq!(view["restart_required"], true);
        let groups = view["groups"].as_array().unwrap();
        assert!(groups.iter().any(|group| group["name"] == "OpenAI Router"));
        let view_json = serde_json::to_string(&view).unwrap();
        assert!(!view_json.contains("https://ntfy.sh/chaldea-demo"));
        assert!(!view_json.contains("secret-token"));
        assert!(view_json.contains("notify.ntfy_url"));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn rejects_non_whitelisted_and_out_of_range_settings_without_writing() {
        let dir = temp_dir("reject");
        let path = dir.join("uplink.toml");
        std::fs::write(&path, "schema_version = 1\nlisten = \"127.0.0.1:7575\"\n").unwrap();
        let before = std::fs::read_to_string(&path).unwrap();
        for (key, value) in [
            ("notify.unknown", json!("secret")),
            ("notify.token_env", json!("CHALDEA_NTFY_TOKEN")),
            ("catalog.hf_program", json!("/usr/local/bin/hf")),
            ("notify.ntfy_url", json!("ftp://invalid")),
            ("openai.listen", json!("0.0.0.0:7979")),
            ("openai.enabled", json!("yes")),
            ("ups.port", json!(70_000)),
            ("openai.hotswap.idle_unload_action", json!("pause")),
            ("openai.listen", json!("not-an-address")),
            ("quiet_hours.start_time", json!("25:00")),
            ("catalog.cores_dir", json!("relative/cores")),
            ("ssh.orbit_config", json!("~/orbit.toml")),
            ("listen", json!(null)),
        ] {
            let changes = BTreeMap::from([(key.to_owned(), value)]);
            let error = update_settings(&dir, &changes).unwrap_err();
            assert_eq!(error.kind, SettingsErrorKind::BadRequest, "{key}: {error}");
        }
        assert_eq!(std::fs::read_to_string(&path).unwrap(), before);
        assert!(!dir.join("uplink.toml.bak").exists());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn settings_view_omits_config_only_executable_and_env_selectors() {
        let dir = temp_dir("config-only-view");
        std::fs::write(dir.join("uplink.toml"), "schema_version = 1\n").unwrap();
        let view = read_settings(&dir).unwrap();
        let keys: Vec<&str> = view["groups"]
            .as_array()
            .unwrap()
            .iter()
            .flat_map(|group| group["fields"].as_array().unwrap())
            .filter_map(|field| field["key"].as_str())
            .collect();
        assert!(!keys.contains(&"notify.token_env"));
        assert!(!keys.contains(&"catalog.hf_program"));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn update_settings_preserves_comments_unknown_keys_and_backup() {
        let dir = temp_dir("comments");
        let path = dir.join("uplink.toml");
        let original = "# operator note: keep this comment\n\
                        schema_version = 1\n\
                        # keep this too\n\
                        [catalog]\n\
                        cores_dir = \"/mnt/custom-cores\"\n\
                        [unknown_extension]\n\
                        keep = \"yes\"\n";
        std::fs::write(&path, original).unwrap();
        let changes = BTreeMap::from([
            (
                "notify.ntfy_url".to_owned(),
                json!("http://192.0.2.10:8080/chaldea"),
            ),
            ("catalog.cores_dir".to_owned(), json!("/mnt/custom-cores")),
        ]);
        update_settings(&dir, &changes).unwrap();
        let updated = std::fs::read_to_string(&path).unwrap();
        assert!(
            updated.contains("# operator note: keep this comment"),
            "{updated}"
        );
        assert!(updated.contains("# keep this too"), "{updated}");
        assert!(updated.contains("keep = \"yes\""), "{updated}");
        assert!(dir.join("uplink.toml.bak").exists());

        let second = BTreeMap::from([("openai.require_auth".to_owned(), json!(false))]);
        update_settings(&dir, &second).unwrap();
        let updated = std::fs::read_to_string(&path).unwrap();
        assert!(
            updated.contains("# operator note: keep this comment"),
            "{updated}"
        );
        assert!(updated.contains("keep = \"yes\""), "{updated}");
        assert!(updated.contains("require_auth = false"), "{updated}");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn update_settings_preserves_catalog_source_reordering_and_row_comments() {
        let dir = temp_dir("reorder-sources");
        let path = dir.join("uplink.toml");
        std::fs::write(
            &path,
            "# recipe sources\n\
             schema_version = 1\n\
             [[catalog.recipes]]\n\
             # main source comment\n\
             name = \"main\"\n\
             repo = \"local-inference-lab/hyperflare-recipes\"\n\
             branch = \"main\"\n\
             [[catalog.recipes]]\n\
             # fork row comment\n\
             name = \"fork\"\n\
             local_path = \"/srv/recipes\"\n\
             branch = \"main\"\n",
        )
        .unwrap();
        let changed = BTreeMap::from([(
            "catalog.recipes".to_owned(),
            json!([
                {
                    "name": "fork",
                    "repo": null,
                    "branch": "dev",
                    "local_path": "/srv/recipes",
                    "baseline": null
                },
                {
                    "name": "main",
                    "repo": "local-inference-lab/hyperflare-recipes",
                    "branch": "main",
                    "local_path": null,
                    "baseline": null
                }
            ]),
        )]);
        let update = update_settings(&dir, &changed).unwrap();
        assert_eq!(update.changed_keys, vec!["catalog.recipes"]);
        let rendered = std::fs::read_to_string(&path).unwrap();
        assert!(rendered.contains("# main source comment"), "{rendered}");
        assert!(rendered.contains("# fork row comment"), "{rendered}");
        let fork_at = rendered.find("name = \"fork\"").unwrap();
        let main_at = rendered.find("name = \"main\"").unwrap();
        assert!(fork_at < main_at, "row order not saved:\n{rendered}");
        let parsed = Config::load(&dir).unwrap();
        assert_eq!(parsed.catalog.recipes[0].name, "fork");
        assert_eq!(parsed.catalog.recipes[0].branch, "dev");
        assert_eq!(parsed.catalog.recipes[1].name, "main");
        assert_eq!(parsed.catalog.recipes[1].branch, "main");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn updates_catalog_source_tables_and_rejects_malformed_rows() {
        let dir = temp_dir("sources");
        let path = dir.join("uplink.toml");
        std::fs::write(&path, "schema_version = 1\n").unwrap();
        let changes = BTreeMap::from([
            (
                "catalog.recipes".to_owned(),
                json!([
                    {
                        "name": "main",
                        "repo": "local-inference-lab/hyperflare-recipes",
                        "branch": "main",
                        "local_path": null,
                        "baseline": true
                    },
                    {
                        "name": "fork",
                        "repo": null,
                        "branch": "dev",
                        "local_path": "/tmp/recipe-fork",
                        "baseline": false
                    }
                ]),
            ),
            (
                "catalog.cores".to_owned(),
                json!([
                    {"name": "lab", "org": "local-inference-lab", "repo": null},
                    {"name": "mirror", "org": null, "repo": "Org/Model-FLARE"}
                ]),
            ),
        ]);
        let update = update_settings(&dir, &changes).unwrap();
        assert_eq!(
            update.changed_keys,
            vec!["catalog.cores", "catalog.recipes"]
        );

        let parsed = Config::load(&dir).unwrap();
        assert_eq!(parsed.catalog.recipes.len(), 2);
        assert_eq!(parsed.catalog.recipes[1].name, "fork");
        assert_eq!(parsed.catalog.recipes[1].branch, "dev");
        assert_eq!(
            parsed.catalog.recipes[1].local_path.as_deref(),
            Some(std::path::Path::new("/tmp/recipe-fork"))
        );
        assert_eq!(parsed.catalog.recipes[1].baseline, Some(false));
        assert_eq!(parsed.catalog.cores.len(), 2);
        assert_eq!(parsed.catalog.cores[1].name, "mirror");
        assert_eq!(
            parsed.catalog.cores[1].repo.as_deref(),
            Some("Org/Model-FLARE")
        );

        let view = read_settings(&dir).unwrap();
        let catalog = view["groups"]
            .as_array()
            .unwrap()
            .iter()
            .find(|group| group["name"] == "Catalog")
            .unwrap();
        let recipes_field = catalog["fields"]
            .as_array()
            .unwrap()
            .iter()
            .find(|field| field["key"] == "catalog.recipes")
            .unwrap();
        assert_eq!(recipes_field["kind"], "table_list");
        assert_eq!(recipes_field["value"][1]["name"], "fork");
        assert_eq!(recipes_field["columns"][0]["key"], "name");
        assert_eq!(recipes_field["columns"][2]["default"], "main");

        let invalid = [
            (
                "catalog.recipes",
                json!([{"name": "main", "branch": "main"}]),
            ),
            (
                "catalog.recipes",
                json!([
                    {"name": "dup", "repo": "a/b", "branch": "main"},
                    {"name": "dup", "repo": "c/d", "branch": "main"}
                ]),
            ),
            (
                "catalog.recipes",
                json!([{"name": "main", "repo": "a/b", "branch": "ma in"}]),
            ),
            (
                "catalog.recipes",
                json!([{"name": "main", "repo": "a/b", "branch": "main", "extra": 1}]),
            ),
            ("catalog.cores", json!([{"name": "empty"}])),
            (
                "catalog.cores",
                json!([{"name": "bad", "org": "Org", "repo": 42}]),
            ),
        ];
        for (key, value) in invalid {
            let error =
                update_settings(&dir, &BTreeMap::from([(key.to_owned(), value)])).unwrap_err();
            assert_eq!(error.kind, SettingsErrorKind::BadRequest, "{key}: {error}");
        }

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn aurora_mock_settings_fixture_matches_exported_view() {
        let dir = temp_dir("fixture-parity");
        std::fs::write(dir.join("uplink.toml"), "schema_version = 1\n").unwrap();
        let live = read_settings(&dir).unwrap();
        let fixture: Value = serde_json::from_str(include_str!(
            "../../aurora/src/lib/server/mock-settings-fixture.json"
        ))
        .unwrap();
        assert_eq!(
            live["groups"], fixture["groups"],
            "Aurora mock-settings-fixture.json is stale; regenerate it from GET /api/settings defaults"
        );
        assert_eq!(
            fixture["settings_path"],
            json!("/home/operator/.config/chaldea/uplink.toml")
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn single_pass_validation_maps_validation_to_bad_request_and_io_to_internal() {
        let dir = temp_dir("single-pass-errors");
        let path = dir.join("uplink.toml");
        // Existing file has schema_version = 0 -> Config::parse_str rejects during save_with_comments.
        std::fs::write(&path, "schema_version = 0\n").unwrap();
        let changes = BTreeMap::from([("cluster".to_owned(), json!("sparks"))]);
        let err = update_settings(&dir, &changes).unwrap_err();
        assert_eq!(err.kind, SettingsErrorKind::BadRequest, "{err}");

        // Non-directory path causes an I/O failure -> Internal (500).
        let blocking = dir.join("not-a-directory");
        std::fs::write(&blocking, "file").unwrap();
        let err = update_settings(&blocking, &changes).unwrap_err();
        assert_eq!(err.kind, SettingsErrorKind::Internal, "{err}");

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn astrolabe_settings_allow_output_dir_and_timeout_but_reject_program() {
        let dir = temp_dir("astrolabe");
        std::fs::write(dir.join("uplink.toml"), "schema_version = 1\n").unwrap();

        let update = update_settings(
            &dir,
            &BTreeMap::from([
                (
                    "astrolabe.output_dir".to_owned(),
                    json!("/var/lib/chaldea/artifacts"),
                ),
                ("astrolabe.timeout_seconds".to_owned(), json!(900)),
            ]),
        )
        .unwrap();
        assert_eq!(
            update.changed_keys,
            vec!["astrolabe.output_dir", "astrolabe.timeout_seconds"]
        );
        let cfg = Config::load(&dir).unwrap();
        assert_eq!(
            cfg.astrolabe.configured_output_dir(),
            Some(PathBuf::from("/var/lib/chaldea/artifacts"))
        );
        assert_eq!(cfg.astrolabe.timeout_seconds, 900);

        // Clear output_dir back to default.
        update_settings(
            &dir,
            &BTreeMap::from([("astrolabe.output_dir".to_owned(), json!(null))]),
        )
        .unwrap();
        assert_eq!(
            Config::load(&dir)
                .unwrap()
                .astrolabe
                .configured_output_dir(),
            None
        );

        // Reject astrolabe.program and relative output_dir.
        for (key, value) in [
            ("astrolabe.program", json!("/tmp/evil-bin")),
            ("astrolabe.output_dir", json!("relative/artifacts")),
            ("astrolabe.output_dir", json!("/var/../etc")),
            ("astrolabe.timeout_seconds", json!(5)),
        ] {
            let err =
                update_settings(&dir, &BTreeMap::from([(key.to_owned(), value)])).unwrap_err();
            assert_eq!(err.kind, SettingsErrorKind::BadRequest, "{key}: {err}");
        }

        let view = read_settings(&dir).unwrap();
        let keys: Vec<&str> = view["groups"]
            .as_array()
            .unwrap()
            .iter()
            .flat_map(|g| g["fields"].as_array().unwrap())
            .filter_map(|f| f["key"].as_str())
            .collect();
        assert!(keys.contains(&"astrolabe.output_dir"));
        assert!(keys.contains(&"astrolabe.timeout_seconds"));
        assert!(!keys.contains(&"astrolabe.program"));

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn gateway_hooks_crud_preserves_command_hooks_and_env_headers_and_rejects_forbidden_fields() {
        let dir = temp_dir("gateway-hooks");
        let path = dir.join("uplink.toml");
        std::fs::write(
            &path,
            r#"schema_version = 1

[[gateway_hook]]
name = "bifrost-refresh"
enabled = true
kind = "webhook"
url = "http://192.0.2.20:8080/refresh"
method = "POST"
payload = "empty"
token = "old-secret-token"
token_env = "BIFROST_TOKEN"
timeout_seconds = 10
[gateway_hook.headers]
X-Custom = "secret-inline-header"
[gateway_hook.header_envs]
Authorization = "BIFROST_AUTH_HEADER"

[[gateway_hook]]
name = "local-script"
enabled = true
kind = "command"
command = ["/usr/local/bin/sync-gateway", "--reload"]
timeout_seconds = 15
"#,
        )
        .unwrap();

        // 1. Read view exposes webhook fields + readonly command hook with zero leaked secrets.
        let view = read_settings(&dir).unwrap();
        let view_json = serde_json::to_string(&view).unwrap();
        assert!(!view_json.contains("old-secret-token"));
        assert!(!view_json.contains("secret-inline-header"));
        let gw_group = view["groups"]
            .as_array()
            .unwrap()
            .iter()
            .find(|g| g["name"] == "Gateway Hooks")
            .unwrap();
        let hooks_field = &gw_group["fields"][0];
        assert_eq!(hooks_field["key"], "gateway_hooks");
        assert_eq!(hooks_field["kind"], "gateway_hooks");
        let rows = hooks_field["value"].as_array().unwrap();
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0]["name"], "bifrost-refresh");
        assert_eq!(rows[0]["readonly"], false);
        assert_eq!(rows[0]["has_token"], true);
        assert_eq!(rows[0]["token_env"], "BIFROST_TOKEN");
        assert_eq!(rows[0]["header_envs"], json!(["Authorization"]));
        assert_eq!(rows[0]["inline_headers"], json!(["X-Custom"]));
        assert_eq!(rows[1]["name"], "local-script");
        assert_eq!(rows[1]["kind"], "command");
        assert_eq!(rows[1]["readonly"], true);
        assert_eq!(
            rows[1]["command_summary"],
            "/usr/local/bin/sync-gateway (1 args)"
        );

        // 2. Rename webhook keeping token, token_env, headers, header_envs, and command hook intact,
        //    plus add a second webhook with a new token.
        let update = update_settings(
            &dir,
            &BTreeMap::from([(
                "gateway_hooks".to_owned(),
                json!([
                    {
                        "original_name": "bifrost-refresh",
                        "name": "bifrost-v2",
                        "enabled": true,
                        "url": "http://192.0.2.21:8080/refresh",
                        "method": "put",
                        "payload": "EMPTY",
                        "timeout_seconds": 12
                    },
                    {
                        "name": "metrics-hook",
                        "enabled": false,
                        "url": "https://198.51.100.5/hook",
                        "method": "POST",
                        "payload": "chaldea",
                        "timeout_seconds": 5,
                        "token": "new-hook-token"
                    }
                ]),
            )]),
        )
        .unwrap();
        assert_eq!(update.changed_keys, vec!["gateway_hooks"]);

        let cfg = Config::load(&dir).unwrap();
        assert_eq!(cfg.gateway_hooks.len(), 3);
        let renamed = &cfg.gateway_hooks[0];
        assert_eq!(renamed.name, "bifrost-v2");
        assert_eq!(renamed.method, "PUT");
        assert_eq!(renamed.payload, crate::config::GatewayHookPayload::Empty);
        assert_eq!(renamed.token.as_deref(), Some("old-secret-token"));
        assert_eq!(renamed.token_env.as_deref(), Some("BIFROST_TOKEN"));
        assert_eq!(
            renamed.headers.get("X-Custom").map(String::as_str),
            Some("secret-inline-header")
        );
        assert_eq!(
            renamed.header_envs.get("Authorization").map(String::as_str),
            Some("BIFROST_AUTH_HEADER")
        );
        assert_eq!(cfg.gateway_hooks[1].name, "metrics-hook");
        assert_eq!(
            cfg.gateway_hooks[1].token.as_deref(),
            Some("new-hook-token")
        );
        // Preserved command hook untouched.
        assert_eq!(cfg.gateway_hooks[2].name, "local-script");
        assert_eq!(cfg.gateway_hooks[2].kind, GatewayHookKind::Command);
        assert_eq!(
            cfg.gateway_hooks[2].command,
            vec!["/usr/local/bin/sync-gateway", "--reload"]
        );

        // 3. Clear token on bifrost-v2 and delete metrics-hook; command hook still preserved.
        update_settings(
            &dir,
            &BTreeMap::from([(
                "gateway_hooks".to_owned(),
                json!([
                    {
                        "original_name": "bifrost-v2",
                        "name": "bifrost-v2",
                        "enabled": true,
                        "url": "http://192.0.2.21:8080/refresh",
                        "method": "PUT",
                        "payload": "empty",
                        "timeout_seconds": 12,
                        "clear_token": true
                    }
                ]),
            )]),
        )
        .unwrap();
        let cfg = Config::load(&dir).unwrap();
        assert_eq!(cfg.gateway_hooks.len(), 2);
        assert_eq!(cfg.gateway_hooks[0].token, None);
        assert_eq!(
            cfg.gateway_hooks[0].token_env.as_deref(),
            Some("BIFROST_TOKEN")
        );
        assert_eq!(cfg.gateway_hooks[1].name, "local-script");

        // 4. Reject forbidden fields (`kind`, `command`, `token_env`, `header_envs`, `headers`),
        //    command-name collisions, bad URLs/methods/timeouts.
        for bad in [
            json!([{"name": "x", "enabled": true, "kind": "command", "url": "http://192.0.2.1/h", "method": "POST", "payload": "empty", "timeout_seconds": 5}]),
            json!([{"name": "x", "enabled": true, "command": ["/bin/sh"], "url": "http://192.0.2.1/h", "method": "POST", "payload": "empty", "timeout_seconds": 5}]),
            json!([{"name": "x", "enabled": true, "token_env": "EVIL", "url": "http://192.0.2.1/h", "method": "POST", "payload": "empty", "timeout_seconds": 5}]),
            json!([{"name": "x", "enabled": true, "header_envs": {"A": "B"}, "url": "http://192.0.2.1/h", "method": "POST", "payload": "empty", "timeout_seconds": 5}]),
            json!([{"name": "local-script", "enabled": true, "url": "http://192.0.2.1/h", "method": "POST", "payload": "empty", "timeout_seconds": 5}]),
            json!([{"name": "bad-url", "enabled": true, "url": "ftp://192.0.2.1/h", "method": "POST", "payload": "empty", "timeout_seconds": 5}]),
            json!([{"name": "bad-method", "enabled": true, "url": "http://192.0.2.1/h", "method": "DELETE", "payload": "empty", "timeout_seconds": 5}]),
            json!([{"name": "bad-timeout", "enabled": true, "url": "http://192.0.2.1/h", "method": "POST", "payload": "empty", "timeout_seconds": 99}]),
        ] {
            let err = update_settings(&dir, &BTreeMap::from([("gateway_hooks".to_owned(), bad)]))
                .unwrap_err();
            assert_eq!(err.kind, SettingsErrorKind::BadRequest, "{err}");
        }

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn gateway_hooks_disambiguated_rename_preserves_secrets_and_rejects_hash_in_new_name() {
        let dir = temp_dir("gateway-hooks-disambig");
        let path = dir.join("uplink.toml");
        std::fs::write(
            &path,
            r#"schema_version = 1

[[gateway_hook]]
name = "bifrost"
enabled = true
kind = "webhook"
url = "http://192.0.2.20:8080/primary"
method = "POST"
payload = "chaldea"
token = "primary-secret"
token_env = "PRIMARY_TOKEN"
[gateway_hook.header_envs]
X-Primary = "PRIMARY_HDR_ENV"

[[gateway_hook]]
name = "bifrost"
enabled = true
kind = "webhook"
url = "http://192.0.2.21:8080/secondary"
method = "POST"
payload = "empty"
token = "secondary-secret"
token_env = "SECONDARY_TOKEN"
[gateway_hook.headers]
X-Inline = "secondary-inline"
[gateway_hook.header_envs]
Authorization = "SECONDARY_AUTH_ENV"
"#,
        )
        .unwrap();

        // GET /api/settings reports disambiguated names "bifrost" and "bifrost#2".
        let view = read_settings(&dir).unwrap();
        let gw_group = view["groups"]
            .as_array()
            .unwrap()
            .iter()
            .find(|g| g["name"] == "Gateway Hooks")
            .unwrap();
        let rows = gw_group["fields"][0]["value"].as_array().unwrap();
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0]["name"], "bifrost");
        assert_eq!(rows[1]["name"], "bifrost#2");

        // Submitting a new hook name containing '#' is rejected with BadRequest.
        let err = update_settings(
            &dir,
            &BTreeMap::from([(
                "gateway_hooks".to_owned(),
                json!([
                    {
                        "original_name": "bifrost#2",
                        "name": "bifrost#2",
                        "enabled": true,
                        "url": "http://192.0.2.21:8080/secondary",
                        "method": "POST",
                        "payload": "empty",
                        "timeout_seconds": 10
                    }
                ]),
            )]),
        )
        .unwrap_err();
        assert_eq!(err.kind, SettingsErrorKind::BadRequest);
        assert!(err.message.contains("'#'"), "{err}");

        // Renaming "bifrost#2" -> "bifrost-secondary" via original_name preserves its exact
        // token, token_env, headers, and header_envs (and keeps the first hook's secrets intact).
        update_settings(
            &dir,
            &BTreeMap::from([(
                "gateway_hooks".to_owned(),
                json!([
                    {
                        "original_name": "bifrost",
                        "name": "bifrost",
                        "enabled": true,
                        "url": "http://192.0.2.20:8080/primary",
                        "method": "POST",
                        "payload": "chaldea",
                        "timeout_seconds": 10
                    },
                    {
                        "original_name": "bifrost#2",
                        "name": "bifrost-secondary",
                        "enabled": true,
                        "url": "http://192.0.2.21:8080/secondary",
                        "method": "POST",
                        "payload": "empty",
                        "timeout_seconds": 10
                    }
                ]),
            )]),
        )
        .unwrap();

        let cfg = Config::load(&dir).unwrap();
        assert_eq!(cfg.gateway_hooks.len(), 2);
        assert_eq!(cfg.gateway_hooks[0].name, "bifrost");
        assert_eq!(
            cfg.gateway_hooks[0].token.as_deref(),
            Some("primary-secret")
        );
        assert_eq!(
            cfg.gateway_hooks[0]
                .header_envs
                .get("X-Primary")
                .map(String::as_str),
            Some("PRIMARY_HDR_ENV")
        );

        assert_eq!(cfg.gateway_hooks[1].name, "bifrost-secondary");
        assert_eq!(
            cfg.gateway_hooks[1].token.as_deref(),
            Some("secondary-secret")
        );
        assert_eq!(
            cfg.gateway_hooks[1].token_env.as_deref(),
            Some("SECONDARY_TOKEN")
        );
        assert_eq!(
            cfg.gateway_hooks[1]
                .headers
                .get("X-Inline")
                .map(String::as_str),
            Some("secondary-inline")
        );
        assert_eq!(
            cfg.gateway_hooks[1]
                .header_envs
                .get("Authorization")
                .map(String::as_str),
            Some("SECONDARY_AUTH_ENV")
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn notify_settings_reject_bare_urls_trailing_slashes_and_bearer_prefix() {
        let dir = temp_dir("notify-validation");
        let path = dir.join("uplink.toml");
        std::fs::write(&path, "schema_version = 1\n").unwrap();

        for bad_url in [
            "https://ntfy.example.com",
            "https://ntfy.example.com/",
            "https://ntfy.example.com/chaldea/",
            "https://ntfy.example.com//chaldea",
            "https://ntfy.example.com/bad.topic!",
        ] {
            let err = update_settings(
                &dir,
                &BTreeMap::from([("notify.ntfy_url".to_owned(), json!(bad_url))]),
            )
            .unwrap_err();
            assert_eq!(err.kind, SettingsErrorKind::BadRequest, "{bad_url}: {err}");
            assert!(
                err.message.contains("topic path"),
                "{bad_url}: {}",
                err.message
            );
        }

        for bad_token in ["Bearer tk_123", "bearer tk_123", "  BEARER   tk_123"] {
            let err = update_settings(
                &dir,
                &BTreeMap::from([("notify.token".to_owned(), json!(bad_token))]),
            )
            .unwrap_err();
            assert_eq!(
                err.kind,
                SettingsErrorKind::BadRequest,
                "{bad_token}: {err}"
            );
            assert!(
                err.message.contains("without a leading 'Bearer ' prefix"),
                "{bad_token}: {}",
                err.message
            );
        }

        // Valid reverse-proxy topic path and raw token succeed, and view reports formats.
        let ok = update_settings(
            &dir,
            &BTreeMap::from([
                (
                    "notify.ntfy_url".to_owned(),
                    json!("https://proxy.example.com/ntfy/chaldea"),
                ),
                ("notify.token".to_owned(), json!("tk_raw_valid")),
            ]),
        )
        .unwrap();
        assert_eq!(ok.changed_keys, vec!["notify.ntfy_url", "notify.token"]);

        let view = read_settings(&dir).unwrap();
        let notify_group = view["groups"]
            .as_array()
            .unwrap()
            .iter()
            .find(|g| g["name"] == "Notifications")
            .unwrap();
        let fields = notify_group["fields"].as_array().unwrap();
        let url_field = fields
            .iter()
            .find(|f| f["key"] == "notify.ntfy_url")
            .unwrap();
        let token_field = fields.iter().find(|f| f["key"] == "notify.token").unwrap();
        assert_eq!(url_field["format"], "ntfy_topic_url");
        assert_eq!(token_field["format"], "bearer_token");

        let _ = std::fs::remove_dir_all(&dir);
    }
}
