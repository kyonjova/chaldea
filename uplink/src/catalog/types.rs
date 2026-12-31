use super::*;

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct DraftCheckpoint {
    pub name: String,
    pub repository: String,
    pub revision: String,
    pub hf_command: String,
}

#[derive(Clone, Debug, Serialize, PartialEq, Eq)]
pub struct RawRecipeEntry {
    pub recipe: String,
    pub alias: String,
    pub served_model_name: String,
    pub repository: String,
    pub revision: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub architecture: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub context: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub stored_bytes: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub device_bytes: Option<u64>,
    pub tp_sizes: Vec<u32>,
    pub has_engram: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub modality: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub config_sha256: Option<String>,
    #[serde(skip_serializing)]
    pub draft_repos: Vec<(String, String, String)>,
}

#[derive(Clone, Debug, Serialize)]
pub struct SourceStatus {
    pub name: String,
    pub repo: Option<String>,
    pub branch: String,
    pub local_path: Option<PathBuf>,
    pub ok: bool,
    pub recipe_count: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

#[derive(Clone, Debug, Serialize)]
pub struct RecipeCatalogItem {
    pub recipe: String,
    pub alias: String,
    pub served_model_name: String,
    pub repository: String,
    pub revision: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub architecture: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub context: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub stored_bytes: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub device_bytes: Option<u64>,
    pub tp_sizes: Vec<u32>,
    pub has_engram: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub modality: Option<String>,
    /// Ready-to-run `ignition-diffusion export` command for diffusion/omni recipes.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub export_command: Option<String>,
    /// Origin badge: `"main"`, `"fork_new"`, or `"fork_override"`.
    pub source_kind: &'static str,
    pub source_name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub overrides_repository: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub overrides_revision: Option<String>,
    pub local_only: bool,
    pub dir_name: String,
    pub target_dir: PathBuf,
    pub hf_command: String,
    pub draft_checkpoints: Vec<DraftCheckpoint>,
    /// `up_to_date`, `update_available`, `present_unverified`, `not_downloaded`, or `local_only`.
    pub local_status: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub installed_revision: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub local_bytes: Option<u64>,
}

#[derive(Clone, Debug, Serialize)]
pub struct LocalModelDir {
    pub dir_name: String,
    pub path: PathBuf,
    pub bytes: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub repository: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub revision: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub source: Option<String>,
}

#[derive(Clone, Debug, Serialize)]
pub struct CatalogResponse {
    pub models_dir: PathBuf,
    pub disk_total_bytes: Option<u64>,
    pub disk_free_bytes: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub is_network_fs: Option<bool>,
    pub fetched_at: u64,
    pub sources: Vec<SourceStatus>,
    pub recipes: Vec<RecipeCatalogItem>,
    pub local_dirs: Vec<LocalModelDir>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(super) struct DownloadSidecar {
    pub(super) repository: String,
    pub(super) revision: String,
    /// Resolved commit hash of the downloaded snapshot, read from HF's local-dir metadata.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) commit: Option<String>,
    #[serde(default)]
    pub(super) source: Option<String>,
    pub(super) downloaded_at: u64,
}

#[derive(Clone)]
pub(super) struct CachedFetch {
    pub(super) at: Instant,
    pub(super) fetched_at: u64,
    pub(super) sources: Vec<SourceStatus>,
    pub(super) diffed: Vec<DiffedEntry>,
}

#[derive(Clone)]
pub(super) struct DiffedEntry {
    pub(super) entry: RawRecipeEntry,
    pub(super) source_name: String,
    pub(super) source_kind: &'static str,
    pub(super) overrides_repository: Option<String>,
    pub(super) overrides_revision: Option<String>,
}

#[derive(Clone, Debug, Serialize)]
pub struct CoreBranchVariant {
    pub revision: String,
    pub platform: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tp_size: Option<u32>,
    pub archive: bool,
    pub target_commit: String,
    pub matches_cluster: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub compat_note: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub total_bytes: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub file_count: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub has_engram: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub has_publisher_json: Option<bool>,
    pub dir_name: String,
    pub flare_command: String,
    pub hf_command: String,
    pub local_status: &'static str,
    /// Whether `local_status` was established from a commit comparison (local and remote commit
    /// hashes both known) rather than a branch-name/revision fallback.
    #[serde(default)]
    pub local_status_verified: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub local_commit: Option<String>,
    /// Cluster Spark nodes that currently hold a matching core in their local Orbit NVMe cache.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub cached_on_nodes: Vec<String>,
}

#[derive(Clone, Debug, Serialize)]
pub struct CoreRepoEntry {
    pub repository: String,
    pub source_name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub requested_revision: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub base_model: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub license: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_modified: Option<String>,
    pub likes: u64,
    pub gated: bool,
    pub tags: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub modality: Option<String>,
    pub platforms: Vec<String>,
    pub variants: Vec<CoreBranchVariant>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq)]
pub struct CatalogSearchModelItem {
    pub id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub publisher: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub downloads: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub likes: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_modified: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub tags: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub platforms: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub deployments: Vec<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub verified: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gated: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    #[serde(flatten)]
    pub extra: BTreeMap<String, Value>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct UpstreamModelsSearchOutput {
    #[serde(default)]
    pub query: Option<String>,
    #[serde(default)]
    pub platform: Option<String>,
    #[serde(default)]
    pub single_gpu_only: Option<bool>,
    #[serde(default)]
    pub tensor_parallel: Option<u32>,
    #[serde(default)]
    pub topology: Option<String>,
    #[serde(default)]
    pub filtered: bool,
    #[serde(default)]
    pub metadata: Option<Value>,
    #[serde(default)]
    pub hidden: Option<Value>,
    #[serde(default)]
    pub models: Vec<CatalogSearchModelItem>,
}

#[derive(Clone, Debug, Serialize)]
pub struct CatalogModelsSearchResponse {
    pub supported: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub query: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub platform: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub single_gpu_only: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tensor_parallel: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub topology: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub filtered: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub metadata: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub hidden: Option<Value>,
    pub models: Vec<CatalogSearchModelItem>,
}

impl CatalogModelsSearchResponse {
    pub fn unsupported() -> Self {
        Self {
            supported: false,
            reason: Some("requires HyperFlare v0.8.0+".to_owned()),
            query: None,
            platform: None,
            single_gpu_only: None,
            tensor_parallel: None,
            topology: None,
            filtered: None,
            metadata: None,
            hidden: None,
            models: Vec::new(),
        }
    }
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CoreDescribeRequest {
    pub core: String,
    #[serde(default)]
    pub node: Option<String>,
    #[serde(default)]
    pub deployment: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct ReasoningEffortSpec {
    pub values: Vec<String>,
    pub default_value: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct CapturedDraftDepthSpec {
    pub draft_tokens: u32,
    #[serde(default)]
    pub batch_capacities: Vec<u64>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct CoreDescribeResponse {
    pub core: String,
    pub node: String,
    pub deployment: Option<String>,
    pub deployments: Vec<String>,
    pub reasoning: Option<Value>,
    pub reasoning_effort: Option<ReasoningEffortSpec>,
    pub speech: Option<Value>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub captured_draft_depths: Vec<CapturedDraftDepthSpec>,
    pub raw: Value,
}

#[derive(Clone, Debug, Serialize)]
pub struct CoreSourceStatus {
    pub name: String,
    pub org: Option<String>,
    pub repo: Option<String>,
    pub ok: bool,
    pub repo_count: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

#[derive(Clone, Debug, Serialize)]
pub struct CoreCatalogResponse {
    pub cluster_platform: Option<String>,
    pub cluster_gpus: usize,
    pub cores_dir: PathBuf,
    pub flare_core_cache: PathBuf,
    pub disk_total_bytes: Option<u64>,
    pub disk_free_bytes: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub is_network_fs: Option<bool>,
    pub fetched_at: u64,
    pub sources: Vec<CoreSourceStatus>,
    pub repos: Vec<CoreRepoEntry>,
    pub local_dirs: Vec<LocalModelDir>,
}

#[derive(Clone)]
pub(super) struct CachedCoreCatalog {
    pub(super) at: Instant,
    pub(super) fetched_at: u64,
    pub(super) sources: Vec<CoreSourceStatus>,
    pub(super) repos: Vec<CoreRepoEntry>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DownloadState {
    Running,
    Succeeded,
    Failed,
    Cancelled,
}

impl DownloadState {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Running => "running",
            Self::Succeeded => "succeeded",
            Self::Failed => "failed",
            Self::Cancelled => "cancelled",
        }
    }
}

impl std::fmt::Display for DownloadState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DownloadMode {
    Hf,
    Flare,
    OrbitPush,
    Relocate,
}

impl DownloadMode {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Hf => "hf",
            Self::Flare => "flare",
            Self::OrbitPush => "orbit_push",
            Self::Relocate => "relocate",
        }
    }
}

impl std::fmt::Display for DownloadMode {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DownloadTarget {
    Models,
    Cores,
    FlareCache,
    OrbitNodes,
}

impl DownloadTarget {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Models => "models",
            Self::Cores => "cores",
            Self::FlareCache => "flare_cache",
            Self::OrbitNodes => "orbit_nodes",
        }
    }
}

impl std::fmt::Display for DownloadTarget {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct DownloadJob {
    pub id: u64,
    pub state: DownloadState,
    /// Transfer backend: [`DownloadMode::Hf`] (`hf download --local-dir`),
    /// [`DownloadMode::Flare`] (`flare download --revision`), or
    /// [`DownloadMode::OrbitPush`] (`flare orbit push --to ...`).
    pub mode: DownloadMode,
    /// Storage destination tier ([`DownloadTarget::Models`], [`DownloadTarget::Cores`],
    /// [`DownloadTarget::FlareCache`], or [`DownloadTarget::OrbitNodes`]).
    pub target: DownloadTarget,
    pub repository: String,
    pub revision: String,
    pub dir_name: String,
    pub target_dir: PathBuf,
    /// Ordered target Spark nodes when `mode == DownloadMode::OrbitPush`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub target_nodes: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub roce_flag: Option<String>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub roce_proxy: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub transfer_streams: Option<u8>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub warnings: Vec<String>,
    pub requested_by: String,
    pub started_at: u64,
    pub finished_at: Option<u64>,
    pub error: Option<String>,
    #[serde(default)]
    pub log: Vec<String>,
}

#[derive(Clone, Debug)]
pub enum JobSlotEvent<J> {
    Line { job: u64, line: String },
    State(Box<J>),
}

pub type DownloadEvent = JobSlotEvent<DownloadJob>;

pub fn job_slot_event_to_json<J: Serialize>(ev: &JobSlotEvent<J>) -> (&'static str, Value) {
    match ev {
        JobSlotEvent::Line { job, line } => ("line", json!({ "job": job, "line": line })),
        JobSlotEvent::State(job) => ("state", json!(job)),
    }
}

pub(super) trait TrackedJob: Clone + Serialize + for<'de> Deserialize<'de> {
    fn id(&self) -> u64;
    fn is_running(&self) -> bool;
    fn log_mut(&mut self) -> &mut Vec<String>;
    fn mark_interrupted(&mut self, reason: &str, log_line: &str);
}

impl TrackedJob for DownloadJob {
    fn id(&self) -> u64 {
        self.id
    }
    fn is_running(&self) -> bool {
        self.state == DownloadState::Running
    }
    fn log_mut(&mut self) -> &mut Vec<String> {
        &mut self.log
    }
    fn mark_interrupted(&mut self, reason: &str, log_line: &str) {
        self.state = DownloadState::Failed;
        self.finished_at = Some(now_millis());
        self.error = Some(reason.to_owned());
        self.log.push(log_line.to_owned());
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(bound(deserialize = "J: serde::Deserialize<'de>"))]
struct PersistedSlot<J> {
    #[serde(default)]
    next_id: u64,
    #[serde(default)]
    current: Option<J>,
    #[serde(default)]
    history: Vec<J>,
}

struct SlotInner<J> {
    next_id: u64,
    current: Option<J>,
    history: Vec<J>,
    cancel_tx: Option<watch::Sender<Option<String>>>,
    lease: Option<crate::api::FleetLeaseGuard>,
}

impl<J> Default for SlotInner<J> {
    fn default() -> Self {
        Self {
            next_id: 0,
            current: None,
            history: Vec::new(),
            cancel_tx: None,
            lease: None,
        }
    }
}

/// Shared single-slot durable job tracker used by downloads/relocate and Ignition builds.
/// Preserves strict lock ordering (`JobShell::persist_lock` -> `inner`) and atomic `0600` writes.
pub(super) struct PersistedJobSlot<J: TrackedJob> {
    inner: Mutex<SlotInner<J>>,
    shell: crate::util::JobShell<JobSlotEvent<J>>,
    filename: &'static str,
    max_log_lines: usize,
    max_history: usize,
}

impl<J: TrackedJob> PersistedJobSlot<J> {
    pub(super) fn memory(filename: &'static str, max_log_lines: usize, max_history: usize) -> Self {
        Self {
            inner: Mutex::new(SlotInner::default()),
            shell: crate::util::JobShell::new(None, 256),
            filename,
            max_log_lines,
            max_history,
        }
    }

    pub(super) fn open(
        state_directory: &Path,
        filename: &'static str,
        max_log_lines: usize,
        max_history: usize,
        restart_log: &str,
    ) -> Self {
        let persist_path = state_directory.join(filename);
        let mut inner = SlotInner::<J>::default();

        if let Ok(raw) = fs::read_to_string(&persist_path) {
            match serde_json::from_str::<PersistedSlot<J>>(&raw) {
                Ok(mut persisted) => {
                    let mut next_id = persisted.next_id;
                    if let Some(cur) = &persisted.current {
                        next_id = next_id.max(cur.id());
                    }
                    for h in &persisted.history {
                        next_id = next_id.max(h.id());
                    }
                    persisted.history.truncate(max_history);
                    let mut changed = false;
                    if let Some(cur) = persisted.current.as_mut()
                        && cur.is_running()
                    {
                        if cur.log_mut().len() >= max_log_lines {
                            cur.log_mut().remove(0);
                        }
                        cur.mark_interrupted(
                            "interrupted by Uplink restart before completion",
                            restart_log,
                        );
                        persisted.history.insert(0, cur.clone());
                        persisted.history.truncate(max_history);
                        changed = true;
                    }
                    inner.next_id = next_id;
                    inner.current = persisted.current;
                    inner.history = persisted.history;
                    if changed {
                        let snap = PersistedSlot {
                            next_id: inner.next_id,
                            current: inner.current.clone(),
                            history: inner.history.clone(),
                        };
                        if let Err(err) =
                            crate::config::write_atomic_json_0600(&persist_path, &snap)
                        {
                            tracing::warn!(
                                path = %persist_path.display(),
                                error = %err,
                                "failed to persist reconciled {filename}"
                            );
                        }
                    }
                }
                Err(err) => {
                    tracing::warn!(
                        path = %persist_path.display(),
                        error = %err,
                        "could not parse persisted {filename}"
                    );
                    if let Some(n) = crate::config::salvage_json_u64_field(&raw, "next_id") {
                        inner.next_id = inner.next_id.max(n);
                    }
                    if let Some(id) = crate::config::salvage_json_u64_field(&raw, "id") {
                        inner.next_id = inner.next_id.max(id);
                    }
                }
            }
        }

        Self {
            inner: Mutex::new(inner),
            shell: crate::util::JobShell::new(Some(persist_path), 256),
            filename,
            max_log_lines,
            max_history,
        }
    }

    pub(super) fn persist_latest(&self) {
        self.shell.persist(self.filename, || {
            let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            Some(PersistedSlot {
                next_id: inner.next_id,
                current: inner.current.clone(),
                history: inner.history.clone(),
            })
        });
    }

    pub(super) fn mark_shutdown_interrupted(&self, reason: &str, log_line: &str) {
        let updated = {
            let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            let snap = if let Some(cur) = inner.current.as_mut()
                && cur.is_running()
            {
                if cur.log_mut().len() >= self.max_log_lines {
                    cur.log_mut().remove(0);
                }
                cur.mark_interrupted(reason, log_line);
                Some(cur.clone())
            } else {
                None
            };
            if let Some(snap) = snap {
                if let Some(tx) = inner.cancel_tx.take() {
                    let _ = tx.send(Some("uplink-shutdown".to_owned()));
                }
                inner.lease = None;
                inner.history.insert(0, snap.clone());
                inner.history.truncate(self.max_history);
                Some(snap)
            } else {
                None
            }
        };
        if let Some(job) = updated {
            self.persist_latest();
            self.shell.emit(JobSlotEvent::State(Box::new(job)));
        }
    }

    pub(super) fn snapshot(&self) -> (Option<J>, Vec<J>) {
        let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        (inner.current.clone(), inner.history.clone())
    }

    pub(super) fn subscribe(&self) -> broadcast::Receiver<JobSlotEvent<J>> {
        self.shell.subscribe()
    }

    pub(super) fn subscriber_count(&self) -> usize {
        self.shell.subscriber_count()
    }

    pub(super) fn begin(
        &self,
        busy_err: impl FnOnce(&J) -> String,
        create: impl FnOnce(u64) -> Result<(J, Option<crate::api::FleetLeaseGuard>), CatalogError>,
    ) -> Result<(J, watch::Receiver<Option<String>>), CatalogError> {
        let (cancel_tx, cancel_rx) = watch::channel(None);
        let job = {
            let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(cur) = inner.current.as_ref().filter(|j| j.is_running()) {
                return Err(CatalogError::Conflict(busy_err(cur)));
            }
            let next_id = inner.next_id + 1;
            let (job, lease) = create(next_id)?;
            inner.next_id = next_id;
            inner.current = Some(job.clone());
            inner.cancel_tx = Some(cancel_tx);
            inner.lease = lease;
            job
        };
        self.persist_latest();
        self.shell.emit(JobSlotEvent::State(Box::new(job.clone())));
        Ok((job, cancel_rx))
    }

    pub(super) fn push_line(&self, job_id: u64, line: String) {
        {
            let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(cur) = inner.current.as_mut()
                && cur.id() == job_id
            {
                if cur.log_mut().len() >= self.max_log_lines {
                    cur.log_mut().remove(0);
                }
                cur.log_mut().push(line.clone());
            }
        }
        self.shell.emit(JobSlotEvent::Line { job: job_id, line });
    }

    pub(super) fn finish(&self, job_id: u64, mutate: impl FnOnce(&mut J)) -> Option<J> {
        let finished = {
            let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            let snap = {
                let cur = inner.current.as_mut()?;
                if cur.id() != job_id || !cur.is_running() {
                    return None;
                }
                mutate(cur);
                cur.clone()
            };
            inner.cancel_tx = None;
            inner.lease = None;
            inner.history.insert(0, snap.clone());
            inner.history.truncate(self.max_history);
            Some(snap)
        };
        if let Some(job) = finished.clone() {
            self.persist_latest();
            self.shell.emit(JobSlotEvent::State(Box::new(job)));
        }
        finished
    }

    pub(super) fn cancel(&self, key: &str, idle_msg: &str) -> Result<J, CatalogError> {
        let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let Some(cur) = inner.current.as_ref().filter(|j| j.is_running()) else {
            return Err(CatalogError::Conflict(idle_msg.to_owned()));
        };
        if let Some(tx) = inner.cancel_tx.as_ref() {
            let _ = tx.send(Some(key.to_owned()));
        }
        Ok(cur.clone())
    }
}

#[cfg(test)]
pub(super) type HfProbeHook =
    Arc<dyn Fn(&str, Option<&str>) -> ignition::HfProbeSummary + Send + Sync>;

pub struct CatalogState {
    pub(super) cache: tokio::sync::Mutex<Option<CachedFetch>>,
    pub(super) core_cache: tokio::sync::Mutex<Option<CachedCoreCatalog>>,
    pub(super) downloads: PersistedJobSlot<DownloadJob>,
    pub ignition: ignition_runner::IgnitionState,
    #[cfg(test)]
    pub(super) hf_probe_override: Mutex<Option<HfProbeHook>>,
}

impl Default for CatalogState {
    fn default() -> Self {
        Self {
            cache: tokio::sync::Mutex::new(None),
            core_cache: tokio::sync::Mutex::new(None),
            downloads: PersistedJobSlot::memory(
                "download-job.json",
                MAX_DOWNLOAD_LOG_LINES,
                MAX_HISTORY,
            ),
            ignition: ignition_runner::IgnitionState::default(),
            #[cfg(test)]
            hf_probe_override: Mutex::new(None),
        }
    }
}

#[derive(Debug)]
pub enum CatalogError {
    BadRequest(String),
    Conflict(String),
    NotFound(String),
    TooManyRequests(String),
    BadGateway(String),
    GatewayTimeout(String),
    Internal(String),
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DownloadRequest {
    pub repository: String,
    pub revision: String,
    /// `"hf"` (default, downloads into `models_dir` / `cores_dir`) or `"flare"` (`flare download`
    /// locally, or `flare orbit push` directly to target Sparks when `nodes` is non-empty).
    #[serde(default)]
    pub mode: Option<String>,
    /// `"models"` (cold storage / Ignition) or `"cores"` (local NVMe) when `mode == "hf"`.
    /// Omitted auto-routes `*-FLARE` repos / hardware branches to `"cores"`.
    #[serde(default)]
    pub target: Option<String>,
    /// Optional target Spark nodes (e.g. `["spark-2", "spark-3"]`) when `mode == "flare"`.
    /// Stages directly into those nodes' local NVMe caches over CX-7 via `flare orbit push`.
    #[serde(default)]
    pub nodes: Vec<String>,
    /// Optional RoCE fabric mode (`"auto"`, `"direct"`, `"ring"`, `"chain"`) when staging to `nodes`.
    #[serde(default)]
    pub roce_topology: Option<String>,
    /// Enable `--roce-proxy` (CPU relay) alongside `--roce-ring` / `--roce-chain`.
    #[serde(default)]
    pub roce_proxy: Option<bool>,
    /// Optional parallel fabric transfer streams (`1..=64`) when staging to `nodes`.
    #[serde(default)]
    pub transfer_streams: Option<u8>,
    #[serde(default)]
    pub dir_name: Option<String>,
    #[serde(default)]
    pub source: Option<String>,
    #[serde(default)]
    pub expected_bytes: Option<u64>,
    #[serde(default)]
    pub force: bool,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CorePushRequest {
    /// HF repo (`ORG/MODEL[@REV]`), controller-local/NFS core path (`/mnt/models/.../model.safetensors`),
    /// or `NODE:/absolute/path`.
    pub core: String,
    /// Ordered target Spark nodes (e.g. `["spark-2", "spark-3"]`; node 0 gets the complete core,
    /// peers get sparse rank slices over CX-7 when count matches TP).
    pub nodes: Vec<String>,
    /// Optional HF branch/revision (`--revision REV`) when `core` is a Hugging Face repository.
    #[serde(default)]
    pub revision: Option<String>,
    /// Fabric mode: `"auto"` (default, uses `[topology]`), `"direct"`, `"ring"`, or `"chain"`.
    #[serde(default)]
    pub roce_topology: Option<String>,
    /// Enable `--roce-proxy` (CPU relay) alongside `--roce-ring` / `--roce-chain`.
    #[serde(default)]
    pub roce_proxy: Option<bool>,
    /// Optional parallel TCP transfer streams per file over CX-7 (`1..=64`, Flare default 8).
    #[serde(default)]
    pub transfer_streams: Option<u8>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DeleteModelRequest {
    pub dir_name: String,
    /// `"models"` (default, deletes inside `catalog.models_dir`) or `"cores"` (`catalog.cores_dir`).
    #[serde(default)]
    pub target: Option<String>,
    /// Explicit confirmation required before deleting files (not required when `dry_run: true`).
    #[serde(default)]
    pub confirm: bool,
    /// When true, validate all safety/running-group checks and return an exact preview of what
    /// would be deleted without acquiring the fleet lease, mutating disk, or auditing.
    #[serde(default)]
    pub dry_run: bool,
}
