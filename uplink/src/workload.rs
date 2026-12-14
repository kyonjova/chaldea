//! Unified cluster workload snapshot shared by maintenance, Down Fleet, quiet hours, and UPS.
//!
//! Computes *facts* once (running Flare groups, unreachable nodes, stoppable vs. unmanageable
//! services, active request/queue traffic, OpenAI in-flight requests/hotswaps, and active
//! benchmark/download jobs) using a single stop-eligibility predicate (`services::is_stoppable`)
//! while leaving refusal/defer/stop policy to each caller.

use std::collections::BTreeSet;
use std::path::Path;
use std::sync::Arc;

use crate::api::App;
use crate::comfy;
use crate::services::{self, RegisteredService};

#[derive(Clone, Debug)]
pub(crate) struct RunningGroup {
    pub name: String,
    pub saved: bool,
    pub active_requests: u64,
    pub pending_requests: u64,
}

#[derive(Clone, Debug)]
pub(crate) struct RunningWorkloads {
    pub unreachable_nodes: Vec<String>,
    pub groups: Vec<RunningGroup>,
    pub stoppable_services: Vec<RegisteredService>,
    /// Running services that expose no stop path (`monitor` driver or `command` without `stop`).
    /// Reported so callers can explain or skip them without failing stop operations.
    pub unmanageable_services: Vec<String>,
    /// Human-readable descriptions of services currently running or queuing work (e.g. ComfyUI).
    pub busy_services: Vec<String>,
    /// Whether legacy `[comfy]` (with a configured `stop` command) is currently running.
    pub comfy_running: bool,
    /// Whether legacy `[comfy]` (or an explicit `[[service]] id = "comfy"` override) should stop
    /// during Quiet Hours (`stop_on_quiet_hours`, default `true`).
    pub comfy_stop_on_quiet_hours: bool,
    pub openai_inflight_requests: u64,
    pub openai_swap_in_flight: bool,
    pub benchmark_running: bool,
    pub download_running: bool,
    pub ignition_nodes: Vec<String>,
}

impl Default for RunningWorkloads {
    fn default() -> Self {
        Self {
            unreachable_nodes: Vec::new(),
            groups: Vec::new(),
            stoppable_services: Vec::new(),
            unmanageable_services: Vec::new(),
            busy_services: Vec::new(),
            comfy_running: false,
            comfy_stop_on_quiet_hours: true,
            openai_inflight_requests: 0,
            openai_swap_in_flight: false,
            benchmark_running: false,
            download_running: false,
            ignition_nodes: Vec::new(),
        }
    }
}

impl RunningWorkloads {
    pub(crate) fn all_group_names(&self) -> Vec<String> {
        self.groups.iter().map(|g| g.name.clone()).collect()
    }

    pub(crate) fn saved_group_names(&self) -> Vec<String> {
        self.groups
            .iter()
            .filter(|g| g.saved)
            .map(|g| g.name.clone())
            .collect()
    }

    pub(crate) fn stoppable_service_ids(&self) -> Vec<String> {
        let mut ids =
            Vec::with_capacity(self.stoppable_services.len() + usize::from(self.comfy_running));
        if self.comfy_running {
            ids.push("comfy".to_owned());
        }
        for svc in &self.stoppable_services {
            ids.push(svc.config.id.clone());
        }
        ids
    }

    /// Return `(stop_ids, exempt_ids)` for Quiet Hours (`[quiet_hours].stop_services = true`),
    /// honoring per-service `stop_on_quiet_hours` while leaving UPS, Down Fleet, and maintenance
    /// gates on the unfiltered [`Self::stoppable_service_ids`] set.
    pub(crate) fn quiet_hours_stoppable_service_ids(&self) -> (Vec<String>, Vec<String>) {
        let mut stop_ids =
            Vec::with_capacity(self.stoppable_services.len() + usize::from(self.comfy_running));
        let mut exempt_ids = Vec::new();
        if self.comfy_running {
            if self.comfy_stop_on_quiet_hours {
                stop_ids.push("comfy".to_owned());
            } else {
                exempt_ids.push("comfy".to_owned());
            }
        }
        for svc in &self.stoppable_services {
            if svc.config.stop_on_quiet_hours {
                stop_ids.push(svc.config.id.clone());
            } else {
                exempt_ids.push(svc.config.id.clone());
            }
        }
        (stop_ids, exempt_ids)
    }

    pub(crate) fn has_any_stoppable_or_group(&self) -> bool {
        !self.groups.is_empty() || self.comfy_running || !self.stoppable_services.is_empty()
    }

    /// Human-readable active traffic/work reasons (in-flight requests, busy queues, or hotswaps).
    pub(crate) fn active_traffic_reasons(&self) -> Vec<String> {
        let mut reasons = Vec::new();
        for g in &self.groups {
            if g.active_requests + g.pending_requests > 0 {
                reasons.push(format!(
                    "Flare '{}' ({} active, {} queued)",
                    g.name, g.active_requests, g.pending_requests
                ));
            }
        }
        reasons.extend(self.busy_services.iter().cloned());
        if self.openai_inflight_requests > 0 {
            reasons.push(format!(
                "OpenAI router ({} in-flight request{})",
                self.openai_inflight_requests,
                if self.openai_inflight_requests == 1 {
                    ""
                } else {
                    "s"
                }
            ));
        }
        if self.openai_swap_in_flight {
            reasons.push("OpenAI router (hotswap in progress)".to_owned());
        }
        reasons
    }
}

/// Fast synchronous snapshot from the metrics store, 2 s service status cache, OpenAI router,
/// and active benchmark/download managers (used by maintenance/reboot/flare-update idle gates).
pub(crate) fn snapshot_cached(app: &App) -> RunningWorkloads {
    let mut snap = RunningWorkloads::default();
    for (name, _launch, _serving) in app.store.running_launches() {
        let (active_requests, pending_requests) = app.store.activity(&name).unwrap_or((0, 0));
        snap.groups.push(RunningGroup {
            name,
            saved: true,
            active_requests,
            pending_requests,
        });
    }
    snap.groups.sort_by(|a, b| a.name.cmp(&b.name));

    collect_cached_services(app, &mut snap);

    let (inflight, swap) = app.openai.in_flight_activity();
    snap.openai_inflight_requests = inflight;
    snap.openai_swap_in_flight = swap;
    let (cur_bench, _) = app.bench.snapshot();
    snap.benchmark_running =
        cur_bench.is_some_and(|b| b.state == crate::bench::BenchmarkState::Running);
    let (cur_dl, _) = app.catalog.download_snapshot();
    snap.download_running =
        cur_dl.is_some_and(|d| d.state == crate::catalog::DownloadState::Running);
    snap.ignition_nodes = app.catalog.ignition.active_nodes();
    snap
}

/// Authoritative live snapshot: invalidates `ls`, enumerates unreachable nodes and all running
/// Flare groups (saved and ephemeral), and either live-probes controllable services
/// (`probe_services = true`, used by `fleet_down`) or reads their 2 s cache (`probe_services = false`,
/// used by quiet hours / UPS).
pub(crate) async fn snapshot_live(
    app: &Arc<App>,
    probe_services: bool,
) -> Result<RunningWorkloads, String> {
    app.invalidate().await;
    let ls = app.ls().await.map_err(|e| e.0)?;

    let mut snap = RunningWorkloads {
        unreachable_nodes: ls
            .nodes
            .iter()
            .filter(|n| !n.reachable)
            .map(|n| n.name.clone())
            .collect(),
        ..RunningWorkloads::default()
    };

    let saved_names: BTreeSet<&str> = ls.saved.iter().map(|s| s.name.as_str()).collect();
    let mut group_names: Vec<String> = ls
        .nodes
        .iter()
        .flat_map(|n| &n.groups)
        .filter(|g| g.running)
        .map(|g| g.name.clone())
        .collect();
    group_names.sort();
    group_names.dedup();

    let legacy_comfy = app.config.comfy.as_ref().filter(|c| !c.stop.is_empty());

    if probe_services {
        let cfg_path = app.config.effective_orbit_config().map(Path::to_path_buf);
        let orbit_addrs = tokio::task::spawn_blocking(move || {
            crate::ssh::load_orbit_addresses(cfg_path.as_deref())
        })
        .await
        .unwrap_or_default();

        for svc in app.services.list_configs() {
            if !services::is_stoppable(&svc.config) {
                tracing::debug!(
                    service = %svc.config.id,
                    "skipping un-stoppable service during live workload snapshot"
                );
                continue;
            }
            if svc.config.id == "comfy"
                && let Some(cfg) = legacy_comfy
            {
                let st = comfy::probe_once(cfg).await;
                app.store.set_comfy(st.clone());
                if st.busy {
                    snap.busy_services.push(format!(
                        "ComfyUI ({} running, {} queued)",
                        st.running, st.pending
                    ));
                }
                if st.state != "stopped" {
                    snap.comfy_running = true;
                    snap.comfy_stop_on_quiet_hours = svc.config.stop_on_quiet_hours;
                }
                continue;
            }
            let st = services::probe_once(&svc, &orbit_addrs).await;
            app.services.set_status(st.clone());
            if st.busy {
                snap.busy_services.push(format!(
                    "service '{}' ({} running, {} queued)",
                    svc.config.id, st.running, st.pending
                ));
            }
            if st.state != "stopped" {
                snap.stoppable_services.push(svc);
            }
        }
        app.store.set_services(app.services.all_statuses());
    } else {
        collect_cached_services(app, &mut snap);
    }

    // Read Flare group and OpenAI router activity after service probes finish so requests that
    // arrived during HTTP probing are included in the snapshot.
    for name in group_names {
        let (active_requests, pending_requests) = app.store.activity(&name).unwrap_or((0, 0));
        let saved = saved_names.contains(name.as_str());
        snap.groups.push(RunningGroup {
            name,
            saved,
            active_requests,
            pending_requests,
        });
    }
    let (inflight, swap) = app.openai.in_flight_activity();
    snap.openai_inflight_requests = inflight;
    snap.openai_swap_in_flight = swap;
    let (cur_bench, _) = app.bench.snapshot();
    snap.benchmark_running =
        cur_bench.is_some_and(|b| b.state == crate::bench::BenchmarkState::Running);
    let (cur_dl, _) = app.catalog.download_snapshot();
    snap.download_running =
        cur_dl.is_some_and(|d| d.state == crate::catalog::DownloadState::Running);
    snap.ignition_nodes = app.catalog.ignition.active_nodes();

    Ok(snap)
}

/// Populate `snap`'s running/busy/unmanageable service fields from the cached `ServiceRegistry`
/// and `Store::comfy()` status without issuing fresh HTTP probes.
fn collect_cached_services(app: &App, snap: &mut RunningWorkloads) {
    let statuses: std::collections::HashMap<String, services::ServiceStatus> = app
        .services
        .all_statuses()
        .into_iter()
        .map(|st| (st.id.clone(), st))
        .collect();
    let legacy_comfy_stoppable = app
        .config
        .comfy
        .as_ref()
        .is_some_and(|c| !c.stop.is_empty());

    let mut saw_comfy_in_registry = false;
    for svc in app.services.list_configs() {
        let is_legacy_comfy = svc.config.id == "comfy" && legacy_comfy_stoppable;
        if svc.config.id == "comfy" {
            saw_comfy_in_registry = true;
        }
        let (is_running, busy, running_jobs, pending_jobs) = if is_legacy_comfy {
            match app.store.comfy().as_ref() {
                Some(c) => (c.state != "stopped", c.busy, c.running, c.pending),
                None => statuses
                    .get(&svc.config.id)
                    .map_or((false, false, 0, 0), |s| {
                        (s.state != "stopped", s.busy, s.running, s.pending)
                    }),
            }
        } else {
            statuses
                .get(&svc.config.id)
                .map_or((false, false, 0, 0), |s| {
                    (s.state != "stopped", s.busy, s.running, s.pending)
                })
        };
        if !is_running {
            continue;
        }
        if !services::is_stoppable(&svc.config) {
            snap.unmanageable_services.push(svc.config.id.clone());
            continue;
        }
        if is_legacy_comfy {
            snap.comfy_running = true;
            snap.comfy_stop_on_quiet_hours = svc.config.stop_on_quiet_hours;
            if busy {
                snap.busy_services.push(format!(
                    "ComfyUI ({running_jobs} running, {pending_jobs} queued)"
                ));
            }
        } else {
            if busy {
                snap.busy_services.push(format!(
                    "service '{}' ({running_jobs} running, {pending_jobs} queued)",
                    svc.config.id
                ));
            }
            snap.stoppable_services.push(svc);
        }
    }
    if !saw_comfy_in_registry
        && legacy_comfy_stoppable
        && let Some(c) = app.store.comfy()
        && c.state != "stopped"
    {
        snap.comfy_running = true;
        snap.comfy_stop_on_quiet_hours = true;
        if c.busy {
            snap.busy_services.push(format!(
                "ComfyUI ({} running, {} queued)",
                c.running, c.pending
            ));
        }
    }
}
