use super::*;

/// Inspect a live cluster snapshot for degraded ConnectX-7 RDMA links on `nodes` (only relevant
/// when launching or pushing across 2+ nodes).
pub fn check_rdma_links_for_nodes(live: &Value, nodes: &[String]) -> Vec<String> {
    if nodes.len() < 2 {
        return Vec::new();
    }
    let Some(nodes_map) = live["nodes"].as_object() else {
        return Vec::new();
    };
    let mut warnings = Vec::new();
    for node_name in nodes {
        let Some(links) = nodes_map
            .get(node_name)
            .and_then(|n| n.get("host"))
            .and_then(|h| h.get("rdma_links"))
            .and_then(Value::as_array)
            .filter(|a| !a.is_empty())
        else {
            continue;
        };
        let mut active_count = 0usize;
        let mut down_ports = Vec::new();
        let mut physical_error_ports = Vec::new();
        let mut congestion_error_ports = Vec::new();
        for link in links {
            let state = link["state"].as_str().unwrap_or("UNKNOWN");
            let port = link["port"].as_str().unwrap_or("rdma");
            let is_active =
                crate::sys::is_rdma_link_active(link.get("active").and_then(Value::as_bool), state);
            if is_active {
                active_count += 1;
                // Only warn on active trailing-window error deltas (`errors_delta`), never on
                // stale cumulative power-on totals (`errors`) that cannot clear without a reboot.
                if let Some(delta) = link.get("errors_delta").and_then(|v| {
                    serde_json::from_value::<crate::sys::RdmaErrorCounters>(v.clone()).ok()
                }) {
                    if delta.physical_errors() > 0 {
                        let summary = delta.physical_summary().join(", ");
                        physical_error_ports.push(format!("{port} (+{summary})"));
                    }
                    if delta.congestion_errors() > 0 {
                        let summary = delta.congestion_summary().join(", ");
                        congestion_error_ports.push(format!("{port} (+{summary})"));
                    }
                }
            } else {
                down_ports.push(format!("{port} ({state})"));
            }
        }
        if active_count == 0 {
            warnings.push(format!(
                "{node_name}: all ConnectX-7 RDMA ports are down ({}) — multi-node RoCE will stall or fail",
                down_ports.join(", ")
            ));
        } else if nodes.len() >= 3 && !down_ports.is_empty() && active_count < 2 {
            warnings.push(format!(
                "{node_name}: ConnectX-7 RDMA link degraded ({active_count}/{} active; down: {}) — ring/chain requires 2 active ports",
                links.len(),
                down_ports.join(", ")
            ));
        } else if !down_ports.is_empty() {
            warnings.push(format!(
                "{node_name}: ConnectX-7 RDMA port down ({}); verify active cable matches target peer",
                down_ports.join(", ")
            ));
        }
        if !physical_error_ports.is_empty() {
            warnings.push(format!(
                "{node_name}: ConnectX-7 RDMA physical/link errors in last 5m on {} — check QSFP cable/transceiver seating",
                physical_error_ports.join("; ")
            ));
        }
        if !congestion_error_ports.is_empty() {
            warnings.push(format!(
                "{node_name}: ConnectX-7 RDMA congestion/retransmits in last 5m on {} — check RoCE PFC/ECN or fabric load",
                congestion_error_ports.join("; ")
            ));
        }
    }
    warnings
}

/// Return sorted names of cluster nodes reporting at least one non-`ACTIVE` RDMA link.
pub fn rdma_degraded_nodes(live: &Value) -> Vec<String> {
    let Some(nodes_map) = live["nodes"].as_object() else {
        return Vec::new();
    };
    let mut degraded = Vec::new();
    for (name, node) in nodes_map {
        let Some(links) = node
            .get("host")
            .and_then(|h| h.get("rdma_links"))
            .and_then(Value::as_array)
            .filter(|a| !a.is_empty())
        else {
            continue;
        };
        if links.iter().any(|l| {
            !crate::sys::is_rdma_link_active(
                l.get("active").and_then(Value::as_bool),
                l["state"].as_str().unwrap_or(""),
            )
        }) {
            degraded.push(name.clone());
        }
    }
    degraded.sort();
    degraded
}

pub(super) fn combine_warnings(primary: Option<String>, extra: Vec<String>) -> Option<String> {
    let mut all = Vec::new();
    if let Some(p) = primary
        && !p.trim().is_empty()
    {
        all.push(p);
    }
    for w in extra {
        if !w.trim().is_empty() && !all.contains(&w) {
            all.push(w);
        }
    }
    if all.is_empty() {
        None
    } else {
        Some(all.join("; "))
    }
}

/// Inspect a live cluster snapshot for unreachable nodes, returning `(node_name, error)`.
pub fn detect_unreachable_nodes(live: &Value) -> Vec<(String, Option<String>)> {
    let Some(nodes_map) = live["nodes"].as_object() else {
        return Vec::new();
    };
    let mut out = Vec::new();
    for (name, node) in nodes_map {
        if node.get("reachable").and_then(Value::as_bool) == Some(false) {
            let err = node["error"].as_str().map(str::to_owned);
            out.push((name.clone(), err));
        }
    }
    out.sort_by(|a, b| a.0.cmp(&b.0));
    out
}

/// Inspect a live cluster snapshot for reachable unified-memory nodes with `memory_free` below
/// `threshold_bytes`, returning `(node_name, memory_free, memory_total)`.
pub fn detect_low_memory_nodes(live: &Value, threshold_bytes: u64) -> Vec<(String, u64, u64)> {
    if threshold_bytes == 0 {
        return Vec::new();
    }
    let Some(nodes_map) = live["nodes"].as_object() else {
        return Vec::new();
    };
    let mut out = Vec::new();
    for (name, node) in nodes_map {
        if node.get("reachable").and_then(Value::as_bool) != Some(true) {
            continue;
        }
        if node.get("memory_kind").and_then(Value::as_str) != Some("unified") {
            continue;
        }
        if let (Some(free), Some(total)) = (
            node.get("memory_free").and_then(Value::as_u64),
            node.get("memory_total").and_then(Value::as_u64),
        ) && total > 0
            && free < threshold_bytes
        {
            out.push((name.clone(), free, total));
        }
    }
    out.sort_by(|a, b| a.0.cmp(&b.0));
    out
}

/// Inspect a live cluster snapshot for GPUs actively reporting `HW-THERM` or `SW-THERM`
/// throttle reasons, returning `(node_name, gpu_index, temp_c, reasons)`.
pub fn detect_thermal_throttles(live: &Value) -> Vec<(String, u64, Option<u64>, Vec<String>)> {
    let mut alerts = Vec::new();
    let Some(nodes) = live["nodes"].as_object() else {
        return alerts;
    };
    for (node_name, node) in nodes {
        let Some(gpus) = node["gpus"].as_array() else {
            continue;
        };
        for gpu in gpus {
            let reasons: Vec<String> = gpu
                .get("throttle")
                .or_else(|| gpu.get("throttle_reasons"))
                .and_then(Value::as_array)
                .into_iter()
                .flatten()
                .filter_map(Value::as_str)
                .filter(|r| matches!(*r, "HW-THERM" | "SW-THERM"))
                .map(str::to_owned)
                .collect();
            if !reasons.is_empty() {
                let idx = gpu["index"].as_u64().unwrap_or(0);
                let temp = gpu["temperature"].as_u64();
                alerts.push((node_name.clone(), idx, temp, reasons));
            }
        }
    }
    alerts
}

/// Spawn a watchdog for serving groups that stop outside an operator stop/switch (recording
/// `last_crash` with OOM attribution and sending an `ntfy` alert) plus debounced GPU
/// thermal-throttle, node-unreachable (+ recovery), and unified low-memory alerts.
/// Subscribes synchronously before spawning so no exit event can be missed.
#[cfg(test)]
pub fn spawn_exit_watcher(app: Arc<App>) -> tokio::task::JoinHandle<()> {
    let rx = app.store.subscribe_exits();
    tokio::spawn(run_exit_watcher_with_rx(app, rx))
}

/// Long-lived future for the exit/alert watchdog (used by the background task supervisor).
pub async fn run_exit_watcher(app: Arc<App>) {
    let rx = app.store.subscribe_exits();
    run_exit_watcher_with_rx(app, rx).await;
}

async fn run_exit_watcher_with_rx(
    app: Arc<App>,
    mut rx: broadcast::Receiver<crate::metrics::GroupExit>,
) {
    {
        let mut health_tick = tokio::time::interval(Duration::from_secs(10));
        health_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut last_thermal_alert: std::collections::HashMap<String, Instant> =
            std::collections::HashMap::new();
        let mut unreachable_since: std::collections::HashMap<String, Instant> =
            std::collections::HashMap::new();
        let mut unreachable_alerted: std::collections::HashMap<String, Instant> =
            std::collections::HashMap::new();
        let mut low_mem_since: std::collections::HashMap<String, Instant> =
            std::collections::HashMap::new();
        let mut low_mem_alerted: std::collections::HashMap<String, Instant> =
            std::collections::HashMap::new();
        let thermal_cooldown = Duration::from_secs(900);
        let unreachable_cooldown = Duration::from_secs(600);
        let low_mem_cooldown = Duration::from_secs(900);
        let low_mem_sustain = Duration::from_secs(15);

        loop {
            tokio::select! {
                res = rx.recv() => {
                    let event = match res {
                        Ok(ev) => ev,
                        Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => continue,
                        Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
                    };
                    if app.control.was_expected_stop(&event.group) {
                        continue;
                    }
                    app.store.record_crash(event.clone());
                    let exit_note = event
                        .reason
                        .clone()
                        .unwrap_or_else(|| match event.exit {
                            Some(code) => format!("exit {code}"),
                            None => "exited unexpectedly".to_owned(),
                        });
                    let mem_note = if event.node_memory_free.is_empty() {
                        String::new()
                    } else {
                        let parts: Vec<String> = event
                            .node_memory_free
                            .iter()
                            .map(|(n, b)| format!("{n}: {:.1} GiB free", *b as f64 / (1024.0 * 1024.0 * 1024.0)))
                            .collect();
                        format!(" [memory at exit: {}]", parts.join(", "))
                    };
                    let model = event.model.as_deref().unwrap_or(&event.group);
                    tracing::warn!(
                        group = %event.group,
                        model = %model,
                        launch = %event.launch,
                        exit = ?event.exit,
                        likely_oom = event.likely_oom,
                        reason = %exit_note,
                        memory = %mem_note.trim(),
                        "unexpected exit of serving group"
                    );
                    app.record_audit(
                        "control",
                        json!({
                            "at": event.at,
                            "event": "unexpected_exit",
                            "group": event.group,
                            "launch": event.launch,
                            "model": event.model,
                            "exit": event.exit,
                            "likely_oom": event.likely_oom,
                            "reason": event.reason,
                            "node_memory_free": event.node_memory_free,
                        }),
                    )
                    .await;
                    if app.config.notify.on_unexpected_exit {
                        let title = if event.likely_oom {
                            format!("Chaldea: {} OOM-killed (exit 137)", event.group)
                        } else {
                            format!("Chaldea: {} exited unexpectedly", event.group)
                        };
                        let body = format!(
                            "Serving model {model} (launch {}) stopped outside an operator stop/switch: {exit_note}.{mem_note}",
                            event.launch
                        );
                        let _ = notify::send(&app.config.notify, &title, "urgent", "skull", &body).await;
                    }
                }
                _ = health_tick.tick() => {
                    let live = app.store.live();
                    let ntfy_enabled = app.config.notify.ntfy_url.is_some();

                    // 1. GPU thermal throttling alerts
                    if ntfy_enabled && app.config.notify.on_thermal_throttle {
                        for (node, gpu_idx, temp_c, reasons) in detect_thermal_throttles(&live) {
                            let key = format!("{node}:{gpu_idx}");
                            if last_thermal_alert
                                .get(&key)
                                .is_some_and(|at| at.elapsed() < thermal_cooldown)
                            {
                                continue;
                            }
                            last_thermal_alert.insert(key, Instant::now());
                            let temp_note = temp_c.map(|t| format!(" at {t} C")).unwrap_or_default();
                            let title = format!("Chaldea: thermal throttling on {node}");
                            let body = format!(
                                "{node} GPU {gpu_idx} reported {}{temp_note}.",
                                reasons.join(", ")
                            );
                            app.record_audit(
                                "notify",
                                json!({
                                    "event": "thermal_throttle_alert",
                                    "node": node,
                                    "gpu": gpu_idx,
                                    "temperature_c": temp_c,
                                    "reasons": reasons,
                                }),
                            )
                            .await;
                            let _ = notify::send(&app.config.notify, &title, "high", "fire", &body).await;
                        }
                    }

                    // 2. Node-unreachable sustained alerts (+ recovery notices)
                    if ntfy_enabled && app.config.notify.on_node_unreachable {
                        let hold = Duration::from_secs(
                            app.config.notify.node_unreachable_after_seconds.max(10),
                        );
                        let down_now = detect_unreachable_nodes(&live);
                        let down_names: std::collections::HashSet<&str> =
                            down_now.iter().map(|(n, _)| n.as_str()).collect();

                        // Detect recoveries for nodes we previously alerted on.
                        let recovered: Vec<String> = unreachable_alerted
                            .keys()
                            .filter(|n| {
                                !down_names.contains(n.as_str())
                                    && live["nodes"]
                                        .get(n.as_str())
                                        .and_then(|v| v.get("reachable"))
                                        .and_then(Value::as_bool)
                                        == Some(true)
                            })
                            .cloned()
                            .collect();
                        for node in recovered {
                            unreachable_since.remove(&node);
                            unreachable_alerted.remove(&node);
                            let title = format!("Chaldea: {node} is reachable again");
                            let body = format!("Cluster node {node} recovered and is answering Orbit.");
                            app.record_audit(
                                "notify",
                                json!({ "event": "node_recovered", "node": node }),
                            )
                            .await;
                            let _ = notify::send(&app.config.notify, &title, "default", "white_check_mark", &body).await;
                        }
                        unreachable_since.retain(|n, _| down_names.contains(n.as_str()));

                        for (node, err) in down_now {
                            let first = *unreachable_since.entry(node.clone()).or_insert_with(Instant::now);
                            if first.elapsed() < hold {
                                continue;
                            }
                            if unreachable_alerted
                                .get(&node)
                                .is_some_and(|at| at.elapsed() < unreachable_cooldown)
                            {
                                continue;
                            }
                            unreachable_alerted.insert(node.clone(), Instant::now());
                            let err_note = err
                                .as_deref()
                                .map(|e| format!(" ({e})"))
                                .unwrap_or_default();
                            let title = format!("Chaldea: node {node} unreachable");
                            let body = format!(
                                "Cluster node {node} has been unreachable for {} s{err_note}.",
                                first.elapsed().as_secs()
                            );
                            app.record_audit(
                                "notify",
                                json!({
                                    "event": "node_unreachable_alert",
                                    "node": node,
                                    "error": err,
                                }),
                            )
                            .await;
                            let _ = notify::send(&app.config.notify, &title, "high", "warning", &body).await;
                        }
                    }

                    // 3. Unified-memory low-RAM alerts
                    if ntfy_enabled
                        && app.config.notify.on_low_memory
                        && app.config.notify.low_memory_gib > 0
                    {
                        let thresh = app.config.notify.low_memory_gib.saturating_mul(1024 * 1024 * 1024);
                        let low_now = detect_low_memory_nodes(&live, thresh);
                        let low_names: std::collections::HashSet<&str> =
                            low_now.iter().map(|(n, _, _)| n.as_str()).collect();
                        low_mem_since.retain(|n, _| low_names.contains(n.as_str()));

                        for (node, free, total) in low_now {
                            let first = *low_mem_since.entry(node.clone()).or_insert_with(Instant::now);
                            if first.elapsed() < low_mem_sustain {
                                continue;
                            }
                            if low_mem_alerted
                                .get(&node)
                                .is_some_and(|at| at.elapsed() < low_mem_cooldown)
                            {
                                continue;
                            }
                            low_mem_alerted.insert(node.clone(), Instant::now());
                            let free_gib = free as f64 / (1024.0 * 1024.0 * 1024.0);
                            let total_gib = total as f64 / (1024.0 * 1024.0 * 1024.0);
                            let title = format!("Chaldea: low unified RAM on {node}");
                            let body = format!(
                                "{node} has only {free_gib:.1} GiB free of {total_gib:.0} GiB unified memory (threshold: {} GiB) — risk of OOM kill.",
                                app.config.notify.low_memory_gib
                            );
                            app.record_audit(
                                "notify",
                                json!({
                                    "event": "low_memory_alert",
                                    "node": node,
                                    "memory_free": free,
                                    "memory_total": total,
                                    "threshold_gib": app.config.notify.low_memory_gib,
                                }),
                            )
                            .await;
                            let _ = notify::send(&app.config.notify, &title, "high", "warning", &body).await;
                        }
                    }
                }
            }
        }
    }
}
