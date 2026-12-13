//! Keyboard input handling for `chaldea top` dashboard and modals, plus single-sourced
//! benchmark preset definitions shared with the Benchmark modal renderer.

use tokio::sync::mpsc;

use super::state::{ConfirmAction, Modal};
use super::term::Key;
use super::theme::{CapStyle, THEMES, find_theme, next_theme_name, persist_prefs};
use super::{ActionReq, UiLoop};

#[derive(Clone, Copy)]
pub(super) enum PresetTone {
    Perf,
    Eval,
    Speed,
}

#[derive(Clone, Copy)]
pub(super) struct BenchmarkPreset {
    pub key: char,
    pub label: &'static str,
    pub blurb: &'static str,
    pub tone: PresetTone,
    pub profile: &'static str,
    pub suite: &'static str,
    pub skip_gated: bool,
}

pub(super) const BENCHMARK_PRESETS: &[BenchmarkPreset] = &[
    BenchmarkPreset {
        key: '1',
        label: "smoke",
        blurb: "Endpoint, streaming, hygiene & protocol sanity check",
        tone: PresetTone::Perf,
        profile: "quick",
        suite: "smoke",
        skip_gated: false,
    },
    BenchmarkPreset {
        key: '2',
        label: "quick",
        blurb: "Fast perf sweep (smoke + prefill + decode + mixed)",
        tone: PresetTone::Perf,
        profile: "quick",
        suite: "all",
        skip_gated: false,
    },
    BenchmarkPreset {
        key: '3',
        label: "c1 decode",
        blurb: "Single-user (C1) decode tok/s across prose, STEM & code",
        tone: PresetTone::Perf,
        profile: "c1",
        suite: "decode",
        skip_gated: false,
    },
    BenchmarkPreset {
        key: '4',
        label: "standard",
        blurb: "Full perf sweep (smoke, prefill, concurrency decode, mixed)",
        tone: PresetTone::Perf,
        profile: "standard",
        suite: "all",
        skip_gated: false,
    },
    BenchmarkPreset {
        key: '5',
        label: "tetris",
        blurb: "One-shot unbounded HTML5/Canvas/Web Audio Tetris coding test",
        tone: PresetTone::Eval,
        profile: "standard",
        suite: "tetris",
        skip_gated: false,
    },
    BenchmarkPreset {
        key: '6',
        label: "hotel",
        blurb: "100-room RGB cycling lights reasoning consistency eval",
        tone: PresetTone::Eval,
        profile: "standard",
        suite: "hotel",
        skip_gated: false,
    },
    BenchmarkPreset {
        key: '7',
        label: "lavd",
        blurb: "167-row CSV ticket ledger context & arithmetic eval",
        tone: PresetTone::Eval,
        profile: "standard",
        suite: "lavd",
        skip_gated: false,
    },
    BenchmarkPreset {
        key: '8',
        label: "estonia",
        blurb: "Long-context (~700K char) vendor-chain reasoning eval",
        tone: PresetTone::Eval,
        profile: "standard",
        suite: "estonia",
        skip_gated: false,
    },
    BenchmarkPreset {
        key: '9',
        label: "needle",
        blurb: "8K-token synthetic needle retrieval via tool call",
        tone: PresetTone::Eval,
        profile: "standard",
        suite: "needle-checksum",
        skip_gated: false,
    },
    BenchmarkPreset {
        key: '0',
        label: "tool-eval",
        blurb: "92 multi-turn agentic tool-calling scenarios",
        tone: PresetTone::Eval,
        profile: "standard",
        suite: "tool-eval",
        skip_gated: false,
    },
    BenchmarkPreset {
        key: 's',
        label: "speed-bench",
        blurb: "NVIDIA SPEED-Bench: 11-domain MTP/specdec acceptance τ & tok/s",
        tone: PresetTone::Speed,
        profile: "quick",
        suite: "speed-bench",
        skip_gated: true,
    },
    BenchmarkPreset {
        key: 't',
        label: "speed-tp",
        blurb: "NVIDIA SPEED-Bench Throughput: 1K–100K ISL × entropy × C",
        tone: PresetTone::Speed,
        profile: "quick",
        suite: "speed-bench-throughput",
        skip_gated: true,
    },
];

impl UiLoop {
    /// Returns `false` when the user quits.
    pub(super) fn handle_key(&mut self, key: Key, tx: &mpsc::Sender<ActionReq>) -> bool {
        if key == Key::CtrlC {
            return false;
        }
        match self.modal.take() {
            Some(Modal::Models { selected }) => self.handle_models_key(selected, key, tx),
            Some(Modal::ModelInfo { selected }) => self.handle_model_info_key(selected, key),
            Some(Modal::Services { node_tab, selected }) => {
                self.handle_services_key(node_tab, selected, key, tx)
            }
            Some(Modal::Benchmark { scroll }) => self.handle_benchmark_key(scroll, key, tx),
            Some(Modal::Help) => self.handle_help_key(key),
            Some(Modal::Themes { selected, original }) => {
                self.handle_themes_key(selected, original, key)
            }
            Some(Modal::Confirm {
                action,
                title,
                message,
                danger,
                can_drain,
            }) => self.handle_confirm_key(action, title, message, danger, can_drain, key, tx),
            None => self.handle_dashboard_key(key, tx),
        }
    }

    fn handle_models_key(
        &mut self,
        mut selected: usize,
        key: Key,
        tx: &mpsc::Sender<ActionReq>,
    ) -> bool {
        let len = self.state.saved_groups.len();
        match key {
            Key::Esc | Key::Char('q') | Key::Char('m') => return true,
            Key::Up | Key::Char('k') => {
                if len > 0 {
                    selected = selected.saturating_sub(1);
                }
                self.modal = Some(Modal::Models { selected });
            }
            Key::Down | Key::Char('j') => {
                if len > 0 {
                    selected = (selected + 1).min(len - 1);
                }
                self.modal = Some(Modal::Models { selected });
            }
            Key::Enter => {
                if let Some(target) = self.state.saved_groups.get(selected).cloned() {
                    if target.state == "running" {
                        self.set_toast(format!("{} is already running", target.name), false);
                    } else {
                        let running_others: Vec<String> = self
                            .state
                            .saved_groups
                            .iter()
                            .filter(|g| {
                                g.state == "running"
                                    && g.name != target.name
                                    && (target.nodes.is_empty()
                                        || g.nodes.is_empty()
                                        || g.nodes.iter().any(|n| target.nodes.contains(n)))
                            })
                            .map(|g| g.name.clone())
                            .collect();
                        if running_others.is_empty() {
                            let _ = tx.try_send(ActionReq::Start { group: target.name });
                        } else {
                            self.modal = Some(Modal::Confirm {
                                action: ConfirmAction::Switch {
                                    to: target.name.clone(),
                                    force: false,
                                },
                                title: "SWITCH MODEL".into(),
                                message: format!(
                                    "Stop {} and start {}?",
                                    running_others.join(", "),
                                    target.name
                                ),
                                danger: false,
                                can_drain: true,
                            });
                        }
                    }
                }
            }
            Key::Char('s') | Key::Char('S') => {
                if let Some(target) = self.state.saved_groups.get(selected).cloned() {
                    if target.state != "running" {
                        self.set_toast(format!("{} is not running", target.name), true);
                    } else {
                        let _ = tx.try_send(ActionReq::Stop {
                            group: target.name,
                            force: false,
                            drain: false,
                        });
                    }
                }
            }
            Key::Char('i') | Key::Char('I') => {
                if len > 0 {
                    self.modal = Some(Modal::ModelInfo { selected });
                } else {
                    self.modal = Some(Modal::Models { selected });
                }
            }
            Key::Char('l') | Key::Char('L') => {
                if let Some(target) = self.state.saved_groups.get(selected).cloned() {
                    let launch = target.launch.map(|l| l.id);
                    self.open_logs(target.name, launch, tx);
                }
            }
            _ => self.modal = Some(Modal::Models { selected }),
        }
        true
    }

    fn handle_model_info_key(&mut self, mut selected: usize, key: Key) -> bool {
        let len = self.state.saved_groups.len();
        match key {
            Key::Esc | Key::Char('i') | Key::Char('I') | Key::Char('q') | Key::Enter => {
                self.modal = Some(Modal::Models { selected });
            }
            Key::Up | Key::Char('k') => {
                if len > 0 {
                    selected = selected.saturating_sub(1);
                }
                self.modal = Some(Modal::ModelInfo { selected });
            }
            Key::Down | Key::Char('j') => {
                if len > 0 {
                    selected = (selected + 1).min(len - 1);
                }
                self.modal = Some(Modal::ModelInfo { selected });
            }
            _ => self.modal = Some(Modal::ModelInfo { selected }),
        }
        true
    }

    fn handle_services_key(
        &mut self,
        mut node_tab: usize,
        mut selected: usize,
        key: Key,
        tx: &mpsc::Sender<ActionReq>,
    ) -> bool {
        let groups = self.state.service_node_groups();
        let tab_count = groups.len();
        node_tab = if tab_count > 0 {
            node_tab.min(tab_count - 1)
        } else {
            0
        };
        let col_len = groups.get(node_tab).map_or(0, |(_, v)| v.len());
        selected = if col_len > 0 {
            selected.min(col_len - 1)
        } else {
            0
        };
        let active_svc = groups
            .get(node_tab)
            .and_then(|(_, v)| v.get(selected))
            .map(|s| (*s).clone());
        match key {
            Key::Esc | Key::Char('q') | Key::Char('v') | Key::Char('V') => return true,
            Key::Left | Key::Char('[') => {
                if tab_count > 0 {
                    node_tab = if node_tab == 0 {
                        tab_count - 1
                    } else {
                        node_tab - 1
                    };
                    selected = 0;
                }
                self.modal = Some(Modal::Services { node_tab, selected });
            }
            Key::Right | Key::Char(']') | Key::Tab => {
                if tab_count > 0 {
                    node_tab = (node_tab + 1) % tab_count;
                    selected = 0;
                }
                self.modal = Some(Modal::Services { node_tab, selected });
            }
            Key::Up | Key::Char('k') => {
                if col_len > 0 {
                    selected = selected.saturating_sub(1);
                }
                self.modal = Some(Modal::Services { node_tab, selected });
            }
            Key::Down | Key::Char('j') => {
                if col_len > 0 {
                    selected = (selected + 1).min(col_len - 1);
                }
                self.modal = Some(Modal::Services { node_tab, selected });
            }
            Key::Enter => {
                if let Some(svc) = active_svc {
                    if svc.driver == "monitor" {
                        self.set_toast(format!("{} is monitor-only (no start/stop)", svc.id), true);
                    } else if svc.state == "stopped" {
                        let _ = tx.try_send(ActionReq::ServiceStart { id: svc.id });
                    } else {
                        let _ = tx.try_send(ActionReq::ServiceStop {
                            id: svc.id,
                            force: false,
                        });
                    }
                }
            }
            Key::Char('l') | Key::Char('L') => {
                if let Some(svc) = active_svc {
                    if svc.driver == "monitor" {
                        self.set_toast(format!("{} has no log stream", svc.id), true);
                    } else {
                        self.open_service_logs(svc.id, tx);
                    }
                }
            }
            _ => self.modal = Some(Modal::Services { node_tab, selected }),
        }
        true
    }

    fn handle_benchmark_key(
        &mut self,
        mut scroll: usize,
        key: Key,
        tx: &mpsc::Sender<ActionReq>,
    ) -> bool {
        let bench_group = self.state.featured_group().map(|(n, _)| n.to_owned());
        match key {
            Key::Esc | Key::Char('q') | Key::Char('b') | Key::Char('B') => return true,
            Key::Char('x') | Key::Char('X') => {
                let _ = tx.try_send(ActionReq::CancelBenchmark);
            }
            Key::Up | Key::Char('k') => scroll = scroll.saturating_sub(1),
            Key::Down | Key::Char('j') => scroll = scroll.saturating_add(1),
            Key::PageUp => scroll = scroll.saturating_sub(10),
            Key::PageDown => scroll = scroll.saturating_add(10),
            Key::Char(ch) => {
                let lower = ch.to_ascii_lowercase();
                if let Some(preset) = BENCHMARK_PRESETS.iter().find(|p| p.key == lower) {
                    let _ = tx.try_send(ActionReq::RunBenchmark {
                        group: bench_group,
                        profile: preset.profile.into(),
                        suites: vec![preset.suite.into()],
                        skip_gated: preset.skip_gated,
                    });
                }
            }
            _ => {}
        }
        self.modal = Some(Modal::Benchmark { scroll });
        true
    }

    fn handle_help_key(&mut self, key: Key) -> bool {
        match key {
            Key::Esc | Key::Char('q') | Key::Char('h') | Key::Char('H') | Key::Char('?') => {
                return true;
            }
            Key::Char('t') | Key::Char('T') => {
                let cur_idx = THEMES
                    .iter()
                    .position(|t| t.name == self.theme.name)
                    .unwrap_or(0);
                self.modal = Some(Modal::Themes {
                    selected: cur_idx,
                    original: self.theme.name.to_owned(),
                });
            }
            Key::Char('c') | Key::Char('C') => {
                self.caps = match self.caps {
                    CapStyle::Round => CapStyle::Block,
                    CapStyle::Block => CapStyle::Round,
                };
                persist_prefs(self.theme.name, self.caps);
                self.modal = Some(Modal::Help);
            }
            Key::Char('r') | Key::Char('R') => {
                self.state.reset_history();
                self.set_toast("Reset session peak counters", false);
                self.modal = Some(Modal::Help);
            }
            Key::Char('m') | Key::Char('M') => {
                let selected = self
                    .state
                    .saved_groups
                    .iter()
                    .position(|g| g.state == "running")
                    .unwrap_or(0);
                self.modal = Some(Modal::Models { selected });
            }
            Key::Char('v') | Key::Char('V') => {
                self.modal = Some(Modal::Services {
                    node_tab: 0,
                    selected: 0,
                });
            }
            Key::Char('b') | Key::Char('B') => {
                self.modal = Some(Modal::Benchmark { scroll: 0 });
            }
            _ => self.modal = Some(Modal::Help),
        }
        true
    }

    fn handle_themes_key(&mut self, mut selected: usize, original: String, key: Key) -> bool {
        let len = THEMES.len();
        match key {
            Key::Esc | Key::Char('q') => {
                if let Some(t) = find_theme(&original) {
                    self.theme = t;
                }
                self.modal = Some(Modal::Help);
            }
            Key::Up | Key::Char('k') => {
                if len > 0 {
                    selected = if selected == 0 { len - 1 } else { selected - 1 };
                    self.theme = &THEMES[selected];
                }
                self.modal = Some(Modal::Themes { selected, original });
            }
            Key::Down | Key::Char('j') => {
                if len > 0 {
                    selected = (selected + 1) % len;
                    self.theme = &THEMES[selected];
                }
                self.modal = Some(Modal::Themes { selected, original });
            }
            Key::Enter => {
                if let Some(t) = THEMES.get(selected) {
                    self.theme = t;
                    persist_prefs(t.name, self.caps);
                    self.set_toast(format!("Theme set to {}", t.name), false);
                }
                self.modal = Some(Modal::Help);
            }
            _ => self.modal = Some(Modal::Themes { selected, original }),
        }
        true
    }

    #[allow(clippy::too_many_arguments)]
    fn handle_confirm_key(
        &mut self,
        action: ConfirmAction,
        title: String,
        message: String,
        danger: bool,
        can_drain: bool,
        key: Key,
        tx: &mpsc::Sender<ActionReq>,
    ) -> bool {
        match key {
            Key::Char('d') | Key::Char('D') if can_drain => match action {
                ConfirmAction::Switch { to, .. } => {
                    let _ = tx.try_send(ActionReq::Switch {
                        to,
                        force: false,
                        drain: true,
                    });
                }
                ConfirmAction::Stop { group, .. } => {
                    let _ = tx.try_send(ActionReq::Stop {
                        group,
                        force: false,
                        drain: true,
                    });
                }
                ConfirmAction::ServiceStop { id, force } => {
                    let _ = tx.try_send(ActionReq::ServiceStop { id, force });
                }
            },
            Key::Char('y') | Key::Char('Y') | Key::Enter => match action {
                ConfirmAction::Switch { to, force } => {
                    let _ = tx.try_send(ActionReq::Switch {
                        to,
                        force,
                        drain: false,
                    });
                }
                ConfirmAction::Stop { group, force } => {
                    let _ = tx.try_send(ActionReq::Stop {
                        group,
                        force,
                        drain: false,
                    });
                }
                ConfirmAction::ServiceStop { id, force } => {
                    let _ = tx.try_send(ActionReq::ServiceStop { id, force });
                }
            },
            Key::Char('n') | Key::Char('N') | Key::Esc => {}
            _ => {
                self.modal = Some(Modal::Confirm {
                    action,
                    title,
                    message,
                    danger,
                    can_drain,
                });
            }
        }
        true
    }

    fn scroll_logs(&mut self, delta: isize) {
        if let Some(log) = &mut self.logs {
            let visible_rows = self.last_rows.saturating_sub(24).max(6);
            let max_scroll = log.lines.len().saturating_sub(visible_rows);
            if log.follow {
                log.scroll = max_scroll;
                log.follow = false;
            }
            if delta < 0 {
                log.scroll = log.scroll.saturating_sub(delta.unsigned_abs());
            } else {
                log.scroll = log.scroll.saturating_add(delta as usize).min(max_scroll);
            }
        }
    }

    fn toggle_log_follow(&mut self) {
        if let Some(log) = &mut self.logs {
            let visible_rows = self.last_rows.saturating_sub(24).max(6);
            let max_scroll = log.lines.len().saturating_sub(visible_rows);
            log.follow = !log.follow;
            if log.follow {
                log.scroll = max_scroll;
            }
        }
    }

    fn handle_dashboard_key(&mut self, key: Key, tx: &mpsc::Sender<ActionReq>) -> bool {
        match key {
            Key::Char('q') | Key::Char('Q') => false,
            Key::Esc => {
                if self.logs.is_some() {
                    self.logs = None;
                    let _ = tx.try_send(ActionReq::CloseLogs);
                    true
                } else {
                    false
                }
            }
            Key::Up | Key::Char('k') if self.logs.is_some() => {
                self.scroll_logs(-1);
                true
            }
            Key::Down | Key::Char('j') if self.logs.is_some() => {
                self.scroll_logs(1);
                true
            }
            Key::PageUp if self.logs.is_some() => {
                self.scroll_logs(-10);
                true
            }
            Key::PageDown if self.logs.is_some() => {
                self.scroll_logs(10);
                true
            }
            Key::Char('f') | Key::Char('F') if self.logs.is_some() => {
                self.toggle_log_follow();
                true
            }
            Key::Tab | Key::Char(']') => {
                self.state.select_next_group();
                true
            }
            Key::Char('[') => {
                self.state.select_prev_group();
                true
            }
            Key::Char(' ') | Key::Char('p') | Key::Char('P') => {
                self.paused = !self.paused;
                true
            }
            Key::Char('t') | Key::Char('T') => {
                let nxt = next_theme_name(self.theme.name);
                if let Some(t) = find_theme(nxt) {
                    self.theme = t;
                    persist_prefs(t.name, self.caps);
                }
                true
            }
            Key::Char('c') | Key::Char('C') => {
                self.caps = match self.caps {
                    CapStyle::Round => CapStyle::Block,
                    CapStyle::Block => CapStyle::Round,
                };
                persist_prefs(self.theme.name, self.caps);
                true
            }
            Key::Char('r') | Key::Char('R') => {
                self.state.reset_history();
                true
            }
            Key::Char('m') | Key::Char('M') => {
                let selected = self
                    .state
                    .saved_groups
                    .iter()
                    .position(|g| g.state == "running")
                    .unwrap_or(0);
                self.modal = Some(Modal::Models { selected });
                true
            }
            Key::Char('v') | Key::Char('V') => {
                self.modal = Some(Modal::Services {
                    node_tab: 0,
                    selected: 0,
                });
                true
            }
            Key::Char('b') | Key::Char('B') => {
                self.modal = Some(Modal::Benchmark { scroll: 0 });
                true
            }
            Key::Char('h') | Key::Char('H') | Key::Char('?') => {
                self.modal = Some(Modal::Help);
                true
            }
            Key::Char('x') | Key::Char('X') => {
                if self
                    .state
                    .operation
                    .as_ref()
                    .is_some_and(|op| op.state == "running")
                {
                    let _ = tx.try_send(ActionReq::CancelOperation);
                } else if self
                    .state
                    .benchmark
                    .as_ref()
                    .is_some_and(|b| b.state == "running")
                {
                    let _ = tx.try_send(ActionReq::CancelBenchmark);
                } else {
                    self.set_toast("no operation or benchmark is currently running", true);
                }
                true
            }
            Key::Char('l') | Key::Char('L') => {
                if self.logs.is_some() {
                    self.logs = None;
                    let _ = tx.try_send(ActionReq::CloseLogs);
                } else if let Some((name, grp)) = self.state.featured_group() {
                    let group = name.to_owned();
                    let launch = Some(grp.launch.clone());
                    self.open_logs(group, launch, tx);
                } else if let Some(op) = self.state.operation.clone() {
                    self.open_logs(op.group, op.launch, tx);
                } else {
                    self.set_toast("no running group or recent operation to view logs", true);
                }
                true
            }
            _ => true,
        }
    }
}
