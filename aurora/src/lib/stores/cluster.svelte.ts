import { browser } from '$app/env';
import { apiGet, apiPost, fetchJsonOrNull } from '$lib/api';
import { LOGS_WORD_WRAP_STORAGE_KEY, parseStoredWordWrap, serializeWordWrap } from '$lib/logsPrefs';
import { createManagedEventSource, jsonEvent, subscribeJobStream, type SseHandle } from '$lib/sse';
import { DEFAULT_THEME, getTheme, THEMES, type ThemeDef } from '$lib/themes';
import { mergeDownloadSnapshot } from '$lib/downloadProgress';
import { visibleOperationLog, type OperationLogClear } from '$lib/operationLog';
import {
	consumeReplayLine,
	finishReplay,
	GROUP_LOG_MAX_LINES,
	replayAnchor,
	replayQuietDelay,
	RECONNECT_MARKER
} from '$lib/groupLogReplay';
import type {
	DownloadJob,
	GroupCrash,
	GroupMetricsLive,
	GroupSeries,
	GroupsResponse,
	HealthResponse,
	LiveSample,
	MetricsHistoryResponse,
	NodeLive,
	NodeSeries,
	Operation,
	PingResult,
	SavedGroup,
	UpsSeries
} from '$lib/types';

const MAX_POINTS = 3600;
const TOAST_TTL_MS = 4500;

interface ToastTimerEntry {
	timer: ReturnType<typeof setTimeout> | null;
	remainingMs: number;
	startedAt: number | null;
	paused: boolean;
}

export type ConfirmModalState =
	| {
			kind: 'switch';
			targetGroup: string;
			holders: string[];
			busy?: { group: string; active: number; pending: number } | null;
	  }
	| {
			kind: 'busy-stop';
			targetGroup: string;
			active: number;
			pending: number;
	  };

export interface ToastItem {
	id: number;
	kind: 'ok' | 'warn' | 'err';
	message: string;
}

class ClusterStore {
	// Connection & telemetry state
	connected = $state(false);
	reconnecting = $state(false);
	sessionExpired = $state(false);
	lastError = $state<string | null>(null);
	health = $state<HealthResponse | null>(null);
	sample = $state<LiveSample | null>(null);
	groups = $state<SavedGroup[]>([]);
	operation = $state<Operation | null>(null);
	lastCrash = $state<GroupCrash | null>(null);
	selectedGroup = $state<string | null>(null);
	historyWindow = $state<number>(600);
	historyVersion = $state<number>(0);

	// Non-reactive high-frequency time-series buffers (bumped via historyVersion for uPlot)
	groupSeries = new Map<string, GroupSeries>();
	nodeSeries = new Map<string, NodeSeries>();
	upsSeries: UpsSeries | null = null;

	// Theme state
	themeName = $state<string>(DEFAULT_THEME);
	themeModalOpen = $state(false);
	previewThemeName = $state<string | null>(null);

	// Global active download/push tracking (compact header pill while running).
	activeDownload = $state<DownloadJob | null>(null);
	/** Dismissed finished download id (persists across route navigation). */
	downloadDismissedId = $state<number | null>(null);
	/** Local timestamp when the running -> terminal transition was observed. */
	downloadLocalFinished = $state<{ jobId: number; at: number } | null>(null);
	/** Monotonic counter bumped when a download finishes, for page-level refreshes. */
	downloadFinishSeq = $state(0);

	// Dockable Live Logs drawer (stays accessible while navigating Overview/Models/Services)
	logsOpen = $state(false);
	logsMode = $state<'group' | 'service' | 'operation'>('group');
	logsGroup = $state<string | null>(null);
	logsServiceId = $state<string | null>(null);
	logsDesktopWidth = $state(480);
	logsWordWrap = $state(true);
	groupLogLines = $state<string[]>([]);
	operationLogClear = $state<OperationLogClear | null>(null);
	logsConnected = $state(false);

	// Confirmation modal & toasts
	confirmModal = $state<ConfirmModalState | null>(null);
	actionBusy = $state(false);
	toasts = $state<ToastItem[]>([]);

	private started = false;
	private metricsStream: SseHandle | null = null;
	private opStream: SseHandle | null = null;
	private logStream: SseHandle | null = null;
	private groupLogReplayAnchor: string[] = [];
	private groupLogReplayBuffer: string[] = [];
	private groupLogReplayPending = false;
	private groupLogReplayFirstLineAt: number | null = null;
	private groupLogReplayTimer: ReturnType<typeof setTimeout> | null = null;
	private downloadStream: SseHandle | null = null;
	private sessionCheckPromise: Promise<boolean> | null = null;
	private hiddenAt: number | null = null;
	private toastSeq = 1;
	private toastTimers = new Map<number, ToastTimerEntry>();
	private visibilityHandler: (() => void) | null = null;
	private dismissedCrashAt = 0;

	get activeTheme(): ThemeDef {
		return getTheme(this.previewThemeName ?? this.themeName);
	}

	get runningGroupNames(): string[] {
		return Object.entries(this.sample?.groups ?? {})
			.filter(([, g]) => g.running)
			.map(([name]) => name);
	}

	get activeGroupName(): string | null {
		const running = this.runningGroupNames;
		if (this.selectedGroup && running.includes(this.selectedGroup)) {
			return this.selectedGroup;
		}
		const op = this.operation;
		if (op && op.state === 'running' && op.group && running.includes(op.group)) {
			return op.group;
		}
		const serving = running.find((name) => this.sample?.groups[name]?.serving);
		if (serving) return serving;
		if (running.length > 0) return running[0];
		return null;
	}

	get activeGroupMetrics(): GroupMetricsLive | null {
		const name = this.activeGroupName;
		if (!name || !this.sample) return null;
		return this.sample.groups[name] ?? null;
	}

	get sortedNodes(): [string, NodeLive][] {
		if (!this.sample?.nodes) return [];
		return Object.entries(this.sample.nodes).sort(([a], [b]) => a.localeCompare(b));
	}

	initTheme() {
		if (!browser) return;
		try {
			const saved = localStorage.getItem('chaldea-theme');
			if (saved && THEMES.some((t) => t.name === saved)) {
				this.themeName = saved;
			}
		} catch {
			// Ignore storage errors
		}
		this.applyDomTheme(this.themeName);
	}

	initLogsPrefs() {
		if (!browser) return;
		try {
			this.logsWordWrap = parseStoredWordWrap(localStorage.getItem(LOGS_WORD_WRAP_STORAGE_KEY));
		} catch {
			this.logsWordWrap = true;
		}
	}

	setLogsWordWrap(enabled: boolean) {
		this.logsWordWrap = enabled;
		if (!browser) return;
		try {
			localStorage.setItem(LOGS_WORD_WRAP_STORAGE_KEY, serializeWordWrap(enabled));
		} catch {
			// Ignore storage errors
		}
	}

	applyDomTheme(name: string) {
		if (!browser) return;
		const def = getTheme(name);
		document.documentElement.setAttribute('data-theme', def.name);
		const meta = document.querySelector('meta[name="theme-color"]');
		if (meta) meta.setAttribute('content', def.bg);
	}

	openThemePicker() {
		this.previewThemeName = this.themeName;
		this.themeModalOpen = true;
	}

	setPreviewTheme(name: string) {
		this.previewThemeName = name;
		this.applyDomTheme(name);
	}

	commitTheme(name: string) {
		this.themeName = name;
		this.previewThemeName = null;
		this.themeModalOpen = false;
		this.applyDomTheme(name);
		if (browser) {
			try {
				localStorage.setItem('chaldea-theme', name);
			} catch {
				// Ignore
			}
		}
		this.pushToast('ok', `Theme set to ${getTheme(name).label}`);
	}

	cancelThemePicker() {
		this.previewThemeName = null;
		this.themeModalOpen = false;
		this.applyDomTheme(this.themeName);
	}

	pushToast(kind: ToastItem['kind'], message: string) {
		const id = this.toastSeq++;
		if (this.toasts.length >= 4) {
			for (const evicted of this.toasts.slice(0, this.toasts.length - 3)) {
				this.clearToastTimer(evicted.id);
			}
		}
		this.toasts = [...this.toasts.slice(-3), { id, kind, message }];
		if (browser) {
			this.toastTimers.set(id, {
				timer: null,
				remainingMs: TOAST_TTL_MS,
				startedAt: null,
				paused: false
			});
			this.scheduleToastTimer(id);
		}
	}

	dismissToast(id: number) {
		this.clearToastTimer(id);
		this.toasts = this.toasts.filter((t) => t.id !== id);
	}

	pauseToast(id: number) {
		const entry = this.toastTimers.get(id);
		if (!entry || entry.paused) return;
		entry.paused = true;
		if (entry.timer !== null) {
			if (entry.startedAt !== null) {
				entry.remainingMs = Math.max(0, entry.remainingMs - (Date.now() - entry.startedAt));
			}
			clearTimeout(entry.timer);
			entry.timer = null;
			entry.startedAt = null;
		}
	}

	resumeToast(id: number) {
		const entry = this.toastTimers.get(id);
		if (!entry || !entry.paused) return;
		entry.paused = false;
		if (entry.remainingMs <= 0) {
			this.dismissToast(id);
			return;
		}
		this.scheduleToastTimer(id);
	}

	private scheduleToastTimer(id: number) {
		const entry = this.toastTimers.get(id);
		if (!entry || entry.paused) return;
		if (entry.timer !== null) clearTimeout(entry.timer);
		entry.startedAt = Date.now();
		entry.timer = setTimeout(() => {
			this.dismissToast(id);
		}, entry.remainingMs);
	}

	private clearToastTimer(id: number) {
		const entry = this.toastTimers.get(id);
		if (entry?.timer !== null && entry?.timer !== undefined) {
			clearTimeout(entry.timer);
		}
		this.toastTimers.delete(id);
	}

	private clearAllToastTimers() {
		for (const entry of this.toastTimers.values()) {
			if (entry.timer !== null) clearTimeout(entry.timer);
		}
		this.toastTimers.clear();
		this.toasts = [];
	}

	async dismissCrash() {
		const prev = this.lastCrash;
		const prevDismissedAt = this.dismissedCrashAt;
		const nextDismissedAt = prev ? Math.max(prevDismissedAt, prev.at) : prevDismissedAt;
		this.dismissedCrashAt = nextDismissedAt;
		this.lastCrash = null;
		const res = await apiPost<{ cleared?: boolean }>(
			'/api/groups/crash/dismiss',
			{},
			{
				fallbackError: 'Failed to dismiss crash notice'
			}
		);
		if (!res.ok) {
			if (this.dismissedCrashAt === nextDismissedAt) {
				this.dismissedCrashAt = prevDismissedAt;
			}
			if (this.lastCrash === null && prev) {
				this.lastCrash = prev;
			}
			this.pushToast('err', res.error);
		}
	}

	start() {
		if (!browser || this.started) return;
		this.started = true;
		this.sessionExpired = false;
		this.lastError = null;
		this.initTheme();

		void this.refreshAll();
		this.connectMetricsStream();
		this.connectOperationStream();
		this.connectDownloadStream();

		this.visibilityHandler = () => {
			if (document.visibilityState === 'hidden') {
				this.hiddenAt = Date.now();
				return;
			}
			if (document.visibilityState === 'visible') {
				const stale = this.hiddenAt === null || Date.now() - this.hiddenAt > 15_000;
				this.hiddenAt = null;
				if (stale || !this.connected) {
					void this.refreshAll();
				} else {
					void this.refreshGroups();
					void this.refreshDownloads();
				}
				if (!this.connected) {
					this.connectMetricsStream();
					this.connectOperationStream();
					this.connectDownloadStream();
				}
			}
		};
		document.addEventListener('visibilitychange', this.visibilityHandler);
	}

	stop() {
		if (!browser) return;
		this.started = false;
		this.sessionCheckPromise = null;
		this.metricsStream?.close();
		this.metricsStream = null;
		this.opStream?.close();
		this.opStream = null;
		this.closeDownloadStream();
		this.closeLogsStream();
		this.clearAllToastTimers();
		if (this.visibilityHandler) {
			document.removeEventListener('visibilitychange', this.visibilityHandler);
			this.visibilityHandler = null;
		}
	}

	async refreshAll() {
		await Promise.all([
			this.refreshHealth(),
			this.refreshGroups(),
			this.refreshHistory(),
			this.refreshDownloads()
		]);
	}

	async refreshDownloads() {
		const data = await fetchJsonOrNull<{ current?: DownloadJob | null }>('/api/downloads');
		if (data && 'current' in data) this.reconcileDownload(data.current ?? null);
	}

	/** Single state setter for both SSE and REST downloads; runs finish side effects once. */
	private applyDownload(next: DownloadJob | null) {
		const prev = this.activeDownload;
		this.activeDownload = next;
		if (prev?.id === next?.id && prev?.state === 'running' && next && next.state !== 'running') {
			this.downloadLocalFinished = { jobId: next.id, at: Date.now() };
			this.downloadFinishSeq++;
			const kind = next.mode === 'relocate' ? 'Relocate' : 'Download';
			const tone = next.state === 'succeeded' ? 'ok' : next.state === 'cancelled' ? 'warn' : 'err';
			this.pushToast(tone, `${kind} ${next.repository} ${next.state}`);
		}
	}

	/** Merge a REST `/api/downloads` snapshot into the SSE-owned active job. */
	reconcileDownload(incoming: DownloadJob | null) {
		this.applyDownload(mergeDownloadSnapshot(this.activeDownload, incoming));
	}

	async refreshHealth() {
		const data = await fetchJsonOrNull<HealthResponse>('/api/health');
		if (data) this.health = data;
	}

	private historySeq = 0;
	private groupsSeq = 0;

	async refreshGroups() {
		const seq = ++this.groupsSeq;
		const data = await fetchJsonOrNull<GroupsResponse>('/api/groups');
		if (!data || seq !== this.groupsSeq) return;
		if (data) {
			this.groups = data.groups ?? [];
			if (data.operation !== undefined) {
				const incoming = data.operation;
				const current = this.operation;
				if (!current) {
					this.operation = incoming;
				} else if (incoming === null) {
					if (current.state !== 'running') this.operation = null;
				} else if (incoming.id > current.id) {
					this.operation = incoming;
				} else if (incoming.id === current.id) {
					if (current.state === 'running' || incoming.state !== 'running') {
						this.operation = incoming.log_seq >= current.log_seq ? incoming : current;
					}
				}
			}
			if (data.last_crash !== undefined) {
				this.lastCrash =
					data.last_crash && data.last_crash.at <= this.dismissedCrashAt ? null : data.last_crash;
			}
		}
	}

	async refreshHistory(windowSec = this.historyWindow) {
		this.historyWindow = windowSec;
		const seq = ++this.historySeq;
		const data = await fetchJsonOrNull<MetricsHistoryResponse>(`/api/metrics?window=${windowSec}`);
		if (!data || seq !== this.historySeq) return;
		if (!this.sample || data.at >= this.sample.at) {
			this.sample = {
				cluster: data.cluster,
				at: data.at,
				groups: data.groups ?? {},
				nodes: data.nodes ?? {},
				comfy: data.comfy,
				services: data.services,
				ups: data.ups?.live ? { live: data.ups.live } : null
			};
		}
		this.groupSeries.clear();
		for (const [name, g] of Object.entries(data.groups ?? {})) {
			if (g.series) this.groupSeries.set(name, g.series);
		}
		this.nodeSeries.clear();
		for (const [name, n] of Object.entries(data.nodes ?? {})) {
			if (n.series) this.nodeSeries.set(name, n.series);
		}
		this.upsSeries = data.ups?.series ?? null;
		this.historyVersion++;
	}

	private appendSampleToSeries(s: LiveSample) {
		for (const [name, g] of Object.entries(s.groups ?? {})) {
			const pt = g.latest;
			if (!pt) continue;
			let ser = this.groupSeries.get(name);
			if (!ser) {
				ser = {
					at: [],
					prefill_tps: [],
					generation_tps: [],
					verify_per_second: [],
					reused_tps: [],
					acceptance: [],
					mean_toks_per_step: [],
					accept_rate: [],
					depth: [],
					active: [],
					pending: [],
					kv_free_tokens: [],
					kv_cached_tokens: [],
					first_response_median_seconds: []
				};
				this.groupSeries.set(name, ser);
			}
			if (ser.at.length > 0 && ser.at[ser.at.length - 1] >= pt.at) continue;
			ser.at.push(pt.at);
			ser.prefill_tps.push(pt.prefill_tps);
			ser.generation_tps.push(pt.generation_tps);
			ser.verify_per_second.push(pt.verify_per_second);
			ser.reused_tps.push(pt.reused_tps);
			ser.acceptance.push(pt.acceptance ?? null);
			ser.mean_toks_per_step?.push(pt.mean_toks_per_step ?? null);
			ser.accept_rate?.push(pt.accept_rate ?? null);
			ser.depth.push(pt.depth ?? null);
			ser.active.push(pt.active);
			ser.pending.push(pt.pending);
			ser.kv_free_tokens.push(pt.kv_free_tokens);
			ser.kv_cached_tokens.push(pt.kv_cached_tokens);
			ser.first_response_median_seconds.push(pt.first_response_median_seconds ?? null);
			if (ser.at.length > MAX_POINTS) {
				ser.at.shift();
				ser.prefill_tps.shift();
				ser.generation_tps.shift();
				ser.verify_per_second.shift();
				ser.reused_tps.shift();
				ser.acceptance.shift();
				ser.mean_toks_per_step?.shift();
				ser.accept_rate?.shift();
				ser.depth.shift();
				ser.active.shift();
				ser.pending.shift();
				ser.kv_free_tokens.shift();
				ser.kv_cached_tokens.shift();
				ser.first_response_median_seconds.shift();
			}
		}

		for (const [name, n] of Object.entries(s.nodes ?? {})) {
			let ser = this.nodeSeries.get(name);
			if (!ser) {
				ser = { at: [], memory_free: [], utilization: [], temperature: [] };
				this.nodeSeries.set(name, ser);
			}
			if (ser.at.length > 0 && ser.at[ser.at.length - 1] >= s.at) continue;
			ser.at.push(s.at);
			ser.memory_free.push(n.memory_free ?? 0);
			ser.utilization.push(n.utilization ?? null);
			ser.temperature.push(n.temperature ?? null);
			if (ser.at.length > MAX_POINTS) {
				ser.at.shift();
				ser.memory_free.shift();
				ser.utilization.shift();
				ser.temperature.shift();
			}
		}

		const upsLive = s.ups?.live ?? null;
		if (upsLive && upsLive.connection_state === 'ok' && upsLive.last_poll_at != null) {
			const ts = upsLive.last_poll_at;
			if (!this.upsSeries) {
				this.upsSeries = { at: [], load_w: [], load_pct: [], battery_charge: [], on_battery: [] };
			}
			if (this.upsSeries.at.length === 0 || this.upsSeries.at[this.upsSeries.at.length - 1] < ts) {
				this.upsSeries.at.push(ts);
				this.upsSeries.load_w.push(upsLive.estimated_load_w ?? null);
				this.upsSeries.load_pct.push(upsLive.load_pct ?? null);
				this.upsSeries.battery_charge.push(upsLive.battery_charge ?? null);
				this.upsSeries.on_battery.push(upsLive.on_battery === true);
				if (this.upsSeries.at.length > MAX_POINTS) {
					this.upsSeries.at.shift();
					this.upsSeries.load_w.shift();
					this.upsSeries.load_pct.shift();
					this.upsSeries.battery_charge.shift();
					this.upsSeries.on_battery.shift();
				}
			}
		}

		this.historyVersion++;
	}

	/**
	 * Shared SSE reconnect guard: coalesces concurrent `/api/auth/status` probes when multiple
	 * streams error together and stops all background reconnect loops if the session has expired.
	 */
	async ensureSessionAlive(): Promise<boolean> {
		if (!this.started || this.sessionExpired) return false;
		if (!this.sessionCheckPromise) {
			this.sessionCheckPromise = this.checkSessionTerminated().finally(() => {
				this.sessionCheckPromise = null;
			});
		}
		return !(await this.sessionCheckPromise);
	}

	/** Probe `/api/auth/status` when an EventSource errors to detect expired sessions. */
	private async checkSessionTerminated(): Promise<boolean> {
		const res = await apiGet<{ authMode?: string }>('/api/auth/status', { cache: 'no-store' });
		if (!this.started) return true;
		if (res.status === 401) {
			this.handleExpiredSession('/login');
			return true;
		}
		if (res.ok && (res.data.authMode === 'login' || res.data.authMode === 'setup')) {
			this.handleExpiredSession(res.data.authMode === 'setup' ? '/setup' : '/login');
			return true;
		}
		return false;
	}

	private handleExpiredSession(targetPath: string) {
		this.sessionExpired = true;
		this.connected = false;
		this.reconnecting = false;
		this.lastError = 'Session expired — sign in again';
		this.metricsStream?.close();
		this.metricsStream = null;
		this.opStream?.close();
		this.opStream = null;
		this.closeDownloadStream();
		this.closeLogsStream();
		if (typeof window !== 'undefined' && window.location.pathname !== targetPath) {
			window.location.href = targetPath;
		}
	}

	private connectDownloadStream() {
		if (this.sessionExpired) return;
		this.closeDownloadStream();
		this.downloadStream = subscribeJobStream<DownloadJob>({
			url: '/api/downloads/stream',
			maxLines: 400,
			getJob: () => this.activeDownload,
			setJob: (job) => {
				this.applyDownload(job);
			},
			beforeReconnect: async () => this.started && (await this.ensureSessionAlive())
		});
	}

	private closeDownloadStream() {
		this.downloadStream?.close();
		this.downloadStream = null;
	}

	private connectMetricsStream() {
		if (this.sessionExpired) return;
		this.metricsStream?.close();
		this.metricsStream = createManagedEventSource('/api/metrics/stream', {
			onOpen: (isReconnect) => {
				this.connected = true;
				this.reconnecting = false;
				this.lastError = null;
				if (isReconnect) {
					void this.refreshAll();
				}
			},
			onError: () => {
				this.connected = false;
				if (this.started && !this.sessionExpired) {
					this.reconnecting = true;
				}
			},
			beforeReconnect: async () => this.started && (await this.ensureSessionAlive()),
			events: {
				sample: jsonEvent<LiveSample>((parsed) => {
					this.connected = true;
					this.reconnecting = false;
					this.lastError = null;
					this.sample = parsed;
					this.appendSampleToSeries(parsed);
				})
			}
		});
	}

	private connectOperationStream() {
		if (this.sessionExpired) return;
		this.opStream?.close();
		this.opStream = subscribeJobStream<Operation>({
			url: '/api/operation/stream',
			maxLines: 400,
			getJob: () => this.operation,
			setJob: (op) => {
				this.operation = op;
			},
			beforeReconnect: async () => this.started && (await this.ensureSessionAlive()),
			onState: (op, prev) => {
				if (prev?.state === 'running' && op.state !== 'running') {
					void this.refreshGroups();
					void this.refreshHistory();
					if (op.state === 'succeeded') {
						this.pushToast('ok', `${op.kind} ${op.group ?? ''} completed`.trim());
					} else if (op.state === 'cancelled') {
						this.pushToast('warn', 'Operation cancelled');
					} else if (op.state === 'failed') {
						this.pushToast('err', op.error || 'Operation failed');
					}
				}
			}
		});
	}

	openGroupLogs(groupName?: string) {
		const target = groupName ?? this.activeGroupName;
		this.logsMode = 'group';
		this.logsOpen = true;
		if (target) {
			this.attachGroupLogs(target);
		}
	}

	openServiceLogs(serviceId: string) {
		this.logsMode = 'service';
		this.logsServiceId = serviceId;
		this.logsOpen = true;
		this.attachServiceLogs(serviceId);
	}

	openOperationLogs() {
		this.logsMode = 'operation';
		this.logsOpen = true;
	}

	/** Clear the current Live Logs buffer; new lines continue to append for an active stream/job. */
	clearLogBuffer() {
		if (this.logsMode === 'operation') {
			this.operationLogClear = this.operation
				? {
						id: this.operation.id,
						seq: this.operation.log_seq
					}
				: null;
			return;
		}
		const nextAnchor = replayAnchor(this.groupLogLines);
		if (nextAnchor.length > 0) this.groupLogReplayAnchor = nextAnchor;
		this.groupLogReplayBuffer = [];
		this.groupLogReplayFirstLineAt = null;
		this.groupLogReplayPending = false;
		this.clearGroupLogReplayTimer();
		this.groupLogLines = [];
	}

	/** Operation log lines after removing any prefix the operator cleared. */
	operationLogLines(): string[] {
		return visibleOperationLog(this.operation, this.operationLogClear);
	}

	closeLogs() {
		this.logsOpen = false;
		this.closeLogsStream();
	}

	attachGroupLogs(groupName: string) {
		this.logsGroup = groupName;
		this.openLogStream(`/api/groups/${encodeURIComponent(groupName)}/logs`);
	}

	attachServiceLogs(serviceId: string) {
		this.logsServiceId = serviceId;
		this.openLogStream(`/api/services/${encodeURIComponent(serviceId)}/logs`);
	}

	private openLogStream(url: string) {
		this.groupLogReplayAnchor = [];
		this.groupLogReplayBuffer = [];
		this.groupLogReplayFirstLineAt = null;
		this.groupLogReplayPending = false;
		this.clearGroupLogReplayTimer();
		this.groupLogLines = [];
		this.closeLogsStream();
		if (!browser || this.sessionExpired) return;

		this.logStream = createManagedEventSource(url, {
			endEvent: 'end',
			onOpen: (isReconnect) => {
				this.logsConnected = true;
				// Server replays retained history on reconnect: reset to a boundary marker, then
				// filter the replay burst so cleared lines stay hidden without evicting newer output.
				if (isReconnect) {
					this.groupLogLines = [RECONNECT_MARKER];
					if (this.groupLogReplayAnchor.length > 0) {
						this.groupLogReplayBuffer = [];
						this.groupLogReplayFirstLineAt = null;
						this.groupLogReplayPending = true;
					}
				}
			},
			onEnd: () => {
				this.logsConnected = false;
				this.logStream = null;
			},
			onError: () => {
				if (this.groupLogReplayPending) {
					this.clearGroupLogReplayTimer();
					this.groupLogReplayBuffer = [];
					this.groupLogReplayFirstLineAt = null;
				}
				this.logsConnected = false;
			},
			beforeReconnect: async () =>
				this.logsOpen && this.started && (await this.ensureSessionAlive()),
			events: {
				line: (line) => {
					if (this.groupLogReplayPending) {
						this.groupLogReplayBuffer = consumeReplayLine(this.groupLogReplayBuffer, line);
						const now = Date.now();
						if (this.groupLogReplayFirstLineAt === null) {
							this.groupLogReplayFirstLineAt = now;
						}
						this.scheduleGroupLogReplayQuiet(now);
						return;
					}
					this.appendGroupLogLine(line);
				}
			}
		});
	}

	private appendGroupLogLine(line: string) {
		this.groupLogLines = [...this.groupLogLines.slice(-(GROUP_LOG_MAX_LINES - 1)), line];
	}

	private scheduleGroupLogReplayQuiet(now = Date.now()) {
		if (this.groupLogReplayFirstLineAt === null) return;
		this.clearGroupLogReplayTimer();
		const delay = replayQuietDelay(this.groupLogReplayFirstLineAt, now);
		this.groupLogReplayTimer = setTimeout(() => {
			this.groupLogReplayTimer = null;
			if (!this.groupLogReplayPending) return;
			const result = finishReplay(this.groupLogReplayAnchor, this.groupLogReplayBuffer);
			this.groupLogReplayPending = false;
			this.groupLogReplayBuffer = [];
			this.groupLogReplayFirstLineAt = null;
			if (!result.matched) this.groupLogReplayAnchor = [];
			for (const visibleLine of result.visible) {
				this.appendGroupLogLine(visibleLine);
			}
		}, delay);
	}

	private clearGroupLogReplayTimer() {
		if (this.groupLogReplayTimer) clearTimeout(this.groupLogReplayTimer);
		this.groupLogReplayTimer = null;
	}

	private closeLogsStream() {
		this.clearGroupLogReplayTimer();
		this.groupLogReplayPending = false;
		this.groupLogReplayFirstLineAt = null;
		this.logStream?.close();
		this.logStream = null;
		this.logsConnected = false;
	}

	// ---- Cluster Control Actions ----

	async startGroup(name: string) {
		this.actionBusy = true;
		try {
			const res = await apiPost<{
				holders?: string[];
				operation?: Operation;
				warning?: string;
			}>(`/api/groups/${encodeURIComponent(name)}/start`, {}, { fallbackError: 'Start failed' });
			if (!res.ok) {
				if (res.status === 409 && res.data.holders && res.data.holders.length > 0) {
					// Another model holds these nodes -> prompt to switch
					const busyHolder = res.data.holders
						.map((h) => {
							const live = this.sample?.groups[h]?.latest;
							const saved = this.groups.find((g) => g.name === h);
							const active = live?.active ?? saved?.active ?? 0;
							const pending = live?.pending ?? saved?.pending ?? 0;
							return active > 0 || pending > 0 ? { group: h, active, pending } : null;
						})
						.find(Boolean);
					this.confirmModal = {
						kind: 'switch',
						targetGroup: name,
						holders: res.data.holders,
						busy: busyHolder ?? null
					};
					return;
				}
				this.pushToast('err', res.error);
				return;
			}
			if (res.data.operation) this.operation = res.data.operation;
			if (res.data.warning) this.pushToast('warn', res.data.warning);
			else this.pushToast('ok', `Starting ${name}…`);
			this.openOperationLogs();
		} finally {
			this.actionBusy = false;
		}
	}

	async switchGroup(target: string, opts: { drain?: boolean; force?: boolean } = {}) {
		this.actionBusy = true;
		try {
			const res = await apiPost<{
				busy?: { group: string; active: number; pending: number };
				operation?: Operation;
			}>(
				'/api/switch',
				{
					to: target,
					drain: Boolean(opts.drain),
					force: Boolean(opts.force),
					drain_timeout_seconds: 120
				},
				{ fallbackError: 'Switch failed' }
			);
			if (!res.ok) {
				if (res.status === 409 && res.data.busy) {
					this.confirmModal = {
						kind: 'switch',
						targetGroup: target,
						holders: [res.data.busy.group],
						busy: res.data.busy
					};
					return;
				}
				this.pushToast('err', res.error);
				return;
			}
			this.confirmModal = null;
			if (res.data.operation) this.operation = res.data.operation;
			this.pushToast('ok', `Switching to ${target}…`);
			this.openOperationLogs();
		} finally {
			this.actionBusy = false;
		}
	}

	async stopGroup(name: string, opts: { drain?: boolean; force?: boolean } = {}) {
		this.actionBusy = true;
		try {
			const res = await apiPost<{
				busy?: { group: string; active: number; pending: number };
				operation?: Operation;
			}>(
				`/api/groups/${encodeURIComponent(name)}/stop`,
				{
					drain: Boolean(opts.drain),
					force: Boolean(opts.force),
					drain_timeout_seconds: 120
				},
				{ fallbackError: 'Stop failed' }
			);
			if (!res.ok) {
				if (res.status === 409 && res.data.busy) {
					this.confirmModal = {
						kind: 'busy-stop',
						targetGroup: name,
						active: res.data.busy.active,
						pending: res.data.busy.pending
					};
					return;
				}
				this.pushToast('err', res.error);
				return;
			}
			this.confirmModal = null;
			if (res.data.operation) this.operation = res.data.operation;
			this.pushToast('ok', `Stopping ${name}…`);
		} finally {
			this.actionBusy = false;
		}
	}

	private async groupLifecycleOperation(
		name: string,
		action: 'sleep' | 'wake',
		body: Record<string, unknown>,
		fallbackError: string
	) {
		this.actionBusy = true;
		try {
			const res = await apiPost<{ operation?: Operation }>(
				`/api/groups/${encodeURIComponent(name)}/${action}`,
				body,
				{ fallbackError }
			);
			if (!res.ok) {
				this.pushToast('err', res.error);
				return;
			}
			if (res.data.operation) this.operation = res.data.operation;
			this.pushToast('ok', `${action === 'sleep' ? 'Sleeping' : 'Waking'} ${name}…`);
			this.openOperationLogs();
		} finally {
			this.actionBusy = false;
		}
	}

	async sleepGroup(name: string, level: 'auto' | 1 | 2 = 'auto') {
		await this.groupLifecycleOperation(name, 'sleep', { level }, 'Sleep failed');
	}

	async wakeGroup(name: string) {
		await this.groupLifecycleOperation(name, 'wake', {}, 'Wake failed');
	}

	async cancelOperation() {
		const res = await apiPost<{ operation?: Operation }>('/api/operation/cancel', undefined, {
			fallbackError: 'Cancel failed'
		});
		if (!res.ok) {
			this.pushToast('err', res.error);
			return;
		}
		if (res.data.operation) this.operation = res.data.operation;
		this.pushToast('warn', 'Cancellation requested');
	}

	async copyText(text: string, label: string): Promise<boolean> {
		if (typeof navigator !== 'undefined' && typeof navigator.clipboard?.writeText === 'function') {
			try {
				await navigator.clipboard.writeText(text);
				this.pushToast('ok', label);
				return true;
			} catch {
				// Fall through to execCommand fallback on clipboard permission or focus errors.
			}
		}
		if (typeof document !== 'undefined') {
			const prevFocus =
				document.activeElement instanceof HTMLElement ? document.activeElement : null;
			const textarea = document.createElement('textarea');
			textarea.value = text;
			textarea.setAttribute('readonly', '');
			textarea.style.position = 'fixed';
			textarea.style.opacity = '0';
			document.body.appendChild(textarea);
			try {
				textarea.focus();
				textarea.select();
				const ok = document.execCommand('copy');
				if (ok) {
					this.pushToast('ok', label);
					return true;
				}
			} catch {
				// Fall through to failure toast below.
			} finally {
				textarea.value = '';
				textarea.remove();
				if (prevFocus?.isConnected) prevFocus.focus();
			}
		}
		this.pushToast('err', 'Clipboard copy failed — select and copy manually');
		return false;
	}

	async purgeCaches() {
		const res = await apiPost<{ operation?: Operation }>('/api/cluster/purge', undefined, {
			fallbackError: 'Purge failed'
		});
		if (!res.ok) {
			this.pushToast('err', res.error);
			return;
		}
		if (res.data.operation) this.operation = res.data.operation;
		this.pushToast('ok', 'Dropping OS page caches across cluster…');
	}

	async pingGroup(name: string): Promise<PingResult | null> {
		const res = await apiPost<PingResult>(
			`/api/groups/${encodeURIComponent(name)}/ping`,
			{},
			{ fallbackError: 'Ping failed', networkError: 'Ping request failed' }
		);
		if (!res.ok) {
			this.pushToast('err', res.error);
			return null;
		}
		if (res.data.ok) {
			this.pushToast('ok', `Ping ${name}: ${res.data.latency_ms} ms (${res.data.reply ?? 'OK'})`);
		} else {
			this.pushToast('err', res.data.error || 'Ping failed');
		}
		return res.data;
	}
}

export const cluster = new ClusterStore();
