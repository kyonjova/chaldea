<script lang="ts">
	import { onDestroy, onMount } from 'svelte';
	import { subscribeNodeLogs } from '$lib/sse';
	import {
		AlertTriangle,
		BatteryCharging,
		CheckCircle2,
		Clock,
		FileCode2,
		History,
		Info,
		Link2,
		Moon,
		Package,
		Play,
		Power,
		RefreshCw,
		Save,
		ShieldCheck,
		SkipForward,
		Square,
		Sunrise,
		Unlink2,
		XCircle,
		Zap
	} from '@lucide/svelte';
	import { cluster } from '$lib/stores/cluster.svelte';
	import type {
		AuditEntry,
		AuroraPowerJob,
		AuroraPowerStatus,
		DoctorReport,
		FlareParityReport,
		FlareUpdateJob,
		FlareUpdateSettings,
		FlareUpdateSnapshot,
		MaintenanceJob,
		QuietHoursConfig,
		QuietHoursResumeMode,
		QuietHoursStatus,
		QuietHoursWeekday,
		ToolStatus,
		UplinkUpsStatus
	} from '$lib/types';

	let tab = $state<'maintenance' | 'quiet-hours' | 'doctor' | 'audit'>('maintenance');

	// Quiet Hours state
	const WEEKDAYS: { id: QuietHoursWeekday; label: string }[] = [
		{ id: 'mon', label: 'Mon' },
		{ id: 'tue', label: 'Tue' },
		{ id: 'wed', label: 'Wed' },
		{ id: 'thu', label: 'Thu' },
		{ id: 'fri', label: 'Fri' },
		{ id: 'sat', label: 'Sat' },
		{ id: 'sun', label: 'Sun' }
	];
	let qhStatus = $state<QuietHoursStatus | null>(null);
	let qhDraft = $state<QuietHoursConfig>({
		enabled: false,
		days: ['mon', 'tue', 'wed', 'thu', 'fri', 'sat', 'sun'],
		start_time: '02:00',
		end_time: '08:00',
		stop_services: true,
		purge_caches: false,
		drain_timeout_seconds: 120,
		force_after_drain: false,
		resume_mode: 'none',
		resume_groups: [],
		resume_services: false
	});
	let qhSaving = $state(false);
	let qhActionBusy = $state(false);
	let qhConfirmRunNow = $state(false);
	let qhPollTimer: ReturnType<typeof setInterval> | null = null;

	// Maintenance & Fleet Power state
	let maintJob = $state<MaintenanceJob | null>(null);
	let maintBusy = $state(false);
	let forceUpdate = $state(false);
	let powerForce = $state(false);
	let powerTargetAll = $state(true);
	let powerSelectedNodes = $state<string[]>([]);
	let powerConfirmAction = $state<'reboot' | 'shutdown' | null>(null);
	let gateConfirmShutdown = $state(false);
	let mobileMaintNode = $state<string>('');
	let syncScrollEnabled = $state(true);
	let hoveredPeer = $state<string | null>(null);
	let syncSlider = $state(1000);
	let syncingNow = false;
	let peerEls: Record<string, HTMLDivElement | null> = {};
	let controllerEl = $state<HTMLDivElement | null>(null);

	// Doctor & Tools state
	let doctor = $state<DoctorReport | null>(null);
	let tools = $state<ToolStatus[]>([]);
	let checkingUpdates = $state(false);
	let loadingDoctor = $state(false);

	// UPS & Aurora Wake / Graceful Power-Cycle state
	let auroraPower = $state<AuroraPowerStatus | null>(null);
	let uplinkUps = $state<UplinkUpsStatus | null>(null);
	let upsBusy = $state(false);
	let wakeConfirm = $state(false);
	let cycleConfirm = $state(false);
	let cycleBusyPrompt = $state<{
		error: string;
		active_groups: string[];
		active_services: string[];
	} | null>(null);
	let powerPollTimer: ReturnType<typeof setInterval> | null = null;

	// Audit & Config state
	let auditEntries = $state<AuditEntry[]>([]);
	let auditCategory = $state<string>('all');
	let redactedConfig = $state<Record<string, unknown> | null>(null);
	let showConfig = $state(false);

	let maintEs: EventSource | null = null;
	let flareUpdateEs: EventSource | null = null;
	let auditEs: EventSource | null = null;

	// Fleet HyperFlare Update state
	const UPSTREAM_FLARE_REPO_URL = 'https://github.com/NVIDIA/hyperflare-inference.git';
	let flareUpdateHelperInstalled = $state(true);
	let flareUpdateDraft = $state<FlareUpdateSettings>({
		enabled: false,
		core_dir: '~/data/projects/hyperflare-inference',
		core_repo_url: UPSTREAM_FLARE_REPO_URL,
		core_branch: 'main',
		build_selene: true,
		install_agent: true,
		update_recipes: true,
		recipes_nodes: 'all',
		recipes_dir: '~/data/projects/hyperflare-recipes',
		recipes_repo_url: 'https://github.com/local-inference-lab/hyperflare-recipes.git',
		recipes_branch: 'main',
		update_diffusion_recipes: false,
		diffusion_recipes_dir: '~/data/projects/hyperflare-diffusion-recipes',
		diffusion_recipes_repo_url:
			'https://github.com/local-inference-lab/hyperflare-diffusion-recipes.git',
		diffusion_recipes_branch: 'main',
		build_timeout_seconds: 1800
	});
	function flareSettingsKey(s: FlareUpdateSettings): string {
		return JSON.stringify(
			Object.fromEntries(Object.entries(s).sort(([a], [b]) => a.localeCompare(b)))
		);
	}
	let flareUpdateSaved = $state<FlareUpdateSettings | null>(null);
	let flareUpdateActiveSettings = $derived(flareUpdateSaved ?? flareUpdateDraft);
	let flareUpdateDirty = $derived(
		flareUpdateSaved !== null &&
			flareSettingsKey(flareUpdateDraft) !== flareSettingsKey(flareUpdateSaved)
	);
	let flareUpdateJob = $state<FlareUpdateJob | null>(null);
	let flareParity = $state<FlareParityReport | null>(null);
	let flareUpdateShowSettings = $state(false);
	let flareUpdateSaving = $state(false);
	let flareUpdateBusy = $state(false);
	let flareUpdateVerifying = $state(false);
	let flareRepoUrlOverride = $state('');
	let flareBranchOverride = $state('');
	let flareRecipesRepoUrlOverride = $state('');
	let flareRecipesBranchOverride = $state('');
	let flareDiffusionRepoUrlOverride = $state('');
	let flareDiffusionBranchOverride = $state('');
	let flareCleanDirty = $state(false);
	let flareForce = $state(false);
	let flareActiveNodeTab = $state('');

	let hasFlareOneRunOverride = $derived(
		flareRepoUrlOverride.trim().length > 0 ||
			flareBranchOverride.trim().length > 0 ||
			(flareUpdateActiveSettings.update_recipes &&
				(flareRecipesRepoUrlOverride.trim().length > 0 ||
					flareRecipesBranchOverride.trim().length > 0)) ||
			(flareUpdateActiveSettings.update_diffusion_recipes &&
				(flareDiffusionRepoUrlOverride.trim().length > 0 ||
					flareDiffusionBranchOverride.trim().length > 0))
	);
	let effectiveFlareCoreRepo = $derived(
		flareRepoUrlOverride.trim() || flareUpdateActiveSettings.core_repo_url.trim()
	);
	let effectiveFlareCoreBranch = $derived(
		flareBranchOverride.trim() || flareUpdateActiveSettings.core_branch.trim()
	);
	let effectiveFlareRecipesRepo = $derived(
		(flareUpdateActiveSettings.update_recipes ? flareRecipesRepoUrlOverride.trim() : '') ||
			flareUpdateActiveSettings.recipes_repo_url.trim()
	);
	let effectiveFlareRecipesBranch = $derived(
		(flareUpdateActiveSettings.update_recipes ? flareRecipesBranchOverride.trim() : '') ||
			flareUpdateActiveSettings.recipes_branch.trim()
	);
	let effectiveFlareDiffusionRepo = $derived(
		(flareUpdateActiveSettings.update_diffusion_recipes
			? flareDiffusionRepoUrlOverride.trim()
			: '') || flareUpdateActiveSettings.diffusion_recipes_repo_url.trim()
	);
	let effectiveFlareDiffusionBranch = $derived(
		(flareUpdateActiveSettings.update_diffusion_recipes
			? flareDiffusionBranchOverride.trim()
			: '') || flareUpdateActiveSettings.diffusion_recipes_branch.trim()
	);
	let flareCoreTargetMatches = $derived(
		Boolean(
			flareParity?.remote &&
				flareParity.remote.core_repo_url === effectiveFlareCoreRepo &&
				flareParity.remote.core_branch === effectiveFlareCoreBranch
		)
	);
	let flareRecipesTargetMatches = $derived(
		Boolean(
			!flareParity?.remote?.recipes_checked ||
				!flareUpdateActiveSettings.update_recipes ||
				((flareParity.remote.recipes_repo_url ?? '') === effectiveFlareRecipesRepo &&
					(flareParity.remote.recipes_branch ?? '') === effectiveFlareRecipesBranch)
		)
	);
	let flareDiffusionTargetMatches = $derived(
		Boolean(
			!flareParity?.remote?.diffusion_recipes_checked ||
				!flareUpdateActiveSettings.update_diffusion_recipes ||
				((flareParity.remote.diffusion_recipes_repo_url ?? '') === effectiveFlareDiffusionRepo &&
					(flareParity.remote.diffusion_recipes_branch ?? '') === effectiveFlareDiffusionBranch)
		)
	);
	let flareRemoteMatchesTarget = $derived(
		flareCoreTargetMatches && flareRecipesTargetMatches && flareDiffusionTargetMatches
	);

	function shasMatch(a?: string | null, b?: string | null): boolean {
		const x = a?.trim() ?? '';
		const y = b?.trim() ?? '';
		if (x.length < 7 || y.length < 7) return false;
		if (!/^[0-9a-fA-F]+$/.test(x) || !/^[0-9a-fA-F]+$/.test(y)) return false;
		const len = Math.min(x.length, y.length);
		return x.slice(0, len).toLowerCase() === y.slice(0, len).toLowerCase();
	}

	function applyUpstreamMainOneRun() {
		flareRepoUrlOverride = UPSTREAM_FLARE_REPO_URL;
		flareBranchOverride = 'main';
	}

	function clearFlareOneRunOverrides() {
		flareRepoUrlOverride = '';
		flareBranchOverride = '';
		flareRecipesRepoUrlOverride = '';
		flareRecipesBranchOverride = '';
		flareDiffusionRepoUrlOverride = '';
		flareDiffusionBranchOverride = '';
	}

	function applyUpstreamMainDefault() {
		flareUpdateDraft = {
			...flareUpdateDraft,
			core_repo_url: UPSTREAM_FLARE_REPO_URL,
			core_branch: 'main'
		};
	}

	let flareUpdateActive = $derived(
		Boolean(
			flareUpdateJob &&
				['resolving', 'building', 'installing', 'verifying'].includes(flareUpdateJob.state)
		)
	);
	let flareUpdateCtrlName = $derived.by(() => {
		if (!flareUpdateJob) return null;
		return flareUpdateJob.order.find((n) => flareUpdateJob!.nodes[n]?.role === 'controller') ?? null;
	});

	const auditCategories = [
		'all',
		'control',
		'schedule',
		'ups',
		'gateway',
		'maintenance',
		'downloads',
		'benchmarks',
		'services',
		'cores'
	];

	let primaryPowerTarget = $derived(auroraPower?.targets?.[0] ?? null);
	let powerJobActive = $derived(
		Boolean(auroraPower?.job && !['succeeded', 'failed'].includes(auroraPower.job.phase))
	);

	let qhDirty = $derived(
		qhStatus !== null && JSON.stringify(qhDraft) !== JSON.stringify(qhStatus.config)
	);

	let qhIsOvernight = $derived(qhDraft.start_time > qhDraft.end_time);

	let qhAvailableGroups = $derived.by(() => {
		const byName = new Map<string, { name: string; model?: string | null; nodes: string[] }>();
		for (const g of cluster.groups) {
			byName.set(g.name, { name: g.name, model: g.model, nodes: g.nodes ?? [] });
		}
		for (const name of qhDraft.resume_groups) {
			if (!byName.has(name)) {
				byName.set(name, { name, model: null, nodes: [] });
			}
		}
		return [...byName.values()].sort((a, b) => a.name.localeCompare(b.name));
	});

	let peerNames = $derived.by(() => {
		if (!maintJob) return [];
		return maintJob.order.filter((n) => maintJob!.nodes[n]?.role === 'peer');
	});

	let controllerName = $derived.by(() => {
		if (!maintJob) return null;
		return maintJob.order.find((n) => maintJob!.nodes[n]?.role === 'controller') ?? null;
	});

	// Down Fleet state (two-click armed unload of idle Flare groups & controllable services)
	let fleetDownBusy = $state(false);
	let fleetDownConfirm = $state(false);
	let fleetDownActiveNotice = $state<string[]>([]);

	let runningFlareNames = $derived.by(() => {
		const groups = cluster.sample?.groups ?? {};
		return Object.entries(groups)
			.filter(([, g]) => g.running)
			.map(([name]) => name);
	});
	let runningControllableServices = $derived.by(() => {
		const out: string[] = [];
		const comfyRunning = Boolean(cluster.sample?.comfy && cluster.sample.comfy.state !== 'stopped');
		if (comfyRunning) out.push('comfy');
		for (const svc of cluster.sample?.services ?? []) {
			if (svc.driver === 'monitor') continue;
			if (svc.id === 'comfy' && comfyRunning) continue;
			if (svc.state !== 'stopped') out.push(svc.id);
		}
		return out;
	});
	let fleetHasWorkloads = $derived(
		runningFlareNames.length > 0 || runningControllableServices.length > 0
	);

	async function downFleet() {
		fleetDownConfirm = false;
		fleetDownBusy = true;
		fleetDownActiveNotice = [];
		try {
			const res = await fetch('/api/fleet/down', { method: 'POST' });
			const data = (await res.json().catch(() => ({}))) as {
				already_idle?: boolean;
				message?: string;
				stopping_groups?: string[];
				stopping_services?: string[];
				active_workloads?: string[];
				error?: string;
			};
			if (!res.ok) {
				if (Array.isArray(data.active_workloads) && data.active_workloads.length > 0) {
					fleetDownActiveNotice = data.active_workloads;
					cluster.pushToast(
						'err',
						`Active workloads blocked Down Fleet: ${data.active_workloads.join('; ')}`
					);
				} else {
					cluster.pushToast('err', data.error || `Down Fleet failed (${res.status})`);
				}
				return;
			}
			if (data.already_idle) {
				cluster.pushToast('ok', data.message || 'Fleet is already idle.');
				return;
			}
			const parts: string[] = [];
			if (data.stopping_groups?.length) {
				parts.push(`${data.stopping_groups.length} Flare model${data.stopping_groups.length === 1 ? '' : 's'}`);
			}
			if (data.stopping_services?.length) {
				parts.push(`${data.stopping_services.length} service${data.stopping_services.length === 1 ? '' : 's'}`);
			}
			cluster.pushToast('ok', `Down Fleet started — unloading ${parts.join(' and ') || 'workloads'}.`);
		} finally {
			fleetDownBusy = false;
		}
	}

	let maintActive = $derived(
		Boolean(
			maintJob &&
				[
					'upgrading_peers',
					'upgrading_controller',
					'rebooting_peers',
					'rebooting_controller',
					'verifying_reboot',
					'shutting_down_peers',
					'shutting_down_controller'
				].includes(maintJob.state)
		)
	);

	let fleetNodeNames = $derived.by(() => {
		const set = new Set<string>();
		for (const name of Object.keys(cluster.sample?.nodes ?? {})) {
			set.add(name);
		}
		for (const name of maintJob?.order ?? []) {
			set.add(name);
		}
		return [...set].sort();
	});

	let filteredAudit = $derived(
		auditCategory === 'all'
			? auditEntries
			: auditEntries.filter((e) => e.category === auditCategory)
	);

	$effect(() => {
		if (maintJob && !mobileMaintNode && maintJob.order.length > 0) {
			mobileMaintNode = maintJob.order[0];
		}
	});

	// Auto-scroll controller log while upgrading controller
	$effect(() => {
		const ctrl = controllerName ? maintJob?.nodes[controllerName] : null;
		if (ctrl && controllerEl && maintJob?.state === 'upgrading_controller' && ctrl.log.length > 0) {
			controllerEl.scrollTop = controllerEl.scrollHeight;
		}
	});

	// Auto-scroll peers when synced & at bottom
	$effect(() => {
		const _total = peerNames.reduce((acc, n) => acc + (maintJob?.nodes[n]?.log.length ?? 0), 0);
		if (_total > 0 && syncScrollEnabled && !hoveredPeer && syncSlider >= 980) {
			for (const n of peerNames) {
				const el = peerEls[n];
				if (el) el.scrollTop = el.scrollHeight;
			}
		}
	});

	let loadedTabs = $state<Record<string, boolean>>({});

	function selectTab(next: 'maintenance' | 'quiet-hours' | 'doctor' | 'audit') {
		tab = next;
		if (next !== 'maintenance') {
			maintEs?.close();
			maintEs = null;
			flareUpdateEs?.close();
			flareUpdateEs = null;
		}
		if (next !== 'audit') {
			auditEs?.close();
			auditEs = null;
		}
		if (next === 'maintenance') {
			if (!loadedTabs.maintenance) {
				loadedTabs.maintenance = true;
				void loadMaintenance();
				void loadFlareUpdate();
				void loadUpsAndPower();
			}
			if (!maintEs) connectMaintStream();
			if (!flareUpdateEs) connectFlareUpdateStream();
		} else if (next === 'quiet-hours') {
			loadedTabs['quiet-hours'] = true;
			void loadQuietHours(!qhDirty);
		} else if (next === 'doctor') {
			if (!loadedTabs.doctor) {
				loadedTabs.doctor = true;
				void loadDoctorAndTools(false, false);
			}
		} else if (next === 'audit') {
			if (!loadedTabs.audit) {
				loadedTabs.audit = true;
				void loadAuditAndConfig();
			}
			if (!auditEs) connectAuditStream();
		}
	}

	onMount(() => {
		selectTab(tab);
		void loadQuietHours(true);
	});

	onDestroy(() => {
		maintEs?.close();
		flareUpdateEs?.close();
		auditEs?.close();
		if (qhPollTimer) {
			clearInterval(qhPollTimer);
			qhPollTimer = null;
		}
		if (powerPollTimer) {
			clearInterval(powerPollTimer);
			powerPollTimer = null;
		}
	});

	async function loadUpsAndPower() {
		const [pRes, uRes] = await Promise.all([
			fetch('/api/aurora/power').catch(() => null),
			fetch('/api/ups').catch(() => null)
		]);
		if (pRes?.ok) {
			auroraPower = (await pRes.json()) as AuroraPowerStatus;
			if (auroraPower.job && !['succeeded', 'failed'].includes(auroraPower.job.phase)) {
				ensurePowerPolling();
			}
		}
		if (uRes?.ok) {
			uplinkUps = (await uRes.json()) as UplinkUpsStatus;
		}
	}

	function ensurePowerPolling() {
		if (powerPollTimer) return;
		powerPollTimer = setInterval(async () => {
			const res = await fetch('/api/aurora/power').catch(() => null);
			if (res?.ok) {
				auroraPower = (await res.json()) as AuroraPowerStatus;
				if (!auroraPower.job || ['succeeded', 'failed'].includes(auroraPower.job.phase)) {
					if (powerPollTimer) {
						clearInterval(powerPollTimer);
						powerPollTimer = null;
					}
					void loadUpsAndPower();
				}
			}
		}, 2000);
	}

	async function triggerAuroraWake() {
		upsBusy = true;
		wakeConfirm = false;
		try {
			const res = await fetch('/api/aurora/power/wake', {
				method: 'POST',
				headers: { 'Content-Type': 'application/json' },
				body: JSON.stringify({ target_id: primaryPowerTarget?.id })
			});
			const data = (await res.json().catch(() => ({}))) as {
				error?: string;
				job?: AuroraPowerJob;
			};
			if (!res.ok) {
				cluster.pushToast('err', data.error || `Wake refused (${res.status})`);
				return;
			}
			if (auroraPower && data.job) auroraPower = { ...auroraPower, job: data.job };
			cluster.pushToast('ok', 'UPS wake cycle dispatched — polling for Uplink boot');
			ensurePowerPolling();
		} finally {
			upsBusy = false;
		}
	}

	async function triggerGracefulPowerCycle(opts: { unloadFirst?: boolean; forceShutdown?: boolean } = {}) {
		upsBusy = true;
		cycleConfirm = false;
		try {
			const res = await fetch('/api/aurora/power/cycle', {
				method: 'POST',
				headers: { 'Content-Type': 'application/json' },
				body: JSON.stringify({
					target_id: primaryPowerTarget?.id,
					unload_first: Boolean(opts.unloadFirst),
					force_shutdown: Boolean(opts.forceShutdown)
				})
			});
			const data = (await res.json().catch(() => ({}))) as {
				error?: string;
				code?: string;
				active_groups?: string[];
				active_services?: string[];
				job?: AuroraPowerJob;
			};
			if (res.status === 409 && data.code === 'active_workloads') {
				cycleBusyPrompt = {
					error: data.error || 'Active workloads detected',
					active_groups: data.active_groups ?? [],
					active_services: data.active_services ?? []
				};
				return;
			}
			cycleBusyPrompt = null;
			if (!res.ok) {
				cluster.pushToast('err', data.error || `Power-cycle refused (${res.status})`);
				return;
			}
			if (auroraPower && data.job) auroraPower = { ...auroraPower, job: data.job };
			cluster.pushToast('warn', 'Graceful fleet power-cycle started (Shutdown → UPS Cycle → Boot)');
			ensurePowerPolling();
		} finally {
			upsBusy = false;
		}
	}

	function fmtRuntime(secs?: number | null): string {
		if (secs === null || secs === undefined) return '—';
		const mins = Math.floor(secs / 60);
		if (mins < 60) return `${mins}m`;
		const hrs = Math.floor(mins / 60);
		return `${hrs}h ${mins % 60}m`;
	}

	function syncQhDraft(status: QuietHoursStatus) {
		qhStatus = status;
		qhDraft = {
			...status.config,
			days: [...status.config.days],
			resume_groups: [...status.config.resume_groups]
		};
	}

	async function loadQuietHours(syncDraft = true) {
		const res = await fetch('/api/quiet-hours');
		if (res.ok) {
			const data = (await res.json()) as QuietHoursStatus;
			if (syncDraft) {
				syncQhDraft(data);
			} else {
				qhStatus = data;
			}
		}
	}

	function toggleQhDay(day: QuietHoursWeekday) {
		if (qhDraft.days.includes(day)) {
			qhDraft.days = qhDraft.days.filter((d) => d !== day);
		} else {
			const order = WEEKDAYS.map((w) => w.id);
			qhDraft.days = order.filter((d) => d === day || qhDraft.days.includes(d));
		}
	}

	function setQhDayPreset(preset: 'everyday' | 'weekdays' | 'weekends') {
		if (preset === 'everyday') {
			qhDraft.days = ['mon', 'tue', 'wed', 'thu', 'fri', 'sat', 'sun'];
		} else if (preset === 'weekdays') {
			qhDraft.days = ['mon', 'tue', 'wed', 'thu', 'fri'];
		} else {
			qhDraft.days = ['sat', 'sun'];
		}
	}

	function toggleQhResumeGroup(name: string) {
		if (qhDraft.resume_groups.includes(name)) {
			qhDraft.resume_groups = qhDraft.resume_groups.filter((g) => g !== name);
		} else {
			qhDraft.resume_groups = [...qhDraft.resume_groups, name];
		}
	}

	function setQhResumeMode(mode: QuietHoursResumeMode) {
		qhDraft.resume_mode = mode;
	}

	async function saveQuietHours() {
		qhSaving = true;
		try {
			const res = await fetch('/api/quiet-hours', {
				method: 'POST',
				headers: { 'Content-Type': 'application/json' },
				body: JSON.stringify(qhDraft)
			});
			const data = (await res.json().catch(() => ({}))) as Partial<QuietHoursStatus> & {
				error?: string;
			};
			if (!res.ok) {
				cluster.pushToast('err', data.error || `Failed to save Quiet Hours (${res.status})`);
				return;
			}
			syncQhDraft(data as QuietHoursStatus);
			cluster.pushToast(
				'ok',
				qhDraft.enabled
					? `Quiet Hours saved (${qhDraft.start_time}–${qhDraft.end_time})`
					: 'Quiet Hours disabled'
			);
		} finally {
			qhSaving = false;
		}
	}

	async function toggleQuietHoursSnooze() {
		if (!qhStatus) return;
		qhActionBusy = true;
		try {
			const action = qhStatus.snoozed ? 'clear' : 'skip_next';
			const res = await fetch('/api/quiet-hours/snooze', {
				method: 'POST',
				headers: { 'Content-Type': 'application/json' },
				body: JSON.stringify({ action })
			});
			const data = (await res.json().catch(() => ({}))) as Partial<QuietHoursStatus> & {
				error?: string;
			};
			if (!res.ok) {
				cluster.pushToast('err', data.error || `Snooze failed (${res.status})`);
				return;
			}
			qhStatus = data as QuietHoursStatus;
			cluster.pushToast(
				'ok',
				action === 'clear'
					? 'Quiet Hours snooze cleared'
					: 'Next Quiet Hours unload skipped (snoozed once)'
			);
		} finally {
			qhActionBusy = false;
		}
	}

	async function runQuietHoursNow() {
		qhActionBusy = true;
		qhConfirmRunNow = false;
		try {
			const res = await fetch('/api/quiet-hours/run-now', { method: 'POST' });
			const data = (await res.json().catch(() => ({}))) as { error?: string };
			if (!res.ok) {
				cluster.pushToast('err', data.error || `Unload refused (${res.status})`);
				return;
			}
			cluster.pushToast('ok', 'Quiet Hours unload started (runtime stop only)');
			await loadQuietHours(false);
			if (qhPollTimer) clearInterval(qhPollTimer);
			let ticks = 0;
			qhPollTimer = setInterval(async () => {
				ticks += 1;
				await loadQuietHours(false);
				if ((!qhStatus?.running && ticks >= 2) || ticks >= 20) {
					if (qhPollTimer) {
						clearInterval(qhPollTimer);
						qhPollTimer = null;
					}
				}
			}, 1500);
		} finally {
			qhActionBusy = false;
		}
	}

	async function loadMaintenance() {
		const res = await fetch('/api/maintenance');
		if (res.ok) {
			const data = (await res.json()) as { job?: MaintenanceJob | null };
			maintJob = data.job ?? null;
		}
	}

	async function loadFlareUpdate(syncDraft = true) {
		const res = await fetch('/api/flare-update').catch(() => null);
		if (!res?.ok) return;
		const data = (await res.json()) as FlareUpdateSnapshot;
		flareUpdateHelperInstalled = Boolean(data.helper_installed);
		flareUpdateJob = data.job ?? null;
		flareParity = data.parity ?? null;
		if (data.config) {
			flareUpdateSaved = { ...data.config };
			if (syncDraft) {
				flareUpdateDraft = { ...data.config };
			}
		}
		if (flareUpdateJob && !flareActiveNodeTab && flareUpdateJob.order.length > 0) {
			flareActiveNodeTab = flareUpdateJob.order[0];
		}
	}

	function connectFlareUpdateStream() {
		flareUpdateEs?.close();
		flareUpdateEs = subscribeNodeLogs(
			'/api/flare-update/stream',
			() => flareUpdateJob,
			(next) => {
				flareUpdateJob = next;
			},
			(job) => {
				if (!flareActiveNodeTab && job.order.length > 0) {
					flareActiveNodeTab = job.order[0];
				}
				if (job.state === 'succeeded' || job.state === 'failed') {
					void loadFlareUpdate(false);
				}
			}
		);
	}

	async function saveFlareUpdateConfig() {
		flareUpdateSaving = true;
		try {
			const res = await fetch('/api/flare-update/config', {
				method: 'POST',
				headers: { 'Content-Type': 'application/json' },
				body: JSON.stringify(flareUpdateDraft)
			});
			const data = (await res.json().catch(() => ({}))) as {
				config?: FlareUpdateSettings;
				error?: string;
			};
			if (!res.ok) {
				cluster.pushToast('err', data.error || `Save failed (${res.status})`);
				return;
			}
			if (data.config) {
				flareUpdateSaved = { ...data.config };
				flareUpdateDraft = { ...data.config };
			}
			flareUpdateShowSettings = false;
			cluster.pushToast(
				'ok',
				flareUpdateDraft.enabled
					? `Saved HyperFlare update defaults (${flareUpdateDraft.core_branch})`
					: 'Saved settings (Fleet HyperFlare updates disabled)'
			);
		} finally {
			flareUpdateSaving = false;
		}
	}

	async function runFleetFlareVerify() {
		flareUpdateVerifying = true;
		try {
			const payload: Record<string, unknown> = { check_remote: true };
			if (flareRepoUrlOverride.trim()) {
				payload.core_repo_url = flareRepoUrlOverride.trim();
			}
			if (flareBranchOverride.trim()) {
				payload.core_branch = flareBranchOverride.trim();
			}
			if (flareUpdateActiveSettings.update_recipes && flareRecipesRepoUrlOverride.trim()) {
				payload.recipes_repo_url = flareRecipesRepoUrlOverride.trim();
			}
			if (flareUpdateActiveSettings.update_recipes && flareRecipesBranchOverride.trim()) {
				payload.recipes_branch = flareRecipesBranchOverride.trim();
			}
			if (
				flareUpdateActiveSettings.update_diffusion_recipes &&
				flareDiffusionRepoUrlOverride.trim()
			) {
				payload.diffusion_recipes_repo_url = flareDiffusionRepoUrlOverride.trim();
			}
			if (
				flareUpdateActiveSettings.update_diffusion_recipes &&
				flareDiffusionBranchOverride.trim()
			) {
				payload.diffusion_recipes_branch = flareDiffusionBranchOverride.trim();
			}
			const res = await fetch('/api/flare-update/verify', {
				method: 'POST',
				headers: { 'Content-Type': 'application/json' },
				body: JSON.stringify(payload)
			});
			const data = (await res.json().catch(() => ({}))) as {
				parity?: FlareParityReport;
				error?: string;
			};
			if (!res.ok) {
				cluster.pushToast('err', data.error || `Parity check failed (${res.status})`);
				return;
			}
			if (data.parity) flareParity = data.parity;
			const remoteUpdate = data.parity?.remote?.core_update_available === true;
			cluster.pushToast(
				data.parity?.parity_ok ? (remoteUpdate ? 'warn' : 'ok') : 'err',
				data.parity?.parity_ok
					? remoteUpdate
						? `Fleet in parity — newer commit (${data.parity?.remote?.remote_core_sha}) available on ${data.parity?.remote?.core_branch}`
						: 'Fleet parity verified — all Sparks match & up to date'
					: `Parity mismatch: ${data.parity?.mismatches[0] ?? 'check table'}`
			);
		} finally {
			flareUpdateVerifying = false;
		}
	}

	async function startFleetFlareUpdate() {
		flareUpdateBusy = true;
		try {
			const payload: Record<string, unknown> = {
				clean_dirty: flareCleanDirty,
				force: flareForce
			};
			if (flareRepoUrlOverride.trim()) {
				payload.core_repo_url = flareRepoUrlOverride.trim();
			}
			if (flareBranchOverride.trim()) {
				payload.core_branch = flareBranchOverride.trim();
			}
			if (flareUpdateActiveSettings.update_recipes && flareRecipesRepoUrlOverride.trim()) {
				payload.recipes_repo_url = flareRecipesRepoUrlOverride.trim();
			}
			if (flareUpdateActiveSettings.update_recipes && flareRecipesBranchOverride.trim()) {
				payload.recipes_branch = flareRecipesBranchOverride.trim();
			}
			if (
				flareUpdateActiveSettings.update_diffusion_recipes &&
				flareDiffusionRepoUrlOverride.trim()
			) {
				payload.diffusion_recipes_repo_url = flareDiffusionRepoUrlOverride.trim();
			}
			if (
				flareUpdateActiveSettings.update_diffusion_recipes &&
				flareDiffusionBranchOverride.trim()
			) {
				payload.diffusion_recipes_branch = flareDiffusionBranchOverride.trim();
			}
			const res = await fetch('/api/flare-update/start', {
				method: 'POST',
				headers: { 'Content-Type': 'application/json' },
				body: JSON.stringify(payload)
			});
			const data = (await res.json().catch(() => ({}))) as {
				job?: FlareUpdateJob;
				error?: string;
			};
			if (!res.ok) {
				cluster.pushToast('err', data.error || `Fleet Flare update refused (${res.status})`);
				return;
			}
			if (data.job) flareUpdateJob = data.job;
			cluster.pushToast('ok', 'Started two-stage Fleet HyperFlare update');
		} finally {
			flareUpdateBusy = false;
		}
	}

	async function cancelFleetFlareUpdate() {
		await fetch('/api/flare-update/cancel', { method: 'POST' });
		cluster.pushToast('warn', 'Fleet HyperFlare update cancellation requested');
	}

	function connectMaintStream() {
		maintEs?.close();
		maintEs = subscribeNodeLogs(
			'/api/maintenance/stream',
			() => maintJob,
			(next) => {
				maintJob = next;
			},
			(job) => {
				if (job.state === 'upgrading_controller' && controllerName) {
					mobileMaintNode = controllerName;
				}
			}
		);
	}

	function handleSyncSlider(val: number) {
		syncSlider = val;
		const frac = val / 1000;
		syncingNow = true;
		for (const n of peerNames) {
			const el = peerEls[n];
			if (!el) continue;
			const max = Math.max(0, el.scrollHeight - el.clientHeight);
			el.scrollTop = Math.round(max * frac);
		}
		requestAnimationFrame(() => {
			syncingNow = false;
		});
	}

	function handlePeerScroll(nodeName: string, el: HTMLDivElement) {
		if (syncingNow) return;
		const max = Math.max(1, el.scrollHeight - el.clientHeight);
		const frac = el.scrollTop / max;
		// When hovering over a specific pane, scroll only that pane individually!
		if (!syncScrollEnabled || hoveredPeer === nodeName) return;

		syncSlider = Math.round(frac * 1000);
		syncingNow = true;
		for (const other of peerNames) {
			if (other === nodeName) continue;
			const target = peerEls[other];
			if (!target) continue;
			const oMax = Math.max(0, target.scrollHeight - target.clientHeight);
			target.scrollTop = Math.round(oMax * frac);
		}
		requestAnimationFrame(() => {
			syncingNow = false;
		});
	}

	async function startMaintenanceUpdate() {
		maintBusy = true;
		try {
			const res = await fetch('/api/maintenance/update', {
				method: 'POST',
				headers: { 'Content-Type': 'application/json' },
				body: JSON.stringify({ force: forceUpdate })
			});
			const data = (await res.json().catch(() => ({}))) as { error?: string; job?: MaintenanceJob };
			if (!res.ok) {
				cluster.pushToast('err', data.error || `Update refused (${res.status})`);
				return;
			}
			if (data.job) maintJob = data.job;
			cluster.pushToast('ok', 'Started fleet OS & firmware upgrade (peers first, controller last)');
		} finally {
			maintBusy = false;
		}
	}

	async function dismissReboot() {
		maintBusy = true;
		try {
			const res = await fetch('/api/maintenance/dismiss', { method: 'POST' });
			const data = (await res.json().catch(() => ({}))) as { error?: string; job?: MaintenanceJob };
			if (!res.ok) {
				cluster.pushToast('err', data.error || 'Dismiss failed');
				return;
			}
			if (data.job) maintJob = data.job;
			cluster.pushToast('ok', 'Reboot gate dismissed — cluster left online');
		} finally {
			maintBusy = false;
		}
	}

	async function confirmReboot() {
		maintBusy = true;
		gateConfirmShutdown = false;
		try {
			const res = await fetch('/api/maintenance/reboot', {
				method: 'POST',
				headers: { 'Content-Type': 'application/json' },
				body: '{}'
			});
			const data = (await res.json().catch(() => ({}))) as { error?: string; job?: MaintenanceJob };
			if (!res.ok) {
				cluster.pushToast('err', data.error || 'Reboot failed');
				return;
			}
			if (data.job) maintJob = data.job;
			cluster.pushToast('warn', 'Rebooting peers first, then controller — auto-reconnect active');
		} finally {
			maintBusy = false;
		}
	}

	async function confirmPostUpgradeShutdown() {
		maintBusy = true;
		gateConfirmShutdown = false;
		try {
			const res = await fetch('/api/maintenance/shutdown', {
				method: 'POST',
				headers: { 'Content-Type': 'application/json' },
				body: '{}'
			});
			const data = (await res.json().catch(() => ({}))) as { error?: string; job?: MaintenanceJob };
			if (!res.ok) {
				cluster.pushToast('err', data.error || 'Shutdown failed');
				return;
			}
			if (data.job) maintJob = data.job;
			cluster.pushToast('warn', 'Shutting down peers first, then controller');
		} finally {
			maintBusy = false;
		}
	}

	function togglePowerNode(name: string) {
		if (powerSelectedNodes.includes(name)) {
			powerSelectedNodes = powerSelectedNodes.filter((n) => n !== name);
		} else {
			powerSelectedNodes = [...powerSelectedNodes, name];
		}
		powerConfirmAction = null;
	}

	async function executeStandalonePower(action: 'reboot' | 'shutdown') {
		maintBusy = true;
		powerConfirmAction = null;
		try {
			const payload: { nodes?: string[]; force: boolean } = { force: powerForce };
			if (!powerTargetAll) {
				if (powerSelectedNodes.length === 0) {
					cluster.pushToast('err', 'Select at least one Spark node first');
					return;
				}
				payload.nodes = powerSelectedNodes;
			}
			const res = await fetch(`/api/maintenance/${action}`, {
				method: 'POST',
				headers: { 'Content-Type': 'application/json' },
				body: JSON.stringify(payload)
			});
			const data = (await res.json().catch(() => ({}))) as { error?: string; job?: MaintenanceJob };
			if (!res.ok) {
				cluster.pushToast('err', data.error || `${action} refused (${res.status})`);
				return;
			}
			if (data.job) maintJob = data.job;
			const targetDesc = powerTargetAll
				? 'fleet (peers first, controller last)'
				: powerSelectedNodes.join(', ');
			cluster.pushToast(
				'warn',
				action === 'reboot' ? `Rebooting ${targetDesc}` : `Shutting down ${targetDesc}`
			);
		} finally {
			maintBusy = false;
		}
	}

	async function cancelMaintenance() {
		await fetch('/api/maintenance/cancel', { method: 'POST' });
		cluster.pushToast('warn', 'Maintenance cancellation requested');
	}

	async function loadDoctorAndTools(checkUpdates: boolean, probeSsh = false) {
		loadingDoctor = true;
		if (checkUpdates) checkingUpdates = true;
		try {
			const [dRes, tRes] = await Promise.all([
				fetch(`/api/doctor${probeSsh ? '?ssh=1' : ''}`),
				fetch(`/api/tools${checkUpdates ? '?check_updates=1' : ''}`)
			]);
			if (dRes.ok) doctor = (await dRes.json()) as DoctorReport;
			if (tRes.ok) {
				const data = (await tRes.json()) as { tools?: ToolStatus[] };
				tools = data.tools ?? [];
			}
		} finally {
			loadingDoctor = false;
			checkingUpdates = false;
		}
	}

	async function loadAuditAndConfig() {
		const [aRes, cRes] = await Promise.all([fetch('/api/audit?limit=100'), fetch('/api/config')]);
		if (aRes.ok) {
			const data = (await aRes.json()) as { entries?: AuditEntry[] };
			auditEntries = data.entries ?? [];
		}
		if (cRes.ok) {
			redactedConfig = (await cRes.json()) as Record<string, unknown>;
		}
	}

	function connectAuditStream() {
		auditEs?.close();
		const src = new EventSource('/api/audit/stream');
		auditEs = src;
		src.addEventListener('entry', (ev) => {
			try {
				const entry = JSON.parse((ev as MessageEvent).data) as AuditEntry;
				auditEntries = [entry, ...auditEntries.slice(0, 199)];
			} catch {
				// Ignore
			}
		});
	}

	function statusColor(status: string): string {
		if (
			status === 'upgraded' ||
			status === 'rebooted' ||
			status === 'shutdown' ||
			status === 'verified' ||
			status === 'built' ||
			status === 'installed' ||
			status === 'pass'
		)
			return 'var(--c-ok)';
		if (
			status === 'upgrading' ||
			status === 'rebooting' ||
			status === 'shutting_down' ||
			status === 'building' ||
			status === 'installing' ||
			status === 'verifying' ||
			status === 'warn'
		)
			return 'var(--c-amber)';
		if (status === 'failed' || status === 'fail') return 'var(--c-crimson)';
		return 'var(--c-muted)';
	}

	function fmtTs(ms?: number | null): string {
		if (!ms) return '—';
		return new Date(ms).toLocaleTimeString([], { hour: '2-digit', minute: '2-digit', second: '2-digit' });
	}

	function fmtDateTime(ms?: number | null): string {
		if (!ms) return '—';
		return new Date(ms).toLocaleString([], {
			month: 'short',
			day: 'numeric',
			hour: '2-digit',
			minute: '2-digit'
		});
	}
</script>

<div class="mx-auto max-w-7xl space-y-4 sm:space-y-5">
	<!-- Header -->
	<div class="flex flex-wrap items-center justify-between gap-2">
		<div>
			<h1 class="text-lg font-bold tracking-tight sm:text-xl" style="color: var(--c-text)">
				Maintenance &amp; System
			</h1>
			<p class="text-xs" style="color: var(--c-muted)">
				Fleet OS/firmware upgrades, scheduled Quiet Hours, preflight doctor diagnostics, companion tools, and audit timeline
			</p>
		</div>

		<div class="flex flex-wrap items-center gap-1 rounded-xl p-1 text-xs" style="background: var(--c-surface)">
			<button
				type="button"
				class="rounded-lg px-3 py-1.5 font-semibold transition"
				style="
					background: {tab === 'maintenance' ? 'var(--c-surface-alt)' : 'transparent'};
					color: {tab === 'maintenance' ? 'var(--c-accent)' : 'var(--c-muted)'};
				"
				onclick={() => selectTab('maintenance')}
			>
				Fleet Update
			</button>
			<button
				type="button"
				class="inline-flex items-center gap-1.5 rounded-lg px-3 py-1.5 font-semibold transition"
				style="
					background: {tab === 'quiet-hours' ? 'var(--c-surface-alt)' : 'transparent'};
					color: {tab === 'quiet-hours' ? 'var(--c-accent)' : 'var(--c-muted)'};
				"
				onclick={() => selectTab('quiet-hours')}
			>
				<Moon class="h-3.5 w-3.5" />
				Quiet Hours
				{#if qhStatus?.config.enabled}
					<span
						class="h-1.5 w-1.5 rounded-full"
						style="background: {qhStatus.in_window ? 'var(--c-cyan)' : 'var(--c-ok)'}"
					></span>
				{/if}
			</button>
			<button
				type="button"
				class="rounded-lg px-3 py-1.5 font-semibold transition"
				style="
					background: {tab === 'doctor' ? 'var(--c-surface-alt)' : 'transparent'};
					color: {tab === 'doctor' ? 'var(--c-accent)' : 'var(--c-muted)'};
				"
				onclick={() => selectTab('doctor')}
			>
				Doctor &amp; Tools
			</button>
			<button
				type="button"
				class="rounded-lg px-3 py-1.5 font-semibold transition"
				style="
					background: {tab === 'audit' ? 'var(--c-surface-alt)' : 'transparent'};
					color: {tab === 'audit' ? 'var(--c-accent)' : 'var(--c-muted)'};
				"
				onclick={() => selectTab('audit')}
			>
				Audit &amp; Config
			</button>
		</div>
	</div>

	<!-- TAB 1: Fleet OS & Firmware Maintenance -->
	{#if tab === 'maintenance'}
		<section class="cockpit-card space-y-2.5 p-3.5">
			<div class="flex flex-col justify-between gap-2.5 sm:flex-row sm:items-center">
				<div class="flex flex-wrap items-center gap-2 text-xs">
					<span
						class="inline-flex items-center gap-1.5 rounded-full px-2.5 py-0.5 font-mono text-[11px] font-semibold"
						style="
							background: color-mix(in srgb, {fleetHasWorkloads ? 'var(--c-amber)' : 'var(--c-ok)'} 16%, transparent);
							color: {fleetHasWorkloads ? 'var(--c-amber)' : 'var(--c-ok)'};
						"
					>
						{fleetHasWorkloads ? 'Workloads Running' : 'Fleet Idle'}
					</span>
					<span style="color: var(--c-subtext)">
						{#if fleetHasWorkloads}
							{[
								runningFlareNames.length
									? `${runningFlareNames.length} Flare (${runningFlareNames.join(', ')})`
									: null,
								runningControllableServices.length
									? `${runningControllableServices.length} service${runningControllableServices.length === 1 ? '' : 's'} (${runningControllableServices.join(', ')})`
									: null
							]
								.filter(Boolean)
								.join(' · ')}
						{:else}
							No Flare models or controllable services running — ready for upgrades or power actions.
						{/if}
					</span>
				</div>
				{#if fleetDownConfirm && fleetHasWorkloads}
					<div class="flex shrink-0 flex-wrap items-center gap-2">
						<button
							type="button"
							class="inline-flex min-h-9 items-center gap-1.5 rounded-xl px-3.5 text-xs font-semibold transition hover:brightness-110 disabled:opacity-45"
							style="background: var(--c-amber); color: var(--c-bg)"
							disabled={fleetDownBusy}
							onclick={downFleet}
						>
							<Square class="h-3.5 w-3.5" />
							{fleetDownBusy
								? 'Unloading…'
								: `Confirm Down (${[...runningFlareNames, ...runningControllableServices].join(', ')})`}
						</button>
						<button
							type="button"
							class="min-h-9 rounded-xl border px-3 text-xs font-medium"
							style="border-color: var(--c-border); color: var(--c-muted)"
							disabled={fleetDownBusy}
							onclick={() => (fleetDownConfirm = false)}
						>
							Cancel
						</button>
					</div>
				{:else}
					<button
						type="button"
						class="inline-flex min-h-9 shrink-0 items-center gap-1.5 rounded-xl border px-3.5 text-xs font-semibold transition hover:bg-white/5 disabled:opacity-45"
						style="border-color: var(--c-amber); color: var(--c-amber)"
						disabled={fleetDownBusy || !fleetHasWorkloads}
						title="Gracefully unload all idle Flare models and controllable services (refuses if any workload is actively serving)"
						onclick={() => (fleetDownConfirm = true)}
					>
						<Square class="h-3.5 w-3.5" />
						{fleetDownBusy ? 'Checking…' : 'Down Fleet'}
					</button>
				{/if}
			</div>
			{#if fleetDownActiveNotice.length > 0}
				<div
					class="flex items-start justify-between gap-2 rounded-xl border px-3 py-2 text-xs"
					style="background: color-mix(in srgb, var(--c-amber) 12%, var(--c-bg)); border-color: var(--c-amber)"
				>
					<div class="flex items-start gap-2">
						<AlertTriangle class="mt-0.5 h-3.5 w-3.5 shrink-0" style="color: var(--c-amber)" />
						<div>
							<span class="font-semibold" style="color: var(--c-text)">
								Down Fleet refused — currently active:
							</span>
							<span class="font-mono" style="color: var(--c-subtext)">
								{fleetDownActiveNotice.join(' · ')}
							</span>
						</div>
					</div>
					<button
						type="button"
						class="shrink-0 text-[11px] font-medium hover:underline"
						style="color: var(--c-muted)"
						onclick={() => (fleetDownActiveNotice = [])}
					>
						Dismiss
					</button>
				</div>
			{/if}
		</section>

		<section class="cockpit-card space-y-3 p-4">
			<div class="flex flex-col justify-between gap-3 sm:flex-row sm:items-center">
				<div class="space-y-1">
					<div class="flex flex-wrap items-center gap-2">
						<span class="text-xs font-bold tracking-wider uppercase" style="color: var(--c-accent)">
							✦ Spark Fleet OS &amp; Firmware Updater
						</span>
						{#if maintJob}
							<span
								class="rounded-full px-2.5 py-0.5 font-mono text-[11px] font-semibold uppercase"
								style="background: var(--c-surface-alt); color: {maintJob.state === 'awaiting_reboot' ? 'var(--c-amber)' : maintJob.state === 'succeeded' || maintJob.state === 'completed_no_reboot' ? 'var(--c-ok)' : 'var(--c-cyan)'}"
							>
								{maintJob.state.replaceAll('_', ' ')}
							</span>
						{/if}
					</div>
					<p class="text-xs" style="color: var(--c-muted)">
						Upgrades peer Sparks in parallel first, then the controller, pausing in
						<code class="font-mono">awaiting_reboot</code> for log review before any reboot.
					</p>
				</div>

				<div class="flex flex-wrap items-center gap-2">
					<label class="flex cursor-pointer items-center gap-1.5 text-xs select-none" style="color: var(--c-muted)">
						<input type="checkbox" bind:checked={forceUpdate} class="accent-[var(--c-accent)]" />
						<span>Force while serving</span>
					</label>

					{#if maintActive}
						<button
							type="button"
							class="inline-flex min-h-10 items-center gap-1.5 rounded-xl border px-3.5 text-xs font-semibold"
							style="border-color: var(--c-crimson); color: var(--c-crimson)"
							onclick={cancelMaintenance}
						>
							<Square class="h-3.5 w-3.5" /> Cancel
						</button>
					{:else}
						<button
							type="button"
							class="inline-flex min-h-10 items-center gap-1.5 rounded-xl px-4 text-xs font-semibold transition hover:brightness-110 disabled:opacity-45"
							style="background: var(--c-accent); color: var(--c-bg)"
							disabled={maintBusy}
							onclick={startMaintenanceUpdate}
						>
							<Play class="h-3.5 w-3.5" />
							Run Fleet Upgrade
						</button>
					{/if}
				</div>
			</div>

			<!-- Post-Reboot Readiness Verification Banner -->
			{#if maintJob?.state === 'verifying_reboot'}
				<div
					class="flex items-start gap-2.5 rounded-xl border p-3.5 text-xs"
					style="background: color-mix(in srgb, var(--c-cyan) 10%, var(--c-bg)); border-color: var(--c-cyan)"
				>
					<RefreshCw class="mt-0.5 h-4 w-4 shrink-0 animate-spin" style="color: var(--c-cyan)" />
					<div>
						<div class="font-bold" style="color: var(--c-text)">
							Verifying post-reboot readiness…
						</div>
						<p class="mt-0.5" style="color: var(--c-subtext)">
							Polling rebooted Sparks for fresh kernel boot IDs (persisted across controller restart).
						</p>
					</div>
				</div>
			{/if}

			<!-- Gated "Reboot or Shutdown Now?" Confirmation Prompt -->
			{#if maintJob?.state === 'awaiting_reboot'}
				<div
					class="flex flex-col justify-between gap-3 rounded-xl border p-3.5 sm:flex-row sm:items-center"
					style="background: color-mix(in srgb, var(--c-amber) 12%, var(--c-bg)); border-color: var(--c-amber)"
				>
					<div class="flex items-start gap-2.5 text-xs">
						<Power class="mt-0.5 h-4 w-4 shrink-0" style="color: var(--c-amber)" />
						<div>
							<div class="font-bold" style="color: var(--c-text)">
								Upgrade complete — Reboot or shut down fleet?
							</div>
							<p class="mt-0.5" style="color: var(--c-subtext)">
								Review every node’s log below. Peers are acted on first, then the controller last
								(Aurora auto-reconnects after reboot).
							</p>
						</div>
					</div>
					<div class="flex shrink-0 flex-wrap gap-2">
						<button
							type="button"
							class="min-h-10 rounded-xl border px-3.5 text-xs font-medium transition hover:bg-white/5"
							style="border-color: var(--c-border); color: var(--c-text)"
							disabled={maintBusy}
							onclick={dismissReboot}
						>
							Dismiss (Keep Online)
						</button>
						<button
							type="button"
							class="inline-flex min-h-10 items-center gap-1.5 rounded-xl px-4 text-xs font-semibold transition hover:brightness-110"
							style="background: var(--c-amber); color: var(--c-bg)"
							disabled={maintBusy}
							onclick={confirmReboot}
						>
							<Power class="h-3.5 w-3.5" />
							Reboot Now
						</button>
						{#if gateConfirmShutdown}
							<button
								type="button"
								class="inline-flex min-h-10 items-center gap-1.5 rounded-xl px-4 text-xs font-semibold transition hover:brightness-110"
								style="background: var(--c-crimson); color: var(--c-bg)"
								disabled={maintBusy}
								onclick={confirmPostUpgradeShutdown}
							>
								<Power class="h-3.5 w-3.5" />
								Confirm Shutdown
							</button>
							<button
								type="button"
								class="min-h-10 rounded-xl border px-3 text-xs font-medium"
								style="border-color: var(--c-border); color: var(--c-muted)"
								onclick={() => (gateConfirmShutdown = false)}
							>
								Cancel
							</button>
						{:else}
							<button
								type="button"
								class="inline-flex min-h-10 items-center gap-1.5 rounded-xl border px-3.5 text-xs font-semibold transition hover:bg-white/5"
								style="border-color: var(--c-crimson); color: var(--c-crimson)"
								disabled={maintBusy}
								onclick={() => (gateConfirmShutdown = true)}
							>
								<Power class="h-3.5 w-3.5" />
								Shutdown Fleet
							</button>
						{/if}
					</div>
				</div>
			{/if}
		</section>

		<!-- Fleet HyperFlare Update (flare + selene + hyperflare-recipes + Parity Verification) -->
		<section class="cockpit-card space-y-3 p-4">
			<div class="flex flex-col justify-between gap-3 sm:flex-row sm:items-start">
				<div class="space-y-1">
					<div class="flex flex-wrap items-center gap-2">
						<Package class="h-4 w-4" style="color: var(--c-cyan)" />
						<span class="text-xs font-bold tracking-wider uppercase" style="color: var(--c-accent)">
							Fleet HyperFlare Update (flare · selene · recipes)
						</span>
						{#if flareUpdateJob}
							<span
								class="rounded-full px-2.5 py-0.5 font-mono text-[11px] font-semibold uppercase"
								style="background: var(--c-surface-alt); color: {flareUpdateJob.state === 'succeeded' ? 'var(--c-ok)' : flareUpdateJob.state === 'failed' ? 'var(--c-crimson)' : 'var(--c-cyan)'}"
							>
								{flareUpdateJob.state.replaceAll('_', ' ')}
							</span>
						{/if}
						{#if flareParity}
							<span
								class="rounded-full px-2 py-0.5 font-mono text-[10px] font-semibold uppercase"
								style="background: color-mix(in srgb, {flareParity.parity_ok ? 'var(--c-ok)' : 'var(--c-amber)'} 16%, var(--c-bg)); color: {flareParity.parity_ok ? 'var(--c-ok)' : 'var(--c-amber)'}"
							>
								{flareParity.parity_ok ? 'Fleet Parity: MATCH' : 'Fleet Parity: DRIFT'}
							</span>
						{/if}
					</div>
					<p class="text-xs" style="color: var(--c-muted)">
						Pins one commit SHA across all Sparks, compiles <code class="font-mono">flare</code>
						{#if flareUpdateActiveSettings.build_selene}+ <code class="font-mono">selene</code>{/if}
						{#if flareUpdateActiveSettings.update_recipes}+ <code class="font-mono">hyperflare-recipes</code> ({flareUpdateActiveSettings.recipes_nodes}){/if}
						{#if flareUpdateActiveSettings.update_diffusion_recipes}+ <code class="font-mono">hyperflare-diffusion-recipes</code> ({flareUpdateActiveSettings.recipes_nodes}){/if}
						in parallel, and installs <code class="font-mono">flare-agent</code> only if every Spark compiles cleanly.
					</p>
					<div class="flex flex-wrap items-center gap-x-3 gap-y-1 font-mono text-[11px]" style="color: var(--c-subtext)">
						<span>Core: {flareUpdateActiveSettings.core_repo_url.replace(/^https:\/\/github\.com\//, '')} @ <strong>{flareUpdateActiveSettings.core_branch}</strong></span>
						{#if flareUpdateActiveSettings.update_recipes}
							<span>Recipes: {flareUpdateActiveSettings.recipes_repo_url.replace(/^https:\/\/github\.com\//, '')} @ <strong>{flareUpdateActiveSettings.recipes_branch}</strong></span>
						{/if}
						{#if flareUpdateActiveSettings.update_diffusion_recipes}
							<span>Diffusion: {flareUpdateActiveSettings.diffusion_recipes_repo_url.replace(/^https:\/\/github\.com\//, '')} @ <strong>{flareUpdateActiveSettings.diffusion_recipes_branch}</strong></span>
						{/if}
					</div>
					{#if flareUpdateDirty}
						<div class="flex flex-wrap items-center gap-2 text-[11px]" style="color: var(--c-amber)">
							<span>Unsaved Fork &amp; Branch Settings changes — click <strong>Save Defaults</strong> before checking parity or starting an update.</span>
							<button
								type="button"
								class="rounded-md border px-2 py-0.5 font-mono text-[10px] transition hover:bg-white/5"
								style="border-color: var(--c-border); color: var(--c-subtext)"
								onclick={() => {
									if (flareUpdateSaved) flareUpdateDraft = { ...flareUpdateSaved };
								}}
							>
								Discard draft
							</button>
						</div>
					{/if}
					{#if !flareUpdateActiveSettings.enabled}
						<p class="text-[11px]" style="color: var(--c-amber)">
							Fleet HyperFlare updates are currently disabled (<code class="font-mono">[flare_update].enabled = false</code>) — open <strong>Fork &amp; Branch Settings</strong> to enable.
						</p>
					{/if}
					{#if !flareUpdateHelperInstalled}
						<p class="text-[11px]" style="color: var(--c-amber)">
							Helper <code class="font-mono">~/.local/bin/chaldea-flare-update</code> not detected yet — run <code class="font-mono">chaldea doctor --fix</code> on the controller to sync it to all Sparks (no sudo needed).
						</p>
					{/if}
				</div>

				<div class="flex flex-wrap items-center gap-2">
					<button
						type="button"
						class="min-h-9 rounded-xl border px-3 text-xs font-medium transition hover:bg-white/5"
						style="border-color: var(--c-border); color: var(--c-subtext)"
						onclick={() => (flareUpdateShowSettings = !flareUpdateShowSettings)}
					>
						{flareUpdateShowSettings ? 'Hide Fork Settings' : 'Fork & Branch Settings'}
					</button>
					<button
						type="button"
						class="inline-flex min-h-9 items-center gap-1.5 rounded-xl border px-3 text-xs font-semibold transition hover:bg-white/5 disabled:opacity-45"
						style="border-color: var(--c-cyan); color: var(--c-cyan)"
						disabled={flareUpdateVerifying || flareUpdateActive || flareUpdateDirty}
						onclick={runFleetFlareVerify}
					>
						<ShieldCheck class="h-3.5 w-3.5" />
						{flareUpdateVerifying ? 'Checking…' : 'Check Parity'}
					</button>
					{#if flareUpdateActive}
						<button
							type="button"
							class="inline-flex min-h-9 items-center gap-1.5 rounded-xl border px-3.5 text-xs font-semibold"
							style="border-color: var(--c-crimson); color: var(--c-crimson)"
							onclick={cancelFleetFlareUpdate}
						>
							<Square class="h-3.5 w-3.5" /> Cancel
						</button>
					{:else}
						<button
							type="button"
							class="inline-flex min-h-9 items-center gap-1.5 rounded-xl px-4 text-xs font-semibold transition hover:brightness-110 disabled:opacity-45"
							style="background: var(--c-cyan); color: var(--c-bg)"
							disabled={flareUpdateBusy || maintActive || !flareUpdateActiveSettings.enabled || flareUpdateDirty}
							onclick={startFleetFlareUpdate}
						>
							<Play class="h-3.5 w-3.5" />
							Update Fleet Flare
						</button>
					{/if}
				</div>
			</div>

			<!-- Quick per-run options bar -->
			<div class="space-y-2 text-xs" style="color: var(--c-muted)">
				<div class="flex flex-wrap items-center gap-2.5">
					<label class="flex items-center gap-1.5">
						<span>One-run core:</span>
						<input
							type="text"
							placeholder={flareUpdateActiveSettings.core_repo_url}
							bind:value={flareRepoUrlOverride}
							class="w-72 rounded-lg border px-2 py-1 font-mono text-xs"
							style="background: var(--c-bg); border-color: var(--c-border); color: var(--c-text)"
						/>
					</label>
					<label class="flex items-center gap-1.5">
						<span>Branch:</span>
						<input
							type="text"
							placeholder={flareUpdateActiveSettings.core_branch}
							bind:value={flareBranchOverride}
							class="w-28 rounded-lg border px-2 py-1 font-mono text-xs"
							style="background: var(--c-bg); border-color: var(--c-border); color: var(--c-text)"
						/>
					</label>
					<button
						type="button"
						class="rounded-lg border px-2.5 py-1 font-mono text-[11px] font-medium transition hover:bg-white/5"
						style="border-color: var(--c-cyan); color: var(--c-cyan)"
						title="Fill one-run override with upstream NVIDIA/hyperflare-inference @ main"
						onclick={applyUpstreamMainOneRun}
					>
						Preset: Upstream NVIDIA (main)
					</button>
					{#if hasFlareOneRunOverride}
						<button
							type="button"
							class="rounded-lg border px-2 py-1 text-[11px] transition hover:bg-white/5"
							style="border-color: var(--c-border); color: var(--c-subtext)"
							onclick={clearFlareOneRunOverrides}
						>
							Clear override
						</button>
					{/if}
				</div>
				<div class="flex flex-wrap items-center gap-2.5">
					<label
						class="flex items-center gap-1.5"
						title={flareUpdateActiveSettings.update_recipes
							? 'Override hyperflare-recipes repository for this run only'
							: 'Enable "Update hyperflare-recipes" in Fork & Branch Settings to override recipes'}
					>
						<span>One-run recipes:</span>
						<input
							type="text"
							placeholder={flareUpdateActiveSettings.recipes_repo_url}
							bind:value={flareRecipesRepoUrlOverride}
							disabled={!flareUpdateActiveSettings.update_recipes}
							class="w-72 rounded-lg border px-2 py-1 font-mono text-xs disabled:opacity-45"
							style="background: var(--c-bg); border-color: var(--c-border); color: var(--c-text)"
						/>
					</label>
					<label
						class="flex items-center gap-1.5"
						title={flareUpdateActiveSettings.update_recipes
							? 'Override hyperflare-recipes branch for this run only'
							: 'Enable "Update hyperflare-recipes" in Fork & Branch Settings to override recipes'}
					>
						<span>Branch:</span>
						<input
							type="text"
							placeholder={flareUpdateActiveSettings.recipes_branch}
							bind:value={flareRecipesBranchOverride}
							disabled={!flareUpdateActiveSettings.update_recipes}
							class="w-28 rounded-lg border px-2 py-1 font-mono text-xs disabled:opacity-45"
							style="background: var(--c-bg); border-color: var(--c-border); color: var(--c-text)"
						/>
					</label>
					<label class="flex cursor-pointer items-center gap-1.5 select-none">
						<input type="checkbox" bind:checked={flareCleanDirty} class="accent-[var(--c-amber)]" />
						<span>Clean dirty trees</span>
					</label>
					<label class="flex cursor-pointer items-center gap-1.5 select-none">
						<input type="checkbox" bind:checked={flareForce} class="accent-[var(--c-accent)]" />
						<span>Force while serving</span>
					</label>
				</div>
				{#if flareUpdateActiveSettings.update_diffusion_recipes}
					<div class="flex flex-wrap items-center gap-2.5">
						<label class="flex items-center gap-1.5" title="Override hyperflare-diffusion-recipes repository for this run only">
							<span>One-run diffusion:</span>
							<input
								type="text"
								placeholder={flareUpdateActiveSettings.diffusion_recipes_repo_url}
								bind:value={flareDiffusionRepoUrlOverride}
								class="w-72 rounded-lg border px-2 py-1 font-mono text-xs"
								style="background: var(--c-bg); border-color: var(--c-border); color: var(--c-text)"
							/>
						</label>
						<label class="flex items-center gap-1.5" title="Override hyperflare-diffusion-recipes branch for this run only">
							<span>Branch:</span>
							<input
								type="text"
								placeholder={flareUpdateActiveSettings.diffusion_recipes_branch}
								bind:value={flareDiffusionBranchOverride}
								class="w-28 rounded-lg border px-2 py-1 font-mono text-xs"
								style="background: var(--c-bg); border-color: var(--c-border); color: var(--c-text)"
							/>
						</label>
					</div>
				{/if}
			</div>

			<!-- Collapsible Default Fork & Branch Settings -->
			{#if flareUpdateShowSettings}
				<div
					class="space-y-3 rounded-xl border p-3.5 text-xs"
					style="background: var(--c-bg); border-color: color-mix(in srgb, var(--c-border) 50%, transparent)"
				>
					<div class="flex flex-wrap items-center justify-between gap-2">
						<span class="font-semibold" style="color: var(--c-subtext)">Default Fork &amp; Branch Configuration</span>
						<button
							type="button"
							class="rounded-lg border px-2.5 py-1 font-mono text-[11px] font-medium transition hover:bg-white/5"
							style="border-color: var(--c-cyan); color: var(--c-cyan)"
							onclick={applyUpstreamMainDefault}
						>
							Switch default to Upstream NVIDIA (main)
						</button>
					</div>
					<div class="grid gap-3 sm:grid-cols-2 lg:grid-cols-3">
						<label class="space-y-1">
							<span style="color: var(--c-muted)">Core Repo URL (NVIDIA or Fork)</span>
							<input
								type="text"
								bind:value={flareUpdateDraft.core_repo_url}
								class="w-full rounded-lg border px-2.5 py-1.5 font-mono text-xs"
								style="background: var(--c-surface); border-color: var(--c-border); color: var(--c-text)"
							/>
						</label>
						<label class="space-y-1">
							<span style="color: var(--c-muted)">Default Core Branch</span>
							<input
								type="text"
								bind:value={flareUpdateDraft.core_branch}
								class="w-full rounded-lg border px-2.5 py-1.5 font-mono text-xs"
								style="background: var(--c-surface); border-color: var(--c-border); color: var(--c-text)"
							/>
						</label>
						<label class="space-y-1">
							<span style="color: var(--c-muted)">Core Checkout Dir</span>
							<input
								type="text"
								bind:value={flareUpdateDraft.core_dir}
								class="w-full rounded-lg border px-2.5 py-1.5 font-mono text-xs"
								style="background: var(--c-surface); border-color: var(--c-border); color: var(--c-text)"
							/>
						</label>
						<label class="space-y-1">
							<span style="color: var(--c-muted)">Recipes Repo URL</span>
							<input
								type="text"
								bind:value={flareUpdateDraft.recipes_repo_url}
								disabled={!flareUpdateDraft.update_recipes}
								class="w-full rounded-lg border px-2.5 py-1.5 font-mono text-xs disabled:opacity-45"
								style="background: var(--c-surface); border-color: var(--c-border); color: var(--c-text)"
							/>
						</label>
						<label class="space-y-1">
							<span style="color: var(--c-muted)">Recipes Branch</span>
							<input
								type="text"
								bind:value={flareUpdateDraft.recipes_branch}
								disabled={!flareUpdateDraft.update_recipes}
								class="w-full rounded-lg border px-2.5 py-1.5 font-mono text-xs disabled:opacity-45"
								style="background: var(--c-surface); border-color: var(--c-border); color: var(--c-text)"
							/>
						</label>
						<label class="space-y-1">
							<span style="color: var(--c-muted)">Recipes Checkout Dir</span>
							<input
								type="text"
								bind:value={flareUpdateDraft.recipes_dir}
								disabled={!flareUpdateDraft.update_recipes}
								class="w-full rounded-lg border px-2.5 py-1.5 font-mono text-xs disabled:opacity-45"
								style="background: var(--c-surface); border-color: var(--c-border); color: var(--c-text)"
							/>
						</label>
						<label class="space-y-1">
							<span style="color: var(--c-muted)">Diffusion Recipes Repo URL</span>
							<input
								type="text"
								bind:value={flareUpdateDraft.diffusion_recipes_repo_url}
								disabled={!flareUpdateDraft.update_diffusion_recipes}
								class="w-full rounded-lg border px-2.5 py-1.5 font-mono text-xs disabled:opacity-45"
								style="background: var(--c-surface); border-color: var(--c-border); color: var(--c-text)"
							/>
						</label>
						<label class="space-y-1">
							<span style="color: var(--c-muted)">Diffusion Recipes Branch</span>
							<input
								type="text"
								bind:value={flareUpdateDraft.diffusion_recipes_branch}
								disabled={!flareUpdateDraft.update_diffusion_recipes}
								class="w-full rounded-lg border px-2.5 py-1.5 font-mono text-xs disabled:opacity-45"
								style="background: var(--c-surface); border-color: var(--c-border); color: var(--c-text)"
							/>
						</label>
						<label class="space-y-1">
							<span style="color: var(--c-muted)">Diffusion Recipes Dir</span>
							<input
								type="text"
								bind:value={flareUpdateDraft.diffusion_recipes_dir}
								disabled={!flareUpdateDraft.update_diffusion_recipes}
								class="w-full rounded-lg border px-2.5 py-1.5 font-mono text-xs disabled:opacity-45"
								style="background: var(--c-surface); border-color: var(--c-border); color: var(--c-text)"
							/>
						</label>
					</div>

					<div class="flex flex-wrap items-center justify-between gap-3 pt-1">
						<div class="flex flex-wrap items-center gap-4" style="color: var(--c-subtext)">
							<label class="flex cursor-pointer items-center gap-1.5 select-none font-semibold" style="color: var(--c-text)">
								<input type="checkbox" bind:checked={flareUpdateDraft.enabled} class="accent-[var(--c-ok)]" />
								<span>Enabled</span>
							</label>
							<label class="flex cursor-pointer items-center gap-1.5 select-none">
								<input type="checkbox" bind:checked={flareUpdateDraft.build_selene} class="accent-[var(--c-cyan)]" />
								<span>Build selene-manager</span>
							</label>
							<label class="flex cursor-pointer items-center gap-1.5 select-none">
								<input type="checkbox" bind:checked={flareUpdateDraft.install_agent} class="accent-[var(--c-cyan)]" />
								<span>Run flare agent install</span>
							</label>
							<label class="flex cursor-pointer items-center gap-1.5 select-none">
								<input type="checkbox" bind:checked={flareUpdateDraft.update_recipes} class="accent-[var(--c-cyan)]" />
								<span>Update recipes + uv sync</span>
							</label>
							<label class="flex cursor-pointer items-center gap-1.5 select-none">
								<input type="checkbox" bind:checked={flareUpdateDraft.update_diffusion_recipes} class="accent-[var(--c-violet)]" />
								<span>Update diffusion recipes + uv sync</span>
							</label>
							{#if flareUpdateDraft.update_recipes || flareUpdateDraft.update_diffusion_recipes}
								<label class="flex items-center gap-1.5">
									<span style="color: var(--c-muted)">Recipes scope:</span>
									<select
										bind:value={flareUpdateDraft.recipes_nodes}
										class="rounded-lg border px-2 py-1 text-xs"
										style="background: var(--c-surface); border-color: var(--c-border); color: var(--c-text)"
									>
										<option value="all">All Sparks (multi-node Ignition)</option>
										<option value="controller">Controller only</option>
									</select>
								</label>
							{/if}
						</div>

						<button
							type="button"
							class="inline-flex min-h-9 items-center gap-1.5 rounded-xl px-4 text-xs font-semibold transition hover:brightness-110 disabled:opacity-45"
							style="background: var(--c-accent); color: var(--c-bg)"
							disabled={flareUpdateSaving}
							onclick={saveFlareUpdateConfig}
						>
							<Save class="h-3.5 w-3.5" />
							{flareUpdateSaving ? 'Saving…' : 'Save Defaults'}
						</button>
					</div>
				</div>
			{/if}

			<!-- Active/Recent Job Banner & Error Summary -->
			{#if flareUpdateJob?.error}
				<div
					class="rounded-xl border p-3 text-xs"
					style="background: color-mix(in srgb, var(--c-crimson) 12%, var(--c-bg)); border-color: var(--c-crimson); color: var(--c-text)"
				>
					<div class="font-bold">
						{flareUpdateJob.agents_untouched
							? 'Build failed — flare-agent services were NOT touched (fleet still consistent)'
							: 'Fleet HyperFlare update reported errors'}
					</div>
					<div class="mt-1 font-mono text-[11px]" style="color: var(--c-subtext)">{flareUpdateJob.error}</div>
				</div>
			{/if}

			<!-- Fleet Parity Summary Table -->
			{#if flareParity}
				{#if flareParity.remote && flareRemoteMatchesTarget}
					{@const rem = flareParity.remote}
					<div
						class="flex flex-wrap items-center gap-x-4 gap-y-1.5 rounded-xl border px-3 py-2 font-mono text-[11px]"
						style="background: var(--c-bg); border-color: color-mix(in srgb, var(--c-border) 45%, transparent); color: var(--c-subtext)"
					>
						<div class="flex items-center gap-1.5">
							<span style="color: var(--c-muted)">Target ({rem.core_repo_url.replace(/^https:\/\/github\.com\//, '')}@{rem.core_branch}):</span>
							{#if rem.remote_core_sha}
								<strong style="color: var(--c-text)">{rem.remote_core_sha}</strong>
								{#if rem.core_update_available === false}
									<span
										class="rounded-full px-2 py-0.5 text-[10px] font-semibold uppercase"
										style="background: color-mix(in srgb, var(--c-ok) 16%, var(--c-bg)); color: var(--c-ok)"
									>
										Up to date
									</span>
								{:else if rem.core_update_available === true}
									<span
										class="rounded-full px-2 py-0.5 text-[10px] font-semibold uppercase"
										style="background: color-mix(in srgb, var(--c-amber) 18%, var(--c-bg)); color: var(--c-amber)"
									>
										Update available
									</span>
								{:else}
									<span
										class="rounded-full px-2 py-0.5 text-[10px] font-semibold uppercase"
										style="background: color-mix(in srgb, var(--c-border) 25%, var(--c-bg)); color: var(--c-muted)"
										title="One or more Sparks did not report a core SHA — see mismatches below"
									>
										Partial fleet data
									</span>
								{/if}
							{:else if rem.core_remote_error}
								<span style="color: var(--c-amber)" title={rem.core_remote_error}>remote unreachable</span>
							{/if}
						</div>
						{#if rem.upstream_main_sha && !(rem.core_repo_url === rem.upstream_core_url && rem.core_branch === rem.upstream_core_branch)}
							<div class="flex items-center gap-1.5">
								<span style="color: var(--c-muted)">Upstream NVIDIA@main:</span>
								<strong style="color: var(--c-text)">{rem.upstream_main_sha}</strong>
								{#if rem.upstream_differs === true}
									<span style="color: var(--c-cyan)">(differs from fleet)</span>
								{:else if rem.upstream_differs === false}
									<span style="color: var(--c-ok)">(matches fleet)</span>
								{:else}
									<span style="color: var(--c-muted)">(partial fleet data)</span>
								{/if}
							</div>
						{/if}
						{#if rem.recipes_checked}
							<div class="flex items-center gap-1.5">
								<span style="color: var(--c-muted)">Recipes@{rem.recipes_branch}:</span>
								{#if rem.remote_recipes_sha}
									<strong style="color: var(--c-text)">{rem.remote_recipes_sha}</strong>
									{#if rem.recipes_update_available === false}
										<span style="color: var(--c-ok)">up to date</span>
									{:else if rem.recipes_update_available === true}
										<span style="color: var(--c-amber)">update available</span>
									{:else}
										<span style="color: var(--c-muted)">partial fleet data</span>
									{/if}
								{:else if rem.recipes_remote_error}
									<span style="color: var(--c-amber)" title={rem.recipes_remote_error}>remote unreachable</span>
								{/if}
							</div>
						{/if}
						{#if rem.diffusion_recipes_checked}
							<div class="flex items-center gap-1.5">
								<span style="color: var(--c-muted)">Diffusion@{rem.diffusion_recipes_branch}:</span>
								{#if rem.remote_diffusion_recipes_sha}
									<strong style="color: var(--c-text)">{rem.remote_diffusion_recipes_sha}</strong>
									{#if rem.diffusion_recipes_update_available === false}
										<span style="color: var(--c-ok)">up to date</span>
									{:else if rem.diffusion_recipes_update_available === true}
										<span style="color: var(--c-amber)">update available</span>
									{:else}
										<span style="color: var(--c-muted)">partial fleet data</span>
									{/if}
								{:else if rem.diffusion_recipes_remote_error}
									<span style="color: var(--c-amber)" title={rem.diffusion_recipes_remote_error}>remote unreachable</span>
								{/if}
							</div>
						{/if}
					</div>
				{:else if flareParity.remote}
					<div
						class="flex flex-wrap items-center justify-between gap-2 rounded-xl border px-3 py-2 font-mono text-[11px]"
						style="background: var(--c-bg); border-color: color-mix(in srgb, var(--c-amber) 45%, transparent); color: var(--c-subtext)"
					>
						<span>
							Target changed ({[
								!flareCoreTargetMatches
									? `core ${effectiveFlareCoreRepo.replace(/^https:\/\/github\.com\//, '')}@${effectiveFlareCoreBranch}`
									: null,
								!flareRecipesTargetMatches
									? `recipes ${effectiveFlareRecipesRepo.replace(/^https:\/\/github\.com\//, '')}@${effectiveFlareRecipesBranch}`
									: null,
								!flareDiffusionTargetMatches
									? `diffusion ${effectiveFlareDiffusionRepo.replace(/^https:\/\/github\.com\//, '')}@${effectiveFlareDiffusionBranch}`
									: null
							]
								.filter(Boolean)
								.join(' · ')}) — click <strong>Check Parity</strong> to compare against the new remote.
						</span>
					</div>
				{/if}
				{@const showDiffCol =
					flareUpdateActiveSettings.update_diffusion_recipes ||
					Boolean(flareParity.remote?.diffusion_recipes_checked)}
				<div class="overflow-x-auto rounded-xl border" style="border-color: color-mix(in srgb, var(--c-border) 45%, transparent)">
					<table class="w-full text-left font-mono text-[11px]">
						<thead style="background: var(--c-surface-alt); color: var(--c-muted)">
							<tr>
								<th class="px-3 py-2">Node</th>
								<th class="px-3 py-2">Core SHA</th>
								<th class="px-3 py-2">Recipes SHA</th>
								{#if showDiffCol}
									<th class="px-3 py-2">Diffusion SHA</th>
								{/if}
								<th class="px-3 py-2">flare --version</th>
								<th class="px-3 py-2">selene</th>
								<th class="px-3 py-2">flare-agent</th>
							</tr>
						</thead>
						<tbody class="divide-y" style="border-color: color-mix(in srgb, var(--c-border) 25%, transparent)">
							{#each flareParity.order as nodeName (nodeName)}
								{@const p = flareParity.nodes[nodeName]}
								<tr style="background: var(--c-bg); color: var(--c-text)">
									<td class="px-3 py-1.5 font-semibold">{nodeName}</td>
									<td class="px-3 py-1.5">
										{p?.core_sha ?? '—'}
										{#if p?.core_branch}<span style="color: var(--c-muted)">({p.core_branch})</span>{/if}
										{#if p?.built_core_sha && p?.core_sha && !shasMatch(p.built_core_sha, p.core_sha)}
											<span class="ml-1 rounded px-1.5 py-0.5 text-[10px]" style="background: color-mix(in srgb, var(--c-amber) 18%, var(--c-bg)); color: var(--c-amber)">built {p.built_core_sha} ≠ checkout</span>
										{/if}
									</td>
									<td class="px-3 py-1.5">{p?.recipes_sha ?? '—'}</td>
									{#if showDiffCol}
										<td class="px-3 py-1.5">{p?.diffusion_recipes_sha ?? '—'}</td>
									{/if}
									<td class="px-3 py-1.5">{p?.flare_version ?? '—'}</td>
									<td class="px-3 py-1.5" style="color: {p?.selene_status === 'installed' ? 'var(--c-ok)' : p?.selene_status === 'skipped' ? 'var(--c-muted)' : 'var(--c-crimson)'}">
										{p?.selene_status ?? '—'}
									</td>
									<td class="px-3 py-1.5" style="color: {p?.agent_state === 'active' ? 'var(--c-ok)' : 'var(--c-amber)'}">
										{p?.agent_state ?? '—'}
									</td>
								</tr>
							{/each}
						</tbody>
					</table>
					{#if flareParity.mismatches.length > 0}
						<div class="border-t px-3 py-2 text-[11px]" style="border-color: color-mix(in srgb, var(--c-amber) 40%, transparent); color: var(--c-amber)">
							{flareParity.mismatches.join(' · ')}
						</div>
					{/if}
				</div>
			{/if}

			<!-- Live Per-Node Build & Install Logs -->
			{#if flareUpdateJob}
				<div class="space-y-2">
					<div class="flex flex-wrap items-center justify-between gap-2 text-[11px]" style="color: var(--c-muted)">
						<span class="font-semibold uppercase">
							Job #{flareUpdateJob.id} Logs
							{#if flareUpdateJob.target.pinned_core_sha}
								· pinned core <code class="font-mono">{flareUpdateJob.target.pinned_core_sha.slice(0, 8)}</code>
							{/if}
						</span>
						<div class="flex flex-wrap gap-1">
							{#each flareUpdateJob.order as nodeName (nodeName)}
								{@const ns = flareUpdateJob.nodes[nodeName]}
								<button
									type="button"
									class="rounded-lg border px-2 py-0.5 font-mono text-[11px]"
									style="
										border-color: {flareActiveNodeTab === nodeName ? 'var(--c-cyan)' : 'var(--c-border)'};
										color: {statusColor(ns?.status ?? 'pending')};
									"
									onclick={() => (flareActiveNodeTab = nodeName)}
								>
									{nodeName}: {ns?.status}
								</button>
							{/each}
						</div>
					</div>
					{#if flareUpdateJob.order.length > 0}
						<div class="hidden gap-2 lg:grid" style="grid-template-columns: repeat({Math.min(4, flareUpdateJob.order.length)}, minmax(0, 1fr))">
							{#each flareUpdateJob.order as nodeName (nodeName)}
								{@const ns = flareUpdateJob.nodes[nodeName]}
								<div class="flex flex-col overflow-hidden rounded-xl border" style="background: var(--c-bg); border-color: color-mix(in srgb, var(--c-border) 40%, transparent)">
									<div class="flex items-center justify-between border-b px-2.5 py-1.5 font-mono text-[11px]" style="background: var(--c-surface-alt); border-color: color-mix(in srgb, var(--c-border) 35%, transparent)">
										<span class="font-bold" style="color: var(--c-text)">{nodeName}{#if nodeName === flareUpdateCtrlName} (ctrl){/if}</span>
										<span style="color: {statusColor(ns?.status ?? 'pending')}">{ns?.status}</span>
									</div>
									<div class="h-44 overflow-y-auto p-2 font-mono text-[10px] leading-relaxed" style="color: var(--c-subtext)">
										{#if ns?.log.length}
											{#each ns.log as line, idx (idx)}
												<div class="whitespace-pre-wrap break-all">{line}</div>
											{/each}
										{:else}
											<span style="color: var(--c-muted)">Waiting…</span>
										{/if}
									</div>
								</div>
							{/each}
						</div>
					{/if}
					{#if flareActiveNodeTab && flareUpdateJob.nodes[flareActiveNodeTab]}
						{@const ns = flareUpdateJob.nodes[flareActiveNodeTab]}
						<div class="overflow-hidden rounded-xl border lg:hidden" style="background: var(--c-bg); border-color: color-mix(in srgb, var(--c-border) 40%, transparent)">
							<div class="h-48 overflow-y-auto p-2.5 font-mono text-[11px] leading-relaxed" style="color: var(--c-subtext)">
								{#each ns.log as line, idx (idx)}
									<div class="whitespace-pre-wrap break-all">{line}</div>
								{/each}
							</div>
						</div>
					{/if}
				</div>
			{/if}
		</section>

		<!-- Decoupled Standalone Fleet & Node Power Controls -->
		<section class="cockpit-card space-y-3 p-4">
			<div class="flex flex-col justify-between gap-3 sm:flex-row sm:items-start">
				<div class="space-y-1">
					<div class="flex items-center gap-2">
						<Power class="h-4 w-4" style="color: var(--c-amber)" />
						<span class="text-xs font-bold tracking-wider uppercase" style="color: var(--c-accent)">
							Fleet Power Controls (Reboot &amp; Shutdown)
						</span>
					</div>
					<p class="text-xs" style="color: var(--c-muted)">
						Independently reboot or cleanly power off individual Sparks or the full fleet without running an OS upgrade.
						Always executes <strong style="color: var(--c-subtext)">peers first → controller last</strong> and refuses while models or services are active unless forced.
					</p>
				</div>

				<div class="flex flex-wrap items-center gap-2">
					<label class="flex cursor-pointer items-center gap-1.5 text-xs select-none" style="color: var(--c-muted)">
						<input type="checkbox" bind:checked={powerForce} class="accent-[var(--c-accent)]" />
						<span>Force while serving</span>
					</label>
				</div>
			</div>

			<div class="flex flex-col justify-between gap-3 rounded-xl border p-3 sm:flex-row sm:items-center" style="background: var(--c-bg); border-color: color-mix(in srgb, var(--c-border) 40%, transparent)">
				<div class="space-y-2 text-xs">
					<div class="flex flex-wrap items-center gap-2">
						<button
							type="button"
							class="rounded-lg border px-2.5 py-1 font-semibold transition"
							style="
								background: {powerTargetAll ? 'color-mix(in srgb, var(--c-accent) 16%, var(--c-surface))' : 'transparent'};
								border-color: {powerTargetAll ? 'var(--c-accent)' : 'var(--c-border)'};
								color: {powerTargetAll ? 'var(--c-accent)' : 'var(--c-muted)'};
							"
							onclick={() => {
								powerTargetAll = true;
								powerConfirmAction = null;
							}}
						>
							Full Fleet
						</button>
						<button
							type="button"
							class="rounded-lg border px-2.5 py-1 font-semibold transition"
							style="
								background: {!powerTargetAll ? 'color-mix(in srgb, var(--c-accent) 16%, var(--c-surface))' : 'transparent'};
								border-color: {!powerTargetAll ? 'var(--c-accent)' : 'var(--c-border)'};
								color: {!powerTargetAll ? 'var(--c-accent)' : 'var(--c-muted)'};
							"
							onclick={() => {
								powerTargetAll = false;
								powerConfirmAction = null;
							}}
						>
							Select Spark(s)
						</button>
					</div>

					{#if !powerTargetAll}
						<div class="flex flex-wrap gap-1.5 pt-1">
							{#each fleetNodeNames as nodeName (nodeName)}
								{@const picked = powerSelectedNodes.includes(nodeName)}
								<button
									type="button"
									class="rounded-lg border px-2.5 py-1 font-mono text-[11px] font-semibold transition"
									style="
										background: {picked ? 'color-mix(in srgb, var(--c-cyan) 18%, var(--c-surface))' : 'var(--c-surface)'};
										border-color: {picked ? 'var(--c-cyan)' : 'color-mix(in srgb, var(--c-border) 50%, transparent)'};
										color: {picked ? 'var(--c-cyan)' : 'var(--c-muted)'};
									"
									onclick={() => togglePowerNode(nodeName)}
								>
									{nodeName}
								</button>
							{/each}
							{#if fleetNodeNames.length === 0}
								<span class="text-[11px]" style="color: var(--c-muted)">Waiting for cluster node list…</span>
							{/if}
						</div>
					{/if}
				</div>

				<div class="flex shrink-0 flex-wrap items-center gap-2">
					{#if powerConfirmAction === 'reboot'}
						<button
							type="button"
							class="inline-flex min-h-9 items-center gap-1.5 rounded-xl px-3.5 text-xs font-semibold transition hover:brightness-110 disabled:opacity-45"
							style="background: var(--c-amber); color: var(--c-bg)"
							disabled={maintBusy || maintActive || maintJob?.state === 'awaiting_reboot'}
							onclick={() => executeStandalonePower('reboot')}
						>
							<Power class="h-3.5 w-3.5" />
							Confirm Reboot {powerTargetAll ? 'Fleet' : `(${powerSelectedNodes.length})`}
						</button>
						<button
							type="button"
							class="min-h-9 rounded-xl border px-3 text-xs font-medium"
							style="border-color: var(--c-border); color: var(--c-muted)"
							onclick={() => (powerConfirmAction = null)}
						>
							Cancel
						</button>
					{:else if powerConfirmAction === 'shutdown'}
						<button
							type="button"
							class="inline-flex min-h-9 items-center gap-1.5 rounded-xl px-3.5 text-xs font-semibold transition hover:brightness-110 disabled:opacity-45"
							style="background: var(--c-crimson); color: var(--c-bg)"
							disabled={maintBusy || maintActive || maintJob?.state === 'awaiting_reboot'}
							onclick={() => executeStandalonePower('shutdown')}
						>
							<Power class="h-3.5 w-3.5" />
							Confirm Shutdown {powerTargetAll ? 'Fleet' : `(${powerSelectedNodes.length})`}
						</button>
						<button
							type="button"
							class="min-h-9 rounded-xl border px-3 text-xs font-medium"
							style="border-color: var(--c-border); color: var(--c-muted)"
							onclick={() => (powerConfirmAction = null)}
						>
							Cancel
						</button>
					{:else}
						<button
							type="button"
							class="inline-flex min-h-9 items-center gap-1.5 rounded-xl border px-3.5 text-xs font-semibold transition hover:bg-white/5 disabled:opacity-45"
							style="border-color: var(--c-amber); color: var(--c-amber)"
							disabled={maintBusy || maintActive || maintJob?.state === 'awaiting_reboot' || (!powerTargetAll && powerSelectedNodes.length === 0)}
							onclick={() => (powerConfirmAction = 'reboot')}
						>
							<Power class="h-3.5 w-3.5" />
							Reboot {powerTargetAll ? 'Fleet' : 'Selected'}
						</button>
						<button
							type="button"
							class="inline-flex min-h-9 items-center gap-1.5 rounded-xl border px-3.5 text-xs font-semibold transition hover:bg-white/5 disabled:opacity-45"
							style="border-color: var(--c-crimson); color: var(--c-crimson)"
							disabled={maintBusy || maintActive || maintJob?.state === 'awaiting_reboot' || (!powerTargetAll && powerSelectedNodes.length === 0)}
							onclick={() => (powerConfirmAction = 'shutdown')}
						>
							<Power class="h-3.5 w-3.5" />
							Shutdown {powerTargetAll ? 'Fleet' : 'Selected'}
						</button>
					{/if}
				</div>
			</div>
		</section>

		<!-- UPS Telemetry, Battery Protection & Aurora Wake / Graceful Power-Cycle -->
		{#if auroraPower?.configured || uplinkUps?.enabled}
			{@const liveUps = primaryPowerTarget?.ups ?? null}
			{@const statusText = liveUps?.status_label ?? uplinkUps?.status_label ?? 'Configured'}
			{@const isOnBatt = Boolean(liveUps?.on_battery ?? uplinkUps?.on_battery)}
			{@const isStaleOrDown =
				(liveUps && liveUps.connection_state !== 'ok') ||
				(!liveUps && uplinkUps && uplinkUps.connection_state !== 'ok')}
			{@const charge = liveUps?.battery_charge ?? uplinkUps?.battery_charge}
			{@const loadPct = liveUps?.load_pct ?? uplinkUps?.load_pct}
			{@const loadW = liveUps?.estimated_load_w ?? uplinkUps?.estimated_load_w}
			{@const runtime = liveUps?.battery_runtime_secs ?? uplinkUps?.battery_runtime_secs}
			{@const model = liveUps?.model ?? uplinkUps?.model}
			<section class="cockpit-card space-y-3 p-4">
				<div class="flex flex-col justify-between gap-3 sm:flex-row sm:items-start">
					<div class="space-y-1.5">
						<div class="flex flex-wrap items-center gap-2">
							<BatteryCharging
								class="h-4 w-4"
								style="color: {isOnBatt ? 'var(--c-crimson)' : isStaleOrDown ? 'var(--c-amber)' : 'var(--c-ok)'}"
							/>
							<span class="text-xs font-bold tracking-wider uppercase" style="color: var(--c-accent)">
								UPS Battery Protection &amp; Wake ({model || primaryPowerTarget?.ups_name || uplinkUps?.ups_name || 'NUT'})
							</span>
							<span
								class="rounded-full px-2.5 py-0.5 font-mono text-[11px] font-semibold"
								style="
									background: color-mix(in srgb, {isOnBatt ? 'var(--c-crimson)' : isStaleOrDown ? 'var(--c-amber)' : 'var(--c-ok)'} 18%, transparent);
									color: {isOnBatt ? 'var(--c-crimson)' : isStaleOrDown ? 'var(--c-amber)' : 'var(--c-ok)'};
								"
							>
								{statusText}
							</span>
						</div>
						<div class="flex flex-wrap items-center gap-x-4 gap-y-1 font-mono text-[11px]" style="color: var(--c-subtext)">
							<span>Battery: <strong style="color: var(--c-text)">{charge ?? '—'}%</strong></span>
							<span>
								Load: <strong style="color: var(--c-text)">{loadPct ?? '—'}%{#if loadW !== null && loadW !== undefined} (~{loadW} W){/if}</strong>
							</span>
							<span>Est. Runtime: <strong style="color: var(--c-text)">{fmtRuntime(runtime)}</strong></span>
							{#if uplinkUps?.shutdown_in_seconds !== null && uplinkUps?.shutdown_in_seconds !== undefined}
								<span style="color: var(--c-crimson)">
									Auto-shutdown in {uplinkUps.shutdown_in_seconds}s
								</span>
							{/if}
							{#if uplinkUps?.restore_in_seconds !== null && uplinkUps?.restore_in_seconds !== undefined}
								<span style="color: var(--c-cyan)">
									Auto-resume in {uplinkUps.restore_in_seconds}s
								</span>
							{/if}
						</div>
						{#if uplinkUps?.enabled && uplinkUps.policy}
							<p class="text-[11px]" style="color: var(--c-muted)">
								Uplink policy: unload after {uplinkUps.policy.debounce_seconds}s on battery
								{#if uplinkUps.policy.shutdown_after_seconds > 0}
									· shutdown at {Math.round(uplinkUps.policy.shutdown_after_seconds / 60)}m (or ≤{uplinkUps.policy.low_battery_pct}%)
								{/if}
								· on restore: <code class="font-mono">{uplinkUps.policy.on_restore}</code>
							</p>
						{/if}
					</div>

					<div class="flex shrink-0 flex-wrap items-center gap-2">
						<button
							type="button"
							class="inline-flex min-h-9 items-center gap-1 rounded-xl border px-2.5 text-xs transition hover:bg-white/5"
							style="border-color: var(--c-border); color: var(--c-subtext)"
							onclick={loadUpsAndPower}
						>
							<RefreshCw class="h-3.5 w-3.5" />
							Refresh
						</button>

						{#if primaryPowerTarget?.can_wake}
							{#if !auroraPower?.uplink_online}
								{#if wakeConfirm}
									<button
										type="button"
										class="inline-flex min-h-9 items-center gap-1.5 rounded-xl px-3.5 text-xs font-semibold transition hover:brightness-110 disabled:opacity-45"
										style="background: var(--c-ok); color: var(--c-bg)"
										disabled={upsBusy || powerJobActive || isOnBatt || Boolean(isStaleOrDown)}
										onclick={triggerAuroraWake}
									>
										<Zap class="h-3.5 w-3.5" />
										Confirm Wake Fleet
									</button>
									<button
										type="button"
										class="min-h-9 rounded-xl border px-3 text-xs font-medium"
										style="border-color: var(--c-border); color: var(--c-muted)"
										onclick={() => (wakeConfirm = false)}
									>
										Cancel
									</button>
								{:else}
									<button
										type="button"
										class="inline-flex min-h-9 items-center gap-1.5 rounded-xl px-3.5 text-xs font-semibold transition hover:brightness-110 disabled:opacity-45"
										style="background: var(--c-ok); color: var(--c-bg)"
										disabled={upsBusy || powerJobActive || isOnBatt || Boolean(isStaleOrDown)}
										onclick={() => (wakeConfirm = true)}
									>
										<Zap class="h-3.5 w-3.5" />
										Wake Fleet (UPS Cycle)
									</button>
								{/if}
							{:else if cycleConfirm}
								<button
									type="button"
									class="inline-flex min-h-9 items-center gap-1.5 rounded-xl px-3.5 text-xs font-semibold transition hover:brightness-110 disabled:opacity-45"
									style="background: var(--c-amber); color: var(--c-bg)"
									disabled={upsBusy || powerJobActive || isOnBatt || Boolean(isStaleOrDown)}
									onclick={() => triggerGracefulPowerCycle()}
								>
									<Zap class="h-3.5 w-3.5" />
									Confirm Power-Cycle
								</button>
								<button
									type="button"
									class="min-h-9 rounded-xl border px-3 text-xs font-medium"
									style="border-color: var(--c-border); color: var(--c-muted)"
									onclick={() => (cycleConfirm = false)}
								>
									Cancel
								</button>
							{:else}
								<button
									type="button"
									class="inline-flex min-h-9 items-center gap-1.5 rounded-xl border px-3.5 text-xs font-semibold transition hover:bg-white/5 disabled:opacity-45"
									style="border-color: var(--c-cyan); color: var(--c-cyan)"
									disabled={upsBusy || powerJobActive || isOnBatt || Boolean(isStaleOrDown)}
									onclick={() => {
										cycleBusyPrompt = null;
										cycleConfirm = true;
									}}
								>
									<Zap class="h-3.5 w-3.5" />
									Graceful Power-Cycle Fleet
								</button>
							{/if}
						{/if}
					</div>
				</div>

				<!-- Active workload confirmation gate for Graceful Power-Cycle -->
				{#if cycleBusyPrompt}
					<div
						class="flex flex-col justify-between gap-3 rounded-xl border p-3 text-xs sm:flex-row sm:items-center"
						style="background: color-mix(in srgb, var(--c-amber) 12%, var(--c-bg)); border-color: var(--c-amber)"
					>
						<div class="space-y-1">
							<div class="font-bold" style="color: var(--c-text)">
								Active workloads running — how should Aurora shut down before cycling the UPS?
							</div>
							<p style="color: var(--c-subtext)">{cycleBusyPrompt.error}</p>
						</div>
						<div class="flex shrink-0 flex-wrap gap-2">
							<button
								type="button"
								class="inline-flex min-h-9 items-center gap-1.5 rounded-xl px-3.5 text-xs font-semibold"
								style="background: var(--c-cyan); color: var(--c-bg)"
								disabled={upsBusy}
								onclick={() => triggerGracefulPowerCycle({ unloadFirst: true })}
							>
								Unload First &amp; Cycle
							</button>
							<button
								type="button"
								class="inline-flex min-h-9 items-center gap-1.5 rounded-xl px-3.5 text-xs font-semibold"
								style="background: var(--c-crimson); color: var(--c-bg)"
								disabled={upsBusy}
								onclick={() => triggerGracefulPowerCycle({ forceShutdown: true })}
							>
								Force Shutdown &amp; Cycle
							</button>
							<button
								type="button"
								class="min-h-9 rounded-xl border px-3 text-xs font-medium"
								style="border-color: var(--c-border); color: var(--c-muted)"
								onclick={() => (cycleBusyPrompt = null)}
							>
								Cancel
							</button>
						</div>
					</div>
				{/if}

				<!-- Live Aurora Power Job Progress -->
				{#if auroraPower?.job}
					<div class="space-y-1.5 rounded-xl border p-3 font-mono text-[11px]" style="background: var(--c-bg); border-color: color-mix(in srgb, var(--c-border) 40%, transparent)">
						<div class="flex items-center justify-between gap-2">
							<span class="font-semibold uppercase" style="color: var(--c-text)">
								{auroraPower.job.kind.replaceAll('_', ' ')} · {auroraPower.job.phase.replaceAll('_', ' ')}
							</span>
							{#if auroraPower.job.error}
								<span style="color: var(--c-crimson)">{auroraPower.job.error}</span>
							{/if}
						</div>
						{#each auroraPower.job.log as line, idx (idx)}
							<div style="color: var(--c-subtext)">{line}</div>
						{/each}
					</div>
				{/if}
			</section>
		{/if}

		{#if maintJob}
			<!-- Desktop: 3-Pane Peer Log Viewer with Synced Scrollbar + Hover-to-Individual Scroll -->
			{#if peerNames.length > 0}
				<section class="cockpit-card hidden space-y-3 p-4 lg:block">
					<div class="flex flex-wrap items-center justify-between gap-3 text-xs">
						<div class="flex items-center gap-2">
							<span class="font-bold uppercase" style="color: var(--c-subtext)">
								Peer Upgrade Logs ({peerNames.join(' · ')})
							</span>
							<span
								class="cockpit-pill inline-flex items-center gap-1.5 px-2.5 py-0.5 text-[11px]"
								style="color: {hoveredPeer ? 'var(--c-cyan)' : syncScrollEnabled ? 'var(--c-ok)' : 'var(--c-muted)'}"
							>
								{#if hoveredPeer}
									<Unlink2 class="h-3 w-3" />
									Hovering {hoveredPeer}: individual scroll
								{:else if syncScrollEnabled}
									<Link2 class="h-3 w-3" />
									Synced scroll active (hover a pane to scroll individually)
								{:else}
									<Unlink2 class="h-3 w-3" />
									Independent scroll
								{/if}
							</span>
						</div>

						<div class="flex items-center gap-3">
							<label class="flex items-center gap-2" style="color: var(--c-muted)">
								<span>Sync Scroll:</span>
								<input
									type="range"
									min={0}
									max={1000}
									value={syncSlider}
									oninput={(e) => handleSyncSlider(Number((e.currentTarget as HTMLInputElement).value))}
									class="w-36 accent-[var(--c-accent)]"
								/>
							</label>
							<button
								type="button"
								class="rounded-lg border px-2.5 py-1 text-[11px] font-medium"
								style="border-color: var(--c-border); color: var(--c-subtext)"
								onclick={() => (syncScrollEnabled = !syncScrollEnabled)}
							>
								{syncScrollEnabled ? 'Lock Sync: ON' : 'Lock Sync: OFF'}
							</button>
						</div>
					</div>

					<div class="grid grid-cols-3 gap-3">
						{#each peerNames as peer (peer)}
							{@const st = maintJob.nodes[peer]}
							{@const isHovered = hoveredPeer === peer}
							<div
								class="flex flex-col overflow-hidden rounded-xl border transition"
								style="
									background: var(--c-bg);
									border-color: {isHovered
									? 'var(--c-cyan)'
									: 'color-mix(in srgb, var(--c-border) 40%, transparent)'};
								"
								role="region"
								aria-label="{peer} upgrade log"
								onmouseenter={() => (hoveredPeer = peer)}
								onmouseleave={() => {
									if (hoveredPeer === peer) hoveredPeer = null;
								}}
							>
								<div
									class="flex items-center justify-between border-b px-3 py-2 text-xs"
									style="background: var(--c-surface-alt); border-color: color-mix(in srgb, var(--c-border) 35%, transparent)"
								>
									<span class="font-mono font-bold" style="color: var(--c-text)">{peer}</span>
									<div class="flex items-center gap-1.5">
										{#if isHovered}
											<span class="text-[10px]" style="color: var(--c-cyan)">solo scroll</span>
										{/if}
										<span
											class="rounded-full px-2 py-0.5 font-mono text-[10px] font-semibold uppercase"
											style="color: {statusColor(st.status)}"
										>
											{st.status}
										</span>
									</div>
								</div>
								<div
									bind:this={peerEls[peer]}
									onscroll={(e) => handlePeerScroll(peer, e.currentTarget)}
									class="h-72 overflow-y-auto p-2.5 font-mono text-[11px] leading-relaxed"
									style="color: var(--c-subtext)"
								>
									{#each st.log as line, idx (idx)}
										<div class="py-0.5 break-all whitespace-pre-wrap">{line}</div>
									{/each}
								</div>
							</div>
						{/each}
					</div>
				</section>
			{/if}

			<!-- Desktop: Controller (Node 0) Transition Log Card -->
			{#if controllerName}
				{@const ctrl = maintJob.nodes[controllerName]}
				<section
					class="cockpit-card hidden overflow-hidden lg:block"
					style="border-color: {ctrl.status === 'upgrading' ? 'var(--c-accent)' : 'color-mix(in srgb, var(--c-border) 45%, transparent)'}"
				>
					<div
						class="flex items-center justify-between border-b px-4 py-2.5 text-xs"
						style="background: var(--c-surface-alt); border-color: color-mix(in srgb, var(--c-border) 35%, transparent)"
					>
						<div class="flex items-center gap-2">
							<span class="font-mono font-bold" style="color: var(--c-accent)">{controllerName}</span>
							<span class="text-[11px]" style="color: var(--c-muted)">(Controller — upgraded last)</span>
						</div>
						<span class="font-mono text-[11px] font-semibold uppercase" style="color: {statusColor(ctrl.status)}">
							{ctrl.status}{#if ctrl.needs_reboot} · REBOOT REQUIRED{/if}
						</span>
					</div>
					<div
						bind:this={controllerEl}
						class="max-h-56 overflow-y-auto p-3 font-mono text-[11.5px] leading-relaxed"
						style="background: var(--c-bg); color: var(--c-subtext)"
					>
						{#if ctrl.log.length === 0}
							<p class="py-4 text-center text-xs" style="color: var(--c-muted)">
								Waiting for peer upgrades to finish before starting controller…
							</p>
						{:else}
							{#each ctrl.log as line, idx (idx)}
								<div class="py-0.5 break-all whitespace-pre-wrap">{line}</div>
							{/each}
						{/if}
					</div>
				</section>
			{/if}

			<!-- Mobile: Tabbed Node Logs (clean on S23 Ultra 412px) -->
			<section class="cockpit-card overflow-hidden lg:hidden">
				<div class="flex gap-1 overflow-x-auto border-b p-2" style="border-color: color-mix(in srgb, var(--c-border) 40%, transparent)">
					{#each maintJob.order as nodeName (nodeName)}
						{@const st = maintJob.nodes[nodeName]}
						<button
							type="button"
							class="flex shrink-0 items-center gap-1.5 rounded-lg px-3 py-1.5 font-mono text-xs font-semibold"
							style="
								background: {mobileMaintNode === nodeName ? 'var(--c-surface-alt)' : 'var(--c-bg)'};
								color: {mobileMaintNode === nodeName ? 'var(--c-accent)' : 'var(--c-muted)'};
							"
							onclick={() => (mobileMaintNode = nodeName)}
						>
							<span class="h-2 w-2 rounded-full" style="background: {statusColor(st.status)}"></span>
							{nodeName}
						</button>
					{/each}
				</div>
				{#if mobileMaintNode && maintJob.nodes[mobileMaintNode]}
					{@const st = maintJob.nodes[mobileMaintNode]}
					<div class="max-h-80 overflow-y-auto p-3 font-mono text-[11px] leading-relaxed" style="background: var(--c-bg); color: var(--c-subtext)">
						{#if st.log.length === 0}
							<p class="py-6 text-center text-xs" style="color: var(--c-muted)">Status: {st.status}</p>
						{:else}
							{#each st.log as line, idx (idx)}
								<div class="py-0.5 break-all whitespace-pre-wrap">{line}</div>
							{/each}
						{/if}
					</div>
				{/if}
			</section>
		{/if}
	{:else if tab === 'quiet-hours'}
		<!-- TAB 2: Scheduled Quiet Hours (Off-Hours Unload & Optional Auto-Resume) -->
		<section class="cockpit-card space-y-4 p-4">
			<div class="flex flex-col justify-between gap-3 sm:flex-row sm:items-start">
				<div class="space-y-1.5">
					<div class="flex flex-wrap items-center gap-2">
						<Moon class="h-4 w-4" style="color: var(--c-cyan)" />
						<span class="text-xs font-bold tracking-wider uppercase" style="color: var(--c-accent)">
							Scheduled Quiet Hours
						</span>
						{#if qhStatus}
							{#if qhStatus.running}
								<span
									class="rounded-full px-2.5 py-0.5 font-mono text-[11px] font-semibold uppercase"
									style="background: color-mix(in srgb, var(--c-amber) 18%, transparent); color: var(--c-amber)"
								>
									Unloading…
								</span>
							{:else if qhStatus.snoozed}
								<span
									class="rounded-full px-2.5 py-0.5 font-mono text-[11px] font-semibold uppercase"
									style="background: color-mix(in srgb, var(--c-amber) 18%, transparent); color: var(--c-amber)"
								>
									Snoozed once
								</span>
							{:else if qhStatus.in_window}
								<span
									class="rounded-full px-2.5 py-0.5 font-mono text-[11px] font-semibold uppercase"
									style="background: color-mix(in srgb, var(--c-cyan) 18%, transparent); color: var(--c-cyan)"
								>
									Active now
								</span>
							{:else if qhStatus.config.enabled}
								<span
									class="rounded-full px-2.5 py-0.5 font-mono text-[11px] font-semibold uppercase"
									style="background: color-mix(in srgb, var(--c-ok) 18%, transparent); color: var(--c-ok)"
								>
									Scheduled
								</span>
							{:else}
								<span
									class="rounded-full px-2.5 py-0.5 font-mono text-[11px] font-semibold uppercase"
									style="background: var(--c-surface-alt); color: var(--c-muted)"
								>
									Disabled
								</span>
							{/if}
						{/if}
					</div>
					<p class="text-xs" style="color: var(--c-muted)">
						Automatically drains and stops running models &amp; AI services during off-hours to free unified RAM and lower Spark idle power draw.
					</p>
					{#if qhStatus}
						<div class="flex flex-wrap items-center gap-x-4 gap-y-1 font-mono text-[11px]" style="color: var(--c-subtext)">
							<span class="inline-flex items-center gap-1">
								<Clock class="h-3 w-3" style="color: var(--c-muted)" />
								Host clock: {qhStatus.local_time}
							</span>
							{#if qhStatus.next_window_label}
								<span>Next window: <strong style="color: var(--c-text)">{qhStatus.next_window_label}</strong></span>
							{/if}
						</div>
					{/if}
				</div>

				<div class="flex flex-wrap items-center gap-2">
					{#if qhStatus?.config.enabled || qhStatus?.snoozed}
						<button
							type="button"
							class="inline-flex min-h-9 items-center gap-1.5 rounded-xl border px-3 text-xs font-semibold transition hover:bg-white/5 disabled:opacity-45"
							style="
								border-color: {qhStatus?.snoozed ? 'var(--c-amber)' : 'var(--c-border)'};
								color: {qhStatus?.snoozed ? 'var(--c-amber)' : 'var(--c-text)'};
							"
							disabled={qhActionBusy}
							onclick={toggleQuietHoursSnooze}
						>
							<SkipForward class="h-3.5 w-3.5" />
							{qhStatus?.snoozed ? 'Clear Snooze' : 'Skip Next Window'}
						</button>
					{/if}

					{#if qhConfirmRunNow}
						<button
							type="button"
							class="inline-flex min-h-9 items-center gap-1.5 rounded-xl px-3 text-xs font-semibold transition hover:brightness-110 disabled:opacity-45"
							style="background: var(--c-amber); color: var(--c-bg)"
							disabled={qhActionBusy}
							onclick={runQuietHoursNow}
						>
							<Power class="h-3.5 w-3.5" />
							Confirm Unload Now
						</button>
						<button
							type="button"
							class="min-h-9 rounded-xl border px-3 text-xs font-medium"
							style="border-color: var(--c-border); color: var(--c-muted)"
							onclick={() => (qhConfirmRunNow = false)}
						>
							Cancel
						</button>
					{:else}
						<button
							type="button"
							class="inline-flex min-h-9 items-center gap-1.5 rounded-xl border px-3 text-xs font-semibold transition hover:bg-white/5 disabled:opacity-45"
							style="border-color: var(--c-border); color: var(--c-subtext)"
							disabled={qhActionBusy || qhStatus?.running}
							onclick={() => (qhConfirmRunNow = true)}
						>
							<Power class="h-3.5 w-3.5" />
							Unload Now
						</button>
					{/if}
				</div>
			</div>

			<!-- Explicit runtime-only safety callout -->
			<div
				class="flex items-start gap-2.5 rounded-xl border p-3 text-xs"
				style="background: var(--c-bg); border-color: color-mix(in srgb, var(--c-cyan) 35%, transparent)"
			>
				<ShieldCheck class="mt-0.5 h-4 w-4 shrink-0" style="color: var(--c-cyan)" />
				<div style="color: var(--c-subtext)">
					<strong style="color: var(--c-text)">Runtime unload only — non-destructive.</strong>
					Quiet Hours gracefully drains and stops running Flare groups and optional AI services, and can optionally drop OS page caches. It
					<strong style="color: var(--c-text)">never</strong> deletes model weights, prepared FLARE cores, or saved group definitions on disk.
				</div>
			</div>
		</section>

		<div class="grid grid-cols-1 gap-4 lg:grid-cols-2">
			<!-- Schedule & Unload Options -->
			<section class="cockpit-card space-y-4 p-4">
				<div class="flex items-center justify-between">
					<span class="text-xs font-bold tracking-wider uppercase" style="color: var(--c-accent)">
						Schedule &amp; Unload Behavior
					</span>
					<label class="flex cursor-pointer items-center gap-2 text-xs font-semibold select-none" style="color: var(--c-text)">
						<input
							type="checkbox"
							bind:checked={qhDraft.enabled}
							class="h-4 w-4 accent-[var(--c-accent)]"
						/>
						<span>Enable Quiet Hours</span>
					</label>
				</div>

				<!-- Days selector -->
				<div class="space-y-2">
					<div class="flex flex-wrap items-center justify-between gap-2 text-xs">
						<span class="font-medium" style="color: var(--c-subtext)">Active Days (window start day)</span>
						<div class="flex gap-1 text-[11px]">
							<button
								type="button"
								class="rounded-md px-2 py-0.5 transition hover:bg-white/5"
								style="color: var(--c-muted)"
								onclick={() => setQhDayPreset('everyday')}
							>
								Every day
							</button>
							<button
								type="button"
								class="rounded-md px-2 py-0.5 transition hover:bg-white/5"
								style="color: var(--c-muted)"
								onclick={() => setQhDayPreset('weekdays')}
							>
								Weekdays
							</button>
							<button
								type="button"
								class="rounded-md px-2 py-0.5 transition hover:bg-white/5"
								style="color: var(--c-muted)"
								onclick={() => setQhDayPreset('weekends')}
							>
								Weekends
							</button>
						</div>
					</div>
					<div class="grid grid-cols-7 gap-1.5">
						{#each WEEKDAYS as day (day.id)}
							{@const active = qhDraft.days.includes(day.id)}
							<button
								type="button"
								class="min-h-9 rounded-lg border text-xs font-semibold transition"
								style="
									background: {active ? 'color-mix(in srgb, var(--c-accent) 18%, var(--c-bg))' : 'var(--c-bg)'};
									border-color: {active ? 'var(--c-accent)' : 'color-mix(in srgb, var(--c-border) 50%, transparent)'};
									color: {active ? 'var(--c-accent)' : 'var(--c-muted)'};
								"
								onclick={() => toggleQhDay(day.id)}
							>
								{day.label}
							</button>
						{/each}
					</div>
				</div>

				<!-- Start / End times -->
				<div class="grid grid-cols-2 gap-3">
					<label class="space-y-1 text-xs">
						<span class="block font-medium" style="color: var(--c-subtext)">Unload Start (24h local)</span>
						<input
							type="time"
							bind:value={qhDraft.start_time}
							class="w-full rounded-xl border px-3 py-2 font-mono text-xs"
							style="background: var(--c-bg); border-color: var(--c-border); color: var(--c-text)"
						/>
					</label>
					<label class="space-y-1 text-xs">
						<span class="block font-medium" style="color: var(--c-subtext)">Quiet Window End (24h local)</span>
						<input
							type="time"
							bind:value={qhDraft.end_time}
							class="w-full rounded-xl border px-3 py-2 font-mono text-xs"
							style="background: var(--c-bg); border-color: var(--c-border); color: var(--c-text)"
						/>
					</label>
				</div>
				{#if qhDraft.start_time === qhDraft.end_time}
					<p class="text-[11px]" style="color: var(--c-crimson)">
						Start time and end time must be different.
					</p>
				{:else if qhIsOvernight}
					<p class="text-[11px]" style="color: var(--c-cyan)">
						Overnight window: starts at {qhDraft.start_time} on selected days and ends at {qhDraft.end_time} the following morning.
					</p>
				{:else}
					<p class="text-[11px]" style="color: var(--c-muted)">
						Same-day window: {qhDraft.start_time} → {qhDraft.end_time} ({qhStatus?.timezone ?? 'host local time'}).
					</p>
				{/if}

				<!-- Unload toggles -->
				<div class="space-y-2.5 border-t pt-3 text-xs" style="border-color: color-mix(in srgb, var(--c-border) 35%, transparent)">
					<label class="flex cursor-pointer items-start gap-2.5 select-none">
						<input
							type="checkbox"
							bind:checked={qhDraft.stop_services}
							class="mt-0.5 accent-[var(--c-accent)]"
						/>
						<div>
							<div class="font-medium" style="color: var(--c-text)">Stop auxiliary AI services</div>
							<div class="text-[11px]" style="color: var(--c-muted)">
								Also stops ComfyUI and registered controllable services (monitor-only entries are untouched).
							</div>
						</div>
					</label>

					<label class="flex cursor-pointer items-start gap-2.5 select-none">
						<input
							type="checkbox"
							bind:checked={qhDraft.purge_caches}
							class="mt-0.5 accent-[var(--c-accent)]"
						/>
						<div>
							<div class="font-medium" style="color: var(--c-text)">Drop OS page caches after unload</div>
							<div class="text-[11px]" style="color: var(--c-muted)">
								Runs the configured cluster <code class="font-mono">pre_start</code> cache drop once workloads finish stopping.
							</div>
						</div>
					</label>

					<div class="grid grid-cols-1 gap-2.5 pt-1 sm:grid-cols-2">
						<label class="space-y-1">
							<span class="block font-medium" style="color: var(--c-subtext)">Graceful drain timeout (s)</span>
							<input
								type="number"
								min={5}
								max={1800}
								bind:value={qhDraft.drain_timeout_seconds}
								class="w-full rounded-xl border px-3 py-1.5 font-mono text-xs"
								style="background: var(--c-bg); border-color: var(--c-border); color: var(--c-text)"
							/>
						</label>
						<label class="flex cursor-pointer items-start gap-2 pt-4 select-none">
							<input
								type="checkbox"
								bind:checked={qhDraft.force_after_drain}
								class="mt-0.5 accent-[var(--c-accent)]"
							/>
							<div>
								<div class="font-medium" style="color: var(--c-text)">Force stop on timeout</div>
								<div class="text-[11px]" style="color: var(--c-muted)">
									Unchecked: defer &amp; retry in 5m while busy.
								</div>
							</div>
						</label>
					</div>
				</div>
			</section>

			<!-- Auto-Resume & Last Activity -->
			<section class="cockpit-card flex flex-col justify-between space-y-4 p-4">
				<div class="space-y-4">
					<div class="flex items-center gap-2">
						<Sunrise class="h-4 w-4" style="color: var(--c-amber)" />
						<span class="text-xs font-bold tracking-wider uppercase" style="color: var(--c-accent)">
							Auto-Resume at Window End ({qhDraft.end_time})
						</span>
					</div>

					<div class="space-y-2 text-xs">
						{#each [
							{
								id: 'none' as QuietHoursResumeMode,
								title: 'Off — stay unloaded',
								desc: 'Keep Sparks cool and RAM free until you manually start a model.'
							},
							{
								id: 'last_running' as QuietHoursResumeMode,
								title: 'Resume last running group(s)',
								desc: 'Automatically restart whichever saved group(s) were running right before unload.'
							},
							{
								id: 'saved_groups' as QuietHoursResumeMode,
								title: 'Start selected saved group(s)',
								desc: 'Always wake up a specific set of saved group(s) when Quiet Hours end.'
							}
						] as opt (opt.id)}
							{@const selected = qhDraft.resume_mode === opt.id}
							<button
								type="button"
								class="flex w-full items-start gap-2.5 rounded-xl border p-3 text-left transition"
								style="
									background: {selected ? 'color-mix(in srgb, var(--c-accent) 10%, var(--c-bg))' : 'var(--c-bg)'};
									border-color: {selected ? 'var(--c-accent)' : 'color-mix(in srgb, var(--c-border) 45%, transparent)'};
								"
								onclick={() => setQhResumeMode(opt.id)}
							>
								<span
									class="mt-0.5 flex h-4 w-4 shrink-0 items-center justify-center rounded-full border"
									style="border-color: {selected ? 'var(--c-accent)' : 'var(--c-muted)'}"
								>
									{#if selected}
										<span class="h-2 w-2 rounded-full" style="background: var(--c-accent)"></span>
									{/if}
								</span>
								<div>
									<div class="font-semibold" style="color: var(--c-text)">{opt.title}</div>
									<div class="mt-0.5 text-[11px]" style="color: var(--c-muted)">{opt.desc}</div>
								</div>
							</button>
						{/each}
					</div>

					{#if qhDraft.resume_mode === 'saved_groups'}
						<div class="space-y-2 rounded-xl border p-3" style="background: var(--c-bg); border-color: color-mix(in srgb, var(--c-border) 40%, transparent)">
							<div class="text-xs font-semibold" style="color: var(--c-subtext)">
								Select Saved Group(s) to Start at {qhDraft.end_time}
							</div>
							{#if qhAvailableGroups.length === 0}
								<p class="text-[11px]" style="color: var(--c-muted)">
									No saved groups found yet. Save a group in Models first.
								</p>
							{:else}
								<div class="grid grid-cols-1 gap-1.5 sm:grid-cols-2">
									{#each qhAvailableGroups as grp (grp.name)}
										{@const checked = qhDraft.resume_groups.includes(grp.name)}
										<label
											class="flex cursor-pointer items-start gap-2 rounded-lg border p-2 text-xs transition select-none"
											style="
												background: {checked ? 'color-mix(in srgb, var(--c-cyan) 12%, var(--c-surface))' : 'var(--c-surface)'};
												border-color: {checked ? 'var(--c-cyan)' : 'color-mix(in srgb, var(--c-border) 40%, transparent)'};
											"
										>
											<input
												type="checkbox"
												checked={checked}
												onchange={() => toggleQhResumeGroup(grp.name)}
												class="mt-0.5 accent-[var(--c-cyan)]"
											/>
											<div class="min-w-0">
												<div class="truncate font-mono font-semibold" style="color: var(--c-text)">{grp.name}</div>
												{#if grp.model}
													<div class="truncate text-[10px]" style="color: var(--c-muted)">{grp.model}</div>
												{/if}
											</div>
										</label>
									{/each}
								</div>
							{/if}
						</div>
					{/if}

					{#if qhDraft.resume_mode !== 'none'}
						<label class="flex cursor-pointer items-start gap-2.5 text-xs select-none">
							<input
								type="checkbox"
								bind:checked={qhDraft.resume_services}
								class="mt-0.5 accent-[var(--c-accent)]"
							/>
							<div>
								<div class="font-medium" style="color: var(--c-text)">Also resume stopped AI services</div>
								<div class="text-[11px]" style="color: var(--c-muted)">
									Restarts any auxiliary services that Quiet Hours stopped at unload time.
								</div>
							</div>
						</label>
						<p class="text-[11px]" style="color: var(--c-muted)">
							Auto-resume skips any group whose nodes are already occupied by a manually started model.
						</p>
					{/if}
				</div>

				<!-- Save + Last Activity Footer -->
				<div class="space-y-3 border-t pt-3" style="border-color: color-mix(in srgb, var(--c-border) 35%, transparent)">
					<div class="flex flex-wrap items-center justify-between gap-2">
						<div class="text-[11px]" style="color: var(--c-muted)">
							{#if qhDirty}
								<span style="color: var(--c-amber)">Unsaved changes</span>
							{:else}
								Saved in Uplink state
							{/if}
						</div>
						<div class="flex items-center gap-2">
							{#if qhDirty && qhStatus}
								<button
									type="button"
									class="min-h-9 rounded-xl border px-3 text-xs font-medium"
									style="border-color: var(--c-border); color: var(--c-muted)"
									onclick={() => qhStatus && syncQhDraft(qhStatus)}
								>
									Reset
								</button>
							{/if}
							<button
								type="button"
								class="inline-flex min-h-9 items-center gap-1.5 rounded-xl px-4 text-xs font-semibold transition hover:brightness-110 disabled:opacity-45"
								style="background: var(--c-accent); color: var(--c-bg)"
								disabled={qhSaving || qhDraft.start_time === qhDraft.end_time}
								onclick={saveQuietHours}
							>
								<Save class="h-3.5 w-3.5" />
								{qhSaving ? 'Saving…' : 'Save Schedule'}
							</button>
						</div>
					</div>

					{#if qhStatus && (qhStatus.last_event || qhStatus.last_unloaded_at || qhStatus.last_resumed_at || qhStatus.last_error)}
						<div class="space-y-1 rounded-xl p-3 font-mono text-[11px]" style="background: var(--c-bg); color: var(--c-subtext)">
							{#if qhStatus.last_event}
								<div><span style="color: var(--c-muted)">Last event:</span> {qhStatus.last_event}</div>
							{/if}
							{#if qhStatus.last_unloaded_at}
								<div>
									<span style="color: var(--c-muted)">Last unload:</span> {fmtDateTime(qhStatus.last_unloaded_at)}
									{#if qhStatus.last_unloaded_groups.length > 0}
										· groups: {qhStatus.last_unloaded_groups.join(', ')}
									{/if}
									{#if qhStatus.last_unloaded_services.length > 0}
										· services: {qhStatus.last_unloaded_services.join(', ')}
									{/if}
								</div>
							{/if}
							{#if qhStatus.last_resumed_at}
								<div><span style="color: var(--c-muted)">Last wake:</span> {fmtDateTime(qhStatus.last_resumed_at)}</div>
							{/if}
							{#if qhStatus.last_error}
								<div style="color: var(--c-crimson)">Error: {qhStatus.last_error}</div>
							{/if}
						</div>
					{/if}
				</div>
			</section>
		</div>
	{:else if tab === 'doctor'}
		<!-- TAB 2: Doctor & Companion Tools -->
		<div class="grid grid-cols-1 gap-4 lg:grid-cols-2">
			<!-- Doctor Preflight -->
			<section class="cockpit-card space-y-3 p-4">
				<div class="flex items-center justify-between">
					<div class="flex items-center gap-2 text-xs font-bold uppercase" style="color: var(--c-accent)">
						<ShieldCheck class="h-4 w-4" />
						Chaldea Doctor ({doctor?.host ?? 'controller'})
					</div>
					<div class="flex items-center gap-1.5">
						<button
							type="button"
							class="inline-flex min-h-8 items-center gap-1 rounded-lg border px-2.5 text-xs transition hover:bg-white/5"
							style="border-color: var(--c-border); color: var(--c-subtext)"
							disabled={loadingDoctor}
							onclick={() => loadDoctorAndTools(false, false)}
						>
							<RefreshCw class="h-3 w-3 {loadingDoctor ? 'animate-spin' : ''}" />
							Re-run
						</button>
						<button
							type="button"
							class="inline-flex min-h-8 items-center gap-1 rounded-lg border px-2.5 text-xs transition hover:bg-white/5"
							style="border-color: var(--c-border); color: var(--c-accent)"
							disabled={loadingDoctor}
							onclick={() => loadDoctorAndTools(false, true)}
						>
							Probe SSH Peers
						</button>
					</div>
				</div>

				<div class="space-y-2">
					{#each doctor?.checks ?? [] as chk (chk.name)}
						<div class="rounded-xl p-2.5 text-xs" style="background: var(--c-bg)">
							<div class="flex items-start gap-2">
								{#if chk.status === 'pass'}
									<CheckCircle2 class="mt-0.5 h-4 w-4 shrink-0" style="color: var(--c-ok)" />
								{:else if chk.status === 'warn'}
									<AlertTriangle class="mt-0.5 h-4 w-4 shrink-0" style="color: var(--c-amber)" />
								{:else if chk.status === 'fail'}
									<XCircle class="mt-0.5 h-4 w-4 shrink-0" style="color: var(--c-crimson)" />
								{:else}
									<Info class="mt-0.5 h-4 w-4 shrink-0" style="color: var(--c-cyan)" />
								{/if}
								<div class="min-w-0 flex-1">
									<div class="font-mono font-semibold" style="color: var(--c-text)">{chk.name}</div>
									<div class="mt-0.5 break-words" style="color: var(--c-subtext)">{chk.detail}</div>
									{#if chk.hint}
										<div class="mt-1 font-mono text-[11px]" style="color: var(--c-amber)">Hint: {chk.hint}</div>
									{/if}
								</div>
							</div>
						</div>
					{/each}
				</div>
			</section>

			<!-- Companion Tools -->
			<section class="cockpit-card space-y-3 p-4">
				<div class="flex items-center justify-between">
					<div class="flex items-center gap-2 text-xs font-bold uppercase" style="color: var(--c-cyan)">
						<Package class="h-4 w-4" />
						Companion Tools
					</div>
					<button
						type="button"
						class="inline-flex min-h-8 items-center gap-1 rounded-lg border px-2.5 text-xs font-medium transition hover:bg-white/5"
						style="border-color: var(--c-cyan); color: var(--c-cyan)"
						disabled={checkingUpdates}
						onclick={() => loadDoctorAndTools(true)}
					>
						<RefreshCw class="h-3 w-3 {checkingUpdates ? 'animate-spin' : ''}" />
						{checkingUpdates ? 'Checking…' : 'Check Updates'}
					</button>
				</div>

				<div class="space-y-2">
					{#each tools as tool (tool.name)}
						<div class="rounded-xl p-3 text-xs" style="background: var(--c-bg)">
							<div class="flex flex-wrap items-center justify-between gap-2">
								<span class="font-mono text-sm font-bold" style="color: var(--c-text)">{tool.name}</span>
								<div class="flex items-center gap-1.5">
									{#if tool.update_available === true}
										<span
											class="rounded-full px-2 py-0.5 font-mono text-[10px] font-semibold"
											style="background: color-mix(in srgb, var(--c-amber) 18%, transparent); color: var(--c-amber)"
										>
											Update: {tool.latest}
										</span>
									{:else if tool.update_available === false}
										<span
											class="rounded-full px-2 py-0.5 font-mono text-[10px] font-semibold"
											style="background: color-mix(in srgb, var(--c-ok) 18%, transparent); color: var(--c-ok)"
										>
											Up to date ({tool.latest})
										</span>
									{/if}
									<span class="cockpit-pill px-2 py-0.5 font-mono text-[11px]" style="color: var(--c-subtext)">
										{tool.installed ? tool.version || 'installed' : 'missing'}
									</span>
								</div>
							</div>
							<p class="mt-1 text-[11px]" style="color: var(--c-muted)">{tool.description}</p>
							{#if tool.update_error}
								<p class="mt-1 text-[11px]" style="color: var(--c-amber)">{tool.update_error}</p>
							{/if}
						</div>
					{/each}
				</div>
			</section>
		</div>
	{:else}
		<!-- TAB 3: Live Audit Timeline & Redacted Config -->
		<section class="cockpit-card space-y-3 p-4">
			<div class="flex flex-wrap items-center justify-between gap-2">
				<div class="flex items-center gap-2 text-xs font-bold uppercase" style="color: var(--c-accent)">
					<History class="h-4 w-4" />
					Live Activity &amp; Audit Timeline
				</div>
				<div class="flex flex-wrap gap-1">
					{#each auditCategories as cat (cat)}
						<button
							type="button"
							class="rounded-lg px-2.5 py-1 text-[11px] font-medium capitalize transition"
							style="
								background: {auditCategory === cat ? 'var(--c-surface-alt)' : 'var(--c-bg)'};
								color: {auditCategory === cat ? 'var(--c-accent)' : 'var(--c-muted)'};
							"
							onclick={() => (auditCategory = cat)}
						>
							{cat}
						</button>
					{/each}
				</div>
			</div>

			<div class="divide-y rounded-xl" style="background: var(--c-bg); border-color: color-mix(in srgb, var(--c-border) 30%, transparent)">
				{#if filteredAudit.length === 0}
					<p class="p-6 text-center text-xs" style="color: var(--c-muted)">No audit entries in this category.</p>
				{:else}
					{#each filteredAudit as entry, idx (idx)}
						<div class="flex flex-wrap items-center justify-between gap-2 px-3.5 py-2.5 font-mono text-xs">
							<div class="flex flex-wrap items-center gap-2">
								<span class="tabular text-[11px]" style="color: var(--c-muted)">{fmtTs(entry.at)}</span>
								{#if entry.category}
									<span class="cockpit-pill px-2 py-0.5 text-[10px]" style="color: var(--c-cyan)">{entry.category}</span>
								{/if}
								<span class="font-semibold" style="color: var(--c-text)">
									{entry.kind || entry.event || 'action'}
								</span>
								{#if entry.group}
									<span style="color: var(--c-accent)">{entry.group}</span>
								{/if}
								{#if entry.state}
									<span style="color: {entry.state === 'succeeded' ? 'var(--c-ok)' : 'var(--c-amber)'}">
										({entry.state})
									</span>
								{/if}
							</div>
							{#if entry.key}
								<span class="text-[11px]" style="color: var(--c-muted)">by {entry.key}</span>
							{/if}
						</div>
					{/each}
				{/if}
			</div>
		</section>

		<!-- Redacted Uplink Config -->
		<section class="cockpit-card overflow-hidden">
			<button
				type="button"
				class="flex w-full items-center justify-between px-4 py-3 text-xs font-bold uppercase"
				style="color: var(--c-subtext)"
				onclick={() => (showConfig = !showConfig)}
			>
				<span class="inline-flex items-center gap-2">
					<FileCode2 class="h-4 w-4" style="color: var(--c-cyan)" />
					Active Uplink Config (Secrets Redacted)
				</span>
				<span style="color: var(--c-muted)">{showConfig ? 'Hide' : 'Show'}</span>
			</button>
			{#if showConfig && redactedConfig}
				<pre
					class="max-h-80 overflow-auto border-t p-4 font-mono text-xs"
					style="background: var(--c-bg); border-color: color-mix(in srgb, var(--c-border) 35%, transparent); color: var(--c-subtext)"
				>{JSON.stringify(redactedConfig, null, 2)}</pre>
			{/if}
		</section>

	{/if}
</div>
