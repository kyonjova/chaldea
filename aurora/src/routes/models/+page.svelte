<script lang="ts">
	import { onDestroy, onMount } from 'svelte';
	import { page } from '$app/state';
	import {
		ArrowRightLeft,
		CheckCircle2,
		Copy,
		Eye,
		EyeOff,
		Moon,
		Play,
		Plus,
		Radio,
		RefreshCw,
		Router,
		Search,
		Square,
		Star,
		Sun,
		Terminal,
		Trash2,
		Undo2,
		Webhook,
		X,
		XCircle
	} from '@lucide/svelte';
	import AlertBanner from '$lib/components/AlertBanner.svelte';
	import CommandBuilderModal from '$lib/components/CommandBuilderModal.svelte';
	import PaginationBar from '$lib/components/PaginationBar.svelte';
	import StatusBadge from '$lib/components/StatusBadge.svelte';
	import { apiDelete, apiPost, fetchJsonOrNull } from '$lib/api';
	import { errorSignature, isSignatureDismissed } from '$lib/banners';
	import { fmtTps } from '$lib/format';
	import { idleUnloadLabel, idleUnloadOptions } from '$lib/idleUnload';
	import { cluster } from '$lib/stores/cluster.svelte';
	import type {
		GatewayStatusResponse,
		GatewaySyncReport,
		IdleUnloadSettingsResponse,
		SavedGroup
	} from '$lib/types';

	let pingingGroup = $state<string | null>(null);
	let gateway = $state<GatewayStatusResponse | null>(null);
	let syncingGateways = $state(false);
	let dismissedHookSigs = $state<Record<string, string>>({});
	let sleepLevels = $state<Record<string, 'auto' | '1' | '2'>>({});
	let idleUnloadSaving = $state(false);
	let idleUnloadSelectKey = $state(0);
	let confirmDeleteGroup = $state<string | null>(null);
	let pendingDeletes = $state<Record<string, number>>({});
	const deleteTimers = new Map<string, ReturnType<typeof setInterval>>();

	let builderOpen = $state(false);
	let builderCore = $state('');
	let builderNodes = $state<string[]>([]);
	let builderEngram = $state(false);
	let builderKv = $state('');

	// Filter, sort & pagination state
	let modelSearch = $state('');
	let modelFilter = $state<'all' | 'running' | 'stopped' | 'hotswap'>('all');
	let modelSort = $state<'state' | 'name' | 'tp'>('state');
	let modelPage = $state(1);
	let modelPageSize = $state(12);

	// Persisted favorites (pin to top) and compact "hidden" eye toggle state.
	const PIN_STORAGE_KEY = 'chaldea-model-pins';
	const HIDDEN_STORAGE_KEY = 'chaldea-model-hidden';
	let pinnedNames = $state<string[]>([]);
	let hiddenNames = $state<string[]>([]);

	function readStoredList(key: string): string[] {
		try {
			const raw = localStorage.getItem(key);
			if (!raw) return [];
			const parsed: unknown = JSON.parse(raw);
			return Array.isArray(parsed) ? parsed.filter((x): x is string => typeof x === 'string') : [];
		} catch {
			return [];
		}
	}

	function writeStoredList(key: string, values: string[]) {
		try {
			localStorage.setItem(key, JSON.stringify(values));
		} catch {
			// Ignore storage quota / privacy-mode errors.
		}
	}

	function isPinned(name: string): boolean {
		return pinnedNames.includes(name);
	}

	function isHidden(name: string): boolean {
		return hiddenNames.includes(name);
	}

	function togglePin(name: string) {
		pinnedNames = isPinned(name) ? pinnedNames.filter((n) => n !== name) : [...pinnedNames, name];
		writeStoredList(PIN_STORAGE_KEY, pinnedNames);
	}

	function toggleHidden(name: string) {
		hiddenNames = isHidden(name) ? hiddenNames.filter((n) => n !== name) : [...hiddenNames, name];
		writeStoredList(HIDDEN_STORAGE_KEY, hiddenNames);
	}

	let hotswapAllowedSet = $derived(
		new Set(
			gateway?.openai?.enabled && gateway.openai.hotswap.enabled
				? (gateway.openai.hotswap.effective_allowed_groups ?? gateway.openai.hotswap.allowed_groups)
				: []
		)
	);

	let filteredGroups = $derived.by(() => {
		const q = modelSearch.trim().toLowerCase();
		const list = cluster.groups.filter((g) => {
			if (modelFilter === 'running' && g.state !== 'running') return false;
			if (modelFilter === 'stopped' && g.state === 'running') return false;
			if (modelFilter === 'hotswap' && !hotswapAllowedSet.has(g.name)) return false;
			if (!q) return true;
			return (
				g.name.toLowerCase().includes(q) ||
				(g.model ?? '').toLowerCase().includes(q) ||
				(g.core ?? '').toLowerCase().includes(q) ||
				g.nodes.some((n) => n.toLowerCase().includes(q))
			);
		});
		const sorted = [...list];
		sorted.sort((a, b) => {
			const pinDiff = Number(isPinned(b.name)) - Number(isPinned(a.name));
			if (pinDiff !== 0) return pinDiff;
			if (modelSort === 'name') return a.name.localeCompare(b.name);
			if (modelSort === 'tp') {
				return b.nodes.length - a.nodes.length || a.name.localeCompare(b.name);
			}
			// Default 'state': serving -> running/loading -> stopped, then name
			const rank = (g: SavedGroup) => {
				const live = cluster.sample?.groups[g.name];
				const serving = Boolean(live?.serving ?? g.launch?.serving);
				if (serving) return 0;
				if (g.state === 'running') return 1;
				return 2;
			};
			return rank(a) - rank(b) || a.name.localeCompare(b.name);
		});
		return sorted;
	});

	let pagedGroups = $derived.by(() => {
		const totalPages = Math.max(1, Math.ceil(filteredGroups.length / Math.max(1, modelPageSize)));
		const clamped = Math.min(Math.max(1, modelPage), totalPages);
		const start = (clamped - 1) * modelPageSize;
		return filteredGroups.slice(start, start + modelPageSize);
	});

	$effect(() => {
		// Reset to page 1 when filter or search changes.
		void modelSearch;
		void modelFilter;
		void modelSort;
		modelPage = 1;
	});

	onMount(() => {
		pinnedNames = readStoredList(PIN_STORAGE_KEY);
		hiddenNames = readStoredList(HIDDEN_STORAGE_KEY);
		const sp = page.url.searchParams;
		const coreParam = sp.get('core');
		if (coreParam) {
			builderCore = coreParam;
			builderNodes = sp.get('nodes') ? sp.get('nodes')!.split(',').filter(Boolean) : [];
			builderEngram = sp.get('engram') === '1';
			builderKv = sp.get('kv') || '';
			builderOpen = true;
		}
	});

	let lastGatewaySig = '';
	let servingSignature = $derived.by(() => {
		const saved = cluster.groups
			.map((g) => `${g.name}:${g.state}:${g.model ?? ''}`)
			.sort()
			.join('|');
		const live = Object.entries(cluster.sample?.groups ?? {})
			.filter(([, g]) => g.running && g.serving)
			.map(([name, g]) => `${name}:${g.model ?? ''}`)
			.sort()
			.join('|');
		return `${saved}#${live}`;
	});

	let gatewayPollNeeded = $derived(
		Boolean(gateway?.openai?.enabled || (gateway?.openai?.hotswap.idle_unload_minutes ?? 0) > 0)
	);

	$effect(() => {
		const sig = servingSignature;
		if (sig === lastGatewaySig) return;
		lastGatewaySig = sig;
		void loadGateway();
	});

	// Keep gateway hotswap/idle-unload counters & per-group idle timers fresh while visible.
	$effect(() => {
		if (!gatewayPollNeeded) return;
		const timer = setInterval(() => {
			if (typeof document !== 'undefined' && document.visibilityState === 'hidden') return;
			void loadGateway();
		}, 15_000);
		return () => clearInterval(timer);
	});

	function resolveOpenAiEndpoint(oa: GatewayStatusResponse['openai']): string | null {
		if (!oa) return null;
		if (oa.public_url) return oa.public_url;
		if (!oa.listen) return null;
		const fallbackHost =
			typeof window !== 'undefined' && window.location.hostname
				? window.location.hostname
				: '127.0.0.1';
		const formattedHost =
			fallbackHost.includes(':') && !fallbackHost.startsWith('[')
				? `[${fallbackHost}]`
				: fallbackHost;
		const hostPort = oa.listen
			.replace(/^0\.0\.0\.0(?=:)/, formattedHost)
			.replace(/^\[::\](?=:)/, formattedHost);
		return `http://${hostPort}/v1`;
	}

	async function loadGateway() {
		const data = await fetchJsonOrNull<GatewayStatusResponse>('/api/gateway');
		if (data) gateway = data;
	}

	async function syncGateways(hookName?: string) {
		syncingGateways = true;
		try {
			const res = await apiPost<Partial<GatewaySyncReport>>(
				'/api/gateway/sync',
				hookName ? { hook: hookName } : {},
				{ fallbackError: 'Gateway sync failed', networkError: 'Gateway sync request failed' }
			);
			if (!res.ok) {
				cluster.pushToast('err', res.error);
				return;
			}
			const results = res.data.results ?? [];
			const okCount = results.filter((r) => r.ok).length;
			const failCount = results.length - okCount;
			if (results.length === 0) {
				cluster.pushToast('ok', 'No enabled gateway hooks to sync');
			} else if (failCount === 0) {
				cluster.pushToast('ok', `Synced ${okCount} gateway hook(s)`);
			} else {
				const firstErr = results.find((r) => !r.ok)?.error ?? 'check hook logs';
				cluster.pushToast('err', `Gateway sync: ${okCount} ok, ${failCount} failed (${firstErr})`);
			}
			await loadGateway();
		} finally {
			syncingGateways = false;
		}
	}

	async function setIdleUnload(minutes: number | null) {
		if (idleUnloadSaving) return;
		idleUnloadSaving = true;
		try {
			const res = await apiPost<IdleUnloadSettingsResponse>(
				'/api/gateway/idle-unload',
				minutes === null ? { reset: true } : { idle_unload_minutes: minutes },
				{ fallbackError: 'Idle unload update failed' }
			);
			if (!res.ok) {
				cluster.pushToast('err', res.error);
				// Restore the selector to the server value after a failed change.
				idleUnloadSelectKey += 1;
				await loadGateway();
				return;
			}
			await loadGateway();
			cluster.pushToast(
				'ok',
				minutes === null
					? `Idle auto-unload reset to config (${idleUnloadLabel(res.data.idle_unload_minutes)})`
					: `Idle auto-unload set to ${idleUnloadLabel(res.data.idle_unload_minutes)}`
			);
		} finally {
			idleUnloadSaving = false;
		}
	}

	onDestroy(() => {
		for (const timer of deleteTimers.values()) clearInterval(timer);
		deleteTimers.clear();
	});

	function scheduleDelete(name: string) {
		if (confirmDeleteGroup !== name) {
			confirmDeleteGroup = name;
			return;
		}
		confirmDeleteGroup = null;
		if (deleteTimers.has(name)) return;

		pendingDeletes = { ...pendingDeletes, [name]: 5 };
		const timer = setInterval(() => {
			const left = (pendingDeletes[name] ?? 1) - 1;
			if (left <= 0) {
				clearInterval(timer);
				deleteTimers.delete(name);
				const next = { ...pendingDeletes };
				delete next[name];
				pendingDeletes = next;
				void commitDelete(name);
			} else {
				pendingDeletes = { ...pendingDeletes, [name]: left };
			}
		}, 1000);
		deleteTimers.set(name, timer);
	}

	function undoDelete(name: string) {
		const timer = deleteTimers.get(name);
		if (timer) {
			clearInterval(timer);
			deleteTimers.delete(name);
		}
		const next = { ...pendingDeletes };
		delete next[name];
		pendingDeletes = next;
		cluster.pushToast('ok', `Cancelled removal of ${name}`);
	}

	async function commitDelete(name: string) {
		const res = await apiDelete(`/api/groups/${encodeURIComponent(name)}`, {
			fallbackError: 'Delete failed'
		});
		if (!res.ok) {
			cluster.pushToast('err', res.error);
			return;
		}
		cluster.pushToast('ok', `Removed saved group ${name}`);
		await cluster.refreshGroups();
		await loadGateway();
	}

	function liveStats(name: string) {
		return cluster.sample?.groups[name] ?? null;
	}

	function modelInputModalities(name: string): string[] {
		const model = liveStats(name)?.detail?.model;
		if (!model) return [];
		const raw = model.input_modalities ?? [];
		if (raw.length > 0) return raw.map((m) => m.trim().toLowerCase()).filter(Boolean);
		const arrow = model.modality ?? '';
		const arrowIdx = arrow.indexOf('->');
		if (arrowIdx <= 0) return [];
		return arrow
			.slice(0, arrowIdx)
			.split('+')
			.map((m) => m.trim().toLowerCase())
			.filter(Boolean);
	}

	function modelAcceptsVideo(name: string): boolean {
		const model = liveStats(name)?.detail?.model;
		return Boolean(model?.supports_video_input) || modelInputModalities(name).includes('video');
	}

	function modelAcceptsImage(name: string): boolean {
		const model = liveStats(name)?.detail?.model;
		const out = model?.output_modalities ?? [];
		const pureDiffusion = (out.includes('image') || out.includes('video')) && !out.includes('text');
		return !pureDiffusion && modelInputModalities(name).includes('image');
	}

	function hasOverlap(g: SavedGroup): boolean {
		return cluster.groups.some(
			(other) =>
				other.name !== g.name &&
				other.state === 'running' &&
				other.nodes.some((n) => g.nodes.includes(n))
		);
	}

	function sleepAllowsLevel1(g: SavedGroup): boolean {
		if (g.nodes.length === 0) return false;
		const liveNodes = cluster.sample?.nodes ?? {};
		return g.nodes.every((node) => liveNodes[node]?.memory_kind === 'device');
	}

	function sleepLevelFor(g: SavedGroup): 'auto' | '1' | '2' {
		const selected = sleepLevels[g.name] ?? 'auto';
		return selected === '1' && !sleepAllowsLevel1(g) ? 'auto' : selected;
	}

	async function requestSleep(g: SavedGroup, level: 'auto' | 1 | 2) {
		const live = liveStats(g.name);
		const active = live?.latest?.active ?? g.active ?? 0;
		const pending = live?.latest?.pending ?? g.pending ?? 0;
		const busy = active + pending;
		if (
			busy > 0 &&
			!window.confirm(
				`${g.name} has ${busy} active/queued request(s). Helios drains requests before sleeping (up to the sleep timeout); continue?`
			)
		) {
			return;
		}
		await cluster.sleepGroup(g.name, level);
	}

	async function copyUrl(url: string) {
		await cluster.copyText(url, `Copied ${url}`);
	}

	async function pingGroup(name: string) {
		pingingGroup = name;
		try {
			await cluster.pingGroup(name);
		} finally {
			pingingGroup = null;
		}
	}
</script>

{#snippet pinButton(name: string)}
	<button
		type="button"
		class="inline-flex h-6 w-6 shrink-0 items-center justify-center rounded-md transition hover:bg-white/10"
		style="color: {isPinned(name) ? 'var(--c-amber)' : 'var(--c-muted)'}"
		title={isPinned(name) ? 'Unpin favorite' : 'Pin favorite to top'}
		aria-label={isPinned(name) ? `Unpin ${name}` : `Pin ${name}`}
		onclick={() => togglePin(name)}
	>
		<Star class="h-3.5 w-3.5" fill={isPinned(name) ? 'currentColor' : 'none'} />
	</button>
{/snippet}

{#snippet deleteControls(name: string, compact: boolean)}
	{#if confirmDeleteGroup === name}
		<button
			type="button"
			class="{compact
				? 'h-7 px-2 text-[11px]'
				: 'min-h-11 sm:min-h-9 px-3 text-xs'} inline-flex items-center gap-1 rounded-lg border font-semibold transition hover:bg-white/5"
			style="border-color: var(--c-crimson); background: color-mix(in srgb, var(--c-crimson) 18%, transparent); color: var(--c-crimson)"
			onclick={() => scheduleDelete(name)}
			title="Confirm removal in 5 seconds"
		>
			<Trash2 class="h-3 w-3" />
			Delete?
		</button>
		<button
			type="button"
			class="{compact
				? 'h-7 w-7'
				: 'min-h-11 sm:min-h-9 px-2.5'} inline-flex items-center justify-center rounded-lg border transition hover:bg-white/5"
			style="border-color: var(--c-border); color: var(--c-subtext)"
			aria-label="Cancel delete"
			onclick={() => (confirmDeleteGroup = null)}
		>
			<X class="h-3 w-3" />
		</button>
	{:else if compact && pendingDeletes[name]}
		<button
			type="button"
			class="inline-flex h-7 items-center gap-1 rounded-lg border px-2 text-[11px] font-semibold transition hover:bg-white/10"
			style="border-color: var(--c-ok); color: var(--c-ok)"
			onclick={() => undoDelete(name)}
			title="Undo removal"
		>
			<Undo2 class="h-3 w-3" />
			{pendingDeletes[name]}s
		</button>
	{:else}
		<button
			type="button"
			class="{compact
				? 'h-7 px-2 text-[11px]'
				: 'min-h-11 sm:min-h-9 px-3 text-xs'} inline-flex items-center rounded-lg border transition hover:bg-white/5"
			style="border-color: color-mix(in srgb, var(--c-border) 45%, transparent); color: var(--c-muted)"
			onclick={() => scheduleDelete(name)}
			title="Remove saved group via flare orbit rm"
			aria-label="Remove {name}"
		>
			<Trash2 class="h-3 w-3" />
		</button>
	{/if}
{/snippet}

<div class="mx-auto max-w-6xl space-y-4 sm:space-y-5">
	<!-- Header -->
	<div class="flex flex-wrap items-center justify-between gap-2">
		<div>
			<h1 class="text-lg font-bold tracking-tight sm:text-xl" style="color: var(--c-text)">
				Saved Models &amp; Groups
			</h1>
			<p class="text-xs" style="color: var(--c-muted)">
				Start, stop, or switch saved HyperFlare Orbit groups with busy-traffic protection
			</p>
		</div>

		<div class="flex flex-wrap items-center gap-2">
			<button
				type="button"
				class="inline-flex min-h-9 items-center gap-1.5 rounded-xl px-3.5 text-xs font-semibold transition hover:brightness-110"
				style="background: var(--c-accent); color: var(--c-bg)"
				onclick={() => {
					builderCore = '';
					builderNodes = [];
					builderEngram = false;
					builderKv = '';
					builderOpen = true;
				}}
			>
				<Plus class="h-3.5 w-3.5" />
				Launch / Build
			</button>

			<button
				type="button"
				class="inline-flex min-h-9 items-center gap-1.5 rounded-xl border px-3 text-xs font-medium transition hover:bg-white/5"
				style="border-color: var(--c-border); color: var(--c-subtext)"
				onclick={() => {
					void cluster.refreshGroups();
					void loadGateway();
				}}
			>
				<RefreshCw class="h-3.5 w-3.5" />
				Refresh
			</button>
		</div>
	</div>

	<!-- Unified OpenAI Router, Standalone Idle Unload & Gateway Sync Bar -->
	{#if gateway && (gateway.openai?.enabled || (gateway.openai?.hotswap.idle_unload_minutes_config ?? gateway.openai?.hotswap.idle_unload_minutes ?? 0) > 0 || (gateway.openai?.hotswap.idle_unload_minutes_override ?? null) !== null || gateway.hooks.length > 0)}
		{@const oa = gateway.openai}
		{@const endpointUrl = resolveOpenAiEndpoint(oa)}
		{@const maxReplicas = Math.max(0, ...(oa?.routes.map((r) => r.replicas) ?? [0]))}
		{@const idleUnloadMinutes = oa?.hotswap.idle_unload_minutes ?? 0}
		{@const idleUnloadConfig = oa?.hotswap.idle_unload_minutes_config ?? idleUnloadMinutes}
		{@const idleUnloadOverride = oa?.hotswap.idle_unload_minutes_override ?? null}
		{@const idleUnloadChoices = idleUnloadOptions(idleUnloadMinutes)}
		{@const idleUnloadAction = oa?.hotswap.idle_unload_action ?? 'stop'}
		{@const idleReturnGroup =
			oa?.enabled && oa.hotswap.enabled ? oa.hotswap.idle_return_group : null}
		{@const failedHooks = gateway.hooks.filter(
			(h) => h.enabled && h.last_ok === false && h.last_error
		)}
		{@const visibleFailedHooks = failedHooks.filter(
			(fh) =>
				!isSignatureDismissed(
					dismissedHookSigs[fh.name] ?? null,
					errorSignature(fh.name, fh.last_run_at, fh.last_error)
				)
		)}
		<div
			class="cockpit-card flex flex-col gap-2.5 p-3.5 text-xs sm:flex-row sm:items-center sm:justify-between"
			style="border-color: color-mix(in srgb, var(--c-accent) 40%, var(--c-border))"
		>
			<div class="min-w-0 flex-1 space-y-1.5">
				<div class="flex flex-wrap items-center gap-2">
					{#if oa?.enabled && endpointUrl}
						<span
							class="inline-flex items-center gap-1.5 font-semibold"
							style="color: var(--c-text)"
						>
							<Router class="h-3.5 w-3.5" style="color: var(--c-accent)" />
							Unified OpenAI Router
						</span>
						<button
							type="button"
							class="inline-flex max-w-full items-center gap-1.5 rounded-lg border px-2 py-0.5 font-mono text-[11px] transition hover:bg-white/5"
							style="border-color: var(--c-border); color: var(--c-accent)"
							onclick={() => copyUrl(endpointUrl)}
							title="Copy unified /v1 base URL"
						>
							<span class="truncate">{endpointUrl}</span>
							<Copy class="h-3 w-3 shrink-0" />
						</button>
						<span
							class="cockpit-pill px-2 py-0.5 font-mono text-[11px]"
							style="color: var(--c-subtext)"
						>
							{oa.routes.length} model{oa.routes.length === 1 ? '' : 's'}
						</span>
						{#if oa.active_model_alias}
							<span
								class="rounded-full px-2 py-0.5 font-mono text-[11px] font-semibold"
								style="background: color-mix(in srgb, var(--c-ok) 14%, transparent); color: var(--c-ok)"
								title={`Virtual alias "${oa.active_model_alias}" always routes directly to the currently loaded model without triggering hotswap`}
							>
								alias · {oa.active_model_alias}
							</span>
						{/if}
						{#if maxReplicas > 1}
							<span
								class="rounded-full px-2 py-0.5 font-mono text-[11px] font-semibold"
								style="background: color-mix(in srgb, var(--c-ok) 16%, transparent); color: var(--c-ok)"
							>
								{maxReplicas}× load-balanced
							</span>
						{/if}
						{#if oa.hotswap.enabled}
							{@const effGroups = oa.hotswap.effective_allowed_groups ?? oa.hotswap.allowed_groups}
							{@const allowedCount = effGroups.length}
							{@const persistedCount = oa.hotswap.persisted_models_count ?? 0}
							{@const pillColor = oa.hotswap.active_swap
								? 'var(--c-amber)'
								: allowedCount === 0
									? 'var(--c-muted)'
									: 'var(--c-violet)'}
							{@const tipParts = [
								allowedCount === 0
									? 'Fail-closed: no eligible hotswap groups'
									: `${oa.hotswap.include_saved_groups ? 'Auto-discovered' : 'Allowed'}: ${effGroups.join(', ')}`,
								persistedCount > 0
									? `${persistedCount} cached model ID${persistedCount === 1 ? '' : 's'}`
									: null,
								idleReturnGroup
									? `idle return → ${idleReturnGroup} (${oa.hotswap.idle_return_seconds}s)`
									: null,
								(oa.hotswap.max_loaded_groups ?? 0) > 0
									? `LRU cap: ${oa.hotswap.max_loaded_groups} loaded`
									: null
							].filter(Boolean)}
							<span
								class="rounded-full px-2 py-0.5 font-mono text-[11px] font-semibold"
								style="background: color-mix(in srgb, {pillColor} 16%, transparent); color: {pillColor}"
								title={tipParts.join(' · ')}
							>
								{oa.hotswap.active_swap
									? `swapping → ${oa.hotswap.active_swap.target_group}`
									: allowedCount === 0
										? 'hotswap · no groups allowed'
										: `hotswap · ${allowedCount} group${allowedCount === 1 ? '' : 's'}${oa.hotswap.include_saved_groups ? ' (auto)' : ''}`}
							</span>
						{/if}
						<span class="font-mono text-[11px]" style="color: var(--c-muted)">
							{oa.active_streams} stream{#if (oa.active_video_jobs ?? 0) > 0}
								· {oa.active_video_jobs} vid{/if} · {oa.requests_total} req
						</span>
					{:else if gateway.hooks.length > 0}
						<span
							class="inline-flex items-center gap-1.5 font-semibold"
							style="color: var(--c-text)"
						>
							<Webhook class="h-3.5 w-3.5" style="color: var(--c-accent)" />
							External Gateway Sync Hooks
						</span>
					{:else}
						<span
							class="inline-flex items-center gap-1.5 font-semibold"
							style="color: var(--c-text)"
						>
							<Router class="h-3.5 w-3.5" style="color: var(--c-cyan)" />
							Idle Auto-Unload
						</span>
					{/if}
					{#if oa}
						{@const idleEntries = Object.entries(oa.hotswap.group_idle_seconds ?? {})}
						{@const idleTipParts = [
							idleReturnGroup
								? `Both idle_return_group and idle_unload_minutes are set: ${idleReturnGroup} stays warm while other auxiliary groups auto-unload after ${idleUnloadMinutes}m`
								: idleUnloadMinutes > 0
									? `Auto-unloads idle Flare groups after ${idleUnloadMinutes}m of inactivity`
									: 'Idle auto-unload is off (0m)',
							idleUnloadOverride !== null
								? `Runtime override active (config default: ${idleUnloadLabel(idleUnloadConfig)})`
								: `Using the configured [openai.hotswap].idle_unload_minutes value (${idleUnloadLabel(idleUnloadConfig)})`,
							idleUnloadAction === 'sleep'
								? 'On idle expiry the group is put to sleep instead of stopped (requires --wake-on-request)'
								: 'On idle expiry the group is stopped',
							idleEntries.length > 0
								? `current idle: ${idleEntries.map(([name, s]) => `${name} ${Math.floor(s / 60)}m${s % 60}s`).join(', ')}`
								: null
						].filter(Boolean)}
						<span
							class="inline-flex items-center gap-1 rounded-full border px-2 py-0.5 font-mono text-[11px]"
							style="
								border-color: {idleUnloadOverride !== null ? 'var(--c-amber)' : 'var(--c-border)'};
								color: {idleUnloadOverride !== null ? 'var(--c-amber)' : 'var(--c-cyan)'};
								background: {idleUnloadOverride !== null
								? 'color-mix(in srgb, var(--c-amber) 12%, transparent)'
								: 'color-mix(in srgb, var(--c-cyan) 12%, transparent)'};
							"
							title={idleTipParts.join(' · ')}
						>
							<span>idle unload</span>
							{#key idleUnloadSelectKey}
								<select
									class="cursor-pointer bg-transparent font-mono text-[11px] font-semibold outline-none disabled:cursor-not-allowed"
									style="color: var(--c-text)"
									value={String(idleUnloadMinutes)}
									disabled={idleUnloadSaving}
									aria-label="Idle auto-unload timeout"
									title="Adjust [openai.hotswap].idle_unload_minutes live without restarting Uplink"
									onchange={(e) => {
										const next = Number((e.currentTarget as HTMLSelectElement).value);
										if (Number.isFinite(next) && next !== idleUnloadMinutes) {
											void setIdleUnload(next);
										}
									}}
								>
									{#each idleUnloadChoices as option}
										<option
											value={String(option)}
											style="background: var(--c-surface); color: var(--c-text)"
										>
											{idleUnloadLabel(option)}
										</option>
									{/each}
								</select>
							{/key}
							{#if idleUnloadOverride !== null}
								<span>· override</span>
							{/if}
							{#if idleUnloadAction === 'sleep'}
								<span>· sleep</span>
							{/if}
						</span>
						{#if idleUnloadOverride !== null}
							<button
								type="button"
								disabled={idleUnloadSaving}
								class="rounded-lg border px-2 py-0.5 text-[10px] font-medium transition hover:bg-white/5 disabled:opacity-50"
								style="border-color: var(--c-border); color: var(--c-muted)"
								title="Remove the runtime override and use [openai.hotswap].idle_unload_minutes from uplink.toml"
								onclick={() => setIdleUnload(null)}
							>
								Reset to {idleUnloadLabel(idleUnloadConfig)}
							</button>
						{/if}
					{/if}
				</div>

				{#if gateway.hooks.length > 0}
					<div class="flex flex-wrap items-center gap-1.5">
						{#each gateway.hooks as h, idx (`${idx}:${h.name}`)}
							{@const pillColor = !h.enabled
								? 'var(--c-muted)'
								: h.last_ok === false
									? 'var(--c-crimson)'
									: h.last_ok === true
										? 'var(--c-ok)'
										: 'var(--c-subtext)'}
							{#if h.enabled}
								<button
									type="button"
									disabled={syncingGateways}
									class="inline-flex items-center gap-1 rounded-full border px-2 py-0.5 font-mono text-[11px] transition hover:bg-white/5 disabled:opacity-50"
									style="border-color: var(--c-border); color: {pillColor}"
									title={h.last_error
										? `${h.last_error} (click to retry)`
										: `Click to sync ${h.name}${h.url ? ` (${h.url})` : ''}`}
									onclick={() => syncGateways(h.name)}
								>
									{#if h.last_ok === true}
										<CheckCircle2 class="h-3 w-3" />
									{:else if h.last_ok === false}
										<XCircle class="h-3 w-3" />
									{:else}
										<Webhook class="h-3 w-3" />
									{/if}
									<span>{h.name}</span>
									{#if h.last_latency_ms != null}
										<span style="color: var(--c-muted)">{h.last_latency_ms}ms</span>
									{/if}
								</button>
							{:else}
								<span
									class="inline-flex items-center gap-1 rounded-full border px-2 py-0.5 font-mono text-[11px] opacity-70"
									style="border-color: var(--c-border); color: {pillColor}"
									title={`Disabled (${h.url || h.kind})`}
								>
									<Webhook class="h-3 w-3" />
									<span>{h.name}</span>
									<span style="color: var(--c-muted)">off</span>
								</span>
							{/if}
						{/each}
					</div>
				{/if}

				{#if visibleFailedHooks.length > 0}
					<div class="space-y-1.5">
						{#each visibleFailedHooks as fh, idx (`err:${idx}:${fh.name}`)}
							{@const sig = errorSignature(fh.name, fh.last_run_at, fh.last_error)}
							<AlertBanner
								tone="error"
								autoHideMs={0}
								class="py-1.5"
								ondismiss={() => {
									dismissedHookSigs = { ...dismissedHookSigs, [fh.name]: sig };
								}}
							>
								<p class="truncate font-mono text-[11px]" style="color: var(--c-crimson)">
									<span class="font-semibold">{fh.name}:</span>
									{fh.last_error}
								</p>
							</AlertBanner>
						{/each}
					</div>
				{/if}
			</div>

			{#if gateway.hooks.some((h) => h.enabled)}
				<button
					type="button"
					disabled={syncingGateways}
					class="inline-flex min-h-9 shrink-0 items-center justify-center gap-1.5 rounded-xl border px-3 text-xs font-semibold transition hover:bg-white/5 disabled:opacity-50"
					style="border-color: var(--c-accent); color: var(--c-accent)"
					onclick={() => syncGateways()}
				>
					<RefreshCw class="h-3.5 w-3.5 {syncingGateways ? 'animate-spin' : ''}" />
					{syncingGateways ? 'Syncing…' : 'Sync Gateways'}
				</button>
			{/if}
		</div>
	{/if}

	<!-- Active Operation Banner -->
	{#if cluster.operation && cluster.operation.state === 'running'}
		{@const op = cluster.operation}
		<div
			class="cockpit-card flex flex-wrap items-center justify-between gap-3 p-3.5"
			style="border-color: var(--c-amber); background: color-mix(in srgb, var(--c-amber) 10%, var(--c-surface))"
		>
			<div class="min-w-0 flex-1 space-y-1">
				<div class="flex items-center gap-2 text-xs font-semibold">
					<span class="h-2 w-2 animate-pulse rounded-full" style="background: var(--c-amber)"
					></span>
					<span class="uppercase" style="color: var(--c-amber)">{op.kind}</span>
					{#if op.group}
						<span style="color: var(--c-text)">{op.group}</span>
					{/if}
					<span class="cockpit-pill px-2 py-0.5 text-[11px]" style="color: var(--c-subtext)">
						{op.phase ?? op.state}
					</span>
				</div>
				{#if op.log && op.log.length > 0}
					<p class="truncate font-mono text-[11px]" style="color: var(--c-subtext)">
						{op.log[op.log.length - 1]}
					</p>
				{/if}
			</div>

			<div class="flex items-center gap-2">
				<button
					type="button"
					class="inline-flex min-h-9 items-center gap-1.5 rounded-xl border px-3 text-xs font-medium transition hover:bg-white/10"
					style="border-color: var(--c-border); color: var(--c-text)"
					onclick={() => cluster.openOperationLogs()}
				>
					<Terminal class="h-3.5 w-3.5" />
					View Logs
				</button>
				<button
					type="button"
					class="inline-flex min-h-9 items-center gap-1.5 rounded-xl border px-3 text-xs font-semibold transition hover:bg-white/10"
					style="border-color: var(--c-crimson); color: var(--c-crimson)"
					onclick={() => cluster.cancelOperation()}
				>
					<Square class="h-3.5 w-3.5" />
					Cancel
				</button>
			</div>
		</div>
	{/if}

	<!-- Last Crash Notice -->
	{#if cluster.lastCrash}
		{@const cr = cluster.lastCrash}
		<AlertBanner tone="error" autoHideMs={0} ondismiss={() => void cluster.dismissCrash()}>
			<div class="font-semibold" style="color: var(--c-text)">
				Unexpected exit: {cr.group}
				{#if cr.likely_oom}
					<span
						class="ml-1.5 rounded px-1.5 py-0.5 text-[10px] font-bold uppercase"
						style="background: var(--c-crimson); color: var(--c-bg)"
					>
						LIKELY OOM
					</span>
				{/if}
			</div>
			<p class="mt-0.5" style="color: var(--c-subtext)">{cr.reason}</p>
		</AlertBanner>
	{/if}

	<!-- Filter, Sort & Search Toolbar -->
	{#if cluster.groups.length > 0}
		<div class="flex flex-wrap items-center justify-between gap-2 text-xs">
			<div class="flex flex-wrap items-center gap-1.5">
				{#each [{ id: 'all', label: `All (${cluster.groups.length})` }, { id: 'running', label: `Running (${cluster.groups.filter((g) => g.state === 'running').length})` }, { id: 'stopped', label: `Stopped (${cluster.groups.filter((g) => g.state !== 'running').length})` }, ...(hotswapAllowedSet.size > 0 ? [{ id: 'hotswap', label: `Hotswap (${cluster.groups.filter((g) => hotswapAllowedSet.has(g.name)).length})` }] : [])] as chip (chip.id)}
					<button
						type="button"
						class="rounded-full px-3 py-1 font-medium transition"
						style="
							background: {modelFilter === chip.id ? 'var(--c-surface-alt)' : 'var(--c-surface)'};
							color: {modelFilter === chip.id ? 'var(--c-accent)' : 'var(--c-muted)'};
							border: 1px solid {modelFilter === chip.id
							? 'var(--c-accent)'
							: 'color-mix(in srgb, var(--c-border) 40%, transparent)'};
						"
						onclick={() => (modelFilter = chip.id as typeof modelFilter)}
					>
						{chip.label}
					</button>
				{/each}
			</div>

			<div class="flex w-full flex-wrap items-center gap-2 sm:w-auto">
				<div class="relative flex-1 sm:w-56 sm:flex-none">
					<Search
						class="pointer-events-none absolute top-1/2 left-3 h-3.5 w-3.5 -translate-y-1/2"
						style="color: var(--c-muted)"
					/>
					<input
						bind:value={modelSearch}
						placeholder="Search groups, models, nodes…"
						class="min-h-9 w-full rounded-xl border pr-3 pl-8 text-xs outline-none"
						style="background: var(--c-surface); border-color: var(--c-border); color: var(--c-text)"
					/>
				</div>
				<select
					bind:value={modelSort}
					aria-label="Sort saved groups"
					class="min-h-9 rounded-xl border px-2.5 text-xs outline-none"
					style="background: var(--c-surface); border-color: var(--c-border); color: var(--c-text)"
				>
					<option value="state">Sort: State</option>
					<option value="name">Sort: Name (A–Z)</option>
					<option value="tp">Sort: TP Size</option>
				</select>
			</div>
		</div>
	{/if}

	<!-- Groups List -->
	{#if cluster.groups.length === 0}
		<div class="cockpit-card p-8 text-center text-sm" style="color: var(--c-muted)">
			No saved Orbit groups reported by Uplink yet.
		</div>
	{:else if filteredGroups.length === 0}
		<div class="cockpit-card p-8 text-center text-sm" style="color: var(--c-muted)">
			No saved groups match the current filter.
		</div>
	{:else}
		<div class="grid min-w-0 gap-3">
			{#each pagedGroups as g (g.name)}
				{@const live = liveStats(g.name)}
				{@const isRunning = g.state === 'running'}
				{@const isServing = Boolean(live?.serving ?? g.launch?.serving)}
				{@const isSleeping = Boolean(isRunning && (live?.sleeping ?? g.launch?.sleeping))}
				{@const sleepLevelLabel = live?.sleep_level ?? g.launch?.sleep_level ?? null}
				{@const activeReq = live?.latest?.active ?? g.active ?? 0}
				{@const pendingReq = live?.latest?.pending ?? g.pending ?? 0}
				{@const isBusy = !isSleeping && (activeReq > 0 || pendingReq > 0)}
				{@const willSwitch = !isRunning && hasOverlap(g)}
				{@const opActive = cluster.operation?.state === 'running'}
				{@const deletingIn = pendingDeletes[g.name]}
				{@const allowsSleepLevel1 = sleepAllowsLevel1(g)}
				{@const groupSleepLevel = sleepLevelFor(g)}

				{#if isHidden(g.name) && !isRunning}
					<!-- Compact hidden row (auto-expands while running so it can always be observed/stopped) -->
					<article
						class="cockpit-card flex min-w-0 items-center justify-between gap-2 overflow-hidden px-3 py-2 transition {deletingIn
							? 'opacity-75'
							: ''}"
						style="border-color: {deletingIn
							? 'var(--c-crimson)'
							: 'color-mix(in srgb, var(--c-border) 35%, transparent)'}"
					>
						<div class="flex min-w-0 flex-1 items-center gap-2 overflow-hidden">
							{@render pinButton(g.name)}
							<h2 class="truncate font-mono text-xs font-bold" style="color: var(--c-text)">
								{g.name}
							</h2>
							<span
								class="shrink-0 rounded px-1.5 py-0.5 font-mono text-[10px] font-semibold uppercase"
								style="background: var(--c-bg); color: var(--c-muted)"
							>
								Stopped
							</span>
							{#if g.model}
								<span class="truncate text-xs" style="color: var(--c-subtext)">{g.model}</span>
							{/if}
							<span
								class="cockpit-pill shrink-0 px-1.5 py-0.5 font-mono text-[10px]"
								style="color: var(--c-cyan)"
							>
								TP{g.nodes.length}
							</span>
						</div>
						<div class="flex shrink-0 items-center gap-1">
							{@render deleteControls(g.name, true)}
							<button
								type="button"
								class="inline-flex h-7 w-7 items-center justify-center rounded-lg transition hover:bg-white/10"
								style="color: var(--c-muted)"
								title="Show model card"
								aria-label={`Show ${g.name}`}
								onclick={() => toggleHidden(g.name)}
							>
								<EyeOff class="h-3.5 w-3.5" />
							</button>
						</div>
					</article>
				{:else}
					<article
						class="cockpit-card flex min-w-0 flex-col gap-3 overflow-hidden p-3.5 transition sm:p-4 {deletingIn
							? 'opacity-75'
							: ''}"
						style="border-color: {deletingIn
							? 'var(--c-crimson)'
							: isRunning
								? 'color-mix(in srgb, var(--c-accent) 60%, transparent)'
								: 'color-mix(in srgb, var(--c-border) 45%, transparent)'}"
					>
						<div class="flex min-w-0 flex-col justify-between gap-3 sm:flex-row sm:items-start">
							<!-- Group Identity & Metadata -->
							<div class="min-w-0 flex-1 space-y-1.5">
								<div class="flex flex-wrap items-center gap-2">
									{@render pinButton(g.name)}
									<span
										class="h-2.5 w-2.5 shrink-0 rounded-full"
										style="background: {isSleeping
											? 'var(--c-cyan)'
											: isServing
												? 'var(--c-ok)'
												: isRunning
													? 'var(--c-amber)'
													: 'var(--c-border)'}"
									></span>
									<h2 class="text-base font-bold" style="color: var(--c-text)">{g.name}</h2>

									<StatusBadge
										tone={isSleeping ? 'cyan' : isServing ? 'ok' : isRunning ? 'amber' : 'muted'}
									>
										{isSleeping
											? `Sleeping${sleepLevelLabel != null ? ` L${sleepLevelLabel}` : ''}`
											: isServing
												? 'Serving'
												: isRunning
													? 'Loading'
													: 'Stopped'}
									</StatusBadge>
									{#if !isRunning && gateway?.openai?.enabled && gateway.openai.hotswap.enabled && (gateway.openai.hotswap.effective_allowed_groups ?? gateway.openai.hotswap.allowed_groups).includes(g.name)}
										<StatusBadge
											tone="violet"
											title="Listed as dormant on /v1/models and auto-loaded on demand"
										>
											Hotswap
										</StatusBadge>
									{/if}
									<button
										type="button"
										class="inline-flex h-6 w-6 shrink-0 items-center justify-center rounded-md transition hover:bg-white/10"
										style="color: {isHidden(g.name)
											? 'var(--c-accent)'
											: 'var(--c-muted)'}; opacity: {isHidden(g.name) ? 1 : 0.55}"
										title={isHidden(g.name)
											? 'Show full model card'
											: isRunning
												? 'Hide card once stopped (auto-expands while running)'
												: 'Hide into compact row'}
										aria-label={isHidden(g.name) ? `Show ${g.name}` : `Hide ${g.name}`}
										onclick={() => toggleHidden(g.name)}
									>
										{#if isHidden(g.name)}
											<EyeOff class="h-3.5 w-3.5" />
										{:else}
											<Eye class="h-3.5 w-3.5" />
										{/if}
									</button>

									{#if isRunning && !isSleeping}
										<span
											class="tabular rounded-full px-2 py-0.5 font-mono text-[11px] font-semibold"
											style="
											background: {isBusy ? 'color-mix(in srgb, var(--c-amber) 20%, transparent)' : 'var(--c-bg)'};
											color: {isBusy ? 'var(--c-amber)' : 'var(--c-muted)'};
										"
										>
											{isBusy
												? `ACTIVE · ${activeReq} req${pendingReq > 0 ? ` + ${pendingReq} q` : ''}`
												: 'IDLE'}
										</span>
									{/if}

									{#if isServing && !isSleeping && live?.latest}
										<span
											class="tabular font-mono text-xs font-semibold"
											style="color: var(--c-accent)"
										>
											{fmtTps(live.latest.generation_tps)} tok/s
										</span>
									{/if}
								</div>

								{#if g.model}
									{@const hasVision = isRunning && modelAcceptsImage(g.name)}
									{@const hasVideoIn = isRunning && modelAcceptsVideo(g.name)}
									<div class="flex flex-wrap items-baseline gap-x-2 gap-y-0.5">
										<span class="truncate text-sm font-medium" style="color: var(--c-subtext)">
											{g.model}
										</span>
										{#if hasVision}
											<span
												class="font-mono text-[11px]"
												style="color: var(--c-muted)"
												title="Accepts image inputs (Vision)"
											>
												Vision
											</span>
										{/if}
										{#if hasVideoIn}
											<span
												class="font-mono text-[11px]"
												style="color: var(--c-cyan)"
												title="Accepts video_url inputs in multimodal chat requests"
											>
												Video-In
											</span>
										{/if}
									</div>
								{/if}

								<div class="flex flex-wrap items-center gap-2 pt-0.5 font-mono text-[11px]">
									<span class="cockpit-pill px-2 py-0.5" style="color: var(--c-cyan)">
										TP{g.nodes.length}
									</span>
									{#each g.nodes as n (n)}
										<span
											class="rounded-md px-2 py-0.5"
											style="background: var(--c-bg); color: var(--c-subtext)"
										>
											{n}
										</span>
									{/each}

									{#if g.url}
										<button
											type="button"
											class="inline-flex items-center gap-1 rounded-md px-2 py-0.5 transition hover:bg-white/10"
											style="background: var(--c-bg); color: var(--c-muted)"
											onclick={() => copyUrl(g.url!)}
											title="Copy OpenAI endpoint URL"
										>
											<span>{g.url}</span>
											<Copy class="h-3 w-3" />
										</button>
									{/if}
								</div>

								{#if g.core}
									<div class="break-all font-mono text-[11px]" style="color: var(--c-muted)">
										{g.core}
									</div>
								{/if}
							</div>

							<!-- Controls -->
							<div class="flex flex-wrap items-center gap-2 sm:shrink-0">
								{#if isRunning}
									<button
										type="button"
										class="inline-flex min-h-11 flex-1 items-center justify-center gap-1.5 rounded-xl border px-3.5 text-xs font-medium transition hover:bg-white/5 disabled:opacity-45 sm:min-h-9 sm:flex-none"
										style="border-color: var(--c-border); color: var(--c-text)"
										disabled={!isServing || isSleeping || pingingGroup === g.name}
										onclick={() => pingGroup(g.name)}
									>
										<Radio class="h-3.5 w-3.5" style="color: var(--c-ok)" />
										{pingingGroup === g.name ? 'Pinging…' : 'Ping'}
									</button>

									<button
										type="button"
										class="inline-flex min-h-11 flex-1 items-center justify-center gap-1.5 rounded-xl border px-3.5 text-xs font-medium transition hover:bg-white/5 sm:min-h-9 sm:flex-none"
										style="border-color: var(--c-border); color: var(--c-subtext)"
										onclick={() => cluster.openGroupLogs(g.name)}
									>
										<Terminal class="h-3.5 w-3.5" />
										Logs
									</button>

									{#if isSleeping}
										<button
											type="button"
											class="inline-flex min-h-11 flex-1 items-center justify-center gap-1.5 rounded-xl border px-3.5 text-xs font-medium transition hover:bg-white/5 disabled:opacity-45 sm:min-h-9 sm:flex-none"
											style="border-color: var(--c-cyan); color: var(--c-cyan)"
											disabled={opActive || cluster.actionBusy}
											onclick={() => cluster.wakeGroup(g.name)}
										>
											<Sun class="h-3.5 w-3.5" />
											Wake
										</button>
									{:else if isServing}
										<select
											value={groupSleepLevel}
											aria-label={`Sleep level for ${g.name}`}
											title="Manual sleep level: Auto selects level 2 on GB10 unified-memory nodes; L1 is available only on discrete-memory nodes"
											class="min-h-11 rounded-xl border px-2 text-xs outline-none sm:min-h-9"
											style="background: var(--c-surface); border-color: var(--c-border); color: var(--c-text)"
											onchange={(event) => {
												sleepLevels = {
													...sleepLevels,
													[g.name]: event.currentTarget.value as 'auto' | '1' | '2'
												};
											}}
										>
											<option value="auto">Sleep: Auto</option>
											{#if allowsSleepLevel1}
												<option value="1">Sleep: L1</option>
											{/if}
											<option value="2">Sleep: L2</option>
										</select>
										<button
											type="button"
											class="inline-flex min-h-11 flex-1 items-center justify-center gap-1.5 rounded-xl border px-3.5 text-xs font-medium transition hover:bg-white/5 disabled:opacity-45 sm:min-h-9 sm:flex-none"
											style="border-color: var(--c-cyan); color: var(--c-cyan)"
											disabled={opActive || cluster.actionBusy}
											onclick={() =>
												requestSleep(
													g,
													groupSleepLevel === 'auto' ? 'auto' : groupSleepLevel === '1' ? 1 : 2
												)}
										>
											<Moon class="h-3.5 w-3.5" />
											Sleep
										</button>
									{/if}

									<button
										type="button"
										class="inline-flex min-h-11 flex-1 items-center justify-center gap-1.5 rounded-xl border px-4 text-xs font-semibold transition hover:bg-white/5 disabled:opacity-45 sm:min-h-9 sm:flex-none"
										style="border-color: var(--c-crimson); color: var(--c-crimson)"
										disabled={opActive || cluster.actionBusy}
										onclick={() => cluster.stopGroup(g.name)}
									>
										<Square class="h-3.5 w-3.5" />
										Stop
									</button>
								{:else if deletingIn}
									<div class="flex w-full items-center justify-between gap-2 sm:w-auto">
										<span class="font-mono text-xs font-semibold" style="color: var(--c-crimson)">
											Removing in {deletingIn}s…
										</span>
										<button
											type="button"
											class="inline-flex min-h-10 items-center gap-1.5 rounded-xl border px-3.5 text-xs font-semibold transition hover:bg-white/10"
											style="border-color: var(--c-ok); color: var(--c-ok)"
											onclick={() => undoDelete(g.name)}
										>
											<Undo2 class="h-3.5 w-3.5" />
											Undo
										</button>
									</div>
								{:else}
									<button
										type="button"
										class="inline-flex min-h-11 flex-1 items-center justify-center gap-1.5 rounded-xl px-4 text-xs font-semibold transition hover:brightness-110 disabled:opacity-45 sm:min-h-9 sm:flex-none"
										style="background: var(--c-accent); color: var(--c-bg)"
										disabled={opActive || cluster.actionBusy}
										onclick={() => cluster.startGroup(g.name)}
									>
										{#if willSwitch}
											<ArrowRightLeft class="h-3.5 w-3.5" />
											Switch Here
										{:else}
											<Play class="h-3.5 w-3.5" />
											Start
										{/if}
									</button>

									{@render deleteControls(g.name, false)}
								{/if}
							</div>
						</div>
					</article>
				{/if}
			{/each}
		</div>
		<PaginationBar
			bind:page={modelPage}
			bind:pageSize={modelPageSize}
			total={filteredGroups.length}
			label="groups"
		/>
	{/if}
</div>

<CommandBuilderModal
	bind:open={builderOpen}
	initialCore={builderCore}
	initialNodes={builderNodes}
	initialEngram={builderEngram}
	initialKvCodec={builderKv}
/>
