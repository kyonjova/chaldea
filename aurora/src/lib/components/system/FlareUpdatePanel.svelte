<script lang="ts">
	import { onMount, untrack } from 'svelte';
	import { autoScroll } from '$lib/actions/autoScroll';
	import { apiGet, apiPost } from '$lib/api';
	import { errorSignature, isSignatureDismissed } from '$lib/banners';
	import AlertBanner from '$lib/components/AlertBanner.svelte';
	import StatusBadge from '$lib/components/StatusBadge.svelte';
	import { stableJson } from '$lib/format';
	import { finishedLogsAutoHideRemaining } from '$lib/flareUpdateLogs';
	import {
		buildParityTargetIdentity,
		deriveParityIdentityFromSnapshot,
		didFlareJobTransition,
		diffParityTargetIdentity,
		effectiveSubsetNodes,
		isActiveFlareJob,
		isNodeSelected,
		pruneExcludedNodes,
		selectedNodes,
		shouldAcceptJobSnapshot,
		shouldAcceptSnapshotParity,
		toggleNodeSelection,
		type FlareParityTargetIdentity
	} from '$lib/flareUpdateSelection';
	import { subscribeNodeLogs, type SseHandle } from '$lib/sse';
	import { ChevronDown, Package, Play, Save, ShieldCheck, Square, Trash2, X } from '@lucide/svelte';
	import { cluster } from '$lib/stores/cluster.svelte';
	import FlareParityTable from './FlareParityTable.svelte';
	import { statusColor } from './helpers';
	import type {
		FlareUpdateChannel,
		FlareUpdateClearResponse,
		FlareParityReport,
		FlareUpdateJob,
		FlareUpdateSettings,
		FlareUpdateSnapshot
	} from '$lib/types';

	let { maintActive = false, active = true }: { maintActive?: boolean; active?: boolean } =
		$props();

	let flareUpdateEs: SseHandle | null = null;

	// Fleet HyperFlare Update state
	const UPSTREAM_FLARE_REPO_URL = 'https://github.com/NVIDIA/hyperflare-inference.git';
	let flareUpdateHelperInstalled = $state(true);
	let flareUpdateError = $state<string | null>(null);
	let dismissedJobErrorSig = $state<string | null>(null);
	let flareUpdateDraft = $state<FlareUpdateSettings>({
		enabled: false,
		channel: 'source',
		target_version: null,
		core_dir: '~/hyperflare/repos/hyperflare-inference',
		core_repo_url: UPSTREAM_FLARE_REPO_URL,
		core_branch: 'main',
		build_selene: true,
		install_agent: true,
		update_recipes: true,
		recipes_nodes: 'all',
		recipes_dir: '~/hyperflare/repos/hyperflare-recipes',
		recipes_repo_url: 'https://github.com/local-inference-lab/hyperflare-recipes.git',
		recipes_branch: 'main',
		update_diffusion_recipes: false,
		diffusion_recipes_dir: '~/hyperflare/repos/hyperflare-diffusion-recipes',
		diffusion_recipes_repo_url:
			'https://github.com/local-inference-lab/hyperflare-diffusion-recipes.git',
		diffusion_recipes_branch: 'main',
		build_timeout_seconds: 1800
	});
	let flareUpdateSaved = $state<FlareUpdateSettings | null>(null);
	let flareUpdateActiveSettings = $derived(flareUpdateSaved ?? flareUpdateDraft);
	let flareUpdateDirty = $derived(
		flareUpdateSaved !== null && stableJson(flareUpdateDraft) !== stableJson(flareUpdateSaved)
	);
	let flareUpdateJob = $state<FlareUpdateJob | null>(null);
	let flareParity = $state<FlareParityReport | null>(null);
	let flareParityIdentity = $state<FlareParityTargetIdentity | null>(null);
	let loadSeq = 0;
	let sseJobEpoch = 0;
	let lastSseJobId: number | null = null;
	let parityEpoch = 0;
	let flareUpdateShowSettings = $state(false);
	let flareUpdateSaving = $state(false);
	let flareUpdateBusy = $state(false);
	let flareUpdateClearing = $state(false);
	let flareUpdateVerifying = $state(false);
	let flareLogsAutoHidden = $state(false);
	let flareLogsChoice = $state<{ key: string; expanded: boolean } | null>(null);
	let trackedLogsKey = '';
	let flareChannelOverride = $state<FlareUpdateChannel | null>(null);
	let flareTargetVersionOverride = $state('');
	let flareExcludedNodes = $state<string[]>([]);
	type OverrideKey = 'core' | 'recipes' | 'diffusion';
	let repoOverrides = $state<Record<OverrideKey, { repo: string; branch: string }>>({
		core: { repo: '', branch: '' },
		recipes: { repo: '', branch: '' },
		diffusion: { repo: '', branch: '' }
	});
	let flareCleanDirty = $state(false);
	let flareForce = $state(false);
	let flareActiveNodeTab = $state('');

	let effectiveChannel = $derived<FlareUpdateChannel>(
		flareChannelOverride ?? flareUpdateActiveSettings.channel ?? 'source'
	);
	let isReleaseChannel = $derived(effectiveChannel === 'release');
	let effectiveTargetVersion = $derived(
		flareTargetVersionOverride.trim() || (flareUpdateActiveSettings.target_version ?? '').trim()
	);
	let allClusterNodeNames = $derived(cluster.sortedNodes.map(([n]) => n));
	let activeExcludedNodes = $derived(pruneExcludedNodes(flareExcludedNodes, allClusterNodeNames));
	let selectedClusterNodes = $derived(selectedNodes(activeExcludedNodes, allClusterNodeNames));
	let effectiveNodeSubset = $derived(
		effectiveSubsetNodes(activeExcludedNodes, allClusterNodeNames, isReleaseChannel)
	);
	let targetNodeOptions = $derived(
		allClusterNodeNames.map((name) => {
			const checked = isReleaseChannel || isNodeSelected(activeExcludedNodes, name);
			const isLastSelected = !isReleaseChannel && checked && selectedClusterNodes.length <= 1;
			return { name, checked, isLastSelected };
		})
	);

	function selectChannel(ch: FlareUpdateChannel) {
		const savedCh = flareUpdateActiveSettings.channel ?? 'source';
		flareChannelOverride = ch === savedCh ? null : ch;
	}

	function toggleSubsetNode(nodeName: string) {
		if (isReleaseChannel) return;
		flareExcludedNodes = toggleNodeSelection(flareExcludedNodes, allClusterNodeNames, nodeName);
	}

	function normalizeSettings(cfg: FlareUpdateSettings): FlareUpdateSettings {
		return {
			...cfg,
			channel: cfg.channel ?? 'source',
			target_version: cfg.target_version ?? null
		};
	}

	let repoOverrideTargets = $derived.by(() => {
		const s = flareUpdateActiveSettings;
		const rem = flareParity?.remote;
		const specs: Array<{
			key: OverrideKey;
			label: string;
			enabled: boolean;
			repoField: string;
			branchField: string;
			defaultRepo: string;
			defaultBranch: string;
			remoteChecked: boolean;
			remoteRepo: string;
			remoteBranch: string;
		}> = [
			{
				key: 'core',
				label: 'core',
				enabled: true,
				repoField: 'core_repo_url',
				branchField: 'core_branch',
				defaultRepo: s.core_repo_url,
				defaultBranch: s.core_branch,
				remoteChecked: Boolean(rem),
				remoteRepo: rem?.core_repo_url ?? '',
				remoteBranch: rem?.core_branch ?? ''
			},
			{
				key: 'recipes',
				label: 'recipes',
				enabled: s.update_recipes,
				repoField: 'recipes_repo_url',
				branchField: 'recipes_branch',
				defaultRepo: s.recipes_repo_url,
				defaultBranch: s.recipes_branch,
				remoteChecked: Boolean(rem?.recipes_checked),
				remoteRepo: rem?.recipes_repo_url ?? '',
				remoteBranch: rem?.recipes_branch ?? ''
			},
			{
				key: 'diffusion',
				label: 'diffusion',
				enabled: s.update_diffusion_recipes,
				repoField: 'diffusion_recipes_repo_url',
				branchField: 'diffusion_recipes_branch',
				defaultRepo: s.diffusion_recipes_repo_url,
				defaultBranch: s.diffusion_recipes_branch,
				remoteChecked: Boolean(rem?.diffusion_recipes_checked),
				remoteRepo: rem?.diffusion_recipes_repo_url ?? '',
				remoteBranch: rem?.diffusion_recipes_branch ?? ''
			}
		];
		return specs.map((spec) => {
			const overrideRepo = spec.enabled ? repoOverrides[spec.key].repo.trim() : '';
			const overrideBranch = spec.enabled ? repoOverrides[spec.key].branch.trim() : '';
			return {
				...spec,
				overrideRepo,
				overrideBranch,
				effectiveRepo: overrideRepo || spec.defaultRepo.trim(),
				effectiveBranch: overrideBranch || spec.defaultBranch.trim()
			};
		});
	});

	let hasFlareOneRunOverride = $derived(
		repoOverrideTargets.some(
			(t) => t.enabled && (t.overrideRepo.length > 0 || t.overrideBranch.length > 0)
		)
	);

	let currentParityTargetIdentity = $derived.by(() => {
		const coreTarget = repoOverrideTargets.find((t) => t.key === 'core');
		const recipesTarget = repoOverrideTargets.find((t) => t.key === 'recipes');
		const diffusionTarget = repoOverrideTargets.find((t) => t.key === 'diffusion');
		return buildParityTargetIdentity({
			channel: effectiveChannel,
			targetVersion: effectiveTargetVersion,
			coreRepoUrl: coreTarget?.effectiveRepo ?? flareUpdateActiveSettings.core_repo_url,
			coreBranch: coreTarget?.effectiveBranch ?? flareUpdateActiveSettings.core_branch,
			recipesEnabled: flareUpdateActiveSettings.update_recipes,
			recipesRepoUrl: recipesTarget?.effectiveRepo ?? flareUpdateActiveSettings.recipes_repo_url,
			recipesBranch: recipesTarget?.effectiveBranch ?? flareUpdateActiveSettings.recipes_branch,
			diffusionEnabled: flareUpdateActiveSettings.update_diffusion_recipes,
			diffusionRepoUrl:
				diffusionTarget?.effectiveRepo ?? flareUpdateActiveSettings.diffusion_recipes_repo_url,
			diffusionBranch:
				diffusionTarget?.effectiveBranch ?? flareUpdateActiveSettings.diffusion_recipes_branch,
			nodes: effectiveNodeSubset,
			allNodes: allClusterNodeNames
		});
	});

	let parityStaleReasons = $derived(
		flareParity && flareParityIdentity
			? diffParityTargetIdentity(
					flareParityIdentity,
					currentParityTargetIdentity,
					allClusterNodeNames
				)
			: []
	);
	let isParityStale = $derived(parityStaleReasons.length > 0);
	let parityStaleSummary = $derived(parityStaleReasons.join(' · '));
	let verifiedReleaseTargetVersion = $derived(
		flareParity?.channel === 'release' && flareParityIdentity?.channel === 'release'
			? flareParityIdentity.targetVersion || null
			: null
	);

	function applyUpstreamMainOneRun() {
		repoOverrides.core.repo = UPSTREAM_FLARE_REPO_URL;
		repoOverrides.core.branch = 'main';
	}

	function clearFlareOneRunOverrides() {
		for (const k of ['core', 'recipes', 'diffusion'] as const) {
			repoOverrides[k].repo = '';
			repoOverrides[k].branch = '';
		}
	}

	function applyUpstreamMainDefault() {
		flareUpdateDraft = {
			...flareUpdateDraft,
			core_repo_url: UPSTREAM_FLARE_REPO_URL,
			core_branch: 'main'
		};
	}

	let flareUpdateActive = $derived(isActiveFlareJob(flareUpdateJob));
	let currentLogsKey = $derived(
		flareUpdateJob ? `${flareUpdateJob.id}:${flareUpdateJob.state}` : ''
	);
	let jobErrorSig = $derived(
		flareUpdateJob?.error ? errorSignature(flareUpdateJob.id, flareUpdateJob.error) : null
	);
	let flareLogsExpanded = $derived(
		flareUpdateActive ||
			(flareLogsChoice && flareLogsChoice.key === currentLogsKey
				? flareLogsChoice.expanded
				: !flareLogsAutoHidden)
	);
	let flareUpdateCtrlName = $derived.by(() => {
		if (!flareUpdateJob) return null;
		return (
			flareUpdateJob.order.find((n) => flareUpdateJob!.nodes[n]?.role === 'controller') ?? null
		);
	});
	let activeNodeTab = $derived.by(() => {
		if (!flareUpdateJob) return '';
		if (flareActiveNodeTab && flareUpdateJob.nodes[flareActiveNodeTab]) {
			return flareActiveNodeTab;
		}
		return flareUpdateJob.order[0] ?? '';
	});

	function invalidateParity() {
		parityEpoch += 1;
		flareParity = null;
		flareParityIdentity = null;
	}

	async function loadFlareUpdate(syncDraft = true, options: { allowJobUpdate?: boolean } = {}) {
		const seq = ++loadSeq;
		const startSseEpoch = sseJobEpoch;
		const startParityEpoch = parityEpoch;
		const res = await apiGet<FlareUpdateSnapshot>('/api/flare-update', {
			fallbackError: 'Loading Flare update state failed'
		});
		if (seq !== loadSeq) return;
		if (!res.ok) {
			flareUpdateError = res.error;
			return;
		}
		flareUpdateError = null;
		const data = res.data;
		flareUpdateHelperInstalled = Boolean(data.helper_installed);
		let activeSettings = flareUpdateActiveSettings;
		if (data.config) {
			const normalized = normalizeSettings(data.config);
			flareUpdateSaved = { ...normalized };
			activeSettings = normalized;
			if (syncDraft) {
				flareUpdateDraft = { ...normalized };
			}
		}
		const prevJob = flareUpdateJob;
		const prevParity = flareParity;
		const incomingJob = data.job ?? null;
		let transitionedJob = false;
		if (
			shouldAcceptJobSnapshot(flareUpdateJob, incomingJob, {
				startSseEpoch,
				currentSseEpoch: sseJobEpoch,
				lastSseJobId,
				allowJobUpdate: options.allowJobUpdate
			})
		) {
			transitionedJob = didFlareJobTransition(prevJob, incomingJob);
			flareUpdateJob = incomingJob;
		}
		const parityUntouched = startParityEpoch === parityEpoch;
		if (transitionedJob) {
			invalidateParity();
		}
		const incomingParity = data.parity ?? null;
		if (
			incomingParity &&
			shouldAcceptSnapshotParity(prevParity, incomingParity, flareUpdateJob, parityUntouched)
		) {
			flareParity = incomingParity;
			flareParityIdentity = deriveParityIdentityFromSnapshot(
				incomingParity,
				activeSettings,
				flareUpdateJob ?? incomingJob,
				allClusterNodeNames
			);
		}
	}

	function connectFlareUpdateStream() {
		flareUpdateEs?.close();
		flareUpdateEs = subscribeNodeLogs(
			'/api/flare-update/stream',
			() => flareUpdateJob,
			(next) => {
				const transitioned = didFlareJobTransition(flareUpdateJob, next);
				sseJobEpoch += 1;
				lastSseJobId = next.id;
				flareUpdateJob = next;
				if (transitioned) {
					invalidateParity();
				}
			},
			(job) => {
				if (job.state === 'succeeded' || job.state === 'failed') {
					void loadFlareUpdate(false, { allowJobUpdate: false });
				}
			},
			{
				beforeReconnect: () => cluster.ensureSessionAlive(),
				onOpen: (isReconnect) => {
					if (isReconnect) void loadFlareUpdate(false, { allowJobUpdate: true });
				},
				onCleared: () => {
					sseJobEpoch += 1;
					lastSseJobId = null;
					flareUpdateJob = null;
					flareLogsChoice = null;
					flareLogsAutoHidden = false;
				}
			}
		);
	}

	function toggleFlareLogs() {
		flareLogsChoice = { key: currentLogsKey, expanded: !flareLogsExpanded };
	}

	async function clearFleetFlareUpdate() {
		if (flareUpdateClearing) return;
		if (
			flareUpdateJob?.state === 'failed' &&
			!window.confirm(
				`Clear failed Flare update job #${flareUpdateJob.id} and discard its per-node logs?`
			)
		) {
			return;
		}
		flareUpdateClearing = true;
		try {
			const res = await apiPost<FlareUpdateClearResponse>('/api/flare-update/clear', undefined, {
				fallbackError: 'Clear failed'
			});
			if (!res.ok) {
				cluster.pushToast('err', res.error);
				return;
			}
			sseJobEpoch += 1;
			lastSseJobId = null;
			flareUpdateJob = null;
			flareLogsChoice = null;
			flareLogsAutoHidden = false;
			cluster.pushToast('ok', 'Cleared finished HyperFlare update logs');
		} finally {
			flareUpdateClearing = false;
		}
	}

	function buildOverridePayload(base: Record<string, unknown>): Record<string, unknown> {
		const payload: Record<string, unknown> = { ...base };
		for (const t of repoOverrideTargets) {
			if (!t.enabled) continue;
			if (t.overrideRepo) payload[t.repoField] = t.overrideRepo;
			if (t.overrideBranch) payload[t.branchField] = t.overrideBranch;
		}
		return payload;
	}

	async function saveFlareUpdateConfig() {
		flareUpdateSaving = true;
		try {
			const payload: FlareUpdateSettings = {
				...flareUpdateDraft,
				channel: flareUpdateDraft.channel ?? 'source',
				target_version: (flareUpdateDraft.target_version ?? '').trim() || null
			};
			const res = await apiPost<{ config?: FlareUpdateSettings }>(
				'/api/flare-update/config',
				payload,
				{ fallbackError: 'Save failed' }
			);
			if (!res.ok) {
				cluster.pushToast('err', res.error);
				return;
			}
			if (res.data.config) {
				const normalized = normalizeSettings(res.data.config);
				flareUpdateSaved = { ...normalized };
				flareUpdateDraft = { ...normalized };
				flareChannelOverride = null;
				flareTargetVersionOverride = '';
			}
			flareUpdateShowSettings = false;
			cluster.pushToast(
				'ok',
				flareUpdateDraft.enabled
					? flareUpdateDraft.channel === 'release'
						? `Saved HyperFlare update defaults (release${flareUpdateDraft.target_version ? ` ${flareUpdateDraft.target_version}` : ''})`
						: `Saved HyperFlare update defaults (${flareUpdateDraft.core_branch})`
					: 'Saved settings (Fleet HyperFlare updates disabled)'
			);
		} finally {
			flareUpdateSaving = false;
		}
	}

	async function runFleetFlareVerify() {
		if (flareUpdateVerifying || flareUpdateActive || flareUpdateBusy || flareUpdateDirty) return;
		flareUpdateVerifying = true;
		const epoch = ++parityEpoch;
		const verifyingRelease = isReleaseChannel;
		// Release-channel verify validates against saved settings.target_version, never a one-run override.
		const verifiedIdentity = verifyingRelease
			? buildParityTargetIdentity({
					channel: 'release',
					targetVersion: flareUpdateActiveSettings.target_version ?? ''
				})
			: currentParityTargetIdentity;
		try {
			const verifyBody: Record<string, unknown> = verifyingRelease
				? { channel: 'release' }
				: buildOverridePayload({
						channel: 'source',
						check_remote: true,
						...(effectiveNodeSubset.length > 0 ? { nodes: effectiveNodeSubset } : {})
					});
			const res = await apiPost<{ parity?: FlareParityReport }>(
				'/api/flare-update/verify',
				verifyBody,
				{ fallbackError: 'Parity check failed' }
			);
			if (epoch !== parityEpoch || flareUpdateActive || flareUpdateBusy) {
				return;
			}
			if (!res.ok) {
				cluster.pushToast('err', res.error);
				return;
			}
			const parity = res.data.parity;
			if (parity) {
				flareParity = parity;
				flareParityIdentity = verifiedIdentity;
			}
			const remoteUpdate = parity?.remote?.core_update_available === true;
			cluster.pushToast(
				parity?.parity_ok ? (remoteUpdate ? 'warn' : 'ok') : 'err',
				parity?.parity_ok
					? parity.channel === 'release'
						? 'Fleet parity verified — all Sparks report matching HyperFlare versions'
						: remoteUpdate
							? `Fleet in parity — newer commit (${parity?.remote?.remote_core_sha}) available on ${parity?.remote?.core_branch}`
							: 'Fleet parity verified — all Sparks match & up to date'
					: `Parity mismatch: ${parity?.mismatches[0] ?? 'check table'}`
			);
		} finally {
			flareUpdateVerifying = false;
		}
	}

	async function startFleetFlareUpdate() {
		if (
			flareUpdateBusy ||
			flareUpdateVerifying ||
			maintActive ||
			!flareUpdateActiveSettings.enabled ||
			flareUpdateDirty
		) {
			return;
		}
		flareUpdateBusy = true;
		invalidateParity();
		try {
			const startBody: Record<string, unknown> = isReleaseChannel
				? {
						channel: 'release',
						...(effectiveTargetVersion ? { target_version: effectiveTargetVersion } : {}),
						force: flareForce
					}
				: buildOverridePayload({
						channel: 'source',
						clean_dirty: flareCleanDirty,
						force: flareForce,
						...(effectiveNodeSubset.length > 0 ? { nodes: effectiveNodeSubset } : {})
					});
			const res = await apiPost<{ job?: FlareUpdateJob }>('/api/flare-update/start', startBody, {
				fallbackError: 'Fleet Flare update refused'
			});
			if (!res.ok) {
				cluster.pushToast('err', res.error);
				return;
			}
			if (res.data.job) {
				sseJobEpoch += 1;
				lastSseJobId = res.data.job.id;
				flareUpdateJob = res.data.job;
			}
			cluster.pushToast(
				'ok',
				isReleaseChannel
					? `Started HyperFlare release update${effectiveTargetVersion ? ` (${effectiveTargetVersion})` : ''}`
					: 'Started two-stage Fleet HyperFlare update'
			);
		} finally {
			flareUpdateBusy = false;
		}
	}

	async function cancelFleetFlareUpdate() {
		const res = await apiPost('/api/flare-update/cancel', undefined, {
			fallbackError: 'Cancel failed'
		});
		if (!res.ok) {
			cluster.pushToast('err', res.error);
			return;
		}
		cluster.pushToast('warn', 'Fleet HyperFlare update cancellation requested');
	}

	onMount(() => {
		void loadFlareUpdate(true);
	});

	$effect(() => {
		if (!active) return;
		untrack(() => connectFlareUpdateStream());
		return () => {
			flareUpdateEs?.close();
			flareUpdateEs = null;
		};
	});

	$effect(() => {
		const key = currentLogsKey;
		if (key === trackedLogsKey) return;
		trackedLogsKey = key;
		flareLogsChoice = null;
		flareLogsAutoHidden = false;
	});

	// Hide finished update logs five minutes after completion unless the operator reopens them.
	$effect(() => {
		const job = flareUpdateJob;
		if (!job || flareUpdateActive) {
			flareLogsAutoHidden = false;
			return;
		}
		const remaining = finishedLogsAutoHideRemaining(job.finished_at);
		if (remaining === null) {
			flareLogsAutoHidden = false;
			return;
		}
		if (remaining <= 0) {
			flareLogsAutoHidden = true;
			return;
		}
		flareLogsAutoHidden = false;
		const timer = setTimeout(() => {
			flareLogsAutoHidden = true;
		}, remaining);
		return () => clearTimeout(timer);
	});
</script>

<!-- Fleet HyperFlare Update (flare + selene + hyperflare-recipes + Parity Verification) -->
<section class="cockpit-card space-y-3.5 p-4">
	<div class="flex flex-col justify-between gap-3 sm:flex-row sm:items-start">
		<div class="space-y-1">
			<div class="flex flex-wrap items-center gap-2">
				<Package class="h-4 w-4" style="color: var(--c-cyan)" />
				<span class="text-xs font-bold tracking-wider uppercase" style="color: var(--c-accent)">
					Fleet HyperFlare Update (flare · selene · recipes)
				</span>
				{#if flareUpdateJob}
					<StatusBadge
						tone={flareUpdateJob.state === 'succeeded'
							? 'ok'
							: flareUpdateJob.state === 'failed'
								? 'crimson'
								: 'cyan'}
						size="xs"
						mono
					>
						{flareUpdateJob.state.replaceAll('_', ' ')}
					</StatusBadge>
					{#if flareParity}
						{#if isParityStale}
							<span class="font-mono text-[11px] font-semibold" style="color: var(--c-amber)">
								· Parity: STALE
							</span>
						{:else}
							<span
								class="font-mono text-[11px] font-semibold"
								style="color: {flareParity.parity_ok ? 'var(--c-ok)' : 'var(--c-amber)'}"
							>
								· {flareParity.parity_ok ? 'Parity: MATCH' : 'Parity: DRIFT'}
							</span>
						{/if}
					{/if}
				{:else if flareParity}
					{#if isParityStale}
						<StatusBadge tone="amber" size="xs" mono>Fleet Parity: STALE</StatusBadge>
					{:else}
						<StatusBadge tone={flareParity.parity_ok ? 'ok' : 'amber'} size="xs" mono>
							{flareParity.parity_ok ? 'Fleet Parity: MATCH' : 'Fleet Parity: DRIFT'}
						</StatusBadge>
					{/if}
				{/if}
			</div>
			<p class="text-xs" style="color: var(--c-muted)">
				{#if isReleaseChannel}
					Upgrades <code class="font-mono">flare</code> and
					<code class="font-mono">flare-agent</code>
					across the cluster atomically via <code class="font-mono">flare orbit update</code> over
					Orbit wire (requires HyperFlare v0.8.0+ agents with
					<code class="font-mono">self_update</code>).
				{:else}
					Pins one commit SHA across all Sparks, compiles <code class="font-mono">flare</code>
					{#if flareUpdateActiveSettings.build_selene}(includes <code class="font-mono">
							flare selene
						</code> on v0.8.0+){/if}
					{#if flareUpdateActiveSettings.update_recipes}+ <code class="font-mono">
							hyperflare-recipes
						</code>
						({flareUpdateActiveSettings.recipes_nodes}){/if}
					{#if flareUpdateActiveSettings.update_diffusion_recipes}+ <code class="font-mono">
							hyperflare-diffusion-recipes
						</code>
						({flareUpdateActiveSettings.recipes_nodes}){/if}
					in parallel, and installs <code class="font-mono">flare-agent</code> only if every Spark compiles
					cleanly.
				{/if}
			</p>
			<!-- Flat hairline channel segmented toggle -->
			<div
				class="flex flex-wrap items-center gap-x-4 gap-y-1.5 pt-1 text-xs"
				role="tablist"
				aria-label="HyperFlare update channel"
			>
				<div
					class="inline-flex items-center gap-3 border-b"
					style="border-color: color-mix(in srgb, var(--c-border) 35%, transparent)"
				>
					<button
						type="button"
						role="tab"
						aria-selected={!isReleaseChannel}
						class="-mb-px border-b-2 pb-1 text-xs transition"
						style="
							border-color: {!isReleaseChannel ? 'var(--c-cyan)' : 'transparent'};
							color: {!isReleaseChannel ? 'var(--c-text)' : 'var(--c-muted)'};
							font-weight: {!isReleaseChannel ? 600 : 400};
						"
						onclick={() => selectChannel('source')}
					>
						Source Build
					</button>
					<button
						type="button"
						role="tab"
						aria-selected={isReleaseChannel}
						class="-mb-px border-b-2 pb-1 text-xs transition"
						style="
							border-color: {isReleaseChannel ? 'var(--c-cyan)' : 'transparent'};
							color: {isReleaseChannel ? 'var(--c-text)' : 'var(--c-muted)'};
							font-weight: {isReleaseChannel ? 600 : 400};
						"
						onclick={() => selectChannel('release')}
					>
						Release Binary
					</button>
				</div>
				{#if isReleaseChannel}
					<span class="font-mono text-[11px]" style="color: var(--c-subtext)">
						Target: <strong>{effectiveTargetVersion || 'latest release'}</strong>
					</span>
				{:else}
					<div
						class="flex flex-wrap items-center gap-x-3 gap-y-1 font-mono text-[11px]"
						style="color: var(--c-subtext)"
					>
						<span>
							Core: {flareUpdateActiveSettings.core_repo_url.replace(
								/^https:\/\/github\.com\//,
								''
							)}
							@ <strong>{flareUpdateActiveSettings.core_branch}</strong>
						</span>
						{#if flareUpdateActiveSettings.update_recipes}
							<span>
								· Recipes: {flareUpdateActiveSettings.recipes_repo_url.replace(
									/^https:\/\/github\.com\//,
									''
								)} @ <strong>{flareUpdateActiveSettings.recipes_branch}</strong>
							</span>
						{/if}
						{#if flareUpdateActiveSettings.update_diffusion_recipes}
							<span>
								· Diffusion: {flareUpdateActiveSettings.diffusion_recipes_repo_url.replace(
									/^https:\/\/github\.com\//,
									''
								)} @ <strong>{flareUpdateActiveSettings.diffusion_recipes_branch}</strong>
							</span>
						{/if}
					</div>
				{/if}
			</div>
			{#if isReleaseChannel}
				<p class="text-[11px]" style="color: var(--c-muted)">
					Release Binary updates <code class="font-mono">flare</code> and
					<code class="font-mono">flare-agent</code> without requiring
					<code class="font-mono">chaldea-flare-update</code>;
					<code class="font-mono">selene</code> and
					<code class="font-mono">hyperflare-recipes</code> /
					<code class="font-mono">heliopause</code>
					stay on the <strong>Source Build</strong> channel.
				</p>
			{/if}
			{#if flareUpdateDirty}
				<div class="flex flex-wrap items-center gap-2 text-[11px]" style="color: var(--c-amber)">
					<span>
						Unsaved Fork &amp; Branch Settings changes — click <strong>Save Defaults</strong> before checking
						parity or starting an update.
					</span>
					<button
						type="button"
						class="font-mono text-[11px] underline transition hover:opacity-80"
						style="color: var(--c-subtext)"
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
					Fleet HyperFlare updates are currently disabled (<code class="font-mono">
						[flare_update].enabled = false
					</code>) — open <strong>Fork &amp; Branch Settings</strong> to enable.
				</p>
			{/if}
			{#if !flareUpdateHelperInstalled && !isReleaseChannel}
				<p class="text-[11px]" style="color: var(--c-amber)">
					Helper <code class="font-mono">~/.local/bin/chaldea-flare-update</code> not detected yet —
					run <code class="font-mono">chaldea doctor --fix</code> on the controller to sync it to all
					Sparks (no sudo needed).
				</p>
			{/if}
		</div>

		<div class="flex flex-wrap items-center gap-3 text-xs sm:shrink-0">
			<button
				type="button"
				class="min-h-8 font-medium transition hover:underline"
				style="color: var(--c-subtext)"
				onclick={() => (flareUpdateShowSettings = !flareUpdateShowSettings)}
			>
				{flareUpdateShowSettings ? 'Hide Fork Settings' : 'Fork & Branch Settings'}
			</button>
			<button
				type="button"
				class="inline-flex min-h-8 items-center gap-1.5 font-semibold transition hover:underline disabled:opacity-45"
				style="color: var(--c-cyan)"
				disabled={flareUpdateVerifying || flareUpdateActive || flareUpdateBusy || flareUpdateDirty}
				onclick={runFleetFlareVerify}
			>
				<ShieldCheck class="h-3.5 w-3.5" />
				{flareUpdateVerifying ? 'Checking…' : 'Check Parity'}
			</button>
			{#if flareUpdateActive}
				<button
					type="button"
					class="inline-flex min-h-8 items-center gap-1.5 font-semibold transition hover:underline"
					style="color: var(--c-crimson)"
					onclick={cancelFleetFlareUpdate}
				>
					<Square class="h-3.5 w-3.5" /> Cancel
				</button>
			{:else}
				<button
					type="button"
					class="inline-flex min-h-9 items-center gap-1.5 rounded-lg border px-3 font-semibold transition hover:bg-[color-mix(in_srgb,var(--c-text)_8%,transparent)] disabled:opacity-45"
					style="border-color: var(--c-cyan); color: var(--c-cyan)"
					disabled={flareUpdateBusy ||
						flareUpdateVerifying ||
						maintActive ||
						!flareUpdateActiveSettings.enabled ||
						flareUpdateDirty}
					onclick={startFleetFlareUpdate}
				>
					<Play class="h-3.5 w-3.5" />
					Update Fleet Flare
				</button>
			{/if}
		</div>
	</div>

	<!-- Quick per-run options bar -->
	<div
		class="space-y-2 border-t pt-3 text-xs"
		style="border-color: color-mix(in srgb, var(--c-border) 35%, transparent); color: var(--c-muted)"
	>
		{#if isReleaseChannel}
			<div class="flex flex-wrap items-center gap-3">
				<label class="flex items-center gap-1.5">
					<span class="shrink-0">Target version:</span>
					<input
						type="text"
						placeholder={flareUpdateActiveSettings.target_version || 'e.g. v0.8.0 (optional)'}
						bind:value={flareTargetVersionOverride}
						class="w-44 rounded-md border px-2 py-1 font-mono text-xs"
						style="background: var(--c-bg); border-color: var(--c-border); color: var(--c-text)"
					/>
				</label>
				{#if flareTargetVersionOverride.trim()}
					<button
						type="button"
						class="text-[11px] transition hover:underline"
						style="color: var(--c-subtext)"
						onclick={() => (flareTargetVersionOverride = '')}
					>
						Use default
					</button>
				{/if}
				<label class="flex cursor-pointer items-center gap-1.5 select-none">
					<input type="checkbox" bind:checked={flareForce} class="accent-[var(--c-accent)]" />
					<span>Force while serving</span>
				</label>
			</div>
		{:else}
			<div class="flex flex-wrap items-center gap-2.5">
				<label class="flex w-full min-w-0 items-center gap-1.5 sm:w-auto sm:flex-none">
					<span class="shrink-0">One-run core:</span>
					<input
						type="text"
						placeholder={flareUpdateActiveSettings.core_repo_url}
						bind:value={repoOverrides.core.repo}
						class="min-w-0 flex-1 rounded-md border px-2 py-1 font-mono text-xs sm:w-72 sm:flex-none"
						style="background: var(--c-bg); border-color: var(--c-border); color: var(--c-text)"
					/>
				</label>
				<label class="flex items-center gap-1.5">
					<span>Branch:</span>
					<input
						type="text"
						placeholder={flareUpdateActiveSettings.core_branch}
						bind:value={repoOverrides.core.branch}
						class="w-28 rounded-md border px-2 py-1 font-mono text-xs"
						style="background: var(--c-bg); border-color: var(--c-border); color: var(--c-text)"
					/>
				</label>
				<button
					type="button"
					class="font-mono text-[11px] font-medium transition hover:underline"
					style="color: var(--c-cyan)"
					title="Fill one-run override with upstream NVIDIA/hyperflare-inference @ main"
					onclick={applyUpstreamMainOneRun}
				>
					Preset: Upstream NVIDIA (main)
				</button>
				{#if hasFlareOneRunOverride}
					<button
						type="button"
						class="text-[11px] transition hover:underline"
						style="color: var(--c-subtext)"
						onclick={clearFlareOneRunOverrides}
					>
						Clear override
					</button>
				{/if}
			</div>
			<div class="flex flex-wrap items-center gap-2.5">
				<label
					class="flex w-full min-w-0 items-center gap-1.5 sm:w-auto sm:flex-none"
					title={flareUpdateActiveSettings.update_recipes
						? 'Override hyperflare-recipes repository for this run only'
						: 'Enable "Update hyperflare-recipes" in Fork & Branch Settings to override recipes'}
				>
					<span class="shrink-0">One-run recipes:</span>
					<input
						type="text"
						placeholder={flareUpdateActiveSettings.recipes_repo_url}
						bind:value={repoOverrides.recipes.repo}
						disabled={!flareUpdateActiveSettings.update_recipes}
						class="min-w-0 flex-1 rounded-md border px-2 py-1 font-mono text-xs disabled:opacity-45 sm:w-72 sm:flex-none"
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
						bind:value={repoOverrides.recipes.branch}
						disabled={!flareUpdateActiveSettings.update_recipes}
						class="w-28 rounded-md border px-2 py-1 font-mono text-xs disabled:opacity-45"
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
					<label
						class="flex w-full min-w-0 items-center gap-1.5 sm:w-auto sm:flex-none"
						title="Override hyperflare-diffusion-recipes repository for this run only"
					>
						<span class="shrink-0">One-run diffusion:</span>
						<input
							type="text"
							placeholder={flareUpdateActiveSettings.diffusion_recipes_repo_url}
							bind:value={repoOverrides.diffusion.repo}
							class="min-w-0 flex-1 rounded-md border px-2 py-1 font-mono text-xs sm:w-72 sm:flex-none"
							style="background: var(--c-bg); border-color: var(--c-border); color: var(--c-text)"
						/>
					</label>
					<label
						class="flex items-center gap-1.5"
						title="Override hyperflare-diffusion-recipes branch for this run only"
					>
						<span>Branch:</span>
						<input
							type="text"
							placeholder={flareUpdateActiveSettings.diffusion_recipes_branch}
							bind:value={repoOverrides.diffusion.branch}
							class="w-28 rounded-md border px-2 py-1 font-mono text-xs"
							style="background: var(--c-bg); border-color: var(--c-border); color: var(--c-text)"
						/>
					</label>
				</div>
			{/if}
		{/if}

		{#if allClusterNodeNames.length > 1}
			<div class="flex flex-wrap items-center gap-x-3 gap-y-1 pt-0.5 text-[11px]">
				<span style="color: var(--c-muted)">Target nodes:</span>
				{#each targetNodeOptions as nodeOpt (nodeOpt.name)}
					<label
						class="inline-flex items-center gap-1 font-mono select-none {isReleaseChannel ||
						nodeOpt.isLastSelected
							? 'cursor-not-allowed opacity-50'
							: 'cursor-pointer'}"
						title={nodeOpt.isLastSelected ? 'At least one Spark must remain selected' : undefined}
					>
						<input
							type="checkbox"
							disabled={isReleaseChannel || nodeOpt.isLastSelected}
							checked={nodeOpt.checked}
							onchange={() => toggleSubsetNode(nodeOpt.name)}
							class="accent-[var(--c-cyan)]"
						/>
						<span style="color: var(--c-subtext)">{nodeOpt.name}</span>
					</label>
				{/each}
				{#if isReleaseChannel}
					<span style="color: var(--c-muted)">
						· <code class="font-mono">flare orbit update</code> upgrades the entire cluster atomically
					</span>
				{:else if effectiveNodeSubset.length > 0}
					<button
						type="button"
						class="transition hover:underline"
						style="color: var(--c-subtext)"
						onclick={() => (flareExcludedNodes = [])}
					>
						All Sparks
					</button>
				{/if}
			</div>
		{/if}
	</div>

	<!-- Collapsible Default Fork & Branch Settings -->
	{#if flareUpdateShowSettings}
		<div
			class="space-y-3 border-t pt-3.5 text-xs"
			style="border-color: color-mix(in srgb, var(--c-border) 40%, transparent)"
		>
			<div class="flex flex-wrap items-center justify-between gap-2">
				<span class="font-semibold" style="color: var(--c-subtext)">
					Default Fork &amp; Branch Configuration
				</span>
				<button
					type="button"
					class="font-mono text-[11px] font-medium transition hover:underline"
					style="color: var(--c-cyan)"
					onclick={applyUpstreamMainDefault}
				>
					Switch default to Upstream NVIDIA (main)
				</button>
			</div>
			<div class="grid gap-3 sm:grid-cols-2 lg:grid-cols-3">
				<label class="space-y-1">
					<span style="color: var(--c-muted)">Default Update Channel</span>
					<select
						bind:value={flareUpdateDraft.channel}
						class="w-full rounded-md border px-2.5 py-1.5 text-xs"
						style="background: var(--c-bg); border-color: var(--c-border); color: var(--c-text)"
					>
						<option value="source">Source Build (compile from git)</option>
						<option value="release">Release Binary (flare orbit update)</option>
					</select>
				</label>
				<label class="space-y-1">
					<span style="color: var(--c-muted)">Default Target Version (Release)</span>
					<input
						type="text"
						placeholder="latest (e.g. v0.8.0)"
						value={flareUpdateDraft.target_version ?? ''}
						oninput={(e) => {
							const v = (e.currentTarget as HTMLInputElement).value;
							flareUpdateDraft = { ...flareUpdateDraft, target_version: v || null };
						}}
						disabled={flareUpdateDraft.channel !== 'release'}
						class="w-full rounded-md border px-2.5 py-1.5 font-mono text-xs disabled:opacity-45"
						style="background: var(--c-bg); border-color: var(--c-border); color: var(--c-text)"
					/>
				</label>
				<div class="hidden lg:block"></div>
				<label class="space-y-1">
					<span style="color: var(--c-muted)">Core Repo URL (NVIDIA or Fork)</span>
					<input
						type="text"
						bind:value={flareUpdateDraft.core_repo_url}
						class="w-full rounded-md border px-2.5 py-1.5 font-mono text-xs"
						style="background: var(--c-bg); border-color: var(--c-border); color: var(--c-text)"
					/>
				</label>
				<label class="space-y-1">
					<span style="color: var(--c-muted)">Default Core Branch</span>
					<input
						type="text"
						bind:value={flareUpdateDraft.core_branch}
						class="w-full rounded-md border px-2.5 py-1.5 font-mono text-xs"
						style="background: var(--c-bg); border-color: var(--c-border); color: var(--c-text)"
					/>
				</label>
				<label class="space-y-1">
					<span style="color: var(--c-muted)">Core Checkout Dir</span>
					<input
						type="text"
						bind:value={flareUpdateDraft.core_dir}
						class="w-full rounded-md border px-2.5 py-1.5 font-mono text-xs"
						style="background: var(--c-bg); border-color: var(--c-border); color: var(--c-text)"
					/>
				</label>
				<label class="space-y-1">
					<span style="color: var(--c-muted)">Recipes Repo URL</span>
					<input
						type="text"
						bind:value={flareUpdateDraft.recipes_repo_url}
						disabled={!flareUpdateDraft.update_recipes}
						class="w-full rounded-md border px-2.5 py-1.5 font-mono text-xs disabled:opacity-45"
						style="background: var(--c-bg); border-color: var(--c-border); color: var(--c-text)"
					/>
				</label>
				<label class="space-y-1">
					<span style="color: var(--c-muted)">Recipes Branch</span>
					<input
						type="text"
						bind:value={flareUpdateDraft.recipes_branch}
						disabled={!flareUpdateDraft.update_recipes}
						class="w-full rounded-md border px-2.5 py-1.5 font-mono text-xs disabled:opacity-45"
						style="background: var(--c-bg); border-color: var(--c-border); color: var(--c-text)"
					/>
				</label>
				<label class="space-y-1">
					<span style="color: var(--c-muted)">Recipes Checkout Dir</span>
					<input
						type="text"
						bind:value={flareUpdateDraft.recipes_dir}
						disabled={!flareUpdateDraft.update_recipes}
						class="w-full rounded-md border px-2.5 py-1.5 font-mono text-xs disabled:opacity-45"
						style="background: var(--c-bg); border-color: var(--c-border); color: var(--c-text)"
					/>
				</label>
				<label class="space-y-1">
					<span style="color: var(--c-muted)">Diffusion Recipes Repo URL</span>
					<input
						type="text"
						bind:value={flareUpdateDraft.diffusion_recipes_repo_url}
						disabled={!flareUpdateDraft.update_diffusion_recipes}
						class="w-full rounded-md border px-2.5 py-1.5 font-mono text-xs disabled:opacity-45"
						style="background: var(--c-bg); border-color: var(--c-border); color: var(--c-text)"
					/>
				</label>
				<label class="space-y-1">
					<span style="color: var(--c-muted)">Diffusion Recipes Branch</span>
					<input
						type="text"
						bind:value={flareUpdateDraft.diffusion_recipes_branch}
						disabled={!flareUpdateDraft.update_diffusion_recipes}
						class="w-full rounded-md border px-2.5 py-1.5 font-mono text-xs disabled:opacity-45"
						style="background: var(--c-bg); border-color: var(--c-border); color: var(--c-text)"
					/>
				</label>
				<label class="space-y-1">
					<span style="color: var(--c-muted)">Diffusion Recipes Dir</span>
					<input
						type="text"
						bind:value={flareUpdateDraft.diffusion_recipes_dir}
						disabled={!flareUpdateDraft.update_diffusion_recipes}
						class="w-full rounded-md border px-2.5 py-1.5 font-mono text-xs disabled:opacity-45"
						style="background: var(--c-bg); border-color: var(--c-border); color: var(--c-text)"
					/>
				</label>
			</div>

			<div class="flex flex-wrap items-center justify-between gap-3 pt-1">
				<div class="flex flex-wrap items-center gap-4" style="color: var(--c-subtext)">
					<label
						class="flex cursor-pointer items-center gap-1.5 font-semibold select-none"
						style="color: var(--c-text)"
					>
						<input
							type="checkbox"
							bind:checked={flareUpdateDraft.enabled}
							class="accent-[var(--c-ok)]"
						/>
						<span>Enabled</span>
					</label>
					<label
						class="flex cursor-pointer items-center gap-1.5 select-none"
						title="Built into `flare selene` on HyperFlare v0.8.0+; compiles standalone selene-manager on older checkouts"
					>
						<input
							type="checkbox"
							bind:checked={flareUpdateDraft.build_selene}
							class="accent-[var(--c-cyan)]"
						/>
						<span>Verify / build Selene</span>
					</label>
					<label class="flex cursor-pointer items-center gap-1.5 select-none">
						<input
							type="checkbox"
							bind:checked={flareUpdateDraft.install_agent}
							class="accent-[var(--c-cyan)]"
						/>
						<span>Run flare agent install</span>
					</label>
					<label class="flex cursor-pointer items-center gap-1.5 select-none">
						<input
							type="checkbox"
							bind:checked={flareUpdateDraft.update_recipes}
							class="accent-[var(--c-cyan)]"
						/>
						<span>Update recipes + uv sync</span>
					</label>
					<label class="flex cursor-pointer items-center gap-1.5 select-none">
						<input
							type="checkbox"
							bind:checked={flareUpdateDraft.update_diffusion_recipes}
							class="accent-[var(--c-violet)]"
						/>
						<span>Update diffusion recipes + uv sync</span>
					</label>
					{#if flareUpdateDraft.update_recipes || flareUpdateDraft.update_diffusion_recipes}
						<label class="flex items-center gap-1.5">
							<span style="color: var(--c-muted)">Recipes scope:</span>
							<select
								bind:value={flareUpdateDraft.recipes_nodes}
								class="rounded-md border px-2 py-1 text-xs"
								style="background: var(--c-bg); border-color: var(--c-border); color: var(--c-text)"
							>
								<option value="all">All Sparks (multi-node Ignition)</option>
								<option value="controller">Controller only</option>
							</select>
						</label>
					{/if}
				</div>

				<button
					type="button"
					class="inline-flex min-h-9 items-center gap-1.5 rounded-lg px-3.5 text-xs font-semibold transition hover:brightness-110 disabled:opacity-45"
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
	{#if flareUpdateError}
		<AlertBanner
			tone="error"
			message={flareUpdateError}
			ondismiss={() => (flareUpdateError = null)}
		/>
	{/if}
	{#if flareUpdateJob?.error && !isSignatureDismissed(dismissedJobErrorSig, jobErrorSig)}
		<AlertBanner
			tone="error"
			title={flareUpdateJob.agents_untouched
				? 'Build failed — flare-agent services were NOT touched (fleet still consistent)'
				: 'Fleet HyperFlare update reported errors'}
			autoHideMs={0}
			ondismiss={() => (dismissedJobErrorSig = jobErrorSig)}
		>
			<div class="font-mono text-[11px] break-words" style="color: var(--c-subtext)">
				{flareUpdateJob.error}
			</div>
		</AlertBanner>
	{/if}

	<!-- Fleet Parity Summary Table -->
	{#if flareParity}
		<FlareParityTable
			parity={flareParity}
			targetVersion={verifiedReleaseTargetVersion}
			staleSummary={parityStaleSummary}
			showDiffusionCol={flareUpdateActiveSettings.update_diffusion_recipes ||
				Boolean(flareParity.remote?.diffusion_recipes_checked)}
		/>
	{/if}

	<!-- Live Per-Node Build & Install Logs -->
	{#if flareUpdateJob}
		<div
			class="space-y-2 border-t pt-3"
			style="border-color: color-mix(in srgb, var(--c-border) 35%, transparent)"
		>
			<div
				class="flex flex-wrap items-center justify-between gap-2 text-[11px]"
				style="color: var(--c-muted)"
			>
				<span class="tabular font-semibold uppercase">
					Job #{flareUpdateJob.id} Logs
					{#if flareUpdateJob.target.channel === 'release'}
						· release
						<code class="font-mono">{flareUpdateJob.target.target_version || 'latest'}</code>
					{:else if flareUpdateJob.target.pinned_core_sha}
						· pinned core <code class="font-mono">
							{flareUpdateJob.target.pinned_core_sha.slice(0, 8)}
						</code>
					{/if}
				</span>
				<div class="flex flex-wrap items-center gap-3">
					{#if flareLogsExpanded}
						<div class="flex flex-wrap items-center gap-2.5 lg:hidden">
							{#each flareUpdateJob.order as nodeName (nodeName)}
								{@const ns = flareUpdateJob.nodes[nodeName]}
								<button
									type="button"
									class="border-b-2 pb-0.5 font-mono text-[11px] transition"
									style="
										border-color: {activeNodeTab === nodeName ? 'var(--c-cyan)' : 'transparent'};
										color: {statusColor(ns?.status ?? 'pending')};
									"
									onclick={() => (flareActiveNodeTab = nodeName)}
								>
									{nodeName}: {ns?.status}
								</button>
							{/each}
						</div>
					{/if}
					{#if !flareUpdateActive}
						<button
							type="button"
							class="inline-flex items-center gap-1 text-[11px] font-medium transition hover:underline"
							style="color: var(--c-subtext)"
							onclick={toggleFlareLogs}
							title={flareLogsExpanded
								? 'Close the finished update logs now'
								: 'Reopen the finished update logs'}
						>
							{#if flareLogsExpanded}
								<X class="h-3.5 w-3.5" /> Close Logs
							{:else}
								<ChevronDown class="h-3.5 w-3.5" /> Show Logs
							{/if}
						</button>
						<button
							type="button"
							disabled={flareUpdateClearing}
							class="inline-flex items-center gap-1 text-[11px] font-medium transition hover:underline disabled:opacity-45"
							style="color: var(--c-muted)"
							onclick={clearFleetFlareUpdate}
						>
							<Trash2 class="h-3 w-3" /> Clear
						</button>
					{/if}
				</div>
			</div>
			{#if flareLogsExpanded}
				{#if flareUpdateJob.order.length > 0}
					<div
						class="hidden divide-x border-t lg:grid"
						style="
							grid-template-columns: repeat({Math.min(4, flareUpdateJob.order.length)}, minmax(0, 1fr));
							border-color: color-mix(in srgb, var(--c-border) 35%, transparent);
						"
					>
						{#each flareUpdateJob.order as nodeName (nodeName)}
							{@const ns = flareUpdateJob.nodes[nodeName]}
							<div
								class="flex min-w-0 flex-col"
								style="border-color: color-mix(in srgb, var(--c-border) 30%, transparent)"
							>
								<div
									class="flex items-center justify-between border-b px-2.5 py-1.5 font-mono text-[11px]"
									style="border-color: color-mix(in srgb, var(--c-border) 28%, transparent)"
								>
									<span class="font-bold" style="color: var(--c-text)">
										{nodeName}{#if nodeName === flareUpdateCtrlName}
											(ctrl){/if}
									</span>
									<span style="color: {statusColor(ns?.status ?? 'pending')}">{ns?.status}</span>
								</div>
								<div
									use:autoScroll={{ watch: ns?.log.length ?? 0, enabled: flareUpdateActive }}
									class="h-44 overflow-y-auto p-2 font-mono text-[10px] leading-relaxed"
									style="background: var(--c-bg); color: var(--c-subtext)"
								>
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
				{#if activeNodeTab && flareUpdateJob.nodes[activeNodeTab]}
					{@const ns = flareUpdateJob.nodes[activeNodeTab]}
					<div
						class="border-t pt-2 lg:hidden"
						style="border-color: color-mix(in srgb, var(--c-border) 35%, transparent)"
					>
						<div
							use:autoScroll={{ watch: ns.log.length, enabled: flareUpdateActive }}
							class="h-48 overflow-y-auto p-2.5 font-mono text-[11px] leading-relaxed"
							style="background: var(--c-bg); color: var(--c-subtext)"
						>
							{#each ns.log as line, idx (idx)}
								<div class="whitespace-pre-wrap break-all">{line}</div>
							{/each}
						</div>
					</div>
				{/if}
			{:else}
				<p class="text-[11px]" style="color: var(--c-muted)">
					Logs hidden — use Show Logs to reopen.
				</p>
			{/if}
		</div>
	{/if}
</section>
