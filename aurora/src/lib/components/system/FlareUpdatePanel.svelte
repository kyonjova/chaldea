<script lang="ts">
	import { onMount, untrack } from 'svelte';
	import { subscribeNodeLogs } from '$lib/sse';
	import {
		Package,
		Play,
		Save,
		ShieldCheck,
		Square
	} from '@lucide/svelte';
	import { cluster } from '$lib/stores/cluster.svelte';
	import { statusColor } from './helpers';
	import type {
		FlareParityReport,
		FlareUpdateJob,
		FlareUpdateSettings,
		FlareUpdateSnapshot
	} from '$lib/types';

	let {
		maintActive = false,
		active = true
	}: { maintActive?: boolean; active?: boolean } = $props();

	let flareUpdateEs: EventSource | null = null;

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
</script>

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
