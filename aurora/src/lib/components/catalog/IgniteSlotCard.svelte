<script lang="ts" module>
	import type { IgnitionKind, IgnitionNodeCandidate } from '$lib/types';

	export interface IgniteDraftSlot {
		uid: number;
		model: string;
		kind: IgnitionKind;
		tpSize: number;
		selectedNodes: string[];
		roceFlag: string | null;
		localCheckpointDir: string | null;
		weightSource: 'local' | 'alias';
		supportedTpSizes: number[];
		maxConcurrency: string;
		prefillChunkSize: string;
		autotuneEffort: 'default' | 'off' | 'audit';
		compileWorkers: string;
		transferStreams: string;
		tpSizesText: string;
		failOnDivergence: boolean;
		lockGpuClocks: boolean;
		reuseWeights: boolean;
		noWeights: boolean;
		verbose: boolean;
		extraArgsText: string;
		launchedJobId: number | null;
		submitting: boolean;
		submitError: string | null;
	}

	/** Whether a controller-cached local checkpoint directory can be read by Rank 0. */
	export function isLocalCheckpointAccessible(
		localDir: string | null,
		modelsDirShared: boolean,
		rank0Info: IgnitionNodeCandidate | null
	): boolean {
		return Boolean(localDir && (modelsDirShared || !rank0Info || rank0Info.is_controller));
	}

	/** Parse comma-separated unified `--tp` sizes (`1..64`), returning sorted distinct sizes or an error. */
	export function parseUnifiedTpSizes(raw: string): { sizes: number[]; error: string | null } {
		const trimmed = raw.trim();
		if (!trimmed) return { sizes: [], error: null };
		const tokens = trimmed.split(/[\s,]+/).filter(Boolean);
		const seen = new Set<number>();
		for (const tok of tokens) {
			if (!/^\d+$/.test(tok)) {
				return { sizes: [], error: `invalid --tp size '${tok}' (use comma-separated integers 1..64)` };
			}
			const n = Number.parseInt(tok, 10);
			if (n < 1 || n > 64) {
				return { sizes: [], error: '--tp sizes must each be between 1 and 64' };
			}
			seen.add(n);
		}
		return { sizes: [...seen].sort((a, b) => a - b), error: null };
	}
</script>

<script lang="ts">
	import { onDestroy } from 'svelte';
	import {
		AlertTriangle,
		BookOpen,
		CheckCircle2,
		Copy,
		Flame,
		Loader2,
		Network,
		Server,
		SlidersHorizontal,
		Square,
		Terminal,
		Trash2
	} from '@lucide/svelte';
	import { apiGet } from '$lib/api';
	import { autoScroll } from '$lib/actions/autoScroll';
	import { errorSignature, isSignatureDismissed } from '$lib/banners';
	import AlertBanner from '$lib/components/AlertBanner.svelte';
	import StatusBadge from '$lib/components/StatusBadge.svelte';
	import { fmtBytes } from '$lib/format';
	import { cluster } from '$lib/stores/cluster.svelte';
	import type {
		IgnitionHelpResponse,
		IgnitionJob,
		IgnitionPlacementOption,
		RecipeCatalogItem
	} from '$lib/types';

	let {
		slot = $bindable(),
		slotIndex,
		canRemove = false,
		recipes = [],
		nodes = [],
		availableNodes = [],
		placementOptions = [],
		modelsDirShared = false,
		liveJob = null,
		onSelectRecipe,
		onChangeTp,
		onChangePlacement,
		onRemove,
		onLaunch,
		onCancelJob
	}: {
		slot: IgniteDraftSlot;
		slotIndex: number;
		canRemove?: boolean;
		recipes?: RecipeCatalogItem[];
		nodes: IgnitionNodeCandidate[];
		availableNodes: IgnitionNodeCandidate[];
		placementOptions: IgnitionPlacementOption[];
		modelsDirShared?: boolean;
		liveJob?: IgnitionJob | null;
		onSelectRecipe: (recipe: RecipeCatalogItem) => void;
		onChangeTp: (tp: number) => void;
		onChangePlacement: (nodes: string[], roceFlag: string | null) => void;
		onRemove?: () => void;
		onLaunch: () => void | Promise<void>;
		onCancelJob: (jobId: number) => void | Promise<void>;
	} = $props();

	let showAdvanced = $state(false);
	let helpLoading = $state(false);
	let helpData = $state<IgnitionHelpResponse | null>(null);
	let helpError = $state<string | null>(null);
	let dismissedJobErrorSig = $state<string | null>(null);
	let helpSeq = 0;
	let helpAbort: AbortController | null = null;

	onDestroy(() => {
		helpAbort?.abort();
		helpAbort = null;
	});

	let isLocked = $derived(liveJob != null);
	let isRunning = $derived(liveJob?.state === 'running');
	let liveJobErrorSig = $derived(
		liveJob?.error ? errorSignature(liveJob.id, liveJob.error) : null
	);
	let rank0Name = $derived(slot.selectedNodes[0] ?? availableNodes[0]?.name ?? '');
	let rank0Info = $derived(nodes.find((n) => n.name === rank0Name) ?? null);
	let localSourceAccessible = $derived(
		isLocalCheckpointAccessible(slot.localCheckpointDir, modelsDirShared, rank0Info)
	);
	let effectiveModelArg = $derived(
		slot.weightSource === 'local' && localSourceAccessible && slot.localCheckpointDir
			? slot.localCheckpointDir
			: slot.model.trim()
	);
	let unifiedTpParsed = $derived(parseUnifiedTpSizes(slot.tpSizesText));
	let canFailOnDivergence = $derived(unifiedTpParsed.sizes.length >= 2);

	// Fall back to alias if Rank 0 switches to a peer Spark without shared models_dir.
	$effect(() => {
		if (!isLocked && slot.weightSource === 'local' && !localSourceAccessible) {
			slot.weightSource = 'alias';
		}
	});

	// Keep `--fail-on-divergence` unset unless at least two distinct `--tp` sizes are configured.
	$effect(() => {
		if (!isLocked && slot.failOnDivergence && !canFailOnDivergence) {
			slot.failOnDivergence = false;
		}
	});

	// Clear stale `--help` output and abort in-flight probes when rank-0 node, kind, or model changes.
	let lastHelpScope = '';
	$effect(() => {
		const scope = `${rank0Name}:${slot.kind}:${slot.model}`;
		if (scope !== lastHelpScope) {
			lastHelpScope = scope;
			helpSeq++;
			helpAbort?.abort();
			helpAbort = null;
			helpData = null;
			helpError = null;
			helpLoading = false;
		}
	});

	let maxTpCap = $derived(Math.max(1, availableNodes.length));
	let selectableTpSizes = $derived.by(() => {
		const base =
			slot.supportedTpSizes.length > 0
				? slot.supportedTpSizes
				: Array.from({ length: maxTpCap }, (_, i) => i + 1);
		return [...new Set(base)].filter((t) => t >= 1).sort((a, b) => a - b);
	});

	let matchingPlacements = $derived(
		placementOptions.filter((p) => p.tp_size === slot.tpSize)
	);

	let selectedPlacementKey = $derived(slot.selectedNodes.join(','));

	let extraTokens = $derived(
		slot.extraArgsText
			.trim()
			.split(/\s+/)
			.filter(Boolean)
	);

	let commandPreview = $derived.by(() => {
		if (liveJob) return liveJob.command;
		const bin = slot.kind === 'diffusion' ? 'ignition-diffusion' : 'ignition';
		const parts = [bin, 'export', effectiveModelArg || '<model>', '--gpus', '0'];
		if (slot.maxConcurrency.trim()) parts.push('--max-concurrency', slot.maxConcurrency.trim());
		if (slot.prefillChunkSize.trim()) {
			parts.push('--prefill-chunk-size', slot.prefillChunkSize.trim());
		}
		if (slot.autotuneEffort !== 'default') parts.push('--autotune-effort', slot.autotuneEffort);
		if (slot.compileWorkers.trim()) parts.push('--compile-workers', slot.compileWorkers.trim());
		if (slot.lockGpuClocks) parts.push('--lock-gpu-clocks');
		if (slot.reuseWeights) parts.push('--reuse-weights');
		if (slot.noWeights) parts.push('--no-weights');
		if (slot.verbose) parts.push('--verbose');
		if (unifiedTpParsed.sizes.length > 0) {
			parts.push('--tp', unifiedTpParsed.sizes.join(','));
			if (slot.failOnDivergence && canFailOnDivergence) {
				parts.push('--fail-on-divergence');
			}
		}
		if (slot.tpSize > 1 && slot.transferStreams.trim()) {
			parts.push('--transfer-streams', slot.transferStreams.trim());
		}
		for (const tok of extraTokens) parts.push(tok);
		if (slot.tpSize > 1) {
			parts.push(
				'--ranks',
				String(slot.tpSize),
				'--rendezvous',
				`<${rank0Name || 'rank0'}-ip>:29500`
			);
			if (slot.roceFlag) parts.push(slot.roceFlag);
		}
		return parts.join(' ');
	});

	let peerPreviews = $derived.by(() => {
		if (liveJob?.ranks && liveJob.ranks.length > 1) {
			return liveJob.ranks
				.filter((r) => r.rank > 0)
				.map((r) => ({
					node: r.node,
					rank: r.rank,
					command: r.command ?? `${liveJob.binary} join --rank ${r.rank} --ranks ${liveJob.tp_size ?? liveJob.ranks?.length ?? 2} ${liveJob.rendezvous ?? ''}`
				}));
		}
		if (slot.tpSize <= 1 || slot.selectedNodes.length < 2) return [];
		const bin = slot.kind === 'diffusion' ? 'ignition-diffusion' : 'ignition';
		return slot.selectedNodes.slice(1).map((node, idx) => ({
			node,
			rank: idx + 1,
			command: `${bin} join --rank ${idx + 1} --ranks ${slot.tpSize} <${rank0Name || 'rank0'}-ip>:29500`
		}));
	});

	let placementUnavailable = $derived(
		!isLocked && (slot.selectedNodes.length < slot.tpSize || slot.tpSize > availableNodes.length)
	);

	async function loadRecipeHelp() {
		if (!slot.model.trim()) return;
		helpAbort?.abort();
		const ctrl = new AbortController();
		helpAbort = ctrl;
		helpLoading = true;
		helpError = null;
		const seq = ++helpSeq;
		const params = new URLSearchParams({ model: slot.model.trim(), kind: slot.kind });
		if (rank0Name) params.set('node', rank0Name);
		try {
			const res = await apiGet<IgnitionHelpResponse>(
				`/api/catalog/ignition/help?${params.toString()}`,
				{ fallbackError: 'Failed to inspect recipe flags', signal: ctrl.signal }
			);
			if (seq !== helpSeq || ctrl.signal.aborted) return;
			if (!res.ok) {
				helpError = res.error;
				helpData = null;
				return;
			}
			helpData = res.data;
		} finally {
			if (helpAbort === ctrl) helpAbort = null;
			if (seq === helpSeq) helpLoading = false;
		}
	}

	async function copyText(text: string) {
		await cluster.copyText(text, 'Copied command to clipboard');
	}
</script>

<div
	class="space-y-3 rounded-2xl border p-4"
	style="
		background: var(--c-surface);
		border-color: {isRunning
			? 'color-mix(in srgb, var(--c-amber) 50%, transparent)'
			: liveJob?.state === 'succeeded'
				? 'color-mix(in srgb, var(--c-ok) 45%, transparent)'
				: 'var(--c-border)'};
	"
>
	<!-- Slot Header -->
	<div class="flex flex-wrap items-center justify-between gap-2">
		<div class="flex flex-wrap items-center gap-2">
			<span
				class="inline-flex items-center gap-1 rounded-lg px-2 py-0.5 font-mono text-[11px] font-bold"
				style="background: color-mix(in srgb, var(--c-accent) 16%, transparent); color: var(--c-accent)"
			>
				<Flame class="h-3 w-3" />
				{liveJob ? `Job #${liveJob.id}` : `Slot #${slotIndex + 1}`}
			</span>
			<span class="text-xs font-bold" style="color: var(--c-text)">
				{liveJob ? liveJob.model : slot.model || 'Select model recipe'}
			</span>
			<span
				class="cockpit-pill px-2 py-0.5 font-mono text-[10px]"
				style="color: var(--c-cyan)"
			>
				TP{liveJob?.tp_size ?? slot.tpSize}
			</span>
			{#if (liveJob?.roce_flag ?? slot.roceFlag)}
				<span
					class="cockpit-pill inline-flex items-center gap-1 px-2 py-0.5 font-mono text-[10px]"
					style="color: var(--c-subtext)"
				>
					<Network class="h-2.5 w-2.5" />
					{liveJob?.roce_flag ?? slot.roceFlag}
				</span>
			{:else if (liveJob?.tp_size ?? slot.tpSize) === 2}
				<span class="cockpit-pill px-2 py-0.5 font-mono text-[10px]" style="color: var(--c-ok)">
					Direct CX-7
				</span>
			{/if}
			{#if liveJob}
				<StatusBadge
					tone={liveJob.state === 'succeeded'
						? 'ok'
						: liveJob.state === 'running'
							? 'amber'
							: 'crimson'}
					size="xs"
				>
					{liveJob.state}
				</StatusBadge>
			{/if}
		</div>

		<div class="flex items-center gap-1.5">
			{#if liveJob?.state === 'succeeded'}
				<a
					href="/models"
					class="inline-flex items-center gap-1 rounded-lg px-2.5 py-1 text-[11px] font-semibold"
					style="background: var(--c-ok); color: var(--c-bg)"
				>
					<CheckCircle2 class="h-3.5 w-3.5" /> Launch in Models
				</a>
			{/if}
			{#if canRemove && !isLocked && onRemove}
				<button
					type="button"
					disabled={slot.submitting}
					class="inline-flex items-center gap-1 rounded-lg border px-2 py-1 text-[11px] transition hover:bg-white/5 disabled:opacity-45"
					style="border-color: var(--c-border); color: var(--c-muted)"
					onclick={onRemove}
					title="Remove this parallel slot"
				>
					<Trash2 class="h-3 w-3" /> Remove
				</button>
			{/if}
		</div>
	</div>

	{#if !isLocked}
		<!-- Model + Recipe Picker + TP Size -->
		<div class="grid gap-3 sm:grid-cols-12">
			<label class="space-y-1 text-xs sm:col-span-5">
				<span class="font-semibold" style="color: var(--c-subtext)">Recipe / Model</span>
				<div class="flex gap-1.5">
					{#if recipes.length > 0}
						<select
							value={recipes.some((r) => r.alias === slot.model) ? slot.model : '__custom__'}
							disabled={slot.submitting}
							class="min-h-9 w-full rounded-xl border px-2.5 font-mono text-xs outline-none"
							style="background: var(--c-bg); border-color: var(--c-border); color: var(--c-text)"
							onchange={(e) => {
								const val = e.currentTarget.value;
								const hit = recipes.find((r) => r.alias === val);
								if (hit) onSelectRecipe(hit);
							}}
						>
							{#if !recipes.some((r) => r.alias === slot.model)}
								<option value="__custom__">
									{slot.model ? `Custom: ${slot.model}` : 'Choose recipe…'}
								</option>
							{/if}
							{#each recipes as r (`${r.source_name}:${r.alias}`)}
								<option value={r.alias}>
									{r.alias} (TP {r.tp_sizes.join(',') || '1'}{r.modality === 'diffusion' || r.modality === 'omni' ? ' · diff' : ''})
								</option>
							{/each}
						</select>
					{:else}
						<input
							bind:value={slot.model}
							disabled={slot.submitting}
							placeholder="e.g. qwen3.8-27b or org/repo"
							class="min-h-9 w-full rounded-xl border px-2.5 font-mono text-xs outline-none"
							style="background: var(--c-bg); border-color: var(--c-border); color: var(--c-text)"
						/>
					{/if}
				</div>
			</label>

			<div class="space-y-1 text-xs sm:col-span-3">
				<span class="font-semibold" style="color: var(--c-subtext)">Tensor Parallel (Sparks)</span>
				<div class="flex flex-wrap gap-1">
					{#each selectableTpSizes as tp (tp)}
						{@const fitsFree = tp <= availableNodes.length}
						<button
							type="button"
							disabled={slot.submitting || !fitsFree}
							class="min-h-9 flex-1 rounded-xl border px-2 font-mono text-xs font-semibold transition disabled:opacity-35"
							style="
								border-color: {slot.tpSize === tp ? 'var(--c-accent)' : 'var(--c-border)'};
								background: {slot.tpSize === tp ? 'color-mix(in srgb, var(--c-accent) 16%, transparent)' : 'var(--c-bg)'};
								color: {slot.tpSize === tp ? 'var(--c-accent)' : 'var(--c-text)'};
							"
							onclick={() => onChangeTp(tp)}
							title={fitsFree ? `Ignite across ${tp} Spark${tp === 1 ? '' : 's'}` : `Needs ${tp} idle Sparks (${availableNodes.length} free)`}
						>
							TP{tp}
						</button>
					{/each}
				</div>
			</div>

			<label class="space-y-1 text-xs sm:col-span-4">
				<span class="flex items-center gap-1 font-semibold" style="color: var(--c-subtext)">
					<Server class="h-3.5 w-3.5" />
					{slot.tpSize > 1 ? `Contiguous Sparks (Rank 0 → ${slot.tpSize - 1})` : 'Target Igniter Spark'}
				</span>
				{#if slot.tpSize === 1}
					<select
						value={slot.selectedNodes[0] ?? ''}
						disabled={slot.submitting || availableNodes.length === 0}
						class="min-h-9 w-full rounded-xl border px-2.5 font-mono text-xs outline-none"
						style="background: var(--c-bg); border-color: var(--c-border); color: var(--c-text)"
						onchange={(e) => onChangePlacement(e.currentTarget.value ? [e.currentTarget.value] : [], null)}
					>
						{#each availableNodes as n (n.name)}
							<option value={n.name}>
								{n.name}{n.is_controller ? ' (ctrl)' : ''}{n.disk_free_bytes ? ` · ${fmtBytes(n.disk_free_bytes, 0)} free` : ''}
							</option>
						{/each}
					</select>
				{:else}
					<select
						value={selectedPlacementKey}
						disabled={slot.submitting || matchingPlacements.length === 0}
						class="min-h-9 w-full rounded-xl border px-2.5 font-mono text-xs outline-none"
						style="background: var(--c-bg); border-color: var(--c-border); color: var(--c-text)"
						onchange={(e) => {
							const opt = matchingPlacements.find((p) => p.nodes.join(',') === e.currentTarget.value);
							if (opt) onChangePlacement([...opt.nodes], opt.roce_flag ?? null);
						}}
					>
						{#if matchingPlacements.length === 0}
							<option value="">No {slot.tpSize} contiguous idle Sparks</option>
						{:else}
							{#each matchingPlacements as opt (opt.nodes.join(','))}
								<option value={opt.nodes.join(',')}>
									{opt.nodes.join(' + ')} · {opt.transport_label}
								</option>
							{/each}
						{/if}
					</select>
				{/if}
			</label>
		</div>

		{#if placementUnavailable}
			<div
				class="flex items-center gap-2 rounded-xl border px-3 py-2 text-xs"
				style="border-color: color-mix(in srgb, var(--c-amber) 45%, transparent); color: var(--c-amber)"
			>
				<AlertTriangle class="h-4 w-4 shrink-0" />
				<span>
					Not enough contiguous idle Sparks available for <strong>TP{slot.tpSize}</strong>
					({availableNodes.length} free for this slot). Stop a serving group or reduce TP size / other slots.
				</span>
			</div>
		{/if}

		<!-- Weight Source + Core Destination Hint -->
		<div class="grid gap-3 sm:grid-cols-2">
			<div class="space-y-1 text-xs">
				<span class="font-semibold" style="color: var(--c-subtext)">Checkpoint Weight Source</span>
				<div class="grid grid-cols-2 gap-1.5">
					<button
						type="button"
						disabled={!localSourceAccessible || slot.submitting}
						class="rounded-xl border px-2.5 py-1.5 text-left text-[11px] transition disabled:opacity-45"
						style="
							border-color: {slot.weightSource === 'local' ? 'var(--c-accent)' : 'var(--c-border)'};
							background: {slot.weightSource === 'local' ? 'color-mix(in srgb, var(--c-accent) 12%, transparent)' : 'var(--c-bg)'};
							color: var(--c-text);
						"
						onclick={() => (slot.weightSource = 'local')}
					>
						<div class="font-semibold">Local models_dir</div>
						<div class="truncate font-mono text-[10px]" style="color: var(--c-muted)">
							{!slot.localCheckpointDir
								? 'Not downloaded'
								: localSourceAccessible
									? 'Up to date (no 2nd copy)'
									: 'Controller-only (use alias)'}
						</div>
					</button>
					<button
						type="button"
						disabled={slot.submitting}
						class="rounded-xl border px-2.5 py-1.5 text-left text-[11px] transition"
						style="
							border-color: {slot.weightSource === 'alias' ? 'var(--c-accent)' : 'var(--c-border)'};
							background: {slot.weightSource === 'alias' ? 'color-mix(in srgb, var(--c-accent) 12%, transparent)' : 'var(--c-bg)'};
							color: var(--c-text);
						"
						onclick={() => (slot.weightSource = 'alias')}
					>
						<div class="font-semibold">Recipe alias (HF cache)</div>
						<div class="truncate font-mono text-[10px]" style="color: var(--c-muted)">
							{slot.model || 'alias'}
						</div>
					</button>
				</div>
			</div>

			<div
				class="flex flex-col justify-center rounded-xl border px-3 py-2 text-[11px]"
				style="border-color: var(--c-border); background: var(--c-bg); color: var(--c-muted)"
			>
				<div>
					Core output cache: <code class="font-mono" style="color: var(--c-text)">{rank0Name || 'rank 0'}:~/.cache/flare/cores</code>
				</div>
				<div class="mt-0.5 text-[10px]">
					{slot.tpSize > 1
						? `Rank 0 (${rank0Name || 'spark-0'}) coordinates ${slot.tpSize - 1} peer join rank${slot.tpSize > 2 ? 's' : ''} and publishes all shards to its cache.`
						: 'Single-Spark export; all other Sparks keep serving or igniting undisturbed.'}
				</div>
			</div>
		</div>

		<!-- Structured Options -->
		<div class="grid gap-2 sm:grid-cols-5">
			<label class="space-y-1 text-[11px]">
				<span style="color: var(--c-muted)">--max-concurrency</span>
				<input
					bind:value={slot.maxConcurrency}
					disabled={slot.submitting}
					placeholder="default"
					class="min-h-8 w-full rounded-lg border px-2 font-mono text-xs outline-none"
					style="background: var(--c-bg); border-color: var(--c-border); color: var(--c-text)"
				/>
			</label>
			<label class="space-y-1 text-[11px]">
				<span style="color: var(--c-muted)">--prefill-chunk-size</span>
				<input
					bind:value={slot.prefillChunkSize}
					disabled={slot.submitting}
					placeholder="e.g. 4096"
					class="min-h-8 w-full rounded-lg border px-2 font-mono text-xs outline-none"
					style="background: var(--c-bg); border-color: var(--c-border); color: var(--c-text)"
				/>
			</label>
			<label class="space-y-1 text-[11px]">
				<span style="color: var(--c-muted)">--autotune-effort</span>
				<select
					bind:value={slot.autotuneEffort}
					disabled={slot.submitting}
					class="min-h-8 w-full rounded-lg border px-2 font-mono text-xs outline-none"
					style="background: var(--c-bg); border-color: var(--c-border); color: var(--c-text)"
				>
					<option value="default">default</option>
					<option value="off">off (fast)</option>
					<option value="audit">audit</option>
				</select>
			</label>
			<label class="space-y-1 text-[11px]">
				<span style="color: var(--c-muted)">--compile-workers</span>
				<input
					bind:value={slot.compileWorkers}
					disabled={slot.submitting}
					placeholder="auto"
					class="min-h-8 w-full rounded-lg border px-2 font-mono text-xs outline-none"
					style="background: var(--c-bg); border-color: var(--c-border); color: var(--c-text)"
				/>
			</label>
			<label class="space-y-1 text-[11px]">
				<span style="color: var(--c-muted)">--transfer-streams</span>
				<input
					bind:value={slot.transferStreams}
					disabled={slot.submitting || slot.tpSize <= 1}
					placeholder={slot.tpSize > 1 ? '8 (1..64)' : 'TP>1 only'}
					class="min-h-8 w-full rounded-lg border px-2 font-mono text-xs outline-none disabled:opacity-45"
					style="background: var(--c-bg); border-color: var(--c-border); color: var(--c-text)"
				/>
			</label>
		</div>

		<div class="flex flex-wrap items-center gap-3.5 text-xs" style="color: var(--c-subtext)">
			<label class="inline-flex items-center gap-1.5">
				<input type="checkbox" bind:checked={slot.verbose} disabled={slot.submitting} />
				<span>--verbose</span>
			</label>
			<label class="inline-flex items-center gap-1.5">
				<input type="checkbox" bind:checked={slot.lockGpuClocks} disabled={slot.submitting} />
				<span>--lock-gpu-clocks</span>
			</label>
			<label class="inline-flex items-center gap-1.5">
				<input
					type="checkbox"
					checked={slot.reuseWeights}
					disabled={slot.submitting}
					onchange={(e) => {
						slot.reuseWeights = e.currentTarget.checked;
						if (slot.reuseWeights) slot.noWeights = false;
					}}
				/>
				<span>--reuse-weights</span>
			</label>
			<label class="inline-flex items-center gap-1.5">
				<input
					type="checkbox"
					checked={slot.noWeights}
					disabled={slot.submitting}
					onchange={(e) => {
						slot.noWeights = e.currentTarget.checked;
						if (slot.noWeights) slot.reuseWeights = false;
					}}
				/>
				<span>--no-weights</span>
			</label>
			<button
				type="button"
				class="ml-auto inline-flex items-center gap-1 text-[11px] font-medium hover:underline"
				style="color: var(--c-cyan)"
				onclick={() => (showAdvanced = !showAdvanced)}
			>
				<SlidersHorizontal class="h-3 w-3" />
				{showAdvanced ? 'Hide' : 'Custom'} --flags &amp; --help
			</button>
		</div>

		{#if showAdvanced}
			<div class="space-y-2">
				<div class="grid gap-2 sm:grid-cols-12">
					<label class="space-y-1 text-[11px] sm:col-span-6">
						<span style="color: var(--c-muted)">
							Unified multi-TP export (<code class="font-mono">--tp</code>)
						</span>
						<input
							bind:value={slot.tpSizesText}
							disabled={slot.submitting}
							placeholder="e.g. 1,2,4 (optional)"
							class="min-h-8 w-full rounded-lg border px-2 font-mono text-xs outline-none"
							style="background: var(--c-bg); border-color: var(--c-border); color: var(--c-text)"
						/>
						{#if unifiedTpParsed.error}
							<span class="block text-[10px]" style="color: var(--c-crimson)">{unifiedTpParsed.error}</span>
						{/if}
					</label>
					<div class="flex items-end pb-1 sm:col-span-6">
						<label
							class="inline-flex items-center gap-1.5 text-xs"
							style="color: {canFailOnDivergence ? 'var(--c-subtext)' : 'var(--c-muted)'}"
						>
							<input
								type="checkbox"
								bind:checked={slot.failOnDivergence}
								disabled={slot.submitting || !canFailOnDivergence}
							/>
							<span>--fail-on-divergence</span>
							<span class="text-[10px]" style="color: var(--c-muted)">(2+ --tp sizes)</span>
						</label>
					</div>
				</div>
				<div class="flex items-center justify-between gap-2">
					<span class="text-[11px]" style="color: var(--c-muted)">
						Recipe-specific extra flags (e.g. <code class="font-mono">--mtp-draft-tokens 7 --kv-cache-dtype fp8</code>)
					</span>
					<button
						type="button"
						disabled={helpLoading}
						class="inline-flex items-center gap-1 rounded-lg border px-2 py-1 text-[11px] transition hover:bg-white/5"
						style="border-color: var(--c-border); color: var(--c-subtext)"
						onclick={() => void loadRecipeHelp()}
					>
						{#if helpLoading}
							<Loader2 class="h-3 w-3 animate-spin" /> Loading…
						{:else}
							<BookOpen class="h-3 w-3" /> Show recipe --help
						{/if}
					</button>
				</div>
				<input
					bind:value={slot.extraArgsText}
					disabled={slot.submitting}
					placeholder="--mtp-draft-tokens 7 --speculative-token-capacity 128"
					class="min-h-8 w-full rounded-xl border px-3 font-mono text-xs outline-none"
					style="background: var(--c-bg); border-color: var(--c-border); color: var(--c-text)"
				/>
				{#if helpError}
					<AlertBanner tone="error" message={helpError} ondismiss={() => (helpError = null)} />
				{/if}
				{#if helpData}
					<div class="rounded-xl border p-2.5" style="border-color: var(--c-border); background: var(--c-bg)">
						<div class="mb-1 flex items-center justify-between text-[10px]" style="color: var(--c-muted)">
							<span class="font-mono">{helpData.command} (on {helpData.node})</span>
							{#if helpData.truncated}<span>truncated</span>{/if}
						</div>
						<pre
							class="max-h-40 overflow-auto whitespace-pre-wrap font-mono text-[10px] leading-relaxed"
							style="color: var(--c-subtext)">{helpData.output}</pre>
					</div>
				{/if}
			</div>
		{/if}
	{/if}

	<!-- Command Preview (Rank 0 + Peer Join Commands) -->
	<div class="space-y-1.5 rounded-xl border p-2.5" style="border-color: var(--c-border); background: var(--c-bg)">
		<div class="flex items-center justify-between text-[10px]" style="color: var(--c-muted)">
			<span class="flex items-center gap-1 font-semibold uppercase tracking-wide">
				<Terminal class="h-3 w-3" />
				{slot.tpSize > 1 || (liveJob?.tp_size ?? 1) > 1
					? `Rank 0 (${liveJob?.node ?? (rank0Name || 'rank0')})`
					: `Command (${liveJob?.node ?? (rank0Name || 'controller')})`}
			</span>
			<button
				type="button"
				class="inline-flex items-center gap-1 rounded border px-1.5 py-0.5 text-[10px] hover:bg-white/5"
				style="border-color: var(--c-border); color: var(--c-subtext)"
				onclick={() => copyText(commandPreview)}
			>
				<Copy class="h-3 w-3" /> Copy
			</button>
		</div>
		<code class="block break-all font-mono text-[11px]" style="color: var(--c-cyan)">
			{commandPreview}
		</code>
		{#if peerPreviews.length > 0}
			<div class="space-y-1 border-t pt-1.5" style="border-color: color-mix(in srgb, var(--c-border) 60%, transparent)">
				{#each peerPreviews as pc (pc.rank)}
					<div class="flex items-start justify-between gap-2 font-mono text-[10px]">
						<div class="min-w-0 break-all" style="color: var(--c-subtext)">
							<span class="font-semibold" style="color: var(--c-muted)">Rank {pc.rank} ({pc.node}):</span>
							{pc.command}
						</div>
						<button
							type="button"
							class="shrink-0 inline-flex items-center gap-1 rounded border px-1.5 py-0.5 text-[10px] hover:bg-white/5"
							style="border-color: var(--c-border); color: var(--c-subtext)"
							onclick={() => copyText(pc.command)}
						>
							<Copy class="h-2.5 w-2.5" />
						</button>
					</div>
				{/each}
			</div>
		{/if}
	</div>

	{#if slot.submitError}
		<AlertBanner
			tone="error"
			message={slot.submitError}
			ondismiss={() => (slot.submitError = null)}
		/>
	{/if}

	<!-- Launch / Cancel Action Row -->
	<div class="flex flex-wrap items-center justify-between gap-2">
		{#if liveJob?.ranks && liveJob.ranks.length > 1}
			<div class="flex flex-wrap items-center gap-1.5">
				{#each liveJob.ranks as r (r.rank)}
					<span
						class="cockpit-pill inline-flex items-center gap-1 px-2 py-0.5 font-mono text-[10px]"
						style="color: {r.state === 'succeeded' ? 'var(--c-ok)' : r.state === 'running' ? 'var(--c-amber)' : 'var(--c-crimson)'}"
					>
						r{r.rank} · {r.node}: {r.state}
					</span>
				{/each}
			</div>
		{:else}
			<div></div>
		{/if}

		{#if liveJob && isRunning}
			<button
				type="button"
				class="inline-flex min-h-8 items-center gap-1.5 rounded-xl border px-3 text-xs font-semibold transition hover:bg-white/5"
				style="border-color: color-mix(in srgb, var(--c-crimson) 55%, transparent); color: var(--c-crimson)"
				onclick={() => void onCancelJob(liveJob.id)}
			>
				<Square class="h-3 w-3" /> Cancel Job #{liveJob.id}
			</button>
		{:else if !isLocked}
			<button
				type="button"
				disabled={slot.submitting || !effectiveModelArg || placementUnavailable}
				class="inline-flex min-h-8 items-center gap-1.5 rounded-xl px-3.5 text-xs font-semibold transition hover:brightness-110 disabled:opacity-45"
				style="background: var(--c-amber); color: var(--c-bg)"
				onclick={() => void onLaunch()}
			>
				{#if slot.submitting}
					<Loader2 class="h-3.5 w-3.5 animate-spin" /> Starting…
				{:else}
					<Flame class="h-3.5 w-3.5" />
					Ignite TP{slot.tpSize} on {slot.selectedNodes.join(' + ') || 'Spark'}
				{/if}
			</button>
		{/if}
	</div>

	<!-- Live Job Output Log -->
	{#if liveJob}
		<div class="space-y-1.5">
			{#if liveJob.error && !isSignatureDismissed(dismissedJobErrorSig, liveJobErrorSig)}
				<AlertBanner
					tone="error"
					message={liveJob.error}
					autoHideMs={0}
					ondismiss={() => (dismissedJobErrorSig = liveJobErrorSig)}
				/>
			{/if}
			<pre
				use:autoScroll={{ watch: liveJob.log?.length ?? 0 }}
				class="max-h-52 overflow-auto whitespace-pre-wrap rounded-xl p-2.5 font-mono text-[10px] leading-relaxed"
				style="background: var(--c-bg); color: var(--c-subtext)">{(liveJob.log ?? []).join('\n') || 'Waiting for Ignition output…'}</pre>
		</div>
	{/if}
</div>
