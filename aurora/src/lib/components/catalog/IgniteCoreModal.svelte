<script lang="ts">
	import { untrack } from 'svelte';
	import { Flame, Loader2, Plus, Server, Square, X } from '@lucide/svelte';
	import { apiPost } from '$lib/api';
	import ModalShell from '$lib/components/ModalShell.svelte';
	import IgniteSlotCard, {
		isLocalCheckpointAccessible,
		parseUnifiedTpSizes,
		type IgniteDraftSlot
	} from '$lib/components/catalog/IgniteSlotCard.svelte';
	import { cluster } from '$lib/stores/cluster.svelte';
	import type {
		IgnitionJob,
		IgnitionKind,
		IgnitionNodeCandidate,
		IgnitionPlacementOption,
		IgnitionValidateResponse,
		RecipeCatalogItem
	} from '$lib/types';

	let {
		open = $bindable(false),
		recipe = null,
		validated = null,
		recipes = [],
		nodes = [],
		placements = [],
		modelsDirShared = false,
		activeJobs = [],
		recentJobs = [],
		onJobStarted,
		onCancelJob
	}: {
		open: boolean;
		recipe?: RecipeCatalogItem | null;
		validated?: IgnitionValidateResponse | null;
		recipes?: RecipeCatalogItem[];
		nodes: IgnitionNodeCandidate[];
		placements?: IgnitionPlacementOption[];
		modelsDirShared?: boolean;
		activeJobs: IgnitionJob[];
		recentJobs?: IgnitionJob[];
		onJobStarted: (job: IgnitionJob) => void;
		onCancelJob: (jobId?: number) => void | Promise<void>;
	} = $props();

	let slots = $state<IgniteDraftSlot[]>([]);
	let nextSlotUid = 1;
	let launchingAll = $state(false);
	let wasOpen = false;

	let anySubmitting = $derived(launchingAll || slots.some((s) => s.submitting));

	// Map jobId -> live/recent IgnitionJob for fast lookup across active + finished jobs.
	let jobById = $derived.by(() => {
		const map = new Map<number, IgnitionJob>();
		for (const j of recentJobs) map.set(j.id, j);
		for (const j of activeJobs) map.set(j.id, j);
		return map;
	});

	// Running jobs not already bound to a draft slot card in this modal.
	let unboundActiveJobs = $derived.by(() => {
		const boundIds = new Set(slots.map((s) => s.launchedJobId).filter((id): id is number => id != null));
		return activeJobs.filter((j) => !boundIds.has(j.id));
	});

	// Set of Spark names currently occupied by running Ignition jobs (from live activeJobs OR nodes).
	let runningIgnSparks = $derived.by(() => {
		const set = new Set<string>();
		for (const j of activeJobs) {
			if (j.state !== 'running') continue;
			const list = j.nodes?.length ? j.nodes : [j.node];
			for (const n of list) set.add(n);
		}
		for (const n of nodes) {
			if (n.ignition_busy) set.add(n.name);
		}
		return set;
	});

	// Draft Spark assignments across all unlaunched slots (`sparkName -> slotIndex + 1`).
	let draftAssignedMap = $derived.by(() => {
		const map = new Map<string, number>();
		slots.forEach((s, idx) => {
			if (s.launchedJobId != null) return;
			for (const n of s.selectedNodes) map.set(n, idx + 1);
		});
		return map;
	});

	let allIdleNodes = $derived(
		nodes.filter((n) => n.reachable && (n.busy_groups?.length ?? 0) === 0 && !runningIgnSparks.has(n.name))
	);

	let remainingIdleNodes = $derived(
		allIdleNodes.filter((n) => !draftAssignedMap.has(n.name))
	);

	let remainingIdleCount = $derived(remainingIdleNodes.length);

	// Ready unlaunched draft slots that can be batch-launched with "Ignite All".
	let launchableDraftSlots = $derived(
		slots.filter(
			(s) =>
				s.launchedJobId == null &&
				!s.submitting &&
				s.model.trim().length > 0 &&
				s.selectedNodes.length === s.tpSize
		)
	);

	function availableNodesForSlot(uid: number): IgnitionNodeCandidate[] {
		const reservedByOthers = new Set<string>();
		for (const s of slots) {
			if (s.uid === uid || s.launchedJobId != null) continue;
			for (const n of s.selectedNodes) reservedByOthers.add(n);
		}
		return allIdleNodes.filter((n) => !reservedByOthers.has(n.name));
	}

	function computePlacementOptions(avail: IgnitionNodeCandidate[]): IgnitionPlacementOption[] {
		const availSet = new Set(avail.map((n) => n.name));
		const fromServer = placements.filter(
			(p) => p.nodes.length === p.tp_size && p.nodes.every((n) => availSet.has(n))
		);
		if (fromServer.length > 0) return fromServer;

		// Client-side contiguous fallback (preserves topology order from `nodes`) when server
		// placements aren't populated yet.
		const orderedNames = nodes.map((n) => n.name);
		const out: IgnitionPlacementOption[] = [];
		for (const n of avail) {
			out.push({ tp_size: 1, nodes: [n.name], roce_flag: null, transport_label: 'Single Spark' });
		}
		for (let tp = 2; tp <= avail.length; tp++) {
			const seen = new Set<string>();
			for (let start = 0; start <= orderedNames.length - tp; start++) {
				const slice = orderedNames.slice(start, start + tp);
				if (!slice.every((name) => availSet.has(name))) continue;
				const key = slice.join(',');
				if (seen.has(key)) continue;
				seen.add(key);
				const roce =
					tp === orderedNames.length && tp > 2
						? '--roce-ring'
						: tp >= 3
							? '--roce-chain'
							: null;
				const label =
					roce === '--roce-ring'
						? 'RoCE ring (--roce-ring)'
						: roce === '--roce-chain'
							? 'RoCE chain (--roce-chain)'
							: 'Direct CX-7';
				out.push({ tp_size: tp, nodes: slice, roce_flag: roce, transport_label: label });
			}
		}
		return out;
	}

	function pickBestPlacement(
		tp: number,
		avail: IgnitionNodeCandidate[]
	): { nodes: string[]; roceFlag: string | null } {
		const opts = computePlacementOptions(avail).filter((p) => p.tp_size === tp);
		if (opts.length > 0) {
			return { nodes: [...opts[0].nodes], roceFlag: opts[0].roce_flag ?? null };
		}
		if (tp === 1 && avail.length > 0) {
			return { nodes: [avail[0].name], roceFlag: null };
		}
		return { nodes: [], roceFlag: null };
	}

	function createSlotFromSpec(opts: {
		model: string;
		kind: IgnitionKind;
		supportedTpSizes: number[];
		preferredTp?: number | null;
		localCheckpointDir: string | null;
		avail: IgnitionNodeCandidate[];
	}): IgniteDraftSlot {
		const supported = opts.supportedTpSizes.length > 0 ? [...opts.supportedTpSizes].sort((a, b) => a - b) : [1];
		const maxAvail = opts.avail.length;
		let tp =
			opts.preferredTp && opts.preferredTp <= maxAvail
				? opts.preferredTp
				: (supported.find((t) => t <= maxAvail) ?? supported[0] ?? 1);
		const picked = pickBestPlacement(tp, opts.avail);
		const rank0Info = nodes.find((n) => n.name === picked.nodes[0]) ?? null;
		const canUseLocal = isLocalCheckpointAccessible(
			opts.localCheckpointDir,
			modelsDirShared,
			rank0Info
		);
		return {
			uid: nextSlotUid++,
			model: opts.model,
			kind: opts.kind,
			tpSize: tp,
			selectedNodes: picked.nodes,
			roceFlag: picked.roceFlag,
			localCheckpointDir: opts.localCheckpointDir,
			weightSource: canUseLocal ? 'local' : 'alias',
			supportedTpSizes: supported,
			maxConcurrency: '',
			prefillChunkSize: '',
			autotuneEffort: 'default',
			compileWorkers: '',
			transferStreams: '',
			tpSizesText: '',
			failOnDivergence: false,
			lockGpuClocks: false,
			reuseWeights: false,
			noWeights: false,
			verbose: true,
			extraArgsText: '',
			launchedJobId: null,
			submitting: false,
			submitError: null
		};
	}

	function createSlotFromJob(job: IgnitionJob): IgniteDraftSlot {
		const jobNodes = job.nodes?.length ? [...job.nodes] : [job.node];
		return {
			uid: nextSlotUid++,
			model: job.model,
			kind: job.kind,
			tpSize: job.tp_size ?? jobNodes.length,
			selectedNodes: jobNodes,
			roceFlag: job.roce_flag ?? null,
			localCheckpointDir: null,
			weightSource: 'alias',
			supportedTpSizes: [job.tp_size ?? jobNodes.length],
			maxConcurrency: '',
			prefillChunkSize: '',
			autotuneEffort: 'default',
			compileWorkers: '',
			transferStreams: '',
			tpSizesText: '',
			failOnDivergence: false,
			lockGpuClocks: false,
			reuseWeights: false,
			noWeights: false,
			verbose: true,
			extraArgsText: '',
			launchedJobId: job.id,
			submitting: false,
			submitError: null
		};
	}

	// Initialize stacked slots strictly on closed -> open transitions.
	$effect(() => {
		const isOpen = open;
		if (!isOpen) {
			wasOpen = false;
			return;
		}
		if (wasOpen) return;
		wasOpen = true;
		untrack(() => {
			launchingAll = false;
			const nextSlots: IgniteDraftSlot[] = [];
			// Keep any already-running active builds visible at the top of the workspace.
			for (const j of activeJobs) {
				if (j.state === 'running') {
					nextSlots.push(createSlotFromJob(j));
				}
			}

			const initAvail = allIdleNodes;
			if (validated?.primary_match) {
				const m = validated.primary_match;
				const localDir =
					validated.local_status === 'up_to_date' && validated.local_checkpoint_dir
						? validated.local_checkpoint_dir
						: null;
				nextSlots.push(
					createSlotFromSpec({
						model: m.alias,
						kind: m.kind,
						supportedTpSizes: m.tp_sizes,
						preferredTp: validated.recommended_tp ?? m.tp_sizes[0] ?? 1,
						localCheckpointDir: localDir,
						avail: initAvail
					})
				);
			} else if (recipe) {
				const kind: IgnitionKind =
					recipe.modality === 'diffusion' || recipe.modality === 'omni' ? 'diffusion' : 'llm';
				const localDir =
					recipe.local_status === 'up_to_date' && recipe.target_dir ? recipe.target_dir : null;
				nextSlots.push(
					createSlotFromSpec({
						model: recipe.alias,
						kind,
						supportedTpSizes: recipe.tp_sizes,
						preferredTp: recipe.tp_sizes.find((t) => t <= initAvail.length) ?? recipe.tp_sizes[0] ?? 1,
						localCheckpointDir: localDir,
						avail: initAvail
					})
				);
			} else if (nextSlots.length === 0) {
				// Opened via "View Live Logs" or direct workspace launch with no active job:
				// seed with latest recent job if any, otherwise a fresh configurable slot.
				const latest = recentJobs[0] ?? null;
				if (latest) {
					nextSlots.push(createSlotFromJob(latest));
				} else {
					const fallbackRecipe =
						recipes.find((r) => r.tp_sizes.length === 0 || r.tp_sizes.some((t) => t <= initAvail.length)) ??
						recipes[0];
					if (fallbackRecipe) {
						nextSlots.push(
							createSlotFromSpec({
								model: fallbackRecipe.alias,
								kind:
									fallbackRecipe.modality === 'diffusion' || fallbackRecipe.modality === 'omni'
										? 'diffusion'
										: 'llm',
								supportedTpSizes: fallbackRecipe.tp_sizes,
								preferredTp: 1,
								localCheckpointDir:
									fallbackRecipe.local_status === 'up_to_date' && fallbackRecipe.target_dir
										? fallbackRecipe.target_dir
										: null,
								avail: initAvail
							})
						);
					}
				}
			}

			slots = nextSlots;
		});
	});

	function addParallelSlot() {
		const avail = remainingIdleNodes;
		if (avail.length === 0) return;
		// Prefer a recipe whose TP fits the remaining idle Sparks (prefer TP1 or exact match).
		const fitting =
			recipes.find((r) => r.tp_sizes.includes(1)) ??
			recipes.find((r) => r.tp_sizes.some((t) => t <= avail.length)) ??
			recipes[0];
		const newSlot = fitting
			? createSlotFromSpec({
					model: fitting.alias,
					kind:
						fitting.modality === 'diffusion' || fitting.modality === 'omni' ? 'diffusion' : 'llm',
					supportedTpSizes: fitting.tp_sizes,
					preferredTp: fitting.tp_sizes.includes(1)
						? 1
						: (fitting.tp_sizes.find((t) => t <= avail.length) ?? 1),
					localCheckpointDir:
						fitting.local_status === 'up_to_date' && fitting.target_dir ? fitting.target_dir : null,
					avail
				})
			: createSlotFromSpec({
					model: '',
					kind: 'llm',
					supportedTpSizes: [1],
					preferredTp: 1,
					localCheckpointDir: null,
					avail
				});
		slots = [...slots, newSlot];
	}

	function removeSlot(uid: number) {
		slots = slots.filter((s) => s.uid !== uid);
	}

	function applyRecipeToSlot(slot: IgniteDraftSlot, hit: RecipeCatalogItem) {
		const avail = availableNodesForSlot(slot.uid);
		const kind: IgnitionKind =
			hit.modality === 'diffusion' || hit.modality === 'omni' ? 'diffusion' : 'llm';
		const supported = hit.tp_sizes.length > 0 ? [...hit.tp_sizes].sort((a, b) => a - b) : [1];
		const tp = supported.includes(slot.tpSize) && slot.tpSize <= avail.length
			? slot.tpSize
			: (supported.find((t) => t <= avail.length) ?? supported[0] ?? 1);
		const picked = pickBestPlacement(tp, avail);
		const localDir = hit.local_status === 'up_to_date' && hit.target_dir ? hit.target_dir : null;
		const rank0Info = nodes.find((n) => n.name === picked.nodes[0]) ?? null;
		const canUseLocal = isLocalCheckpointAccessible(localDir, modelsDirShared, rank0Info);
		slot.model = hit.alias;
		slot.kind = kind;
		slot.supportedTpSizes = supported;
		slot.tpSize = tp;
		slot.selectedNodes = picked.nodes;
		slot.roceFlag = picked.roceFlag;
		slot.localCheckpointDir = localDir;
		slot.weightSource = canUseLocal ? 'local' : 'alias';
		slot.submitError = null;
	}

	function changeSlotTp(slot: IgniteDraftSlot, tp: number) {
		const avail = availableNodesForSlot(slot.uid);
		const picked = pickBestPlacement(tp, avail);
		slot.tpSize = tp;
		slot.selectedNodes = picked.nodes;
		slot.roceFlag = picked.roceFlag;
		slot.submitError = null;
	}

	function changeSlotPlacement(slot: IgniteDraftSlot, nextNodes: string[], roceFlag: string | null) {
		slot.selectedNodes = nextNodes;
		slot.roceFlag = roceFlag;
		slot.submitError = null;
	}

	async function launchSlot(slot: IgniteDraftSlot): Promise<boolean> {
		const rank0Info = nodes.find((n) => n.name === slot.selectedNodes[0]) ?? null;
		const canUseLocal = isLocalCheckpointAccessible(
			slot.localCheckpointDir,
			modelsDirShared,
			rank0Info
		);
		const modelArg =
			slot.weightSource === 'local' && canUseLocal && slot.localCheckpointDir
				? slot.localCheckpointDir
				: slot.model.trim();
		if (!modelArg || slot.selectedNodes.length !== slot.tpSize) {
			slot.submitError = 'Select a model and valid idle Spark placement first';
			return false;
		}

		slot.submitting = true;
		slot.submitError = null;
		try {
			const extraTokens = slot.extraArgsText
				.trim()
				.split(/\s+/)
				.filter(Boolean);
			const payload: Record<string, unknown> = {
				nodes: slot.selectedNodes,
				tp_size: slot.tpSize,
				model: modelArg,
				kind: slot.kind,
				autotune_effort: slot.autotuneEffort,
				lock_gpu_clocks: slot.lockGpuClocks,
				reuse_weights: slot.reuseWeights,
				no_weights: slot.noWeights,
				verbose: slot.verbose,
				extra_args: extraTokens
			};
			if (slot.maxConcurrency.trim()) {
				const n = Number.parseInt(slot.maxConcurrency.trim(), 10);
				if (!Number.isFinite(n) || n <= 0) {
					slot.submitError = 'max_concurrency must be a positive integer';
					return false;
				}
				payload.max_concurrency = n;
			}
			if (slot.prefillChunkSize.trim()) {
				const n = Number.parseInt(slot.prefillChunkSize.trim(), 10);
				if (!Number.isFinite(n) || n <= 0 || n % 64 !== 0) {
					slot.submitError = 'prefill_chunk_size must be a positive multiple of 64';
					return false;
				}
				payload.prefill_chunk_size = n;
			}
			if (slot.compileWorkers.trim()) {
				const n = Number.parseInt(slot.compileWorkers.trim(), 10);
				if (!Number.isFinite(n) || n <= 0) {
					slot.submitError = 'compile_workers must be a positive integer';
					return false;
				}
				payload.compile_workers = n;
			}
			if (slot.tpSize > 1 && slot.transferStreams.trim()) {
				const n = Number.parseInt(slot.transferStreams.trim(), 10);
				if (!Number.isFinite(n) || n < 1 || n > 64) {
					slot.submitError = 'transfer_streams must be between 1 and 64';
					return false;
				}
				payload.transfer_streams = n;
			}
			if (slot.tpSizesText.trim()) {
				const parsedTp = parseUnifiedTpSizes(slot.tpSizesText);
				if (parsedTp.error) {
					slot.submitError = parsedTp.error;
					return false;
				}
				if (parsedTp.sizes.length > 0) {
					payload.tp = parsedTp.sizes;
				}
				if (slot.failOnDivergence) {
					if (parsedTp.sizes.length < 2) {
						slot.submitError = 'fail_on_divergence requires at least two distinct --tp sizes';
						return false;
					}
					payload.fail_on_divergence = true;
				}
			} else if (slot.failOnDivergence) {
				slot.submitError = 'fail_on_divergence requires at least two distinct --tp sizes';
				return false;
			}

			const res = await apiPost<{ job: IgnitionJob }>('/api/catalog/ignition/build', payload, {
				fallbackError: 'Failed to start Ignition build'
			});
			if (!res.ok) {
				slot.submitError = res.error;
				return false;
			}
			slot.launchedJobId = res.data.job.id;
			onJobStarted(res.data.job);
			cluster.pushToast(
				'ok',
				`Started Ignition TP${res.data.job.tp_size ?? slot.tpSize} build #${res.data.job.id} on ${(res.data.job.nodes ?? [res.data.job.node]).join(' + ')}`
			);
			return true;
		} finally {
			slot.submitting = false;
		}
	}

	async function launchAllSlots() {
		const targets = [...launchableDraftSlots];
		if (targets.length === 0) return;
		launchingAll = true;
		try {
			for (const s of targets) {
				await launchSlot(s);
			}
		} finally {
			launchingAll = false;
		}
	}

	let addHintText = $derived.by(() => {
		if (remainingIdleCount <= 0) return '';
		if (remainingIdleCount === 1) return '1 idle Spark remaining — fits TP1';
		if (remainingIdleCount === 2) return '2 idle Sparks remaining — fits TP1 or TP2';
		return `${remainingIdleCount} idle Sparks remaining — fits TP1..TP${remainingIdleCount}`;
	});
</script>

<ModalShell
	{open}
	busy={anySubmitting}
	onclose={() => (open = false)}
	ariaLabel="Ignition Core Builder Workspace"
	panelClass="p-5 sm:max-w-4xl max-h-[92vh] overflow-y-auto"
>
	<!-- Modal Header -->
	<div class="mb-3 flex flex-wrap items-center justify-between gap-2">
		<div>
			<h2 class="flex items-center gap-2 text-base font-bold" style="color: var(--c-text)">
				<Flame class="h-4 w-4" style="color: var(--c-amber)" />
				Ignition Core Builder Workspace
			</h2>
			<p class="text-[11px]" style="color: var(--c-muted)">
				Run single-node or multi-node Ignition exports across idle Sparks — stack parallel builds on remaining free Sparks
			</p>
		</div>
		<div class="flex items-center gap-2">
			{#if launchableDraftSlots.length >= 2}
				<button
					type="button"
					disabled={anySubmitting}
					class="inline-flex min-h-8 items-center gap-1.5 rounded-xl px-3 text-xs font-semibold transition hover:brightness-110 disabled:opacity-45"
					style="background: var(--c-amber); color: var(--c-bg)"
					onclick={() => void launchAllSlots()}
				>
					{#if launchingAll}
						<Loader2 class="h-3.5 w-3.5 animate-spin" /> Launching…
					{:else}
						<Flame class="h-3.5 w-3.5" /> Ignite All ({launchableDraftSlots.length})
					{/if}
				</button>
			{/if}
			{#if activeJobs.length >= 2}
				<button
					type="button"
					class="inline-flex min-h-8 items-center gap-1 rounded-xl border px-2.5 text-xs font-semibold transition hover:bg-white/5"
					style="border-color: color-mix(in srgb, var(--c-crimson) 50%, transparent); color: var(--c-crimson)"
					onclick={() => void onCancelJob(undefined)}
				>
					<Square class="h-3 w-3" /> Cancel All ({activeJobs.length})
				</button>
			{/if}
			<button
				type="button"
				disabled={anySubmitting}
				class="rounded-lg p-1.5 transition hover:bg-white/5 disabled:opacity-45"
				style="color: var(--c-muted)"
				aria-label="Close modal"
				onclick={() => {
					if (!anySubmitting) open = false;
				}}
			>
				<X class="h-4 w-4" />
			</button>
		</div>
	</div>

	<!-- Cluster Spark Allocation Strip (scales to 4, 8, 16+ Sparks) -->
	<div
		class="mb-4 flex flex-wrap items-center justify-between gap-2 rounded-xl border px-3 py-2 text-[11px]"
		style="background: var(--c-bg); border-color: var(--c-border)"
	>
		<div class="flex flex-wrap items-center gap-1.5">
			<span class="mr-1 inline-flex items-center gap-1 font-semibold" style="color: var(--c-subtext)">
				<Server class="h-3.5 w-3.5" /> Cluster Sparks:
			</span>
			{#each nodes as n (n.name)}
				{@const isIgn = runningIgnSparks.has(n.name)}
				{@const draftSlotNo = draftAssignedMap.get(n.name)}
				{@const hasGroup = (n.busy_groups?.length ?? 0) > 0}
				<span
					class="inline-flex items-center gap-1 rounded-lg border px-2 py-0.5 font-mono text-[10px]"
					style="
						border-color: {isIgn
							? 'color-mix(in srgb, var(--c-amber) 55%, transparent)'
							: draftSlotNo
								? 'color-mix(in srgb, var(--c-cyan) 55%, transparent)'
								: !n.reachable || hasGroup
									? 'var(--c-border)'
									: 'color-mix(in srgb, var(--c-ok) 45%, transparent)'};
						background: {isIgn
							? 'color-mix(in srgb, var(--c-amber) 12%, transparent)'
							: draftSlotNo
								? 'color-mix(in srgb, var(--c-cyan) 12%, transparent)'
								: 'var(--c-surface)'};
						color: {isIgn
							? 'var(--c-amber)'
							: draftSlotNo
								? 'var(--c-cyan)'
								: !n.reachable || hasGroup
									? 'var(--c-muted)'
									: 'var(--c-ok)'};
					"
				>
					{n.name}
					{#if isIgn}
						· igniting{n.active_job_id ? ` #${n.active_job_id}` : ''}
					{:else if draftSlotNo}
						· Slot #{draftSlotNo}
					{:else if !n.reachable}
						· offline
					{:else if hasGroup}
						· {(n.busy_groups ?? []).join(',')}
					{:else}
						· idle
					{/if}
				</span>
			{/each}
		</div>
		<span class="font-mono text-[10px]" style="color: var(--c-muted)">
			{nodes.length - remainingIdleCount}/{nodes.length} allocated · {remainingIdleCount} idle free
		</span>
	</div>

	<!-- Stacked Ignition Slot Cards -->
	<div class="space-y-3">
		{#each unboundActiveJobs as job (job.id)}
			{@const roSlot = createSlotFromJob(job)}
			<IgniteSlotCard
				slot={roSlot}
				slotIndex={0}
				{recipes}
				{nodes}
				availableNodes={[]}
				placementOptions={[]}
				{modelsDirShared}
				liveJob={job}
				onSelectRecipe={() => {}}
				onChangeTp={() => {}}
				onChangePlacement={() => {}}
				onLaunch={() => {}}
				{onCancelJob}
			/>
		{/each}

		{#each slots as slot, idx (slot.uid)}
			{@const availForThis = availableNodesForSlot(slot.uid)}
			{@const optsForThis = computePlacementOptions(availForThis)}
			{@const boundJob = slot.launchedJobId != null ? (jobById.get(slot.launchedJobId) ?? null) : null}
			<IgniteSlotCard
				bind:slot={slots[idx]}
				slotIndex={idx}
				canRemove={slots.length > 1}
				{recipes}
				{nodes}
				availableNodes={availForThis}
				placementOptions={optsForThis}
				{modelsDirShared}
				liveJob={boundJob}
				onSelectRecipe={(hit) => applyRecipeToSlot(slots[idx], hit)}
				onChangeTp={(tp) => changeSlotTp(slots[idx], tp)}
				onChangePlacement={(ns, roce) => changeSlotPlacement(slots[idx], ns, roce)}
				onRemove={() => removeSlot(slot.uid)}
				onLaunch={async () => {
					await launchSlot(slots[idx]);
				}}
				{onCancelJob}
			/>
		{/each}

		<!-- Dashed Gray `+` Card: Appears Automatically Whenever Idle Sparks Remain -->
		{#if remainingIdleCount >= 1}
			<button
				type="button"
				disabled={anySubmitting}
				class="flex w-full items-center justify-center gap-2 rounded-2xl border-2 border-dashed px-4 py-4 text-xs font-semibold transition hover:bg-white/5 disabled:opacity-45"
				style="border-color: color-mix(in srgb, var(--c-muted) 45%, transparent); color: var(--c-subtext)"
				onclick={addParallelSlot}
			>
				<span
					class="inline-flex h-6 w-6 items-center justify-center rounded-full border"
					style="border-color: var(--c-border); background: var(--c-surface)"
				>
					<Plus class="h-3.5 w-3.5" />
				</span>
				<span>Add Parallel Ignition Build</span>
				<span class="font-mono text-[11px] font-normal" style="color: var(--c-muted)">
					({addHintText})
				</span>
			</button>
		{/if}
	</div>
</ModalShell>
