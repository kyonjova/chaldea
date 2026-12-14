<script lang="ts">
	import { untrack } from 'svelte';
	import {
		AlertTriangle,
		BookOpen,
		CheckCircle2,
		Copy,
		Flame,
		Loader2,
		Server,
		SlidersHorizontal,
		Square,
		Terminal,
		X
	} from '@lucide/svelte';
	import { apiGet, apiPost } from '$lib/api';
	import { autoScroll } from '$lib/actions/autoScroll';
	import ModalShell from '$lib/components/ModalShell.svelte';
	import StatusBadge from '$lib/components/StatusBadge.svelte';
	import { fmtBytes } from '$lib/format';
	import { cluster } from '$lib/stores/cluster.svelte';
	import type {
		IgnitionHelpResponse,
		IgnitionJob,
		IgnitionKind,
		IgnitionNodeCandidate,
		IgnitionValidateResponse,
		MultiNodePreview,
		RecipeCatalogItem
	} from '$lib/types';

	let {
		open = $bindable(false),
		recipe = null,
		validated = null,
		nodes = [],
		modelsDirShared = false,
		currentJob = null,
		onJobStarted,
		onCancelJob
	}: {
		open: boolean;
		recipe?: RecipeCatalogItem | null;
		validated?: IgnitionValidateResponse | null;
		nodes: IgnitionNodeCandidate[];
		modelsDirShared?: boolean;
		currentJob: IgnitionJob | null;
		onJobStarted: (job: IgnitionJob) => void;
		onCancelJob: () => void | Promise<void>;
	} = $props();

	let targetNode = $state('');
	let weightSource = $state<'local' | 'alias'>('alias');
	let kind = $state<IgnitionKind>('llm');
	let aliasModel = $state('');
	let localCheckpointDir = $state<string | null>(null);
	let supportsSingleNode = $state(true);
	let multiNodePreview = $state<MultiNodePreview | null>(null);

	// Structured flags matching `ignition export --help`
	let maxConcurrency = $state('');
	let prefillChunkSize = $state('');
	let autotuneEffort = $state<'default' | 'off' | 'audit'>('default');
	let compileWorkers = $state('');
	let lockGpuClocks = $state(false);
	let reuseWeights = $state(false);
	let noWeights = $state(false);
	let verbose = $state(true);
	let showAdvanced = $state(false);
	let extraArgsText = $state('');

	// Per-recipe `--help` output viewer
	let helpLoading = $state(false);
	let helpData = $state<IgnitionHelpResponse | null>(null);
	let helpError = $state<string | null>(null);
	let helpSeq = 0;

	// Inline multi-node command preview fetch when opened directly from a RecipesTab card
	let multiNodeLoading = $state(false);
	let multiNodeError = $state<string | null>(null);
	let multiNodeSeq = 0;

	let submitting = $state(false);
	let submitError = $state<string | null>(null);
	let wasOpen = false;

	let jobRunning = $derived(currentJob?.state === 'running');
	let selectedNodeInfo = $derived(nodes.find((n) => n.name === targetNode) ?? null);
	let localSourceAccessible = $derived(
		Boolean(localCheckpointDir && (modelsDirShared || !selectedNodeInfo || selectedNodeInfo.is_controller))
	);
	let effectiveModelArg = $derived(
		weightSource === 'local' && localSourceAccessible && localCheckpointDir
			? localCheckpointDir
			: aliasModel
	);
	let showJobCard = $derived(
		currentJob != null &&
			(currentJob.state === 'running' ||
				currentJob.model === aliasModel ||
				currentJob.model === localCheckpointDir ||
				(!recipe && !validated))
	);

	let extraTokens = $derived(
		extraArgsText
			.trim()
			.split(/\s+/)
			.filter(Boolean)
	);

	let commandPreview = $derived.by(() => {
		if (jobRunning && currentJob) return currentJob.command;
		const bin = kind === 'diffusion' ? 'ignition-diffusion' : 'ignition';
		const parts = [bin, 'export', effectiveModelArg || '<model>', '--gpus', '0'];
		if (maxConcurrency.trim()) parts.push('--max-concurrency', maxConcurrency.trim());
		if (prefillChunkSize.trim()) parts.push('--prefill-chunk-size', prefillChunkSize.trim());
		if (autotuneEffort !== 'default') parts.push('--autotune-effort', autotuneEffort);
		if (compileWorkers.trim()) parts.push('--compile-workers', compileWorkers.trim());
		if (lockGpuClocks) parts.push('--lock-gpu-clocks');
		if (reuseWeights) parts.push('--reuse-weights');
		if (noWeights) parts.push('--no-weights');
		if (verbose) parts.push('--verbose');
		for (const tok of extraTokens) parts.push(tok);
		return parts.join(' ');
	});

	// Fall back to alias if the operator switches to a remote Spark without shared models_dir.
	$effect(() => {
		if (weightSource === 'local' && !localSourceAccessible) {
			weightSource = 'alias';
		}
	});

	// Clear stale `--help` output when target node, binary kind, or model changes.
	let lastHelpScope = '';
	$effect(() => {
		const scope = `${targetNode}:${kind}:${aliasModel}`;
		if (scope !== lastHelpScope) {
			lastHelpScope = scope;
			helpSeq++;
			helpData = null;
			helpError = null;
			helpLoading = false;
		}
	});

	async function fetchMultiNodePreview(modelAlias: string) {
		multiNodeLoading = true;
		multiNodeError = null;
		const seq = ++multiNodeSeq;
		try {
			const res = await apiPost<IgnitionValidateResponse>(
				'/api/catalog/ignition/validate',
				{ model: modelAlias },
				{ fallbackError: 'Failed to generate multi-node rendezvous commands' }
			);
			if (seq !== multiNodeSeq) return;
			if (!res.ok) {
				multiNodeError = res.error;
				return;
			}
			multiNodePreview = res.data.multi_node_preview ?? null;
			if (!multiNodePreview) {
				multiNodeError = res.data.warnings?.[0] ?? res.data.summary;
			}
		} finally {
			if (seq === multiNodeSeq) multiNodeLoading = false;
		}
	}

	// Initialize form strictly on closed -> open transitions.
	$effect(() => {
		const isOpen = open;
		if (!isOpen) {
			wasOpen = false;
			helpSeq++;
			helpLoading = false;
			multiNodeSeq++;
			multiNodeLoading = false;
			return;
		}
		if (wasOpen) return;
		wasOpen = true;
		untrack(() => {
			submitError = null;
			helpData = null;
			helpError = null;
			helpLoading = false;
			helpSeq++;
			multiNodeError = null;
			multiNodeLoading = false;
			multiNodeSeq++;
			maxConcurrency = '';
			prefillChunkSize = '';
			autotuneEffort = 'default';
			compileWorkers = '';
			lockGpuClocks = false;
			reuseWeights = false;
			noWeights = false;
			verbose = true;
			showAdvanced = false;
			extraArgsText = '';

			const avail = nodes.length ? nodes : (validated?.nodes ?? []);
			const rec = avail.find((n) => n.recommended) ?? avail.find((n) => n.idle) ?? avail[0];
			let pickedNode = rec?.name ?? '';

			if (validated?.primary_match) {
				const m = validated.primary_match;
				kind = m.kind;
				aliasModel = m.alias;
				localCheckpointDir =
					validated.local_status === 'up_to_date' && validated.local_checkpoint_dir
						? validated.local_checkpoint_dir
						: null;
				supportsSingleNode = validated.single_node_managed;
				multiNodePreview = validated.multi_node_preview ?? null;
			} else if (recipe) {
				kind = recipe.modality === 'diffusion' || recipe.modality === 'omni' ? 'diffusion' : 'llm';
				aliasModel = recipe.alias;
				localCheckpointDir =
					recipe.local_status === 'up_to_date' && recipe.target_dir ? recipe.target_dir : null;
				supportsSingleNode = recipe.tp_sizes.length === 0 || recipe.tp_sizes.includes(1);
				multiNodePreview = null;
				if (!supportsSingleNode && recipe.alias) {
					void fetchMultiNodePreview(recipe.alias);
				}
			} else if (currentJob) {
				kind = currentJob.kind;
				aliasModel = currentJob.model;
				localCheckpointDir = null;
				supportsSingleNode = true;
				multiNodePreview = null;
				pickedNode = currentJob.node;
			}

			targetNode = pickedNode;
			const pickedInfo = avail.find((n) => n.name === pickedNode) ?? null;
			const canUseLocal = Boolean(
				localCheckpointDir && (modelsDirShared || !pickedInfo || pickedInfo.is_controller)
			);
			weightSource = canUseLocal ? 'local' : 'alias';
			lastHelpScope = `${pickedNode}:${kind}:${aliasModel}`;
		});
	});

	async function loadRecipeHelp() {
		if (!aliasModel.trim()) return;
		helpLoading = true;
		helpError = null;
		const seq = ++helpSeq;
		const params = new URLSearchParams({ model: aliasModel.trim(), kind });
		if (targetNode) params.set('node', targetNode);
		try {
			const res = await apiGet<IgnitionHelpResponse>(
				`/api/catalog/ignition/help?${params.toString()}`,
				{ fallbackError: 'Failed to inspect recipe flags' }
			);
			if (seq !== helpSeq) return;
			if (!res.ok) {
				helpError = res.error;
				helpData = null;
				return;
			}
			helpData = res.data;
		} finally {
			if (seq === helpSeq) helpLoading = false;
		}
	}

	async function startBuild() {
		if (!effectiveModelArg || !supportsSingleNode) return;
		submitting = true;
		submitError = null;
		try {
			const payload: Record<string, unknown> = {
				node: targetNode || undefined,
				model: effectiveModelArg,
				kind,
				autotune_effort: autotuneEffort,
				lock_gpu_clocks: lockGpuClocks,
				reuse_weights: reuseWeights,
				no_weights: noWeights,
				verbose,
				extra_args: extraTokens
			};
			if (maxConcurrency.trim()) {
				const n = Number.parseInt(maxConcurrency.trim(), 10);
				if (!Number.isFinite(n) || n <= 0) {
					submitError = 'max_concurrency must be a positive integer';
					return;
				}
				payload.max_concurrency = n;
			}
			if (prefillChunkSize.trim()) {
				const n = Number.parseInt(prefillChunkSize.trim(), 10);
				if (!Number.isFinite(n) || n <= 0 || n % 64 !== 0) {
					submitError = 'prefill_chunk_size must be a positive multiple of 64';
					return;
				}
				payload.prefill_chunk_size = n;
			}
			if (compileWorkers.trim()) {
				const n = Number.parseInt(compileWorkers.trim(), 10);
				if (!Number.isFinite(n) || n <= 0) {
					submitError = 'compile_workers must be a positive integer';
					return;
				}
				payload.compile_workers = n;
			}

			const res = await apiPost<{ job: IgnitionJob }>('/api/catalog/ignition/build', payload, {
				fallbackError: 'Failed to start Ignition build'
			});
			if (!res.ok) {
				submitError = res.error;
				return;
			}
			onJobStarted(res.data.job);
			cluster.pushToast('ok', `Started Ignition build #${res.data.job.id} on ${res.data.job.node}`);
		} finally {
			submitting = false;
		}
	}

	async function copyText(text: string) {
		await cluster.copyText(text, 'Copied command to clipboard');
	}
</script>

<ModalShell
	{open}
	busy={submitting}
	onclose={() => (open = false)}
	ariaLabel={`Ignite Native Core — ${aliasModel || 'Ignition'}`}
	panelClass="p-5 sm:max-w-3xl max-h-[90vh] overflow-y-auto"
>
	<div class="mb-4 flex items-center justify-between gap-2">
		<h2 class="flex items-center gap-2 text-base font-bold" style="color: var(--c-text)">
			<Flame class="h-4 w-4" style="color: var(--c-amber)" />
			Ignite Native Core — {aliasModel || 'Ignition'}
		</h2>
		<button
			type="button"
			disabled={submitting}
			class="rounded-lg p-1.5 transition hover:bg-white/5 disabled:opacity-45"
			style="color: var(--c-muted)"
			aria-label="Close modal"
			onclick={() => {
				if (!submitting) open = false;
			}}
		>
			<X class="h-4 w-4" />
		</button>
	</div>
	<div class="space-y-4">
		{#if !supportsSingleNode}
			<div
				class="space-y-2 rounded-xl border p-3 text-xs"
				style="border-color: color-mix(in srgb, var(--c-amber) 45%, transparent); background: color-mix(in srgb, var(--c-amber) 8%, transparent)"
			>
				<p class="flex items-center gap-1.5 font-semibold" style="color: var(--c-amber)">
					<AlertTriangle class="h-4 w-4 shrink-0" />
					Multi-Node Recipe (TP &gt; 1) — Copyable Commands
				</p>
				<p class="text-[11px]" style="color: var(--c-subtext)">
					Managed execution currently supports single-node (TP1) builds on any Spark. Run Rank 0 on
					the coordinator node and <code class="font-mono">ignition join</code> on each peer node:
				</p>
				{#if multiNodePreview}
					<div class="space-y-2 pt-1 font-mono text-[11px]">
						<div class="rounded-lg border p-2" style="border-color: var(--c-border); background: var(--c-bg)">
							<div class="mb-1 flex items-center justify-between">
								<span style="color: var(--c-cyan)">Rank 0 ({multiNodePreview.rank0_node})</span>
								<button
									type="button"
									class="inline-flex items-center gap-1 rounded border px-1.5 py-0.5 text-[10px]"
									style="border-color: var(--c-border); color: var(--c-subtext)"
									onclick={() => multiNodePreview && copyText(multiNodePreview.rank0_command)}
								>
									<Copy class="h-3 w-3" /> Copy
								</button>
							</div>
							<code class="break-all" style="color: var(--c-text)">{multiNodePreview.rank0_command}</code>
						</div>
						{#each multiNodePreview.peer_commands as pc (pc.node)}
							<div class="rounded-lg border p-2" style="border-color: var(--c-border); background: var(--c-bg)">
								<div class="mb-1 flex items-center justify-between">
									<span style="color: var(--c-subtext)">Rank {pc.rank} ({pc.node})</span>
									<button
										type="button"
										class="inline-flex items-center gap-1 rounded border px-1.5 py-0.5 text-[10px]"
										style="border-color: var(--c-border); color: var(--c-subtext)"
										onclick={() => copyText(pc.command)}
									>
										<Copy class="h-3 w-3" /> Copy
									</button>
								</div>
								<code class="break-all" style="color: var(--c-text)">{pc.command}</code>
							</div>
						{/each}
					</div>
				{:else if multiNodeLoading}
					<p class="flex items-center gap-1.5 text-[11px]" style="color: var(--c-muted)">
						<Loader2 class="h-3.5 w-3.5 animate-spin" />
						Generating Rank 0 + peer rendezvous commands for your cluster…
					</p>
				{:else if multiNodeError}
					<p class="text-[11px]" style="color: var(--c-crimson)">{multiNodeError}</p>
				{:else}
					<p class="text-[11px]" style="color: var(--c-muted)">
						Validate this model above to generate exact Rank 0 + peer rendezvous commands for your
						cluster nodes.
					</p>
				{/if}
			</div>
		{:else}
			<!-- Target Spark Node + Weight Source -->
			<div class="grid gap-3 sm:grid-cols-2">
				<label class="space-y-1 text-xs">
					<span class="flex items-center gap-1.5 font-semibold" style="color: var(--c-subtext)">
						<Server class="h-3.5 w-3.5" />
						Target Igniter Spark
					</span>
					<select
						bind:value={targetNode}
						disabled={jobRunning}
						class="min-h-9 w-full rounded-xl border px-3 font-mono text-xs outline-none"
						style="background: var(--c-bg); border-color: var(--c-border); color: var(--c-text)"
					>
						{#each nodes as n (n.name)}
							<option value={n.name}>
								{n.name}{n.is_controller ? ' (controller)' : ''} —
								{n.ignition_busy
									? 'ignition running'
									: !n.reachable
										? 'unreachable'
										: n.idle
											? 'idle'
											: `busy (${(n.busy_groups ?? []).join(', ')})`}
								{n.disk_free_bytes ? ` · ${fmtBytes(n.disk_free_bytes, 0)} free` : ''}
							</option>
						{/each}
					</select>
					<p class="text-[10px]" style="color: var(--c-muted)">
						Saves the compiled core directly into this Spark's <code class="font-mono">~/.cache/flare/cores</code>.
						Other Sparks keep serving undisturbed.
					</p>
				</label>

				<div class="space-y-1 text-xs">
					<span class="font-semibold" style="color: var(--c-subtext)">Checkpoint Weight Source</span>
					<div class="grid grid-cols-2 gap-1.5">
						<button
							type="button"
							disabled={!localSourceAccessible || jobRunning}
							class="rounded-xl border px-2.5 py-2 text-left text-[11px] transition disabled:opacity-45"
							style="
								border-color: {weightSource === 'local' ? 'var(--c-accent)' : 'var(--c-border)'};
								background: {weightSource === 'local' ? 'color-mix(in srgb, var(--c-accent) 12%, transparent)' : 'var(--c-bg)'};
								color: var(--c-text);
							"
							onclick={() => (weightSource = 'local')}
						>
							<div class="font-semibold">Local models_dir</div>
							<div class="truncate font-mono text-[10px]" style="color: var(--c-muted)">
								{!localCheckpointDir
									? 'Not downloaded'
									: localSourceAccessible
										? 'Up to date (no 2nd copy)'
										: 'Controller-only (use alias)'}
							</div>
						</button>
						<button
							type="button"
							disabled={jobRunning}
							class="rounded-xl border px-2.5 py-2 text-left text-[11px] transition"
							style="
								border-color: {weightSource === 'alias' ? 'var(--c-accent)' : 'var(--c-border)'};
								background: {weightSource === 'alias' ? 'color-mix(in srgb, var(--c-accent) 12%, transparent)' : 'var(--c-bg)'};
								color: var(--c-text);
							"
							onclick={() => (weightSource = 'alias')}
						>
							<div class="font-semibold">Recipe alias (HF cache)</div>
							<div class="truncate font-mono text-[10px]" style="color: var(--c-muted)">
								{aliasModel || 'alias'}
							</div>
						</button>
					</div>
				</div>
			</div>

			{#if selectedNodeInfo && !selectedNodeInfo.idle}
				<div
					class="flex items-center gap-2 rounded-xl border px-3 py-2 text-xs"
					style="border-color: color-mix(in srgb, var(--c-amber) 45%, transparent); color: var(--c-amber)"
				>
					<AlertTriangle class="h-4 w-4 shrink-0" />
					<span>
						<strong>{selectedNodeInfo.name}</strong> is currently busy
						({(selectedNodeInfo.busy_groups ?? []).join(', ') || (selectedNodeInfo.ignition_busy ? 'Ignition active' : 'unreachable')}).
						Pick an idle Spark or stop groups on {selectedNodeInfo.name} first.
					</span>
				</div>
			{/if}

			<!-- Structured Options -->
			<div class="grid gap-2.5 sm:grid-cols-4">
				<label class="space-y-1 text-[11px]">
					<span style="color: var(--c-muted)">--max-concurrency</span>
					<input
						bind:value={maxConcurrency}
						disabled={jobRunning}
						placeholder="recipe default"
						class="min-h-8 w-full rounded-lg border px-2.5 font-mono text-xs outline-none"
						style="background: var(--c-bg); border-color: var(--c-border); color: var(--c-text)"
					/>
				</label>
				<label class="space-y-1 text-[11px]">
					<span style="color: var(--c-muted)">--prefill-chunk-size</span>
					<input
						bind:value={prefillChunkSize}
						disabled={jobRunning}
						placeholder="e.g. 4096"
						class="min-h-8 w-full rounded-lg border px-2.5 font-mono text-xs outline-none"
						style="background: var(--c-bg); border-color: var(--c-border); color: var(--c-text)"
					/>
				</label>
				<label class="space-y-1 text-[11px]">
					<span style="color: var(--c-muted)">--autotune-effort</span>
					<select
						bind:value={autotuneEffort}
						disabled={jobRunning}
						class="min-h-8 w-full rounded-lg border px-2 font-mono text-xs outline-none"
						style="background: var(--c-bg); border-color: var(--c-border); color: var(--c-text)"
					>
						<option value="default">default</option>
						<option value="off">off (fast heuristic)</option>
						<option value="audit">audit (exhaustive)</option>
					</select>
				</label>
				<label class="space-y-1 text-[11px]">
					<span style="color: var(--c-muted)">--compile-workers</span>
					<input
						bind:value={compileWorkers}
						disabled={jobRunning}
						placeholder="auto"
						class="min-h-8 w-full rounded-lg border px-2.5 font-mono text-xs outline-none"
						style="background: var(--c-bg); border-color: var(--c-border); color: var(--c-text)"
					/>
				</label>
			</div>

			<div class="flex flex-wrap items-center gap-4 text-xs" style="color: var(--c-subtext)">
				<label class="inline-flex items-center gap-1.5">
					<input type="checkbox" bind:checked={verbose} disabled={jobRunning} />
					<span>--verbose</span>
				</label>
				<label class="inline-flex items-center gap-1.5">
					<input type="checkbox" bind:checked={lockGpuClocks} disabled={jobRunning} />
					<span>--lock-gpu-clocks</span>
				</label>
				<label class="inline-flex items-center gap-1.5">
					<input
						type="checkbox"
						checked={reuseWeights}
						disabled={jobRunning}
						onchange={(e) => {
							reuseWeights = e.currentTarget.checked;
							if (reuseWeights) noWeights = false;
						}}
					/>
					<span>--reuse-weights</span>
				</label>
				<label class="inline-flex items-center gap-1.5">
					<input
						type="checkbox"
						checked={noWeights}
						disabled={jobRunning}
						onchange={(e) => {
							noWeights = e.currentTarget.checked;
							if (noWeights) reuseWeights = false;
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
					{showAdvanced ? 'Hide' : 'Custom'} --flags
				</button>
			</div>

			{#if showAdvanced}
				<div class="space-y-1.5">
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
						bind:value={extraArgsText}
						disabled={jobRunning}
						placeholder="--mtp-draft-tokens 7 --speculative-token-capacity 128"
						class="min-h-9 w-full rounded-xl border px-3 font-mono text-xs outline-none"
						style="background: var(--c-bg); border-color: var(--c-border); color: var(--c-text)"
					/>
					{#if helpError}
						<p class="text-[11px]" style="color: var(--c-crimson)">{helpError}</p>
					{/if}
					{#if helpData}
						<div class="rounded-xl border p-2.5" style="border-color: var(--c-border); background: var(--c-bg)">
							<div class="mb-1 flex items-center justify-between text-[10px]" style="color: var(--c-muted)">
								<span class="font-mono">{helpData.command} (on {helpData.node})</span>
								{#if helpData.truncated}<span>truncated</span>{/if}
							</div>
							<pre
								class="max-h-44 overflow-auto whitespace-pre-wrap font-mono text-[10px] leading-relaxed"
								style="color: var(--c-subtext)">{helpData.output}</pre>
						</div>
					{/if}
				</div>
			{/if}

			<!-- Live Command Preview -->
			<div class="rounded-xl border p-2.5" style="border-color: var(--c-border); background: var(--c-bg)">
				<div class="mb-1 flex items-center justify-between text-[10px]" style="color: var(--c-muted)">
					<span class="flex items-center gap-1 font-semibold uppercase tracking-wide">
						<Terminal class="h-3 w-3" /> Command Preview ({targetNode || 'controller'})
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
			</div>

			{#if submitError}
				<div
					class="rounded-xl border px-3 py-2 text-xs"
					style="border-color: color-mix(in srgb, var(--c-crimson) 45%, transparent); color: var(--c-crimson)"
				>
					{submitError}
				</div>
			{/if}

			<div class="flex flex-wrap items-center justify-end gap-2">
				{#if jobRunning}
					<button
						type="button"
						class="inline-flex min-h-9 items-center gap-1.5 rounded-xl border px-3.5 text-xs font-semibold transition hover:bg-white/5"
						style="border-color: color-mix(in srgb, var(--c-crimson) 55%, transparent); color: var(--c-crimson)"
						onclick={() => void onCancelJob()}
					>
						<Square class="h-3.5 w-3.5" /> Cancel Build
					</button>
				{:else}
					<button
						type="button"
						disabled={submitting || !effectiveModelArg || (selectedNodeInfo != null && !selectedNodeInfo.idle)}
						class="inline-flex min-h-9 items-center gap-1.5 rounded-xl px-4 text-xs font-semibold transition hover:brightness-110 disabled:opacity-50"
						style="background: var(--c-amber); color: var(--c-bg)"
						onclick={() => void startBuild()}
					>
						{#if submitting}
							<Loader2 class="h-3.5 w-3.5 animate-spin" /> Starting…
						{:else}
							<Flame class="h-3.5 w-3.5" /> Ignite Core on {targetNode || 'controller'}
						{/if}
					</button>
				{/if}
			</div>
		{/if}

		<!-- Live / Recent Ignition Job Output -->
		{#if showJobCard && currentJob}
			<div class="space-y-2 rounded-xl border p-3" style="border-color: var(--c-border); background: var(--c-bg)">
				<div class="flex flex-wrap items-center justify-between gap-2 text-xs">
					<div class="flex items-center gap-2">
						<span class="font-bold" style="color: var(--c-text)">
							Job #{currentJob.id} · {currentJob.model}
						</span>
						<span class="font-mono text-[11px]" style="color: var(--c-muted)">on {currentJob.node}</span>
						<StatusBadge
							tone={currentJob.state === 'succeeded'
								? 'ok'
								: currentJob.state === 'running'
									? 'amber'
									: 'crimson'}
							size="xs"
						>
							{currentJob.state}
						</StatusBadge>
					</div>
					{#if currentJob.state === 'succeeded'}
						<a
							href="/models"
							class="inline-flex items-center gap-1 rounded-lg px-2.5 py-1 text-[11px] font-semibold"
							style="background: var(--c-ok); color: var(--c-bg)"
						>
							<CheckCircle2 class="h-3.5 w-3.5" /> Launch in Models
						</a>
					{/if}
				</div>
				{#if currentJob.error}
					<p class="text-[11px]" style="color: var(--c-crimson)">{currentJob.error}</p>
				{/if}
				<pre
					use:autoScroll={{ watch: currentJob.log?.length ?? 0 }}
					class="max-h-56 overflow-auto whitespace-pre-wrap rounded-lg p-2 font-mono text-[10px] leading-relaxed"
					style="background: var(--c-surface); color: var(--c-subtext)">{(currentJob.log ?? []).join('\n') || 'Waiting for Ignition output…'}</pre>
			</div>
		{/if}
	</div>
</ModalShell>
