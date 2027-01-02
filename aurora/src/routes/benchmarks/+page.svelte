<script lang="ts">
	import { onDestroy, onMount } from 'svelte';
	import {
		ChevronDown,
		ChevronUp,
		History,
		Play,
		RefreshCw,
		SlidersHorizontal,
		Square,
		Zap
	} from '@lucide/svelte';
	import { autoScroll } from '$lib/actions/autoScroll';
	import { apiPost, fetchJsonOrNull } from '$lib/api';
	import AlertBanner from '$lib/components/AlertBanner.svelte';
	import BenchmarkReportView from '$lib/components/benchmarks/BenchmarkReportView.svelte';
	import { subscribeJobStream, type SseHandle } from '$lib/sse';
	import { cluster } from '$lib/stores/cluster.svelte';
	import { fmtTs } from '$lib/format';
	import type { BenchmarkResponse, BenchmarkRun, SuiteDescriptor } from '$lib/types';

	const SPEED_BENCH_DOMAINS = [
		'coding',
		'math',
		'rag',
		'reasoning',
		'summarization',
		'qa',
		'roleplay',
		'writing',
		'extraction',
		'humanities',
		'multilingual'
	];

	let benchData = $state<BenchmarkResponse | null>(null);
	let loading = $state(true);
	let selectedRunId = $state<number | null>(null);
	let submitting = $state(false);

	// Launch form state
	let targetGroup = $state<string>('');
	let profile = $state<string>('quick');
	let thinking = $state<string>('auto64');
	let selectedSuites = $state<string[]>(['smoke']);
	let showOptions = $state(false);

	// SPEED-Bench options
	let sbPerCategory = $state<number>(4);
	let sbMaxTokens = $state<number>(256);
	let sbSkipGated = $state<boolean>(true);
	let sbCategories = $state<string[]>([]);

	let es: SseHandle | null = null;

	let servingGroups = $derived(
		cluster.groups.filter((g) => g.state === 'running' && (cluster.sample?.groups[g.name]?.serving ?? g.launch?.serving))
	);

	let currentRun = $derived(benchData?.current ?? null);
	let isRunning = $derived(currentRun?.state === 'running');
	let history = $derived(benchData?.history ?? []);

	let inspectedRun = $derived.by<BenchmarkRun | null>(() => {
		if (selectedRunId != null) {
			if (currentRun?.id === selectedRunId) return currentRun;
			const found = history.find((r) => r.id === selectedRunId);
			if (found) return found;
		}
		return currentRun ?? history[0] ?? null;
	});

	let hasSpeedBench = $derived(
		selectedSuites.includes('speed-bench') || selectedSuites.includes('speed-bench-throughput')
	);

	let suitesByCategory = $derived.by(() => {
		const groups = new Map<string, SuiteDescriptor[]>();
		for (const s of benchData?.catalog?.suites ?? []) {
			const arr = groups.get(s.category) ?? [];
			arr.push(s);
			groups.set(s.category, arr);
		}
		return [...groups.entries()];
	});

	$effect(() => {
		if (!targetGroup && servingGroups.length > 0) {
			targetGroup = servingGroups[0].name;
		}
	});

	onMount(() => {
		void fetchBenchmark();
		connectStream();
	});

	onDestroy(() => {
		es?.close();
		es = null;
	});

	const EMPTY_CATALOG: BenchmarkResponse['catalog'] = {
		profiles: ['quick', 'c1', 'standard', 'full'],
		thinking_modes: ['auto64', 'uncap', 'no-think'],
		agg_modes: ['overlap', 'sustained'],
		suites: []
	};

	function applyCurrentRun(run: BenchmarkRun) {
		const wasNull = benchData === null;
		benchData = benchData
			? { ...benchData, current: run }
			: { available: true, catalog: EMPTY_CATALOG, current: run, history: [] };
		if (wasNull) void fetchBenchmark();
	}

	async function fetchBenchmark() {
		try {
			const data = await fetchJsonOrNull<BenchmarkResponse>('/api/benchmark');
			if (data) {
				const prevCur = benchData?.current;
				const keepStreamed =
					prevCur &&
					data.current &&
					prevCur.id === data.current.id &&
					prevCur.state !== 'running' &&
					data.current.state === 'running';
				benchData = keepStreamed ? { ...data, current: prevCur } : data;
			}
		} finally {
			loading = false;
		}
	}

	function connectStream() {
		es?.close();
		es = subscribeJobStream<BenchmarkRun>({
			url: '/api/benchmark/stream',
			maxLines: 400,
			getJob: () => benchData?.current ?? null,
			setJob: (run) => {
				applyCurrentRun(run);
			},
			beforeReconnect: () => cluster.ensureSessionAlive(),
			onState: (run, prev) => {
				if (run.state === 'running') {
					selectedRunId = run.id;
				} else if (prev?.state === 'running') {
					void fetchBenchmark();
					if (run.state === 'succeeded') {
						cluster.pushToast('ok', `Benchmark #${run.id} completed`);
					} else if (run.state === 'cancelled') {
						cluster.pushToast('warn', `Benchmark #${run.id} cancelled`);
					} else if (run.state === 'failed') {
						cluster.pushToast('err', run.error || `Benchmark #${run.id} failed`);
					}
				}
			}
		});
	}

	function toggleSuite(id: string) {
		if (selectedSuites.includes(id)) {
			if (selectedSuites.length > 1) {
				selectedSuites = selectedSuites.filter((s) => s !== id);
			}
		} else {
			selectedSuites = [...selectedSuites, id];
			if (id === 'speed-bench' || id === 'speed-bench-throughput') {
				showOptions = true;
			}
		}
	}

	function toggleSbCategory(cat: string) {
		if (sbCategories.includes(cat)) {
			sbCategories = sbCategories.filter((c) => c !== cat);
		} else {
			sbCategories = [...sbCategories, cat];
		}
	}

	function applyPreset(kind: 'smoke' | 'speed' | 'perf') {
		if (kind === 'smoke') {
			profile = 'quick';
			selectedSuites = ['smoke'];
			showOptions = false;
		} else if (kind === 'speed') {
			profile = 'quick';
			selectedSuites = ['speed-bench'];
			sbPerCategory = 4;
			sbMaxTokens = 256;
			sbSkipGated = true;
			showOptions = true;
		} else {
			profile = 'quick';
			selectedSuites = ['all'];
			showOptions = false;
		}
	}

	async function startBenchmark() {
		if (submitting || isRunning) return;
		submitting = true;
		try {
			const payload: Record<string, unknown> = {
				group: targetGroup || undefined,
				profile,
				suites: selectedSuites,
				thinking
			};
			if (hasSpeedBench) {
				payload.speed_bench_per_category = sbPerCategory;
				payload.speed_bench_max_tokens = sbMaxTokens;
				payload.speed_bench_skip_gated = sbSkipGated;
				if (sbCategories.length > 0) {
					payload.speed_bench_categories = sbCategories;
				}
			}

			const res = await apiPost<{ benchmark?: BenchmarkRun }>('/api/benchmark', payload, {
				fallbackError: 'Benchmark failed'
			});
			if (!res.ok) {
				cluster.pushToast('err', res.error);
				return;
			}
			if (res.data.benchmark) {
				applyCurrentRun(res.data.benchmark);
				selectedRunId = res.data.benchmark.id;
			}
			cluster.pushToast('ok', `Started Astrolabe (${selectedSuites.join(', ')})`);
		} finally {
			submitting = false;
		}
	}

	async function cancelBenchmark() {
		const res = await apiPost('/api/benchmark/cancel', undefined, {
			fallbackError: 'Benchmark cancel failed'
		});
		if (res.ok) {
			cluster.pushToast('warn', 'Benchmark cancellation requested');
		} else {
			cluster.pushToast('err', res.error);
		}
	}

	async function copyDiscordCard(text: string) {
		await cluster.copyText(text, 'Copied Discord summary card!');
	}

	function categoryLabel(cat: string): string {
		switch (cat) {
			case 'perf':
				return 'Performance';
			case 'specdec':
				return 'SpecDec / SPEED-Bench';
			case 'coding':
				return 'Coding';
			case 'eval':
				return 'Reasoning Evals';
			case 'agentic':
				return 'Agentic Tool Calling';
			default:
				return cat;
		}
	}
</script>

<div class="mx-auto max-w-7xl space-y-4 sm:space-y-5">
	<!-- Header -->
	<div class="flex flex-wrap items-center justify-between gap-2">
		<div>
			<div class="flex flex-wrap items-baseline gap-2">
				<h1 class="text-lg font-bold tracking-tight sm:text-xl" style="color: var(--c-text)">
					Astrolabe Benchmarks
				</h1>
				{#if benchData?.version}
					<span class="font-mono text-[11px]" style="color: var(--c-ok)">
						{benchData.version}
					</span>
				{:else if !loading && benchData && !benchData.available}
					<span class="font-mono text-[11px] font-semibold" style="color: var(--c-crimson)">
						astrolabe not found
					</span>
				{/if}
			</div>
			<p class="text-xs" style="color: var(--c-muted)">
				Smoke checks, prefill/decode sweeps, reasoning evals, and NVIDIA SPEED-Bench
			</p>
		</div>

		<button
			type="button"
			class="inline-flex min-h-9 items-center gap-1.5 px-2.5 text-xs font-medium transition hover:underline"
			style="color: var(--c-subtext)"
			onclick={() => fetchBenchmark()}
		>
			<RefreshCw class="h-3.5 w-3.5" />
			Refresh
		</button>
	</div>

	<!-- Last Crash OOM Badge -->
	{#if cluster.lastCrash}
		{@const cr = cluster.lastCrash}
		<AlertBanner tone="error" autoHideMs={0} ondismiss={() => void cluster.dismissCrash()}>
			<div>
				<span class="font-semibold" style="color: var(--c-text)">
					Recent crash on {cr.group}:
				</span>
				{#if cr.likely_oom}
					<span class="mx-1 font-mono text-[11px] font-bold uppercase" style="color: var(--c-crimson)">
						LIKELY OOM
					</span>
				{/if}
				<span style="color: var(--c-subtext)">{cr.reason}</span>
			</div>
		</AlertBanner>
	{/if}

	<!-- Launch Configuration Card -->
	<section class="cockpit-card space-y-4 p-4 sm:p-5">
		<div class="flex flex-wrap items-center justify-between gap-2">
			<div class="flex flex-wrap items-center gap-x-3 gap-y-1 text-xs">
				<span class="font-semibold uppercase" style="color: var(--c-muted)">Presets:</span>
				<button
					type="button"
					class="inline-flex min-h-8 items-center font-medium transition hover:underline"
					style="color: var(--c-text)"
					onclick={() => applyPreset('smoke')}
				>
					Smoke (15 checks)
				</button>
				<span style="color: var(--c-border)" aria-hidden="true">·</span>
				<button
					type="button"
					class="inline-flex min-h-8 items-center gap-1 font-medium transition hover:underline"
					style="color: var(--c-accent)"
					onclick={() => applyPreset('speed')}
				>
					<Zap class="h-3 w-3" />
					SPEED-Bench
				</button>
				<span style="color: var(--c-border)" aria-hidden="true">·</span>
				<button
					type="button"
					class="inline-flex min-h-8 items-center font-medium transition hover:underline"
					style="color: var(--c-cyan)"
					onclick={() => applyPreset('perf')}
				>
					Perf Sweep
				</button>
			</div>

			<div class="flex flex-wrap items-center gap-2">
				{#if isRunning}
					<button
						type="button"
						class="inline-flex min-h-9 items-center gap-1.5 rounded-lg border px-3.5 text-xs font-semibold transition hover:bg-[color-mix(in_srgb,var(--c-text)_8%,transparent)]"
						style="border-color: var(--c-crimson); color: var(--c-crimson)"
						onclick={cancelBenchmark}
					>
						<Square class="h-3.5 w-3.5" />
						Cancel Run
					</button>
				{:else}
					<button
						type="button"
						class="inline-flex min-h-9 items-center gap-1.5 rounded-lg px-4 text-xs font-semibold transition hover:brightness-110 disabled:opacity-45"
						style="background: var(--c-accent); color: var(--c-bg)"
						disabled={submitting || servingGroups.length === 0 || !benchData?.available}
						onclick={startBenchmark}
					>
						<Play class="h-3.5 w-3.5" />
						{submitting ? 'Starting…' : `Run Benchmark (${selectedSuites.length})`}
					</button>
				{/if}
			</div>
		</div>

		<!-- Target Group, Profile, Thinking -->
		<div
			class="grid grid-cols-1 gap-3 border-t pt-3.5 sm:grid-cols-3"
			style="border-color: color-mix(in srgb, var(--c-border) 35%, transparent)"
		>
			<div>
				<label class="mb-1 block text-xs font-medium" style="color: var(--c-subtext)" for="b-group">
					Target Serving Group
				</label>
				{#if servingGroups.length > 0}
					<select
						id="b-group"
						bind:value={targetGroup}
						class="min-h-9 w-full rounded-md border px-2.5 text-xs font-medium outline-none"
						style="background: var(--c-bg); border-color: var(--c-border); color: var(--c-text)"
					>
						{#each servingGroups as g (g.name)}
							<option value={g.name}>{g.name} — {g.model ?? 'serving'}</option>
						{/each}
					</select>
				{:else}
					<div
						class="flex min-h-9 items-center border-l-2 pl-2.5 text-xs"
						style="border-color: var(--c-amber); color: var(--c-amber)"
					>
						No serving Flare group — start a model first
					</div>
				{/if}
			</div>

			<div>
				<span class="mb-1 block text-xs font-medium" style="color: var(--c-subtext)">Profile</span>
				<div
					class="grid grid-cols-4 divide-x overflow-hidden rounded-md border"
					style="border-color: var(--c-border)"
				>
					{#each benchData?.catalog?.profiles ?? ['quick', 'c1', 'standard', 'full'] as p (p)}
						<button
							type="button"
							class="min-h-9 font-mono text-xs font-medium transition"
							style="
								border-color: color-mix(in srgb, var(--c-border) 45%, transparent);
								background: {profile === p ? 'color-mix(in srgb, var(--c-accent) 16%, var(--c-bg))' : 'var(--c-bg)'};
								color: {profile === p ? 'var(--c-accent)' : 'var(--c-muted)'};
							"
							onclick={() => (profile = p)}
						>
							{p}
						</button>
					{/each}
				</div>
			</div>

			<div>
				<span class="mb-1 block text-xs font-medium" style="color: var(--c-subtext)">Thinking Mode</span>
				<div
					class="grid grid-cols-3 divide-x overflow-hidden rounded-md border"
					style="border-color: var(--c-border)"
				>
					{#each benchData?.catalog?.thinking_modes ?? ['auto64', 'uncap', 'no-think'] as t (t)}
						<button
							type="button"
							class="min-h-9 font-mono text-xs font-medium transition"
							style="
								border-color: color-mix(in srgb, var(--c-border) 45%, transparent);
								background: {thinking === t ? 'color-mix(in srgb, var(--c-cyan) 16%, var(--c-bg))' : 'var(--c-bg)'};
								color: {thinking === t ? 'var(--c-cyan)' : 'var(--c-muted)'};
							"
							onclick={() => (thinking = t)}
						>
							{t}
						</button>
					{/each}
				</div>
			</div>
		</div>

		<!-- Suite Picker -->
		<div
			class="space-y-2.5 border-t pt-3.5"
			style="border-color: color-mix(in srgb, var(--c-border) 35%, transparent)"
		>
			{#each suitesByCategory as [cat, list] (cat)}
				<div>
					<div class="mb-1 text-[11px] font-bold tracking-wider uppercase" style="color: var(--c-muted)">
						{categoryLabel(cat)}
					</div>
					<div class="flex flex-wrap gap-x-3 gap-y-1">
						{#each list as s (s.id)}
							{@const active = selectedSuites.includes(s.id)}
							<button
								type="button"
								class="inline-flex min-h-8 items-center border-b-2 py-1 font-mono text-xs transition"
								style="
									border-color: {active ? 'var(--c-accent)' : 'transparent'};
									color: {active ? 'var(--c-accent)' : 'var(--c-subtext)'};
									font-weight: {active ? 600 : 400};
								"
								title={s.description}
								onclick={() => toggleSuite(s.id)}
							>
								{s.id}
							</button>
						{/each}
					</div>
				</div>
			{/each}
		</div>

		<!-- Collapsible SPEED-Bench Options -->
		{#if hasSpeedBench}
			<div
				class="border-t pt-3"
				style="border-color: color-mix(in srgb, var(--c-border) 35%, transparent)"
			>
				<button
					type="button"
					class="flex w-full items-center justify-between py-1 text-xs font-semibold"
					style="color: var(--c-text)"
					onclick={() => (showOptions = !showOptions)}
				>
					<span class="inline-flex items-center gap-2">
						<SlidersHorizontal class="h-3.5 w-3.5" style="color: var(--c-accent)" />
						SPEED-Bench Options
					</span>
					{#if showOptions}
						<ChevronUp class="h-4 w-4" style="color: var(--c-muted)" />
					{:else}
						<ChevronDown class="h-4 w-4" style="color: var(--c-muted)" />
					{/if}
				</button>

				{#if showOptions}
					<div class="mt-2.5 space-y-3 text-xs">
						<div class="grid grid-cols-1 gap-3 sm:grid-cols-3">
							<div>
								<label class="mb-1 block" style="color: var(--c-muted)" for="sb-per-cat">
									Prompts / domain (0 = full)
								</label>
								<input
									id="sb-per-cat"
									type="number"
									min={0}
									max={1000}
									bind:value={sbPerCategory}
									class="tabular min-h-9 w-full rounded-md border px-2.5 font-mono outline-none"
									style="background: var(--c-bg); border-color: var(--c-border); color: var(--c-text)"
								/>
							</div>
							<div>
								<label class="mb-1 block" style="color: var(--c-muted)" for="sb-max-tok">
									Max output tokens / turn
								</label>
								<input
									id="sb-max-tok"
									type="number"
									min={64}
									max={32768}
									bind:value={sbMaxTokens}
									class="tabular min-h-9 w-full rounded-md border px-2.5 font-mono outline-none"
									style="background: var(--c-bg); border-color: var(--c-border); color: var(--c-text)"
								/>
							</div>
							<div class="flex items-end pb-1.5">
								<label class="flex cursor-pointer items-center gap-2 select-none" style="color: var(--c-subtext)">
									<input type="checkbox" bind:checked={sbSkipGated} class="accent-[var(--c-accent)]" />
									<span>Skip gated HF rows</span>
								</label>
							</div>
						</div>

						<div>
							<div class="mb-1" style="color: var(--c-muted)">
								Qualitative domains (leave empty for all 11):
							</div>
							<div class="flex flex-wrap gap-x-3 gap-y-1">
								{#each SPEED_BENCH_DOMAINS as dom (dom)}
									{@const on = sbCategories.includes(dom)}
									<button
										type="button"
										class="border-b-2 py-0.5 font-mono text-[11px] transition"
										style="
											border-color: {on ? 'var(--c-cyan)' : 'transparent'};
											color: {on ? 'var(--c-cyan)' : 'var(--c-muted)'};
											font-weight: {on ? 600 : 400};
										"
										onclick={() => toggleSbCategory(dom)}
									>
										{dom}
									</button>
								{/each}
							</div>
						</div>
					</div>
				{/if}
			</div>
		{/if}
	</section>

	<!-- Live Runner Output (when running) -->
	{#if currentRun && currentRun.state === 'running'}
		<section class="cockpit-card overflow-hidden" style="border-color: var(--c-amber)">
			<div
				class="flex items-center justify-between border-b px-4 py-2.5 text-xs"
				style="border-color: color-mix(in srgb, var(--c-amber) 35%, transparent)"
			>
				<div class="flex items-center gap-2 font-semibold">
					<span class="h-2 w-2 animate-pulse rounded-full" style="background: var(--c-amber)"></span>
					<span style="color: var(--c-text)">Running #{currentRun.id}</span>
					<span class="font-mono" style="color: var(--c-accent)">
						{currentRun.group} · {currentRun.suites.join(', ')}
					</span>
				</div>
				<span class="font-mono" style="color: var(--c-muted)">live SSE</span>
			</div>
			<div
				use:autoScroll={{ watch: currentRun.log?.length ?? 0, enabled: isRunning }}
				class="max-h-60 overflow-y-auto p-3.5 font-mono text-[11.5px] leading-relaxed"
				style="background: var(--c-bg); color: var(--c-subtext)"
			>
				{#each currentRun.log ?? [] as line, i (i)}
					<div class="py-0.5 break-all whitespace-pre-wrap">{line}</div>
				{/each}
			</div>
		</section>
	{/if}

	<!-- Results + History Split -->
	<div class="grid grid-cols-1 gap-4 lg:grid-cols-[1fr_300px]">
		<!-- Inspected Run Results -->
		<div class="space-y-4">
			{#if inspectedRun}
				<BenchmarkReportView run={inspectedRun} oncopy={copyDiscordCard} />
			{:else}
				<div class="cockpit-card p-8 text-center text-sm" style="color: var(--c-muted)">
					No benchmark runs recorded yet. Pick a preset above and click <strong>Run Benchmark</strong>.
				</div>
			{/if}
		</div>

		<!-- Run History Sidebar -->
		<aside class="cockpit-card flex flex-col overflow-hidden">
			<div
				class="flex items-center gap-2 border-b px-4 py-3 text-xs font-bold uppercase"
				style="border-color: color-mix(in srgb, var(--c-border) 35%, transparent); color: var(--c-subtext)"
			>
				<History class="h-3.5 w-3.5" style="color: var(--c-accent)" />
				Recent Runs <span class="tabular">({history.length})</span>
			</div>

			{#if history.length === 0}
				<p class="px-4 py-6 text-xs" style="color: var(--c-muted)">No completed runs yet.</p>
			{:else}
				<div
					class="divide-y"
					style="border-color: color-mix(in srgb, var(--c-border) 30%, transparent)"
				>
					{#each history as item (item.id)}
						{@const active = inspectedRun?.id === item.id}
						<button
							type="button"
							class="w-full border-l-2 px-3.5 py-2.5 text-left text-xs transition"
							style="
								border-color: color-mix(in srgb, var(--c-border) 28%, transparent);
								border-left-color: {active ? 'var(--c-accent)' : 'transparent'};
								background: {active ? 'color-mix(in srgb, var(--c-surface-alt) 55%, transparent)' : 'transparent'};
							"
							onclick={() => (selectedRunId = item.id)}
						>
							<div class="flex items-center justify-between gap-2">
								<span class="tabular font-mono font-semibold" style="color: var(--c-text)">
									#{item.id} · {item.group}
								</span>
								<span
									class="font-mono text-[10px] font-semibold uppercase"
									style="color: {item.state === 'succeeded' ? 'var(--c-ok)' : 'var(--c-crimson)'}"
								>
									{item.state}
								</span>
							</div>
							<div class="tabular mt-0.5 truncate font-mono text-[11px]" style="color: var(--c-muted)">
								{item.suites.join(', ')} · {fmtTs(item.started_at)}
							</div>
						</button>
					{/each}
				</div>
			{/if}
		</aside>
	</div>
</div>
