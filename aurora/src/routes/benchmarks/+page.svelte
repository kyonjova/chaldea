<script lang="ts">
	import { onDestroy, onMount } from 'svelte';
	import {
		AlertTriangle,
		CheckCircle2,
		ChevronDown,
		ChevronUp,
		Copy,
		Gauge,
		History,
		Play,
		RefreshCw,
		SlidersHorizontal,
		Square,
		XCircle,
		Zap
	} from '@lucide/svelte';
	import { cluster } from '$lib/stores/cluster.svelte';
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

	let es: EventSource | null = null;
	let logEl = $state<HTMLDivElement | null>(null);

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

	$effect(() => {
		const _len = currentRun?.log?.length ?? 0;
		if (logEl && _len > 0 && isRunning) {
			logEl.scrollTop = logEl.scrollHeight;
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

	async function fetchBenchmark() {
		try {
			const res = await fetch('/api/benchmark');
			if (res.ok) {
				benchData = (await res.json()) as BenchmarkResponse;
			}
		} finally {
			loading = false;
		}
	}

	function connectStream() {
		es?.close();
		const src = new EventSource('/api/benchmark/stream');
		es = src;

		src.addEventListener('state', (ev) => {
			try {
				const run = JSON.parse((ev as MessageEvent).data) as BenchmarkRun;
				if (!benchData) return;
				const prev = benchData.current?.state;
				benchData = { ...benchData, current: run };
				if (run.state === 'running') {
					selectedRunId = run.id;
				} else if (prev === 'running') {
					void fetchBenchmark();
					if (run.state === 'succeeded') {
						cluster.pushToast('ok', `Benchmark #${run.id} completed`);
					} else if (run.state === 'cancelled') {
						cluster.pushToast('warn', `Benchmark #${run.id} cancelled`);
					} else if (run.state === 'failed') {
						cluster.pushToast('err', run.error || `Benchmark #${run.id} failed`);
					}
				}
			} catch {
				// Ignore
			}
		});

		src.addEventListener('line', (ev) => {
			try {
				const payload = JSON.parse((ev as MessageEvent).data) as { id: number; line: string };
				if (benchData?.current && benchData.current.id === payload.id) {
					const prev = benchData.current.log ?? [];
					benchData = {
						...benchData,
						current: {
							...benchData.current,
							log: [...prev.slice(-400), payload.line]
						}
					};
				}
			} catch {
				// Ignore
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

			const res = await fetch('/api/benchmark', {
				method: 'POST',
				headers: { 'Content-Type': 'application/json' },
				body: JSON.stringify(payload)
			});
			const data = (await res.json().catch(() => ({}))) as { error?: string; benchmark?: BenchmarkRun };
			if (!res.ok) {
				cluster.pushToast('err', data.error || `Benchmark failed (${res.status})`);
				return;
			}
			if (data.benchmark && benchData) {
				benchData = { ...benchData, current: data.benchmark };
				selectedRunId = data.benchmark.id;
			}
			cluster.pushToast('ok', `Started Astrolabe (${selectedSuites.join(', ')})`);
		} finally {
			submitting = false;
		}
	}

	async function cancelBenchmark() {
		const res = await fetch('/api/benchmark/cancel', { method: 'POST' });
		if (res.ok) {
			cluster.pushToast('warn', 'Benchmark cancellation requested');
		}
	}

	async function copyDiscordCard(text: string) {
		try {
			await navigator.clipboard.writeText(text);
			cluster.pushToast('ok', 'Copied Discord summary card!');
		} catch {
			cluster.pushToast('err', 'Clipboard copy failed');
		}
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

	function fmtTime(ms?: number | null): string {
		if (!ms) return '—';
		return new Date(ms).toLocaleTimeString([], { hour: '2-digit', minute: '2-digit', second: '2-digit' });
	}
</script>

<div class="mx-auto max-w-7xl space-y-4 sm:space-y-5">
	<!-- Header -->
	<div class="flex flex-wrap items-center justify-between gap-2">
		<div>
			<div class="flex flex-wrap items-center gap-2">
				<h1 class="text-lg font-bold tracking-tight sm:text-xl" style="color: var(--c-text)">
					Astrolabe Benchmarks
				</h1>
				{#if benchData?.version}
					<span class="cockpit-pill px-2.5 py-0.5 font-mono text-[11px]" style="color: var(--c-ok)">
						{benchData.version}
					</span>
				{:else if !loading && benchData && !benchData.available}
					<span
						class="rounded-full px-2.5 py-0.5 text-[11px] font-semibold"
						style="background: color-mix(in srgb, var(--c-crimson) 18%, transparent); color: var(--c-crimson)"
					>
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
			class="inline-flex min-h-9 items-center gap-1.5 rounded-xl border px-3 text-xs font-medium transition hover:bg-white/5"
			style="border-color: var(--c-border); color: var(--c-subtext)"
			onclick={() => fetchBenchmark()}
		>
			<RefreshCw class="h-3.5 w-3.5" />
			Refresh
		</button>
	</div>

	<!-- Last Crash OOM Badge -->
	{#if cluster.lastCrash}
		{@const cr = cluster.lastCrash}
		<div
			class="cockpit-card flex items-start gap-3 p-3.5 text-xs"
			style="border-color: var(--c-crimson); background: color-mix(in srgb, var(--c-crimson) 10%, var(--c-surface))"
		>
			<AlertTriangle class="mt-0.5 h-4 w-4 shrink-0" style="color: var(--c-crimson)" />
			<div>
				<span class="font-semibold" style="color: var(--c-text)">
					Recent crash on {cr.group}:
				</span>
				{#if cr.likely_oom}
					<span
						class="mx-1 rounded px-1.5 py-0.5 text-[10px] font-bold uppercase"
						style="background: var(--c-crimson); color: var(--c-bg)"
					>
						LIKELY OOM
					</span>
				{/if}
				<span style="color: var(--c-subtext)">{cr.reason}</span>
			</div>
		</div>
	{/if}

	<!-- Launch Configuration Card -->
	<section class="cockpit-card space-y-4 p-4 sm:p-5">
		<div class="flex flex-wrap items-center justify-between gap-2">
			<div class="flex flex-wrap items-center gap-1.5 text-xs">
				<span class="mr-1 font-semibold uppercase" style="color: var(--c-muted)">Presets:</span>
				<button
					type="button"
					class="cockpit-pill px-3 py-1 font-medium transition hover:bg-white/10"
					style="color: var(--c-text)"
					onclick={() => applyPreset('smoke')}
				>
					Smoke (15 checks)
				</button>
				<button
					type="button"
					class="cockpit-pill inline-flex items-center gap-1 px-3 py-1 font-medium transition hover:bg-white/10"
					style="color: var(--c-accent)"
					onclick={() => applyPreset('speed')}
				>
					<Zap class="h-3 w-3" />
					SPEED-Bench
				</button>
				<button
					type="button"
					class="cockpit-pill px-3 py-1 font-medium transition hover:bg-white/10"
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
						class="inline-flex min-h-10 items-center gap-1.5 rounded-xl border px-4 text-xs font-semibold transition hover:bg-white/10"
						style="border-color: var(--c-crimson); color: var(--c-crimson)"
						onclick={cancelBenchmark}
					>
						<Square class="h-3.5 w-3.5" />
						Cancel Run
					</button>
				{:else}
					<button
						type="button"
						class="inline-flex min-h-10 items-center gap-1.5 rounded-xl px-4 text-xs font-semibold transition hover:brightness-110 disabled:opacity-45"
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
		<div class="grid grid-cols-1 gap-3 sm:grid-cols-3">
			<div>
				<label class="mb-1 block text-xs font-medium" style="color: var(--c-subtext)" for="b-group">
					Target Serving Group
				</label>
				{#if servingGroups.length > 0}
					<select
						id="b-group"
						bind:value={targetGroup}
						class="min-h-10 w-full rounded-xl border px-3 text-xs font-medium outline-none"
						style="background: var(--c-bg); border-color: var(--c-border); color: var(--c-text)"
					>
						{#each servingGroups as g (g.name)}
							<option value={g.name}>{g.name} — {g.model ?? 'serving'}</option>
						{/each}
					</select>
				{:else}
					<div
						class="flex min-h-10 items-center rounded-xl border px-3 text-xs"
						style="background: var(--c-bg); border-color: color-mix(in srgb, var(--c-amber) 45%, transparent); color: var(--c-amber)"
					>
						No serving Flare group — start a model first
					</div>
				{/if}
			</div>

			<div>
				<span class="mb-1 block text-xs font-medium" style="color: var(--c-subtext)">Profile</span>
				<div class="grid grid-cols-4 gap-1 rounded-xl p-1" style="background: var(--c-bg)">
					{#each benchData?.catalog?.profiles ?? ['quick', 'c1', 'standard', 'full'] as p (p)}
						<button
							type="button"
							class="min-h-8 rounded-lg font-mono text-xs font-medium transition"
							style="
								background: {profile === p ? 'var(--c-surface-alt)' : 'transparent'};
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
				<div class="grid grid-cols-3 gap-1 rounded-xl p-1" style="background: var(--c-bg)">
					{#each benchData?.catalog?.thinking_modes ?? ['auto64', 'uncap', 'no-think'] as t (t)}
						<button
							type="button"
							class="min-h-8 rounded-lg font-mono text-xs font-medium transition"
							style="
								background: {thinking === t ? 'var(--c-surface-alt)' : 'transparent'};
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
		<div class="space-y-2.5">
			{#each suitesByCategory as [cat, list] (cat)}
				<div>
					<div class="mb-1.5 text-[11px] font-bold tracking-wider uppercase" style="color: var(--c-muted)">
						{categoryLabel(cat)}
					</div>
					<div class="flex flex-wrap gap-1.5">
						{#each list as s (s.id)}
							{@const active = selectedSuites.includes(s.id)}
							<button
								type="button"
								class="rounded-xl border px-3 py-1.5 text-xs font-medium transition"
								style="
									background: {active ? 'var(--c-surface-alt)' : 'var(--c-bg)'};
									border-color: {active ? 'var(--c-accent)' : 'color-mix(in srgb, var(--c-border) 35%, transparent)'};
									color: {active ? 'var(--c-accent)' : 'var(--c-subtext)'};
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
			<div class="rounded-xl border" style="background: var(--c-bg); border-color: color-mix(in srgb, var(--c-border) 40%, transparent)">
				<button
					type="button"
					class="flex w-full items-center justify-between px-3.5 py-2.5 text-xs font-semibold"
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
					<div class="space-y-3 border-t p-3.5 text-xs" style="border-color: color-mix(in srgb, var(--c-border) 30%, transparent)">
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
									class="min-h-9 w-full rounded-lg border px-3 font-mono outline-none"
									style="background: var(--c-surface); border-color: var(--c-border); color: var(--c-text)"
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
									class="min-h-9 w-full rounded-lg border px-3 font-mono outline-none"
									style="background: var(--c-surface); border-color: var(--c-border); color: var(--c-text)"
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
							<div class="mb-1.5" style="color: var(--c-muted)">
								Qualitative domains (leave empty for all 11):
							</div>
							<div class="flex flex-wrap gap-1.5">
								{#each SPEED_BENCH_DOMAINS as dom (dom)}
									{@const on = sbCategories.includes(dom)}
									<button
										type="button"
										class="rounded-lg border px-2.5 py-1 font-mono text-[11px] transition"
										style="
											background: {on ? 'var(--c-surface-alt)' : 'var(--c-surface)'};
											border-color: {on ? 'var(--c-cyan)' : 'transparent'};
											color: {on ? 'var(--c-cyan)' : 'var(--c-muted)'};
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
				style="background: color-mix(in srgb, var(--c-amber) 12%, var(--c-surface)); border-color: color-mix(in srgb, var(--c-amber) 35%, transparent)"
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
				bind:this={logEl}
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
				{@const run = inspectedRun}
				{@const p = run.parsed}
				<section class="cockpit-card space-y-4 p-4 sm:p-5">
					<div class="flex flex-wrap items-start justify-between gap-2">
						<div>
							<div class="flex flex-wrap items-center gap-2">
								<span class="inline-flex items-center gap-1.5 text-xs font-bold uppercase" style="color: var(--c-accent)">
									<Gauge class="h-3.5 w-3.5" />
									Run #{run.id}
								</span>
								<span
									class="rounded-full px-2 py-0.5 text-[11px] font-semibold uppercase"
									style="
										background: {run.state === 'succeeded'
										? 'color-mix(in srgb, var(--c-ok) 18%, transparent)'
										: run.state === 'running'
											? 'color-mix(in srgb, var(--c-amber) 18%, transparent)'
											: 'color-mix(in srgb, var(--c-crimson) 18%, transparent)'};
										color: {run.state === 'succeeded'
										? 'var(--c-ok)'
										: run.state === 'running'
											? 'var(--c-amber)'
											: 'var(--c-crimson)'};
									"
								>
									{run.state}
								</span>
								<span class="cockpit-pill px-2 py-0.5 font-mono text-[11px]" style="color: var(--c-subtext)">
									{run.profile} · {run.suites.join(', ')}
								</span>
							</div>
							<h2 class="mt-1 text-base font-bold" style="color: var(--c-text)">
								{run.model || run.group}
							</h2>
						</div>

						{#if run.discord_card}
							<button
								type="button"
								class="inline-flex min-h-9 items-center gap-1.5 rounded-xl border px-3 text-xs font-semibold transition hover:bg-white/5"
								style="border-color: var(--c-accent); color: var(--c-accent)"
								onclick={() => copyDiscordCard(run.discord_card!)}
							>
								<Copy class="h-3.5 w-3.5" />
								Copy Discord Card
							</button>
						{/if}
					</div>

					{#if run.error}
						<div
							class="rounded-xl border p-3 text-xs"
							style="background: color-mix(in srgb, var(--c-crimson) 12%, var(--c-bg)); border-color: var(--c-crimson); color: var(--c-crimson)"
						>
							{run.error}
						</div>
					{/if}

					<!-- Headline Digest -->
					{#if p?.headline && p.headline.length > 0}
						<div class="flex flex-wrap gap-2">
							{#each p.headline as h (h)}
								<div
									class="rounded-xl border px-3 py-1.5 font-mono text-xs"
									style="background: var(--c-bg); border-color: color-mix(in srgb, var(--c-border) 40%, transparent); color: var(--c-text)"
								>
									{h}
								</div>
							{/each}
						</div>
					{/if}

					<!-- Structured Cards -->
					{#if p}
						<div class="grid grid-cols-1 gap-3 sm:grid-cols-2">
							{#if p.smoke}
								<div class="rounded-xl p-3.5" style="background: var(--c-bg)">
									<div class="flex items-center justify-between">
										<span class="text-xs font-bold uppercase" style="color: var(--c-muted)">Smoke Checks</span>
										{#if p.smoke.ok}
											<CheckCircle2 class="h-4 w-4" style="color: var(--c-ok)" />
										{:else}
											<XCircle class="h-4 w-4" style="color: var(--c-crimson)" />
										{/if}
									</div>
									<div
										class="tabular mt-1 font-mono text-xl font-bold"
										style="color: {p.smoke.ok ? 'var(--c-ok)' : 'var(--c-crimson)'}"
									>
										{p.smoke.passed}/{p.smoke.total} {p.smoke.ok ? 'PASS' : 'FAIL'}
									</div>
								</div>
							{/if}

							{#if p.prefill}
								<div class="rounded-xl p-3.5" style="background: var(--c-bg)">
									<div class="text-xs font-bold uppercase" style="color: var(--c-muted)">Prefill</div>
									<div class="tabular mt-1 font-mono text-xl font-bold" style="color: var(--c-cyan)">
										{p.prefill.peak_prefill_tok_s?.toFixed(0) ?? '—'} <span class="text-xs font-normal" style="color: var(--c-muted)">tok/s</span>
									</div>
									<div class="tabular mt-0.5 font-mono text-[11px]" style="color: var(--c-subtext)">
										{p.prefill.points_ok}/{p.prefill.points_total} pts{#if p.prefill.prefix_cache_speedup_x} · {p.prefill.prefix_cache_speedup_x.toFixed(1)}× prefix{/if}
									</div>
								</div>
							{/if}

							{#if p.decode}
								<div class="rounded-xl p-3.5" style="background: var(--c-bg)">
									<div class="text-xs font-bold uppercase" style="color: var(--c-muted)">Decode</div>
									<div class="tabular mt-1 font-mono text-xl font-bold" style="color: var(--c-accent)">
										{p.decode.c1_tok_s?.toFixed(1) ?? '—'} <span class="text-xs font-normal" style="color: var(--c-muted)">c1 tok/s</span>
									</div>
									<div class="tabular mt-0.5 font-mono text-[11px]" style="color: var(--c-subtext)">
										peak agg {p.decode.peak_agg_tok_s?.toFixed(0) ?? '—'} tok/s{#if p.decode.mtp_acceptance_rate != null} · MTP {(p.decode.mtp_acceptance_rate * 100).toFixed(1)}%{/if}
									</div>
								</div>
							{/if}

							{#if p.mixed}
								<div class="rounded-xl p-3.5" style="background: var(--c-bg)">
									<div class="text-xs font-bold uppercase" style="color: var(--c-muted)">Mixed Traffic</div>
									<div class="tabular mt-1 font-mono text-xl font-bold" style="color: var(--c-violet)">
										{p.mixed.aggregate_tok_s.toFixed(1)} <span class="text-xs font-normal" style="color: var(--c-muted)">tok/s</span>
									</div>
									<div class="tabular mt-0.5 font-mono text-[11px]" style="color: var(--c-subtext)">
										{p.mixed.requests_ok} ok · {p.mixed.needle_checks_passed}/{p.mixed.needle_checks_total} needles
									</div>
								</div>
							{/if}
						</div>

						<!-- SPEED-Bench Detailed Section -->
						{#if p.speed_bench}
							{@const sb = p.speed_bench}
							<div class="space-y-3 rounded-xl p-3.5" style="background: var(--c-bg)">
								<div class="flex flex-wrap items-center justify-between gap-2">
									<div class="flex items-center gap-2 text-xs font-bold uppercase" style="color: var(--c-accent)">
										<Zap class="h-3.5 w-3.5" />
										NVIDIA SPEED-Bench
									</div>
									<div class="tabular flex flex-wrap gap-3 font-mono text-xs">
										{#if sb.macro_acceptance_len != null}
											<span style="color: var(--c-text)">macro τ=<strong>{sb.macro_acceptance_len.toFixed(2)}</strong></span>
										{/if}
										{#if sb.macro_mtp_acceptance_rate != null}
											<span style="color: var(--c-cyan)">MTP <strong>{(sb.macro_mtp_acceptance_rate * 100).toFixed(1)}%</strong></span>
										{/if}
										{#if sb.macro_decode_tok_s != null}
											<span style="color: var(--c-ok)"><strong>{sb.macro_decode_tok_s.toFixed(1)}</strong> tok/s</span>
										{/if}
									</div>
								</div>

								{#if sb.qualitative && sb.qualitative.length > 0}
									<div class="overflow-x-auto">
										<table class="w-full text-left font-mono text-xs">
											<thead>
												<tr class="border-b" style="border-color: color-mix(in srgb, var(--c-border) 35%, transparent); color: var(--c-muted)">
													<th class="py-1.5 pr-3">Domain</th>
													<th class="py-1.5 pr-3 text-right">τ</th>
													<th class="py-1.5 pr-3 text-right">MTP%</th>
													<th class="py-1.5 pr-3 text-right">Decode</th>
													<th class="py-1.5 text-right">TTFT</th>
												</tr>
											</thead>
											<tbody class="tabular">
												{#each sb.qualitative as row (row.category)}
													<tr class="border-b last:border-0" style="border-color: color-mix(in srgb, var(--c-border) 20%, transparent)">
														<td class="py-1.5 pr-3 font-semibold" style="color: var(--c-text)">{row.category}</td>
														<td class="py-1.5 pr-3 text-right" style="color: var(--c-accent)">
															{row.mean_acceptance_len?.toFixed(2) ?? '—'}
														</td>
														<td class="py-1.5 pr-3 text-right" style="color: var(--c-cyan)">
															{row.mtp_acceptance_rate != null ? `${(row.mtp_acceptance_rate * 100).toFixed(1)}%` : '—'}
														</td>
														<td class="py-1.5 pr-3 text-right" style="color: var(--c-ok)">
															{row.median_decode_tok_s?.toFixed(1) ?? row.aggregate_tok_s.toFixed(1)} tok/s
														</td>
														<td class="py-1.5 text-right" style="color: var(--c-muted)">
															{row.median_ttft_ms != null ? `${Math.round(row.median_ttft_ms)}ms` : '—'}
														</td>
													</tr>
												{/each}
											</tbody>
										</table>
									</div>
								{/if}
							</div>
						{/if}
					{/if}

					<!-- Discord Summary Card Preview -->
					{#if run.discord_card}
						<div class="rounded-xl p-3.5" style="background: var(--c-bg)">
							<div class="mb-1.5 text-[11px] font-bold uppercase" style="color: var(--c-muted)">
								Discord Card
							</div>
							<pre class="overflow-x-auto font-mono text-xs leading-relaxed whitespace-pre-wrap" style="color: var(--c-subtext)">{run.discord_card}</pre>
						</div>
					{/if}
				</section>
			{:else}
				<div class="cockpit-card p-8 text-center text-sm" style="color: var(--c-muted)">
					No benchmark runs recorded yet. Pick a preset above and click <strong>Run Benchmark</strong>.
				</div>
			{/if}
		</div>

		<!-- Run History Sidebar -->
		<aside class="cockpit-card flex flex-col gap-2.5 p-4">
			<div class="flex items-center gap-2 text-xs font-bold uppercase" style="color: var(--c-subtext)">
				<History class="h-3.5 w-3.5" style="color: var(--c-accent)" />
				Recent Runs ({history.length})
			</div>

			{#if history.length === 0}
				<p class="py-4 text-xs" style="color: var(--c-muted)">No completed runs yet.</p>
			{:else}
				<div class="space-y-2">
					{#each history as item (item.id)}
						{@const active = inspectedRun?.id === item.id}
						<button
							type="button"
							class="w-full rounded-xl border p-2.5 text-left text-xs transition"
							style="
								background: {active ? 'var(--c-surface-alt)' : 'var(--c-bg)'};
								border-color: {active ? 'var(--c-accent)' : 'color-mix(in srgb, var(--c-border) 35%, transparent)'};
							"
							onclick={() => (selectedRunId = item.id)}
						>
							<div class="flex items-center justify-between gap-2">
								<span class="font-mono font-semibold" style="color: var(--c-text)">
									#{item.id} · {item.group}
								</span>
								<span
									class="text-[10px] font-semibold uppercase"
									style="color: {item.state === 'succeeded' ? 'var(--c-ok)' : 'var(--c-crimson)'}"
								>
									{item.state}
								</span>
							</div>
							<div class="mt-0.5 truncate font-mono text-[11px]" style="color: var(--c-muted)">
								{item.suites.join(', ')} · {fmtTime(item.started_at)}
							</div>
						</button>
					{/each}
				</div>
			{/if}
		</aside>
	</div>
</div>
