<script lang="ts">
	import { Flame, RefreshCw, Trash2, Zap } from '@lucide/svelte';
	import { page } from '$app/state';
	import FlareHeroCard from '$lib/components/FlareHeroCard.svelte';
	import NodeCard from '$lib/components/NodeCard.svelte';
	import UPlotChart from '$lib/components/UPlotChart.svelte';
	import { apiPost } from '$lib/api';
	import { cluster } from '$lib/stores/cluster.svelte';

	let nodeChartMetric = $state<'utilization' | 'temperature'>('utilization');
	let demoBusy = $state(false);

	const windows = [
		{ label: '5m', sec: 300 },
		{ label: '15m', sec: 900 },
		{ label: '1h', sec: 3600 }
	];

	let theme = $derived(cluster.activeTheme);
	let nodes = $derived(cluster.sortedNodes);
	let services = $derived(cluster.sample?.services ?? []);
	let ups = $derived(cluster.sample?.ups?.live ?? null);

	// Recompute uPlot arrays whenever historyVersion bumps
	let activeGroupSeries = $derived.by(() => {
		const _v = cluster.historyVersion;
		const name = cluster.activeGroupName;
		if (!name || _v < 0) return null;
		return cluster.groupSeries.get(name) ?? null;
	});

	let upsChartData = $derived.by(() => {
		const _v = cluster.historyVersion;
		if (_v < 0 || !cluster.upsSeries || cluster.upsSeries.at.length === 0) return null;
		const s = cluster.upsSeries;
		const hasWatts = s.load_w.some((v) => v != null);
		return {
			timestamps: s.at,
			hasWatts,
			values: hasWatts ? s.load_w : s.load_pct
		};
	});

	let upsOnBattery = $derived(ups?.on_battery === true || ups?.low_battery === true);
	let upsHighLoad = $derived(
		!upsOnBattery && ups?.connection_state === 'ok' && (ups.load_pct ?? 0) >= 80
	);

	let nodeChartData = $derived.by(() => {
		const _v = cluster.historyVersion;
		const entries = cluster.sortedNodes;
		if (entries.length === 0 || _v < 0) {
			return { timestamps: [] as number[], cols: [] as (number | null)[][], names: [] as string[] };
		}
		const first = cluster.nodeSeries.get(entries[0][0]);
		const timestamps = first?.at ?? [];
		const cols = entries.map(([n]) => {
			const s = cluster.nodeSeries.get(n);
			if (!s) return timestamps.map(() => null);
			return nodeChartMetric === 'utilization' ? s.utilization : s.temperature;
		});
		return { timestamps, cols, names: entries.map(([n]) => n) };
	});

	let nodePalette = $derived([theme.accent, theme.cyan, theme.ok, theme.violet, theme.coral, theme.blue]);

	async function toggleMockBusy() {
		demoBusy = !demoBusy;
		await apiPost('/api/mock/busy', { count: demoBusy ? 2 : 0 });
		cluster.pushToast(
			demoBusy ? 'warn' : 'ok',
			demoBusy
				? 'Simulated 2 active requests — try Stop or Switch to test Drain/Force!'
				: 'Cleared simulated active requests'
		);
	}
</script>

<div class="mx-auto max-w-7xl space-y-4 sm:space-y-5">
	<!-- Action Bar -->
	<div class="flex flex-wrap items-center justify-between gap-2">
		<div>
			<h1 class="text-lg font-bold tracking-tight sm:text-xl" style="color: var(--c-text)">
				Cluster Overview
			</h1>
			<p class="text-xs" style="color: var(--c-muted)">
				{nodes.length} node{nodes.length === 1 ? '' : 's'} ·
				{cluster.groups.filter((g) => g.state === 'running').length} running /
				{cluster.groups.length} saved group{cluster.groups.length === 1 ? '' : 's'}
			</p>
		</div>

		<div class="flex flex-wrap items-center gap-1.5 sm:gap-2">
			{#if ups}
				<a
					href="/system"
					class="tabular inline-flex min-h-8 items-center gap-1.5 rounded-md border px-2.5 font-mono text-xs font-medium transition hover:bg-[color-mix(in_srgb,var(--c-text)_6%,transparent)]"
					style="
						border-color: {upsOnBattery
						? 'color-mix(in srgb, var(--c-crimson) 60%, transparent)'
						: upsHighLoad
							? 'color-mix(in srgb, var(--c-coral) 55%, transparent)'
							: 'color-mix(in srgb, var(--c-border) 40%, transparent)'};
						background: {upsOnBattery
						? 'color-mix(in srgb, var(--c-crimson) 12%, transparent)'
						: 'transparent'};
						color: {upsOnBattery
						? 'var(--c-crimson)'
						: upsHighLoad
							? 'var(--c-coral)'
							: 'var(--c-subtext)'};
					"
					title={`Fleet Wall Power (UPS${ups.model ? ` · ${ups.model}` : ''}) — ${ups.status_label}${ups.battery_charge != null ? ` · Battery ${ups.battery_charge}%` : ''}`}
				>
					<Zap
						class="h-3.5 w-3.5 shrink-0"
						style="color: {upsOnBattery
							? 'var(--c-crimson)'
							: upsHighLoad
								? 'var(--c-coral)'
								: 'var(--c-muted)'}"
					/>
					{#if ups.connection_state === 'ok' && (ups.estimated_load_w != null || ups.load_pct != null)}
						<span>
							{#if ups.estimated_load_w != null}
								{Math.round(ups.estimated_load_w)} W{#if ups.load_pct != null}<span class="hidden sm:inline"> ({ups.load_pct}%)</span>{/if}
							{:else}
								{ups.load_pct}% UPS
							{/if}
						</span>
						<span class="hidden sm:inline" style="color: {upsOnBattery ? 'var(--c-crimson)' : 'var(--c-muted)'}">
							· {ups.on_battery === true ? `OB ${ups.battery_charge ?? '?'}%` : 'OL'}
						</span>
					{:else}
						<span>UPS: {ups.status_label}</span>
					{/if}
				</a>
			{/if}

			{#if page.data.mockMode}
				<button
					type="button"
					class="inline-flex min-h-8 items-center gap-1.5 rounded-md px-2.5 text-xs font-medium transition hover:bg-[color-mix(in_srgb,var(--c-text)_8%,transparent)]"
					style="
						background: {demoBusy ? 'color-mix(in srgb, var(--c-crimson) 12%, transparent)' : 'transparent'};
						color: {demoBusy ? 'var(--c-crimson)' : 'var(--c-subtext)'};
					"
					onclick={toggleMockBusy}
				>
					<Flame class="h-3.5 w-3.5" />
					{demoBusy ? 'Busy Traffic: ON' : 'Simulate Busy'}
				</button>
			{/if}

			<button
				type="button"
				class="inline-flex min-h-8 items-center gap-1.5 rounded-md px-2.5 text-xs font-medium transition hover:bg-[color-mix(in_srgb,var(--c-text)_8%,transparent)]"
				style="color: var(--c-subtext)"
				onclick={() => cluster.purgeCaches()}
			>
				<Trash2 class="h-3.5 w-3.5" style="color: var(--c-amber)" />
				Purge Cache
			</button>

			<button
				type="button"
				class="inline-flex min-h-8 items-center gap-1.5 rounded-md px-2.5 text-xs font-medium transition hover:bg-[color-mix(in_srgb,var(--c-text)_8%,transparent)]"
				style="color: var(--c-subtext)"
				onclick={() => cluster.refreshAll()}
				aria-label="Refresh cluster state"
			>
				<RefreshCw class="h-3.5 w-3.5" />
				<span class="hidden sm:inline">Refresh</span>
			</button>
		</div>
	</div>

	<!-- 4-Spark 2x2 Grid -->
	{#if nodes.length > 0}
		<div class="grid grid-cols-1 gap-3 xl:grid-cols-2">
			{#each nodes as [name, node] (name)}
				<NodeCard
					{name}
					{node}
					services={services.filter((s) => s.node === name)}
				/>
			{/each}
		</div>
	{:else}
		<div class="cockpit-card p-6 text-center text-sm" style="color: var(--c-muted)">
			Waiting for live telemetry from Uplink…
		</div>
	{/if}

	<!-- Flare Engine Hero Panel -->
	<FlareHeroCard />

	<!-- History Charts Section -->
	<div class="space-y-3">
		<div class="flex flex-wrap items-center justify-between gap-2">
			<h2 class="text-xs font-bold tracking-wider uppercase" style="color: var(--c-subtext)">
				Telemetry History (uPlot)
			</h2>

			<div class="flex flex-wrap items-center gap-2">
				<div class="flex items-center gap-1 rounded-xl p-1 text-xs" style="background: var(--c-surface)">
					<button
						type="button"
						aria-pressed={nodeChartMetric === 'utilization'}
						class="min-h-8 rounded-lg px-2.5 py-1 font-medium transition"
						style="
							background: {nodeChartMetric === 'utilization' ? 'var(--c-surface-alt)' : 'transparent'};
							color: {nodeChartMetric === 'utilization' ? 'var(--c-accent)' : 'var(--c-muted)'};
						"
						onclick={() => (nodeChartMetric = 'utilization')}
					>
						GPU %
					</button>
					<button
						type="button"
						aria-pressed={nodeChartMetric === 'temperature'}
						class="min-h-8 rounded-lg px-2.5 py-1 font-medium transition"
						style="
							background: {nodeChartMetric === 'temperature' ? 'var(--c-surface-alt)' : 'transparent'};
							color: {nodeChartMetric === 'temperature' ? 'var(--c-accent)' : 'var(--c-muted)'};
						"
						onclick={() => (nodeChartMetric = 'temperature')}
					>
						Temp °C
					</button>
				</div>

				<div class="flex items-center gap-1 rounded-xl p-1 text-xs" style="background: var(--c-surface)">
					{#each windows as w (w.sec)}
						<button
							type="button"
							aria-pressed={cluster.historyWindow === w.sec}
							class="min-h-8 rounded-lg px-2.5 py-1 font-mono font-medium transition"
							style="
								background: {cluster.historyWindow === w.sec ? 'var(--c-surface-alt)' : 'transparent'};
								color: {cluster.historyWindow === w.sec ? 'var(--c-accent)' : 'var(--c-muted)'};
							"
							onclick={() => cluster.refreshHistory(w.sec)}
						>
							{w.label}
						</button>
					{/each}
				</div>
			</div>
		</div>

		<div class="grid grid-cols-1 gap-3 lg:grid-cols-2">
			<UPlotChart
				title="Inference Throughput"
				subtitle={cluster.activeGroupName ?? 'no active group'}
				timestamps={activeGroupSeries?.at ?? []}
				seriesData={[
					activeGroupSeries?.generation_tps ?? [],
					activeGroupSeries?.prefill_tps ?? [],
					activeGroupSeries?.reused_tps ?? []
				]}
				specs={[
					{ label: 'Gen', color: theme.accent, fill: `${theme.accent}22`, unit: ' tok/s', width: 2 },
					{ label: 'Prefill', color: theme.cyan, unit: ' tok/s', width: 1.75 },
					{ label: 'Reuse', color: theme.ok, unit: ' tok/s', width: 1.5 }
				]}
			/>

			<UPlotChart
				title={nodeChartMetric === 'utilization' ? 'Node GPU Utilization' : 'Node GPU Temperature'}
				subtitle={`${nodes.length} Sparks`}
				timestamps={nodeChartData.timestamps}
				seriesData={nodeChartData.cols}
				specs={nodeChartData.names.map((n, idx) => ({
					label: n,
					color: nodePalette[idx % nodePalette.length],
					unit: nodeChartMetric === 'utilization' ? '%' : '°C',
					width: 1.75
				}))}
				yMin={nodeChartMetric === 'utilization' ? 0 : 25}
				yMax={nodeChartMetric === 'utilization' ? 100 : 95}
			/>
		</div>

		{#if ups && upsChartData}
			<UPlotChart
				title="Fleet Wall Power (UPS)"
				subtitle={[
					ups.model ?? 'UPS',
					ups.estimated_load_w != null
						? `${Math.round(ups.estimated_load_w)} W${ups.realpower_nominal_w ? ` / ${ups.realpower_nominal_w} W rated` : ''}`
						: ups.load_pct != null
							? `${ups.load_pct}% load`
							: null,
					ups.status_label,
					ups.battery_charge != null ? `Batt ${ups.battery_charge}%` : null
				]
					.filter(Boolean)
					.join(' · ')}
				timestamps={upsChartData.timestamps}
				seriesData={[upsChartData.values]}
				specs={[
					{
						label: upsChartData.hasWatts ? 'Wall Power' : 'UPS Load',
						color: ups.on_battery === true ? theme.crimson : theme.amber,
						fill: `${ups.on_battery === true ? theme.crimson : theme.amber}22`,
						unit: upsChartData.hasWatts ? ' W' : '%',
						width: 2
					}
				]}
				yMin={upsChartData.hasWatts ? undefined : 0}
				yMax={upsChartData.hasWatts ? undefined : 100}
			/>
		{/if}
	</div>
</div>
