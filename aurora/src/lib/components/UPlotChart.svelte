<script lang="ts">
	import { onMount, untrack } from 'svelte';
	import type uPlot from 'uplot';
	import { cluster } from '$lib/stores/cluster.svelte';
	import { fmtTs } from '$lib/format';

	export interface ChartSeriesSpec {
		label: string;
		color: string;
		fill?: string;
		unit?: string;
		width?: number;
	}

	let {
		title,
		subtitle = '',
		timestamps,
		seriesData,
		specs,
		height = 210,
		yMin,
		yMax,
		timeFormat = fmtTs,
		emptyLabel = 'Waiting for telemetry samples…'
	}: {
		title: string;
		subtitle?: string;
		timestamps: number[];
		seriesData: (number | null)[][];
		specs: ChartSeriesSpec[];
		height?: number;
		yMin?: number;
		yMax?: number;
		timeFormat?: (ms: number) => string;
		emptyLabel?: string;
	} = $props();

	let container = $state<HTMLDivElement | null>(null);
	let plot: uPlot | null = null;
	let uPlotCtor = $state<typeof uPlot | null>(null);
	let width = 480;
	let hover = $state<{
		leftPx: number;
		topPx: number;
		time: string;
		rows: { label: string; color: string; value: string }[];
	} | null>(null);

	function formatSeriesValue(s: ChartSeriesSpec, raw: number | null | undefined): string {
		if (raw == null || !Number.isFinite(raw)) return '—';
		const formatted = raw >= 100 ? raw.toFixed(0) : raw.toFixed(1);
		return `${formatted}${s.unit ?? ''}`;
	}

	function updateCursorTooltip(u: uPlot) {
		const idx = u.cursor.idx;
		if (idx == null || idx < 0 || timestamps[idx] == null || u.cursor.left == null || u.cursor.top == null) {
			hover = null;
			return;
		}
		const rows = specs.map((spec, i) => {
			const raw = u.data[i + 1]?.[idx];
			return { label: spec.label, color: spec.color, value: formatSeriesValue(spec, raw) };
		});
		// `cursor.left/top` are relative to `u.over`; convert to wrapper coordinates and keep the
		// fixed-width tooltip box inside the chart horizontally and vertically.
		const over = u.over;
		const offsetLeft = over.offsetLeft;
		const offsetTop = over.offsetTop;
		const plotWidth = over.clientWidth || u.width;
		const x = offsetLeft + u.cursor.left;
		const y = offsetTop + u.cursor.top;
		const estHeight = 34 + rows.length * 18;
		const clampTop = Math.max(0, Math.min(y, u.height - estHeight - 6));
		const wrapperWidth = container?.clientWidth ?? plotWidth + offsetLeft;
		const desiredLeft = x > offsetLeft + plotWidth / 2 ? x - 12 - 170 : x + 12;
		const boxLeft = Math.max(0, Math.min(desiredLeft, Math.max(0, wrapperWidth - 170)));
		hover = {
			leftPx: boxLeft,
			topPx: clampTop,
			time: timeFormat(timestamps[idx]),
			rows
		};
	}

	function toAlignedData(): uPlot.AlignedData {
		const xs = timestamps.map((t) => Math.floor(t / 1000));
		return [
			xs,
			...seriesData.map((col) => (col.length === xs.length ? col : xs.map(() => null)))
		];
	}

	function buildPlot(yLo?: number, yHi?: number) {
		if (!container || !uPlotCtor) return;
		plot?.destroy();
		plot = null;
		hover = null;

		const theme = cluster.activeTheme;
		const data = toAlignedData();

		const opts: uPlot.Options = {
			width: Math.max(240, width),
			height,
			cursor: {
				drag: { x: false, y: false },
				points: { show: false }
			},
			hooks: {
				setCursor: [
					(u) => {
						updateCursorTooltip(u);
					}
				]
			},
			scales: {
				x: { time: true },
				y:
					yLo !== undefined || yHi !== undefined
						? {
								auto: false,
								range: [yLo ?? 0, yHi ?? 100]
							}
						: {
								auto: true,
								range: (_u, min, max) => [Math.min(0, min ?? 0), Math.max(10, (max ?? 10) * 1.12)]
							}
			},
			axes: [
				{
					stroke: theme.muted,
					grid: { stroke: `${theme.border}33`, width: 1 },
					ticks: { stroke: `${theme.border}44`, width: 1 },
					font: '11px ui-monospace, SFMono-Regular, monospace'
				},
				{
					stroke: theme.muted,
					grid: { stroke: `${theme.border}33`, width: 1 },
					ticks: { stroke: `${theme.border}44`, width: 1 },
					size: 52,
					font: '11px ui-monospace, SFMono-Regular, monospace'
				}
			],
			series: [
				{},
				...specs.map((s) => ({
					label: s.label,
					stroke: s.color,
					fill: s.fill,
					width: s.width ?? 2,
					points: { show: false },
					value: (_u: uPlot, raw: number | null) => formatSeriesValue(s, raw)
				}))
			]
		};

		plot = new uPlotCtor(opts, data, container);
	}

	onMount(() => {
		let ro: ResizeObserver | null = null;
		let alive = true;

		void import('uplot').then((mod) => {
			if (!alive) return;
			if (container) {
				width = Math.max(240, Math.floor(container.clientWidth));
				ro = new ResizeObserver((entries) => {
					const w = Math.floor(entries[0]?.contentRect.width ?? 0);
					if (w > 120 && Math.abs(w - width) > 2) {
						width = w;
						plot?.setSize({ width: w, height });
					}
				});
				ro.observe(container);
			}
			uPlotCtor = mod.default;
		});

		return () => {
			alive = false;
			ro?.disconnect();
			plot?.destroy();
			plot = null;
		};
	});

	let hasData = $derived.by(() => {
		void cluster.historyVersion;
		return timestamps.length >= 2;
	});

	let specSig = $derived(
		specs
			.map((s) => `${s.label}:${s.color}:${s.fill ?? ''}:${s.unit ?? ''}:${s.width ?? 2}`)
			.join('|')
	);

	// Rebuild only when structural options (uPlot load, theme, dimensions, scale bounds, or specs)
	// change — never on 1 Hz data ticks (specSig is a string so Svelte value equality gates rebuilds).
	$effect(() => {
		const ctor = uPlotCtor;
		const el = container;
		const themeName = cluster.activeTheme.name;
		const h = height;
		const yLo = yMin;
		const yHi = yMax;
		const ready = hasData;
		void specSig;
		if (!ready) {
			untrack(() => {
				plot?.destroy();
				plot = null;
				hover = null;
			});
			return;
		}
		if (ctor && el && themeName && h > 0) {
			untrack(() => buildPlot(yLo, yHi));
		}
	});

	// Fast Canvas redraw on 1 Hz data updates (including in-place mutated GroupSeries via historyVersion).
	$effect(() => {
		void cluster.historyVersion;
		if (!hasData) return;
		const data = toAlignedData();
		if (plot) {
			plot.setData(data);
		}
	});
</script>

<div class="cockpit-card p-3.5 sm:p-4">
	<div class="mb-2 flex flex-wrap items-baseline justify-between gap-x-2 gap-y-0.5">
		<h3 class="shrink-0 text-xs font-bold tracking-wider uppercase" style="color: var(--c-subtext)">
			{title}
		</h3>
		{#if subtitle}
			<span class="min-w-0 break-words font-mono text-[11px] sm:truncate" style="color: var(--c-muted)" title={subtitle}>
				{subtitle}
			</span>
		{/if}
	</div>
	<div class="relative w-full">
		<div
			bind:this={container}
			class="w-full overflow-hidden"
			class:invisible={!hasData}
			style={!hasData ? `height: ${height}px` : undefined}
		></div>
		{#if !hasData}
			<div
				class="absolute inset-0 flex items-center justify-center text-xs"
				style="color: var(--c-muted)"
			>
				{emptyLabel}
			</div>
		{/if}
		{#if hasData && hover}
			<div
				class="pointer-events-none absolute z-20 w-[170px] rounded-lg border px-2.5 py-1.5 font-mono text-[10.5px] shadow-lg backdrop-blur-sm"
				style="
					left: {hover.leftPx}px;
					top: {hover.topPx}px;
					background: color-mix(in srgb, var(--c-surface) 94%, transparent);
					border-color: color-mix(in srgb, var(--c-border) 70%, transparent);
					color: var(--c-text);
				"
			>
				<div class="mb-1 border-b pb-1 text-[10px] font-semibold" style="border-color: var(--c-border); color: var(--c-muted)">
					{hover.time}
				</div>
				<div class="space-y-0.5">
					{#each hover.rows as row, i (i)}
						<div class="flex items-center justify-between gap-3">
							<span class="flex items-center gap-1.5 truncate" style="color: var(--c-subtext)">
								<span class="h-2 w-2 shrink-0 rounded-sm" style="background: {row.color}"></span>
								<span class="truncate">{row.label}</span>
							</span>
							<span class="tabular font-semibold" style="color: var(--c-text)">{row.value}</span>
						</div>
					{/each}
				</div>
			</div>
		{/if}
	</div>
</div>
