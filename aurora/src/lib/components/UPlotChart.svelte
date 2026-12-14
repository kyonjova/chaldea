<script lang="ts">
	import { onMount, untrack } from 'svelte';
	import type uPlot from 'uplot';
	import { cluster } from '$lib/stores/cluster.svelte';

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
		yMax
	}: {
		title: string;
		subtitle?: string;
		timestamps: number[];
		seriesData: (number | null)[][];
		specs: ChartSeriesSpec[];
		height?: number;
		yMin?: number;
		yMax?: number;
	} = $props();

	let container = $state<HTMLDivElement | null>(null);
	let plot: uPlot | null = null;
	let uPlotCtor = $state<typeof uPlot | null>(null);
	let width = 480;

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

		const theme = cluster.activeTheme;
		const data = toAlignedData();

		const opts: uPlot.Options = {
			width: Math.max(240, width),
			height,
			cursor: {
				drag: { x: false, y: false }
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
					value: (_u: uPlot, raw: number | null) =>
						raw == null ? '—' : `${raw >= 100 ? raw.toFixed(0) : raw.toFixed(1)}${s.unit ?? ''}`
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
		void specSig;
		if (ctor && el && themeName && h > 0) {
			untrack(() => buildPlot(yLo, yHi));
		}
	});

	// Fast Canvas redraw on 1 Hz data updates (including in-place mutated GroupSeries via historyVersion).
	$effect(() => {
		void cluster.historyVersion;
		const data = toAlignedData();
		if (plot) {
			plot.setData(data);
		}
	});
</script>

<div class="cockpit-card p-3.5 sm:p-4">
	<div class="mb-2 flex items-baseline justify-between gap-2">
		<h3 class="text-xs font-bold tracking-wider uppercase" style="color: var(--c-subtext)">
			{title}
		</h3>
		{#if subtitle}
			<span class="font-mono text-[11px]" style="color: var(--c-muted)">{subtitle}</span>
		{/if}
	</div>
	<div bind:this={container} class="w-full overflow-hidden"></div>
</div>
