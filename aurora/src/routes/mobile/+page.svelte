<script lang="ts">
	import { ArrowLeft, RotateCcw, Smartphone } from '@lucide/svelte';

	const presets = [
		{ name: 'S23 Ultra', width: 412, height: 915 },
		{ name: 'iPhone 15', width: 390, height: 844 },
		{ name: 'Compact', width: 360, height: 740 },
		{ name: 'Tablet', width: 768, height: 1024 }
	];

	let selected = $state(presets[0]);
	let landscape = $state(false);
	let frameKey = $state(0);

	let frameW = $derived(landscape ? selected.height : selected.width);
	let frameH = $derived(landscape ? selected.width : selected.height);
</script>

<div class="flex min-h-dvh flex-col items-center gap-4 p-4" style="background: var(--c-bg)">
	<header class="cockpit-card flex w-full max-w-4xl flex-wrap items-center justify-between gap-2 px-4 py-2.5 text-xs">
		<div class="flex items-center gap-2.5">
			<a
				href="/"
				class="inline-flex items-center gap-1.5 rounded-lg border px-2.5 py-1.5 font-medium transition hover:bg-white/5"
				style="border-color: var(--c-border); color: var(--c-text)"
			>
				<ArrowLeft class="h-3.5 w-3.5" />
				Desktop View
			</a>
			<span class="hidden items-center gap-1.5 font-semibold sm:inline-flex" style="color: var(--c-accent)">
				<Smartphone class="h-4 w-4" />
				Mobile Viewport Preview
			</span>
		</div>

		<div class="flex flex-wrap items-center gap-1.5">
			{#each presets as p (p.name)}
				<button
					type="button"
					class="rounded-lg px-2.5 py-1 font-medium transition"
					style="
						background: {selected.name === p.name ? 'var(--c-surface-alt)' : 'transparent'};
						color: {selected.name === p.name ? 'var(--c-accent)' : 'var(--c-muted)'};
						border: 1px solid {selected.name === p.name ? 'var(--c-accent)' : 'transparent'};
					"
					onclick={() => (selected = p)}
				>
					{p.name} ({p.width}×{p.height})
				</button>
			{/each}

			<button
				type="button"
				class="rounded-lg border px-2.5 py-1 font-medium transition hover:bg-white/5"
				style="border-color: var(--c-border); color: var(--c-subtext)"
				onclick={() => (landscape = !landscape)}
			>
				{landscape ? 'Portrait' : 'Landscape'}
			</button>

			<button
				type="button"
				class="rounded-lg border p-1.5 transition hover:bg-white/5"
				style="border-color: var(--c-border); color: var(--c-subtext)"
				onclick={() => frameKey++}
				title="Reload frame"
				aria-label="Reload frame"
			>
				<RotateCcw class="h-3.5 w-3.5" />
			</button>
		</div>
	</header>

	<div
		class="rounded-[2.25rem] border-[6px] p-1.5 shadow-2xl transition-all duration-200"
		style="
			background: #09090b;
			border-color: color-mix(in srgb, var(--c-border) 65%, transparent);
		"
	>
		{#key frameKey}
			<iframe
				src="/"
				title="Chaldea Aurora Mobile Preview"
				style="width: {frameW}px; height: min({frameH}px, calc(100dvh - 7.5rem));"
				class="block rounded-[1.75rem] border-0 bg-black"
			></iframe>
		{/key}
	</div>
</div>
