<script lang="ts">
	import { Check, Palette, X } from '@lucide/svelte';
	import { cluster } from '$lib/stores/cluster.svelte';
	import { THEMES } from '$lib/themes';

	function handleKeydown(e: KeyboardEvent) {
		if (!cluster.themeModalOpen) return;
		if (e.key === 'Escape') {
			e.preventDefault();
			cluster.cancelThemePicker();
		}
	}
</script>

<svelte:window onkeydown={handleKeydown} />

{#if cluster.themeModalOpen}
	<div
		class="fixed inset-0 z-50 flex items-end justify-center bg-black/65 p-0 backdrop-blur-[2px] sm:items-center sm:p-4"
		role="dialog"
		aria-modal="true"
		aria-label="Color Themes"
	>
		<button
			type="button"
			class="fixed inset-0 cursor-default"
			aria-label="Close theme picker"
			onclick={() => cluster.cancelThemePicker()}
		></button>

		<div
			class="cockpit-card relative z-10 flex max-h-[88dvh] w-full flex-col overflow-hidden rounded-t-2xl sm:max-w-3xl sm:rounded-xl"
		>
			<div
				class="flex items-center justify-between border-b px-4 py-3"
				style="border-color: color-mix(in srgb, var(--c-border) 45%, transparent)"
			>
				<div class="flex items-center gap-2">
					<Palette class="h-4 w-4" style="color: var(--c-accent)" />
					<h2 class="text-sm font-semibold tracking-wide uppercase">Color Themes</h2>
					<span class="text-xs" style="color: var(--c-muted)">({THEMES.length} Corona palettes)</span>
				</div>
				<button
					type="button"
					class="rounded-lg p-1.5 transition hover:bg-white/10"
					onclick={() => cluster.cancelThemePicker()}
					aria-label="Close"
				>
					<X class="h-4 w-4" />
				</button>
			</div>

			<div class="grid grid-cols-1 gap-2.5 overflow-x-hidden overflow-y-auto p-3 sm:grid-cols-2 sm:p-4">
				{#each THEMES as theme (theme.name)}
					{@const isSelected = (cluster.previewThemeName ?? cluster.themeName) === theme.name}
					{@const isSaved = cluster.themeName === theme.name}
					<button
						type="button"
						class="flex min-w-0 w-full flex-col justify-between gap-2 rounded-xl border p-3 text-left transition"
						style="
							background: {isSelected ? 'var(--c-surface-alt)' : 'color-mix(in srgb, var(--c-bg) 55%, transparent)'};
							border-color: {isSelected ? 'var(--c-accent)' : 'color-mix(in srgb, var(--c-border) 35%, transparent)'};
						"
						onmouseenter={() => cluster.setPreviewTheme(theme.name)}
						onfocus={() => cluster.setPreviewTheme(theme.name)}
						onclick={() => cluster.commitTheme(theme.name)}
					>
						<div class="flex min-w-0 items-center justify-between gap-2">
							<div class="flex min-w-0 items-center gap-2">
								<span class="truncate text-sm font-semibold" style="color: var(--c-text)">
									{theme.label}
								</span>
								{#if isSaved}
									<span
										class="inline-flex shrink-0 items-center gap-1 rounded-full px-2 py-0.5 text-[10px] font-medium uppercase"
										style="background: color-mix(in srgb, var(--c-accent) 20%, transparent); color: var(--c-accent)"
									>
										<Check class="h-3 w-3" /> Active
									</span>
								{/if}
							</div>
							<div
								class="flex shrink-0 items-center gap-1 rounded-lg px-2 py-1"
								style="background: {theme.bg}; border: 1px solid {theme.border}55"
							>
								{#each theme.swatches as swatch}
									<span class="h-3.5 w-3.5 rounded-sm" style="background: {swatch}"></span>
								{/each}
							</div>
						</div>
						<p class="text-xs leading-snug" style="color: var(--c-muted)">
							{theme.desc}
						</p>
					</button>
				{/each}
			</div>

			<div
				class="pb-safe flex items-center justify-between border-t px-4 py-2.5 text-xs"
				style="border-color: color-mix(in srgb, var(--c-border) 45%, transparent); color: var(--c-muted)"
			>
				<span>Hover to preview live · Click to save</span>
				<button
					type="button"
					class="rounded-lg border px-3 py-1.5 font-medium transition hover:bg-white/5"
					style="border-color: var(--c-border); color: var(--c-text)"
					onclick={() => cluster.cancelThemePicker()}
				>
					Cancel
				</button>
			</div>
		</div>
	</div>
{/if}
