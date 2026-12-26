<script lang="ts">
	import { Check, Palette, X } from '@lucide/svelte';
	import ModalShell from '$lib/components/ModalShell.svelte';
	import { cluster } from '$lib/stores/cluster.svelte';
	import { THEMES } from '$lib/themes';
</script>

<ModalShell
	open={cluster.themeModalOpen}
	onclose={() => cluster.cancelThemePicker()}
	ariaLabel="Color Themes"
	backdropClass="bg-black/65"
	panelClass="flex max-h-[88dvh] flex-col overflow-hidden sm:max-w-3xl"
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
					class="rounded-lg p-1.5 transition hover:bg-[color-mix(in_srgb,var(--c-text)_8%,transparent)]"
					onclick={() => cluster.cancelThemePicker()}
					aria-label="Close"
				>
					<X class="h-4 w-4" />
				</button>
			</div>

			<div
				class="grid grid-cols-1 divide-y overflow-x-hidden overflow-y-auto sm:grid-cols-2 sm:gap-1 sm:divide-y-0 sm:p-2"
				style="--tw-divide-color: color-mix(in srgb, var(--c-border) 28%, transparent)"
			>
				{#each THEMES as theme (theme.name)}
					{@const isSelected = (cluster.previewThemeName ?? cluster.themeName) === theme.name}
					{@const isSaved = cluster.themeName === theme.name}
					<button
						type="button"
						class="flex min-w-0 w-full flex-col justify-between gap-1.5 border-l-2 px-4 py-3 text-left transition sm:rounded-lg sm:border-l-0 sm:px-3.5"
						style="
							border-left-color: {isSelected ? 'var(--c-accent)' : 'transparent'};
							background: {isSelected ? 'color-mix(in srgb, var(--c-accent) 11%, var(--c-surface-alt))' : 'transparent'};
						"
						onmouseenter={() => cluster.setPreviewTheme(theme.name)}
						onfocus={() => cluster.setPreviewTheme(theme.name)}
						onclick={() => cluster.commitTheme(theme.name)}
					>
						<div class="flex min-w-0 items-center justify-between gap-2">
							<div class="flex min-w-0 items-center gap-2">
								<span
									class="truncate text-sm font-semibold"
									style="color: {isSelected ? 'var(--c-accent)' : 'var(--c-text)'}"
								>
									{theme.label}
								</span>
								{#if isSaved}
									<span
										class="inline-flex shrink-0 items-center gap-1 text-[11px] font-medium"
										style="color: var(--c-accent)"
									>
										<Check class="h-3 w-3" /> Active
									</span>
								{/if}
							</div>
							<div
								class="flex shrink-0 items-center gap-1 rounded px-1.5 py-1"
								style="background: {theme.bg}"
							>
								{#each theme.swatches as swatch}
									<span class="h-3 w-3 rounded-[3px]" style="background: {swatch}"></span>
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
				<span>Select a theme to apply</span>
				<button
					type="button"
					class="min-h-8 rounded-md px-3 py-1 font-medium transition hover:bg-[color-mix(in_srgb,var(--c-text)_8%,transparent)]"
					style="color: var(--c-subtext)"
					onclick={() => cluster.cancelThemePicker()}
				>
					Cancel
				</button>
			</div>
</ModalShell>
