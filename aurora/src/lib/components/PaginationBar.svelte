<script lang="ts">
	import { ChevronLeft, ChevronRight } from '@lucide/svelte';

	let {
		page = $bindable(1),
		pageSize = $bindable(12),
		total,
		label = 'items',
		pageSizes = [10, 12, 20, 50]
	}: {
		page: number;
		pageSize?: number;
		total: number;
		label?: string;
		pageSizes?: number[];
	} = $props();

	let minPageSize = $derived(pageSizes.length > 0 ? Math.min(...pageSizes) : pageSize);
	let totalPages = $derived(Math.max(1, Math.ceil(total / Math.max(1, pageSize))));
	let safePage = $derived(Math.min(Math.max(1, page), totalPages));
	let rangeStart = $derived(total === 0 ? 0 : (safePage - 1) * pageSize + 1);
	let rangeEnd = $derived(Math.min(total, safePage * pageSize));

	$effect(() => {
		if (page !== safePage) {
			page = safePage;
		}
	});
</script>

{#if total > minPageSize}
	<div
		class="flex flex-wrap items-center justify-between gap-2 border-t pt-3 text-xs"
		style="border-color: color-mix(in srgb, var(--c-border) 35%, transparent); color: var(--c-subtext)"
	>
		<span class="tabular font-mono text-[11px]" style="color: var(--c-muted)">
			Showing {rangeStart}–{rangeEnd} of {total} {label}
		</span>

		<div class="flex flex-wrap items-center gap-3">
			<label class="inline-flex items-center gap-1.5 text-[11px]" style="color: var(--c-muted)">
				<span>Per page</span>
				<select
					bind:value={pageSize}
					onchange={() => (page = 1)}
					class="rounded-md border px-2 py-1 font-mono text-[11px] outline-none"
					style="background: var(--c-bg); border-color: var(--c-border); color: var(--c-text)"
				>
					{#each pageSizes as size (size)}
						<option value={size}>{size}</option>
					{/each}
				</select>
			</label>

			<div class="inline-flex items-center gap-1">
				<button
					type="button"
					disabled={safePage <= 1}
					class="inline-flex h-8 w-8 items-center justify-center rounded-md transition hover:bg-[color-mix(in_srgb,var(--c-text)_8%,transparent)] disabled:opacity-35"
					style="color: var(--c-text)"
					onclick={() => (page = Math.max(1, safePage - 1))}
					aria-label="Previous page"
				>
					<ChevronLeft class="h-3.5 w-3.5" />
				</button>
				<span class="tabular px-1.5 font-mono text-[11px]" style="color: var(--c-text)">
					{safePage} / {totalPages}
				</span>
				<button
					type="button"
					disabled={safePage >= totalPages}
					class="inline-flex h-8 w-8 items-center justify-center rounded-md transition hover:bg-[color-mix(in_srgb,var(--c-text)_8%,transparent)] disabled:opacity-35"
					style="color: var(--c-text)"
					onclick={() => (page = Math.min(totalPages, safePage + 1))}
					aria-label="Next page"
				>
					<ChevronRight class="h-3.5 w-3.5" />
				</button>
			</div>
		</div>
	</div>
{/if}
