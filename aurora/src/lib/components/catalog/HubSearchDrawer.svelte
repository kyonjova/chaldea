<script lang="ts">
	import { untrack } from 'svelte';
	import { Download, Search, X } from '@lucide/svelte';
	import { apiGet } from '$lib/api';
	import AlertBanner from '$lib/components/AlertBanner.svelte';
	import ModalShell from '$lib/components/ModalShell.svelte';
	import { fmtTokens } from '$lib/format';
	import type { CatalogModelSearchResponse, CatalogSearchModelItem } from '$lib/types';

	let {
		open = $bindable(false),
		clusterPlatform = null,
		clusterGpus = null,
		onInspect,
		onDownload
	}: {
		open?: boolean;
		clusterPlatform?: string | null;
		clusterGpus?: number | null;
		onInspect: (repoId: string) => void;
		onDownload: (repoId: string) => void | Promise<void>;
	} = $props();

	let query = $state('');
	let tpFilter = $state<string>('');
	let topologyFilter = $state<'' | 'single-host' | 'multi-host'>('');
	let includeAll = $state(false);
	let loading = $state(false);
	let error = $state<string | null>(null);
	let result = $state<CatalogModelSearchResponse | null>(null);
	let loadedSearchKey = $state<string | null>(null);
	let inFlightSearchKey = $state<string | null>(null);
	let searchSeq = 0;

	let currentSearchKey = $derived(
		JSON.stringify([query.trim(), tpFilter, topologyFilter, includeAll])
	);
	let activeResult = $derived(
		result !== null && loadedSearchKey === currentSearchKey ? result : null
	);

	$effect(() => {
		if (!open) return;
		const key = untrack(() => currentSearchKey);
		const loaded = untrack(() => loadedSearchKey);
		const inFlight = untrack(() => inFlightSearchKey);
		if (inFlight === key) return;
		if (!untrack(() => result) || loaded !== key) {
			void runSearch();
		}
	});

	async function runSearch() {
		const seq = ++searchSeq;
		const trimmedQuery = query.trim();
		const key = JSON.stringify([trimmedQuery, tpFilter, topologyFilter, includeAll]);
		loading = true;
		inFlightSearchKey = key;
		error = null;
		if (loadedSearchKey !== key) {
			result = null;
			loadedSearchKey = null;
		}
		const params = new URLSearchParams();
		if (trimmedQuery) params.set('q', trimmedQuery);
		if (tpFilter) params.set('tp', tpFilter);
		if (topologyFilter) params.set('topology', topologyFilter);
		if (includeAll) params.set('all', 'true');
		const qs = params.toString();
		try {
			const res = await apiGet<CatalogModelSearchResponse>(
				`/api/catalog/models/search${qs ? `?${qs}` : ''}`,
				{ fallbackError: 'Hub search failed' }
			);
			if (seq !== searchSeq) return;
			if (!res.ok) {
				result = null;
				loadedSearchKey = null;
				error = res.error;
				return;
			}
			result = res.data;
			loadedSearchKey = key;
		} finally {
			if (seq === searchSeq) {
				loading = false;
				inFlightSearchKey = null;
			}
		}
	}

	function handleInspect(item: CatalogSearchModelItem) {
		open = false;
		onInspect(item.id);
	}

	function handleDownload(item: CatalogSearchModelItem) {
		open = false;
		void onDownload(item.id);
	}

	function metadataLine(item: CatalogSearchModelItem): string {
		const parts: string[] = [];
		if (item.title && !item.id.toLowerCase().includes(item.title.toLowerCase())) {
			parts.push(item.title);
		}
		if (item.publisher) parts.push(item.publisher);
		if (item.platforms && item.platforms.length > 0) {
			parts.push(item.platforms.join(', '));
		}
		if (item.verified === true) parts.push('Verified');
		if (item.gated === true) parts.push('Gated');
		return parts.join(' · ');
	}
</script>

<ModalShell
	{open}
	onclose={() => (open = false)}
	ariaLabel="Search Hugging Face FLARE Hub"
	panelClass="flex max-h-[92dvh] flex-col overflow-hidden p-0 sm:max-w-3xl"
>
	<!-- Header -->
	<div
		class="flex items-start justify-between gap-3 border-b px-5 py-4"
		style="border-color: color-mix(in srgb, var(--c-border) 40%, transparent)"
	>
		<div class="min-w-0 space-y-0.5">
			<h2 class="text-sm font-bold tracking-tight" style="color: var(--c-text)">
				Search FLARE Hub
			</h2>
			<p class="font-mono text-[11px]" style="color: var(--c-muted)">
				Hardware- &amp; TP-aware Hugging Face search via <code class="font-mono">
					flare models search
				</code>
				{#if clusterPlatform}
					· {clusterPlatform.toUpperCase()}{#if clusterGpus}
						· {clusterGpus} GPU{clusterGpus === 1 ? '' : 's'}{/if}
				{/if}
			</p>
		</div>
		<button
			type="button"
			class="inline-flex h-8 w-8 shrink-0 items-center justify-center rounded-md transition hover:bg-[color-mix(in_srgb,var(--c-text)_8%,transparent)]"
			style="color: var(--c-muted)"
			aria-label="Close Hub search"
			onclick={() => (open = false)}
		>
			<X class="h-4 w-4" />
		</button>
	</div>

	<!-- Search & Filter Bar -->
	<form
		class="space-y-2.5 border-b px-5 py-3.5"
		style="border-color: color-mix(in srgb, var(--c-border) 35%, transparent)"
		onsubmit={(e) => {
			e.preventDefault();
			void runSearch();
		}}
	>
		<div class="flex flex-col gap-2 sm:flex-row">
			<div class="relative flex-1">
				<Search
					class="pointer-events-none absolute top-1/2 left-2.5 h-3.5 w-3.5 -translate-y-1/2"
					style="color: var(--c-muted)"
				/>
				<input
					type="text"
					bind:value={query}
					aria-label="Search Hugging Face FLARE models"
					placeholder="Search FLARE cores (e.g. Qwen, Nemotron, FLUX)…"
					maxlength="128"
					class="min-h-9 w-full rounded-md border pr-3 pl-8 text-xs"
					style="background: var(--c-bg); border-color: var(--c-border); color: var(--c-text)"
				/>
			</div>
			<button
				type="submit"
				disabled={loading}
				class="inline-flex min-h-9 items-center justify-center gap-1.5 rounded-lg px-4 text-xs font-semibold transition hover:brightness-110 disabled:opacity-45"
				style="background: var(--c-accent); color: var(--c-bg)"
			>
				<Search class="h-3.5 w-3.5" />
				{loading ? 'Searching…' : 'Search'}
			</button>
		</div>

		<div class="flex flex-wrap items-center gap-x-4 gap-y-2 text-xs" style="color: var(--c-muted)">
			<label class="flex items-center gap-1.5">
				<span>TP:</span>
				<select
					bind:value={tpFilter}
					onchange={() => {
						if (tpFilter === '1' && topologyFilter === 'multi-host') {
							topologyFilter = '';
						}
						void runSearch();
					}}
					class="min-h-7 rounded-md border px-2 font-mono text-[11px]"
					style="background: var(--c-bg); border-color: var(--c-border); color: var(--c-text)"
				>
					<option value="">Auto ({clusterGpus ?? 'cluster'})</option>
					<option value="1">TP1</option>
					<option value="2">TP2</option>
					<option value="4">TP4</option>
					<option value="8">TP8</option>
				</select>
			</label>
			<label class="flex items-center gap-1.5">
				<span>Topology:</span>
				<select
					bind:value={topologyFilter}
					onchange={() => void runSearch()}
					class="min-h-7 rounded-md border px-2 font-mono text-[11px]"
					style="background: var(--c-bg); border-color: var(--c-border); color: var(--c-text)"
				>
					<option value="">Auto</option>
					<option value="single-host">single-host</option>
					<option value="multi-host" disabled={tpFilter === '1'}>multi-host</option>
				</select>
			</label>
			<label class="flex cursor-pointer items-center gap-1.5 select-none">
				<input
					type="checkbox"
					bind:checked={includeAll}
					onchange={() => void runSearch()}
					class="accent-[var(--c-accent)]"
				/>
				<span>Include incompatible (<code class="font-mono">--all</code>)</span>
			</label>
		</div>
	</form>

	<!-- Results Area -->
	<div class="pb-safe flex-1 overflow-y-auto px-5 py-3">
		{#if error}
			<div class="mb-3">
				<AlertBanner tone="error" message={error} ondismiss={() => (error = null)} />
			</div>
		{/if}

		{#if loading}
			<div
				class="font-mono text-xs {activeResult ? 'pb-2 text-left' : 'py-10 text-center'}"
				style="color: var(--c-muted)"
			>
				Querying Hugging Face FLARE catalog…
			</div>
		{/if}

		{#if activeResult && !activeResult.supported}
			<AlertBanner
				tone="warn"
				title="Hub search unavailable on installed HyperFlare"
				message={activeResult.reason ?? 'Requires HyperFlare v0.8.0+'}
				autoHideMs={0}
			/>
		{:else if activeResult}
			<div class={loading ? 'pointer-events-none opacity-50 transition-opacity' : ''}>
				<div
					class="tabular flex flex-wrap items-center justify-between gap-2 pb-2.5 font-mono text-[11px]"
					style="color: var(--c-muted)"
				>
					<span>
						{activeResult.models.length} model{activeResult.models.length === 1 ? '' : 's'}
						{#if activeResult.platform}· {activeResult.platform}{/if}
						{#if activeResult.tensor_parallel != null}· TP{activeResult.tensor_parallel}{/if}
						{#if activeResult.topology}· {activeResult.topology}{/if}
					</span>
					{#if typeof activeResult.hidden === 'number' && activeResult.hidden > 0}
						<span style="color: var(--c-subtext)">
							{activeResult.hidden} hidden by hardware filter
						</span>
					{/if}
				</div>

				{#if activeResult.models.length === 0}
					<div
						class="border-t py-10 text-center text-xs"
						style="border-color: color-mix(in srgb, var(--c-border) 35%, transparent); color: var(--c-muted)"
					>
						<p>No FLARE models matched this search and hardware filter.</p>
						<div class="mt-2.5 flex items-center justify-center gap-4">
							{#if !includeAll}
								<button
									type="button"
									class="font-semibold transition hover:underline"
									style="color: var(--c-accent)"
									onclick={() => {
										includeAll = true;
										void runSearch();
									}}
								>
									Retry with --all
								</button>
							{/if}
							{#if query.trim()}
								<button
									type="button"
									class="font-medium transition hover:underline"
									style="color: var(--c-subtext)"
									onclick={() => {
										query = '';
										void runSearch();
									}}
								>
									Clear query
								</button>
							{/if}
						</div>
					</div>
				{:else}
					<ul
						class="divide-y border-t"
						style="border-color: color-mix(in srgb, var(--c-border) 35%, transparent)"
					>
						{#each activeResult.models as item (item.id)}
							{@const meta = metadataLine(item)}
							<li class="flex flex-col justify-between gap-2 py-3 sm:flex-row sm:items-center">
								<div class="min-w-0 space-y-0.5">
									<div class="flex flex-wrap items-center gap-x-2 gap-y-0.5">
										<span
											class="break-all font-mono text-xs font-bold"
											style="color: var(--c-text)"
										>
											{item.id}
										</span>
									</div>
									{#if meta}
										<div class="font-mono text-[11px]" style="color: var(--c-muted)">
											{meta}
										</div>
									{/if}
									{#if item.description}
										<p class="line-clamp-1 text-xs" style="color: var(--c-subtext)">
											{item.description}
										</p>
									{/if}
								</div>

								<div class="flex shrink-0 flex-wrap items-center gap-3 text-xs sm:justify-end">
									{#if item.downloads != null || item.likes != null}
										<span class="tabular font-mono text-[11px]" style="color: var(--c-muted)">
											{#if item.downloads != null}{fmtTokens(item.downloads)} dl{/if}{#if item.downloads != null && item.likes != null}
												{' · '}{/if}{#if item.likes != null}{fmtTokens(item.likes)} ♥{/if}
										</span>
									{/if}
									<button
										type="button"
										class="min-h-8 font-semibold transition hover:underline"
										style="color: var(--c-cyan)"
										onclick={() => handleInspect(item)}
									>
										Inspect
									</button>
									<button
										type="button"
										class="inline-flex min-h-8 items-center gap-1 font-semibold transition hover:underline"
										style="color: var(--c-accent)"
										onclick={() => handleDownload(item)}
									>
										<Download class="h-3.5 w-3.5" />
										Download
									</button>
								</div>
							</li>
						{/each}
					</ul>
				{/if}
			</div>
		{:else if !loading && !error && result !== null}
			<div class="py-10 text-center text-xs" style="color: var(--c-muted)">
				Search query changed — press Enter or click <strong>Search</strong> to load matching models.
			</div>
		{/if}
	</div>
</ModalShell>
