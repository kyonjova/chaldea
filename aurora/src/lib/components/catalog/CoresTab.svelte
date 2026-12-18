<script lang="ts">
	import { ArrowUpCircle, Download, ExternalLink, Search, Trash2 } from '@lucide/svelte';
	import StatusBadge from '$lib/components/StatusBadge.svelte';
	import { coreCardTone, coreLocalStatusLabel, corePrimaryAction } from '$lib/coreStatus';
	import { fmtBytes } from '$lib/format';
	import { hfRepoUrl } from '$lib/hf';
	import type { CoreCatalogResponse } from '$lib/types';
	import type { DownloadRequest } from './CoreInspectorCard.svelte';

	let {
		repos,
		clusterPlatform = 'cluster',
		onInspect,
		onDownload,
		onDelete
	}: {
		repos: CoreCatalogResponse['repos'];
		clusterPlatform?: string;
		onInspect: (repository: string) => void;
		onDownload: (payload: DownloadRequest) => void | Promise<void>;
		onDelete: (target: { dir_name: string; target: 'models' | 'cores'; label: string }) => void;
	} = $props();
</script>

<!-- TAB 1: FLARE Cores -->
<div class="grid min-w-0 gap-3">
	{#each repos as repo (repo.repository)}
		{@const repoUrl = hfRepoUrl(repo.repository)}
		<article class="cockpit-card min-w-0 space-y-3 overflow-hidden p-3.5 sm:p-4">
			<div class="flex min-w-0 flex-wrap items-start justify-between gap-2">
				<div class="min-w-0 flex-1">
					<div class="flex min-w-0 flex-wrap items-center gap-1.5">
						<h2 class="min-w-0 break-all font-mono text-sm font-bold" style="color: var(--c-text)">
							{#if repoUrl}
								<a
									href={repoUrl}
									target="_blank"
									rel="noopener noreferrer"
									class="inline-flex items-center gap-1 transition hover:underline"
									style="color: var(--c-text)"
									title="Open model card on Hugging Face"
								>
									<span>{repo.repository}</span>
									<ExternalLink class="h-3 w-3 shrink-0 opacity-60" style="color: var(--c-cyan)" />
								</a>
							{:else}
								{repo.repository}
							{/if}
						</h2>
						<span
							class="cockpit-pill shrink-0 px-2 py-0.5 text-[10px]"
							style="color: var(--c-muted)"
						>
							{repo.source_name}
						</span>
						{#if repo.modality === 'diffusion'}
							<StatusBadge tone="violet" size="xs" class="shrink-0">Diffusion</StatusBadge>
						{:else if repo.modality === 'omni'}
							<StatusBadge tone="cyan" size="xs" class="shrink-0">Omni</StatusBadge>
						{/if}
						{#if repo.gated}
							<span
								class="shrink-0 rounded px-1.5 py-0.5 text-[10px] font-semibold"
								style="background: color-mix(in srgb, var(--c-amber) 18%, transparent); color: var(--c-amber)"
							>
								GATED
							</span>
						{/if}
					</div>
					{#if repo.base_model}
						<p class="mt-0.5 break-all text-xs" style="color: var(--c-muted)">
							Base: {repo.base_model}
						</p>
					{/if}
				</div>

				<button
					type="button"
					class="inline-flex min-h-9 shrink-0 items-center gap-1.5 rounded-xl border px-3 text-xs font-medium transition hover:bg-white/5"
					style="border-color: var(--c-accent); color: var(--c-accent)"
					onclick={() => onInspect(repo.repository)}
				>
					<Search class="h-3.5 w-3.5" />
					Inspect
				</button>
			</div>

			<div class="grid min-w-0 gap-2 sm:grid-cols-2">
				{#each repo.variants as v (v.revision)}
					{@const tone = coreCardTone(v)}
					{@const primaryAction = corePrimaryAction(v)}
					<div
						class="flex min-w-0 flex-col justify-between gap-2 overflow-hidden rounded-xl border p-3 text-xs"
						style="
							background: var(--c-bg);
							border-color: {tone === 'ok'
							? 'color-mix(in srgb, var(--c-ok) 55%, transparent)'
							: tone === 'amber'
								? 'color-mix(in srgb, var(--c-amber) 60%, transparent)'
								: 'color-mix(in srgb, var(--c-border) 35%, transparent)'};
						"
					>
						<div class="space-y-1">
							<div class="flex flex-wrap items-center gap-1.5">
								<span class="font-mono font-bold" style="color: var(--c-text)">{v.revision}</span>
								{#if v.matches_cluster}
									<span
										class="rounded-full px-2 py-0.5 text-[10px] font-semibold"
										style="background: color-mix(in srgb, var(--c-ok) 18%, transparent); color: var(--c-ok)"
									>
										Matches {clusterPlatform}
									</span>
								{/if}
								{#if v.total_bytes}
									<span class="tabular font-mono text-[11px]" style="color: var(--c-subtext)">
										{fmtBytes(v.total_bytes, 1)}
									</span>
								{/if}
								{#if v.has_engram}
									<span
										class="rounded px-1.5 py-0.5 font-mono text-[10px]"
										style="background: color-mix(in srgb, var(--c-violet) 18%, transparent); color: var(--c-violet)"
									>
										ENGRAM
									</span>
								{/if}
							</div>

							{#if v.cached_on_nodes && v.cached_on_nodes.length > 0}
								<div class="font-mono text-[11px]" style="color: var(--c-ok)">
									Cached on: {v.cached_on_nodes.join(', ')}
								</div>
							{:else}
								<div
									class="text-[11px]"
									style="color: {tone === 'ok'
										? 'var(--c-ok)'
										: tone === 'amber'
											? 'var(--c-amber)'
											: 'var(--c-muted)'}"
								>
									Local status: {coreLocalStatusLabel(v.local_status)}
								</div>
							{/if}
						</div>

						<div class="flex flex-wrap gap-1.5">
							{#if primaryAction !== 'none'}
								{@const isUpdate = primaryAction === 'update'}
								{@const isRedownload = primaryAction === 'redownload'}
								<button
									type="button"
									class="inline-flex min-h-8 items-center gap-1 rounded-lg px-2.5 text-[11px] font-semibold transition hover:brightness-110"
									style={isUpdate
										? 'background: var(--c-amber); color: var(--c-bg)'
										: isRedownload
											? 'border: 1px solid var(--c-border); color: var(--c-subtext)'
											: 'background: var(--c-accent); color: var(--c-bg)'}
									title={isUpdate
										? `Download the newer commit on ${v.revision}`
										: isRedownload
											? 'Re-download to verify this core against the latest branch commit'
											: undefined}
									onclick={() =>
										onDownload({
											repository: repo.repository,
											revision: v.revision,
											mode: 'hf',
											target: 'cores',
											dir_name: v.dir_name
										})}
								>
									{#if isUpdate}
										<ArrowUpCircle class="h-3 w-3" />
									{:else}
										<Download class="h-3 w-3" />
									{/if}
									{isUpdate ? 'Update' : isRedownload ? 'Re-download' : 'Download'}
								</button>
							{/if}
							{#if v.local_status !== 'not_downloaded'}
								<button
									type="button"
									class="inline-flex min-h-8 items-center gap-1 rounded-lg border px-2.5 text-[11px] transition hover:bg-white/5"
									style="border-color: color-mix(in srgb, var(--c-crimson) 55%, transparent); color: var(--c-crimson)"
									onclick={() =>
										onDelete({
											dir_name: v.dir_name,
											target: 'cores',
											label: `${repo.repository} (${v.revision})`
										})}
								>
									<Trash2 class="h-3 w-3" />
									Delete
								</button>
							{/if}
						</div>
					</div>
				{/each}
			</div>
		</article>
	{/each}
</div>
