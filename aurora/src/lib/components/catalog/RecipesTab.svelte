<script lang="ts">
	import { Copy, Download, ExternalLink, Flame, GitBranch, Trash2 } from '@lucide/svelte';
	import StatusBadge from '$lib/components/StatusBadge.svelte';
	import { fmtBytes } from '$lib/format';
	import { hfRepoUrl } from '$lib/hf';
	import { cluster } from '$lib/stores/cluster.svelte';
	import type { RecipeCatalogItem } from '$lib/types';
	import type { DownloadRequest } from './CoreInspectorCard.svelte';

	let {
		recipes,
		onDownload,
		onIgnite,
		onDelete
	}: {
		recipes: RecipeCatalogItem[];
		onDownload: (payload: DownloadRequest) => void | Promise<void>;
		onIgnite: (recipe: RecipeCatalogItem) => void;
		onDelete: (target: { dir_name: string; target: 'models' | 'cores'; label: string }) => void;
	} = $props();

	function sourceBadgeStyle(kind: RecipeCatalogItem['source_kind']): string {
		if (kind === 'fork_new') return 'background: color-mix(in srgb, var(--c-ok) 18%, transparent); color: var(--c-ok)';
		if (kind === 'fork_override') return 'background: color-mix(in srgb, var(--c-amber) 18%, transparent); color: var(--c-amber)';
		return 'background: var(--c-surface-alt); color: var(--c-subtext)';
	}

	async function copyCommand(cmd: string) {
		await cluster.copyText(cmd, 'Copied command to clipboard');
	}
</script>

<!-- TAB 2: Ignition Recipes -->
<div class="grid min-w-0 gap-3">
	{#each recipes as r (`${r.source_name}:${r.recipe}:${r.alias}`)}
		{@const repoUrl = hfRepoUrl(r.repository)}
		<article class="cockpit-card flex min-w-0 flex-col justify-between gap-3 overflow-hidden p-3.5 sm:flex-row sm:items-center sm:p-4">
			<div class="min-w-0 space-y-1">
				<div class="flex flex-wrap items-center gap-2">
					<h2 class="text-sm font-bold" style="color: var(--c-text)">{r.served_model_name}</h2>
					<span class="font-mono text-xs" style="color: var(--c-muted)">({r.alias})</span>
					{#if r.modality === 'diffusion'}
						<StatusBadge tone="violet" size="xs">Diffusion</StatusBadge>
					{:else if r.modality === 'omni'}
						<StatusBadge tone="cyan" size="xs">Omni</StatusBadge>
					{/if}
					<span class="inline-flex items-center gap-1 rounded-full px-2 py-0.5 text-[10px] font-semibold uppercase" style={sourceBadgeStyle(r.source_kind)}>
						<GitBranch class="h-3 w-3" />
						{r.source_kind === 'main' && r.source_name !== 'main' ? r.source_name : r.source_kind}
					</span>
					<StatusBadge
						tone={r.local_status === 'up_to_date'
							? 'ok'
							: r.local_status === 'update_available'
								? 'amber'
								: 'muted'}
						size="xs"
					>
						{r.local_status.replaceAll('_', ' ')}
					</StatusBadge>
				</div>
				<div class="flex flex-wrap gap-3 font-mono text-[11px]" style="color: var(--c-muted)">
					<span>
						{#if repoUrl}
							<a
								href={repoUrl}
								target="_blank"
								rel="noopener noreferrer"
								class="inline-flex items-center gap-1 transition hover:underline"
								style="color: var(--c-subtext)"
								title="Open model card on Hugging Face"
							>
								<span>{r.repository}</span>
								<ExternalLink class="h-3 w-3 shrink-0 opacity-60" style="color: var(--c-cyan)" />
							</a>
						{:else}
							{r.repository}
						{/if}@{r.revision}
					</span>
					{#if r.stored_bytes}<span>Disk {fmtBytes(r.stored_bytes, 1)}</span>{/if}
					{#if r.device_bytes}<span>VRAM {fmtBytes(r.device_bytes, 1)}</span>{/if}
					{#if r.tp_sizes.length > 0}<span>TP {r.tp_sizes.join('/')}</span>{/if}
					{#if r.has_engram}<span style="color: var(--c-violet)">Engram</span>{/if}
				</div>
				{#if r.export_command}
					<div class="flex flex-wrap items-center gap-1.5 pt-0.5 font-mono text-[11px]" style="color: var(--c-subtext)">
						<code class="rounded px-1.5 py-0.5" style="background: var(--c-bg); color: var(--c-cyan)">{r.export_command}</code>
						<button
							type="button"
							class="inline-flex items-center gap-1 rounded border px-1.5 py-0.5 text-[10px] transition hover:bg-white/5"
							style="border-color: var(--c-border); color: var(--c-muted)"
							onclick={() => copyCommand(r.export_command ?? '')}
						>
							<Copy class="h-3 w-3" /> Copy export
						</button>
					</div>
				{/if}
			</div>

			<div class="flex shrink-0 flex-wrap items-center gap-2">
				<button
					type="button"
					class="inline-flex min-h-9 items-center gap-1.5 rounded-xl px-3.5 text-xs font-semibold transition hover:brightness-110"
					style="background: var(--c-amber); color: var(--c-bg)"
					onclick={() => onIgnite(r)}
				>
					<Flame class="h-3.5 w-3.5" />
					Ignite
				</button>

				<button
					type="button"
					class="inline-flex min-h-9 items-center gap-1.5 rounded-xl px-3.5 text-xs font-semibold transition hover:brightness-110"
					style="background: var(--c-accent); color: var(--c-bg)"
					onclick={() =>
						onDownload({
							repository: r.repository,
							revision: r.revision,
							mode: 'hf',
							target: 'models',
							dir_name: r.dir_name
						})}
				>
					<Download class="h-3.5 w-3.5" />
					{r.local_status === 'update_available' ? 'Update' : 'Download'}
				</button>

				{#if r.local_status !== 'not_downloaded'}
					<button
						type="button"
						class="inline-flex min-h-9 items-center gap-1 rounded-xl border px-3 text-xs transition hover:bg-white/5"
						style="border-color: color-mix(in srgb, var(--c-crimson) 55%, transparent); color: var(--c-crimson)"
						onclick={() =>
							onDelete({
								dir_name: r.dir_name,
								target: 'models',
								label: r.served_model_name
							})}
					>
						<Trash2 class="h-3.5 w-3.5" />
						Delete
					</button>
				{/if}
			</div>
		</article>
	{/each}
</div>
