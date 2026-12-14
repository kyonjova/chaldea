<script lang="ts">
	import {
		AlertTriangle,
		ArrowRightLeft,
		CheckCircle2,
		Database,
		Download,
		HardDrive,
		Square
	} from '@lucide/svelte';
	import { autoScroll } from '$lib/actions/autoScroll';
	import { fmtBytes } from '$lib/format';
	import { cluster } from '$lib/stores/cluster.svelte';
	import type {
		CoreCatalogResponse,
		DownloadJob,
		RecipeCatalogResponse,
		StorageInventoryResponse
	} from '$lib/types';

	let {
		coresData,
		recipesData,
		inventoryData,
		relocateNode = $bindable(''),
		relocateDeleteSrc = $bindable(true),
		relocatingDir,
		currentDl,
		dlRunning,
		onRelocate,
		onCancelDownload
	}: {
		coresData: CoreCatalogResponse | null;
		recipesData: RecipeCatalogResponse | null;
		inventoryData: StorageInventoryResponse | null;
		relocateNode?: string;
		relocateDeleteSrc?: boolean;
		relocatingDir: string | null;
		currentDl: DownloadJob | null;
		dlRunning: boolean;
		onRelocate: (dirName: string, destination: 'node' | 'cold_storage') => void;
		onCancelDownload: () => void;
	} = $props();

	let invDiag = $derived(inventoryData?.diagnostics ?? null);
	let hasDiagFindings = $derived(
		(invDiag?.summary?.cross_node_mismatches ?? 0) > 0 ||
			(invDiag?.summary?.incomplete_items ?? 0) > 0 ||
			(invDiag?.summary?.redundant_duplicates ?? 0) > 0 ||
			(invDiag?.summary?.cold_hot_mirrors ?? 0) > 0
	);
</script>

<!-- TAB 3: Two-Tier Storage & Active Downloads -->
<div class="grid grid-cols-1 gap-4 lg:grid-cols-2">
	<section class="cockpit-card space-y-2 p-4">
		<div class="flex items-center justify-between text-xs font-bold uppercase" style="color: var(--c-cyan)">
			<span class="inline-flex items-center gap-1.5">
				<Database class="h-3.5 w-3.5" />
				Cold Storage (Ignition Checkpoints)
			</span>
			<span class="font-mono" style="color: var(--c-muted)">
				{recipesData?.is_network_fs ? 'NFS / Network' : 'Local'}
			</span>
		</div>
		<div class="font-mono text-xs" style="color: var(--c-text)">
			{recipesData?.models_dir ?? '/mnt/models'}
		</div>
		<div class="tabular font-mono text-sm font-semibold" style="color: var(--c-ok)">
			{fmtBytes(recipesData?.disk_free_bytes, 1)} free
			{#if recipesData?.disk_total_bytes}
				<span class="text-xs font-normal" style="color: var(--c-muted)">
					/ {fmtBytes(recipesData.disk_total_bytes, 1)} total
				</span>
			{/if}
		</div>
	</section>

	<section class="cockpit-card space-y-2 p-4">
		<div class="flex items-center justify-between text-xs font-bold uppercase" style="color: var(--c-accent)">
			<span class="inline-flex items-center gap-1.5">
				<HardDrive class="h-3.5 w-3.5" />
				Hot Local NVMe (FLARE Cores)
			</span>
			<span class="font-mono" style="color: var(--c-muted)">
				{coresData?.is_network_fs ? 'Network' : 'Local NVMe'}
			</span>
		</div>
		<div class="font-mono text-xs" style="color: var(--c-text)">
			{coresData?.cores_dir ?? '~/.cache/flare/cores'}
		</div>
		<div class="tabular font-mono text-sm font-semibold" style="color: var(--c-ok)">
			{fmtBytes(coresData?.disk_free_bytes, 1)} free
			{#if coresData?.disk_total_bytes}
				<span class="text-xs font-normal" style="color: var(--c-muted)">
					/ {fmtBytes(coresData.disk_total_bytes, 1)} total
				</span>
			{/if}
		</div>
	</section>
</div>

<!-- Inventory Health & Content-Addressed Fingerprints -->
{#if invDiag && hasDiagFindings}
	<section class="cockpit-card space-y-3 p-4">
		<div class="flex flex-wrap items-center justify-between gap-2 text-xs">
			<div class="flex items-center gap-2 font-bold uppercase" style="color: var(--c-text)">
				{#if invDiag.summary.cross_node_mismatches > 0 || invDiag.summary.incomplete_items > 0}
					<AlertTriangle class="h-3.5 w-3.5" style="color: var(--c-amber)" />
				{:else}
					<CheckCircle2 class="h-3.5 w-3.5" style="color: var(--c-ok)" />
				{/if}
				<span>Core Fingerprints &amp; Integrity Diagnostics</span>
			</div>
			<div class="flex flex-wrap items-center gap-2 font-mono text-[11px]">
				{#if invDiag.summary.cross_node_mismatches > 0}
					<span
						class="cockpit-pill px-2 py-0.5 font-semibold"
						style="background: color-mix(in srgb, var(--c-crimson) 18%, transparent); color: var(--c-crimson)"
					>
						{invDiag.summary.cross_node_mismatches} cross-Spark mismatch{invDiag.summary.cross_node_mismatches === 1 ? '' : 'es'}
					</span>
				{/if}
				{#if invDiag.summary.incomplete_items > 0}
					<span
						class="cockpit-pill px-2 py-0.5 font-semibold"
						style="background: color-mix(in srgb, var(--c-amber) 18%, transparent); color: var(--c-amber)"
					>
						{invDiag.summary.incomplete_items} incomplete
					</span>
				{/if}
				{#if invDiag.summary.reclaimable_bytes > 0}
					<span
						class="cockpit-pill px-2 py-0.5 font-semibold"
						style="background: color-mix(in srgb, var(--c-cyan) 16%, transparent); color: var(--c-cyan)"
					>
						{fmtBytes(invDiag.summary.reclaimable_bytes, 1)} reclaimable
					</span>
				{/if}
				{#if invDiag.summary.cold_hot_mirrors > 0}
					<span class="cockpit-pill px-2 py-0.5" style="color: var(--c-ok)">
						{invDiag.summary.cold_hot_mirrors} backed up in cold
					</span>
				{/if}
			</div>
		</div>

		{#if invDiag.cross_node_mismatches.length > 0}
			<div class="space-y-1.5">
				{#each invDiag.cross_node_mismatches as m (m.core)}
					<div
						class="rounded-xl border px-3 py-2 text-xs"
						style="background: color-mix(in srgb, var(--c-crimson) 8%, var(--c-bg)); border-color: color-mix(in srgb, var(--c-crimson) 40%, transparent)"
					>
						<div class="flex flex-wrap items-center justify-between gap-2 font-mono font-semibold" style="color: var(--c-crimson)">
							<span>Mismatch: {m.display_name}</span>
							<span class="text-[11px]" style="color: var(--c-muted)">{m.nodes.join(', ')}</span>
						</div>
						<div class="mt-0.5 text-[11px]" style="color: var(--c-subtext)">
							{m.reasons.join(' · ')}
						</div>
					</div>
				{/each}
			</div>
		{/if}

		{#if invDiag.incomplete.length > 0}
			<div class="space-y-1.5">
				{#each invDiag.incomplete as inc, idx (idx)}
					<div
						class="rounded-xl border px-3 py-2 text-xs"
						style="background: color-mix(in srgb, var(--c-amber) 8%, var(--c-bg)); border-color: color-mix(in srgb, var(--c-amber) 40%, transparent)"
					>
						<div class="flex flex-wrap items-center justify-between gap-2 font-mono">
							<span class="font-semibold" style="color: var(--c-amber)">
								{inc.downloading ? 'Downloading:' : 'Incomplete:'}
								{inc.dir_name ?? inc.display_name ?? inc.core}
							</span>
							<span class="text-[11px]" style="color: var(--c-muted)">
								{inc.tier}{inc.node ? ` · ${inc.node}` : ''}
							</span>
						</div>
						<div class="mt-0.5 text-[11px]" style="color: var(--c-subtext)">
							{inc.reasons.join(' · ')}
						</div>
					</div>
				{/each}
			</div>
		{/if}

		{#if invDiag.duplicates.length > 0}
			<div class="space-y-1.5">
				{#each invDiag.duplicates as dup, idx (idx)}
					<div
						class="rounded-xl border px-3 py-2 text-xs"
						style="background: var(--c-bg); border-color: color-mix(in srgb, var(--c-border) 40%, transparent)"
					>
						<div class="flex flex-wrap items-center justify-between gap-2">
							<span
								class="font-mono text-[11px] font-semibold"
								style="color: {dup.kind === 'cold_hot_mirror' ? 'var(--c-ok)' : 'var(--c-cyan)'}"
							>
								{#if dup.kind === 'redundant_local'}
									Duplicate local copy ({fmtBytes(dup.reclaimable_bytes, 1)} reclaimable)
								{:else if dup.kind === 'staged_also_in_orbit'}
									Staged copy already cached in Orbit ({fmtBytes(dup.reclaimable_bytes, 1)} reclaimable)
								{:else}
									Verified cold ↔ hot backup
								{/if}
							</span>
							{#if dup.fingerprint || dup.shard_fingerprint}
								<span class="font-mono text-[10px]" style="color: var(--c-muted)">
									fp:{(dup.fingerprint ?? dup.shard_fingerprint ?? '').slice(0, 12)}
								</span>
							{/if}
						</div>
						<div class="mt-1 flex flex-wrap gap-1.5 font-mono text-[11px]" style="color: var(--c-subtext)">
							{#each dup.copies as cp, cIdx (cIdx)}
								<span class="cockpit-pill px-2 py-0.5">
									{cp.tier}: {cp.dir_name ?? cp.display_name ?? cp.core}{#if cp.nodes?.length} ({cp.nodes.join(',')}){/if}
								</span>
							{/each}
						</div>
					</div>
				{/each}
			</div>
		{/if}
	</section>
{/if}

<!-- Controller Local NVMe Cores — Offload / Relocate to Peer Spark or Cold NFS -->
{#if (inventoryData?.local_cores_dir?.items?.length ?? 0) > 0}
	<section class="cockpit-card space-y-3 p-4">
		<div class="flex flex-wrap items-center justify-between gap-2 text-xs">
			<div class="flex items-center gap-2 font-bold uppercase" style="color: var(--c-accent)">
				<ArrowRightLeft class="h-3.5 w-3.5" />
				Controller NVMe Cores — Move / Offload off Rank 0
			</div>
			<div class="flex flex-wrap items-center gap-3">
				<select
					bind:value={relocateNode}
					class="min-h-8 rounded-lg border px-2 font-mono text-xs outline-none"
					style="background: var(--c-bg); border-color: var(--c-border); color: var(--c-text)"
					aria-label="Target Spark node"
				>
					{#each cluster.sortedNodes.map(([n]) => n) as n (n)}
						<option value={n}>{n}</option>
					{/each}
				</select>
				<label class="flex cursor-pointer items-center gap-1.5 select-none" style="color: var(--c-muted)">
					<input type="checkbox" bind:checked={relocateDeleteSrc} class="accent-[var(--c-accent)]" />
					<span>Free rank-0 copy after move</span>
				</label>
			</div>
		</div>

		<div class="space-y-2">
			{#each inventoryData?.local_cores_dir?.items ?? [] as item (item.dir_name)}
				<div
					class="flex flex-col justify-between gap-2 rounded-xl border p-3 text-xs sm:flex-row sm:items-center"
					style="background: var(--c-bg); border-color: color-mix(in srgb, var(--c-border) 35%, transparent)"
				>
					<div class="min-w-0">
						<div class="flex flex-wrap items-center gap-2">
							<span class="break-all font-mono font-semibold" style="color: var(--c-text)">
								{item.dir_name}
							</span>
							{#if item.fingerprint}
								<span class="cockpit-pill px-1.5 py-0.5 font-mono text-[10px]" style="color: var(--c-muted)">
									fp:{item.fingerprint.slice(0, 10)}
								</span>
							{:else if item.scan_truncated}
								<span
									class="cockpit-pill px-1.5 py-0.5 font-mono text-[10px]"
									style="color: var(--c-muted)"
									title="Directory exceeded scan depth or entry cap; fingerprint omitted"
								>
									scan truncated
								</span>
							{/if}
							{#if item.incomplete}
								<span
									class="cockpit-pill px-1.5 py-0.5 font-mono text-[10px] font-semibold"
									style="background: color-mix(in srgb, var(--c-amber) 18%, transparent); color: var(--c-amber)"
								>
									{item.downloading ? 'downloading' : 'incomplete'}
								</span>
							{/if}
						</div>
						<div class="font-mono text-[11px]" style="color: var(--c-muted)">
							{item.bytes ? fmtBytes(item.bytes, 1) : '—'} · {item.path}
						</div>
					</div>
					<div class="flex shrink-0 flex-wrap gap-1.5">
						<button
							type="button"
							disabled={relocatingDir === item.dir_name || !relocateNode}
							class="inline-flex min-h-8 items-center gap-1 rounded-lg border px-2.5 text-[11px] font-medium transition hover:bg-white/5 disabled:opacity-45"
							style="border-color: var(--c-cyan); color: var(--c-cyan)"
							onclick={() => onRelocate(item.dir_name, 'node')}
						>
							Move to {relocateNode || 'peer'}
						</button>
						<button
							type="button"
							disabled={relocatingDir === item.dir_name}
							class="inline-flex min-h-8 items-center gap-1 rounded-lg border px-2.5 text-[11px] font-medium transition hover:bg-white/5 disabled:opacity-45"
							style="border-color: var(--c-border); color: var(--c-subtext)"
							onclick={() => onRelocate(item.dir_name, 'cold_storage')}
						>
							Archive to NFS
						</button>
					</div>
				</div>
			{/each}
		</div>
	</section>
{/if}

<!-- Active Download / Push Job -->
<section class="cockpit-card overflow-hidden">
	<div
		class="flex flex-wrap items-center justify-between gap-2 border-b px-4 py-3 text-xs"
		style="border-color: color-mix(in srgb, var(--c-border) 40%, transparent)"
	>
		<div class="flex items-center gap-2 font-semibold">
			<Download class="h-4 w-4" style="color: var(--c-accent)" />
			<span>Active Download / Push</span>
			{#if currentDl}
				<span class="cockpit-pill px-2 py-0.5 font-mono text-[11px]" style="color: var(--c-cyan)">
					{currentDl.mode} · {currentDl.state}
				</span>
			{/if}
		</div>
		{#if dlRunning}
			<button
				type="button"
				class="inline-flex min-h-8 items-center gap-1 rounded-lg border px-2.5 text-xs font-semibold"
				style="border-color: var(--c-crimson); color: var(--c-crimson)"
				onclick={onCancelDownload}
			>
				<Square class="h-3 w-3" /> Cancel
			</button>
		{/if}
	</div>

	{#if currentDl}
		<div
			use:autoScroll={{ watch: currentDl.log?.length ?? 0, enabled: dlRunning }}
			class="max-h-64 overflow-y-auto p-3.5 font-mono text-[11.5px] leading-relaxed"
			style="background: var(--c-bg); color: var(--c-subtext)"
		>
			{#each currentDl.log ?? [] as line, i (i)}
				<div class="py-0.5 break-all whitespace-pre-wrap">{line}</div>
			{/each}
		</div>
	{:else}
		<p class="p-6 text-center text-xs" style="color: var(--c-muted)">
			No active downloads. Start one from the FLARE Cores or Ignition Recipes tab.
		</p>
	{/if}
</section>
