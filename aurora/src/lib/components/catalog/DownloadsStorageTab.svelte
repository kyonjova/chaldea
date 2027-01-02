<script lang="ts">
	import {
		AlertTriangle,
		ArrowRightLeft,
		CheckCircle2,
		ChevronDown,
		ChevronRight,
		Database,
		Download,
		HardDrive,
		Square,
		Terminal,
		X
	} from '@lucide/svelte';
	import { autoScroll } from '$lib/actions/autoScroll';
	import { errorSignature, isSignatureDismissed } from '$lib/banners';
	import AlertBanner from '$lib/components/AlertBanner.svelte';
	import {
		displayProgress,
		fmtEta,
		isDownloadCardVisible,
		parseDownloadProgress
	} from '$lib/downloadProgress';
	import { fmtBytes, fmtRateBps } from '$lib/format';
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
		peerClusterNodes,
		relocateNode,
		onSelectRelocateNode,
		relocateDeleteSrc = $bindable(true),
		relocatingDir,
		currentDl,
		dlRunning,
		showRawLog = $bindable(false),
		onRelocate,
		onCancelDownload
	}: {
		coresData: CoreCatalogResponse | null;
		recipesData: RecipeCatalogResponse | null;
		inventoryData: StorageInventoryResponse | null;
		peerClusterNodes: string[];
		relocateNode: string;
		onSelectRelocateNode: (node: string) => void;
		relocateDeleteSrc?: boolean;
		relocatingDir: string | null;
		currentDl: DownloadJob | null;
		dlRunning: boolean;
		showRawLog?: boolean;
		onRelocate: (dirName: string, destination: 'node' | 'cold_storage') => void;
		onCancelDownload: () => void;
	} = $props();

	let invDiag = $derived(inventoryData?.diagnostics ?? null);

	let progress = $derived(
		currentDl ? displayProgress(currentDl, parseDownloadProgress(currentDl.log)) : null
	);
	let rateLabel = $derived.by(() => {
		if (!progress || !currentDl || currentDl.state !== 'running') return null;
		if (progress.rateBps) return fmtRateBps(progress.rateBps);
		if (progress.filesPerSec) return `${progress.filesPerSec.toFixed(2)} files/s`;
		return null;
	});
	let etaLabel = $derived(fmtEta(progress?.etaSeconds));

	let nowMs = $state(Date.now());
	let dismissedDlErrorSig = $state<string | null>(null);
	let currentDlErrorSig = $derived(
		!dlRunning && currentDl?.error ? errorSignature(currentDl.id, currentDl.error) : null
	);
	let cardVisible = $derived.by(() => {
		const job = currentDl;
		if (!job) return false;
		const localFinishedAt =
			cluster.downloadLocalFinished && cluster.downloadLocalFinished.jobId === job.id
				? cluster.downloadLocalFinished.at
				: null;
		return isDownloadCardVisible(job, nowMs, cluster.downloadDismissedId, localFinishedAt);
	});

	// Single expiry timer; only writes `nowMs` asynchronously so no effect self-invalidation.
	$effect(() => {
		const job = currentDl;
		if (!job) return;
		if (job.state === 'running') {
			nowMs = Date.now();
			return;
		}
		const finishedAt =
			cluster.downloadLocalFinished?.jobId === job.id
				? cluster.downloadLocalFinished.at
				: job.finished_at;
		if (!finishedAt) return;
		const remaining = finishedAt + 5 * 60 * 1000 - Date.now();
		if (remaining <= 0) {
			nowMs = Date.now();
			return;
		}
		const timer = setTimeout(() => {
			nowMs = Date.now();
		}, remaining + 20);
		return () => clearTimeout(timer);
	});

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
	{@const diagSummary = [
		invDiag.summary.cross_node_mismatches > 0
			? {
					text: `${invDiag.summary.cross_node_mismatches} cross-Spark mismatch${invDiag.summary.cross_node_mismatches === 1 ? '' : 'es'}`,
					color: 'var(--c-crimson)'
				}
			: null,
		invDiag.summary.incomplete_items > 0
			? { text: `${invDiag.summary.incomplete_items} incomplete`, color: 'var(--c-amber)' }
			: null,
		invDiag.summary.reclaimable_bytes > 0
			? {
					text: `${fmtBytes(invDiag.summary.reclaimable_bytes, 1)} reclaimable`,
					color: 'var(--c-cyan)'
				}
			: null,
		invDiag.summary.cold_hot_mirrors > 0
			? {
					text: `${invDiag.summary.cold_hot_mirrors} backed up in cold`,
					color: 'var(--c-ok)'
				}
			: null
	].filter((x): x is { text: string; color: string } => x !== null)}
	<section class="cockpit-card overflow-hidden">
		<div class="flex flex-wrap items-center justify-between gap-2 px-4 py-3 text-xs">
			<div class="flex items-center gap-2 font-bold uppercase" style="color: var(--c-text)">
				{#if invDiag.summary.cross_node_mismatches > 0 || invDiag.summary.incomplete_items > 0}
					<AlertTriangle class="h-3.5 w-3.5" style="color: var(--c-amber)" />
				{:else}
					<CheckCircle2 class="h-3.5 w-3.5" style="color: var(--c-ok)" />
				{/if}
				<span>Core Fingerprints &amp; Integrity Diagnostics</span>
			</div>
			<div class="tabular flex flex-wrap items-center gap-x-2 gap-y-0.5 font-mono text-[11px]">
				{#each diagSummary as item, idx (idx)}
					{#if idx > 0}
						<span style="color: var(--c-muted)">·</span>
					{/if}
					<span class="font-semibold" style="color: {item.color}">{item.text}</span>
				{/each}
			</div>
		</div>

		{#if invDiag.cross_node_mismatches.length > 0 || invDiag.incomplete.length > 0 || invDiag.duplicates.length > 0}
			<div
				class="divide-y border-t"
				style="border-color: color-mix(in srgb, var(--c-border) 35%, transparent)"
			>
			{#each invDiag.cross_node_mismatches as m (m.core)}
				<div
					class="px-4 py-2.5 text-xs"
					style="border-color: color-mix(in srgb, var(--c-border) 28%, transparent)"
				>
					<div class="flex flex-wrap items-center justify-between gap-2 font-mono font-semibold" style="color: var(--c-crimson)">
						<span>
							Mismatch: {m.parent_model ? `${m.parent_model} · ` : ''}{m.display_name}
						</span>
						<span class="text-[11px] font-normal" style="color: var(--c-muted)">
							{m.nodes.join(', ')}
						</span>
					</div>
					<div class="mt-0.5 text-[11px]" style="color: var(--c-subtext)">
						{m.reasons.join(' · ')}
					</div>
				</div>
			{/each}

			{#each invDiag.incomplete as inc, idx (`inc-${idx}`)}
				<div
					class="px-4 py-2.5 text-xs"
					style="border-color: color-mix(in srgb, var(--c-border) 28%, transparent)"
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

			{#each invDiag.duplicates as dup, idx (`dup-${idx}`)}
				<div
					class="px-4 py-2.5 text-xs"
					style="border-color: color-mix(in srgb, var(--c-border) 28%, transparent)"
				>
					<div class="flex flex-wrap items-center justify-between gap-2">
						<span
							class="tabular font-mono text-[11px] font-semibold"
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
					<div class="mt-0.5 font-mono text-[11px]" style="color: var(--c-subtext)">
						{dup.copies
							.map(
								(cp) =>
									`${cp.tier}: ${cp.dir_name ?? cp.display_name ?? cp.core}${cp.nodes?.length ? ` (${cp.nodes.join(',')})` : ''}`
							)
							.join(' · ')}
					</div>
				</div>
			{/each}
		</div>
		{/if}
	</section>
{/if}

<!-- Controller Local NVMe Cores — Offload / Relocate to Peer Spark or Cold NFS -->
{#if (inventoryData?.local_cores_dir?.items?.length ?? 0) > 0}
	<section class="cockpit-card overflow-hidden">
		<div class="flex flex-wrap items-center justify-between gap-2 px-4 py-3 text-xs">
			<div class="flex items-center gap-2 font-bold uppercase" style="color: var(--c-accent)">
				<ArrowRightLeft class="h-3.5 w-3.5" />
				Controller NVMe Cores — Move / Offload off Rank 0
			</div>
			<div class="flex flex-wrap items-center gap-3">
				{#if peerClusterNodes.length > 0}
					<select
						value={relocateNode}
						onchange={(e) => onSelectRelocateNode(e.currentTarget.value)}
						class="min-h-8 rounded-md border px-2 font-mono text-xs outline-none"
						style="background: var(--c-bg); border-color: var(--c-border); color: var(--c-text)"
						aria-label="Target Spark node"
					>
						{#each peerClusterNodes as n (n)}
							<option value={n}>{n}</option>
						{/each}
					</select>
				{:else}
					<span class="font-mono text-[11px]" style="color: var(--c-muted)">
						No peer nodes
					</span>
				{/if}
				<label class="flex cursor-pointer items-center gap-1.5 select-none" style="color: var(--c-muted)">
					<input type="checkbox" bind:checked={relocateDeleteSrc} class="accent-[var(--c-accent)]" />
					<span>Free rank-0 copy after move</span>
				</label>
			</div>
		</div>

		<div
			class="divide-y border-t"
			style="border-color: color-mix(in srgb, var(--c-border) 35%, transparent)"
		>
			{#each inventoryData?.local_cores_dir?.items ?? [] as item (item.dir_name)}
				{@const itemMeta = [
					item.bytes ? fmtBytes(item.bytes, 1) : '—',
					item.fingerprint
						? `fp:${item.fingerprint.slice(0, 10)}`
						: item.scan_truncated
							? 'scan truncated'
							: null,
					item.path
				].filter(Boolean)}
				<div
					class="flex flex-col justify-between gap-2 px-4 py-2.5 text-xs sm:flex-row sm:items-center"
					style="border-color: color-mix(in srgb, var(--c-border) 28%, transparent)"
				>
					<div class="min-w-0 space-y-0.5">
						<div class="flex flex-wrap items-center gap-2">
							<span class="break-all font-mono font-semibold" style="color: var(--c-text)">
								{item.dir_name}
							</span>
							{#if item.incomplete}
								<span
									class="inline-flex items-center gap-1 font-mono text-[10px] font-semibold uppercase"
									style="color: var(--c-amber)"
								>
									<span class="h-1.5 w-1.5 rounded-full" style="background: var(--c-amber)"></span>
									{item.downloading ? 'downloading' : 'incomplete'}
								</span>
							{/if}
						</div>
						<div
							class="tabular break-all font-mono text-[11px]"
							style="color: var(--c-muted)"
							title={item.scan_truncated && !item.fingerprint
								? 'Directory exceeded scan depth or entry cap; fingerprint omitted'
								: undefined}
						>
							{itemMeta.join(' · ')}
						</div>
					</div>
					<div class="flex shrink-0 flex-wrap items-center gap-3 text-[11px]">
						<button
							type="button"
							disabled={relocatingDir === item.dir_name || !relocateNode}
							title={!relocateNode ? 'Requires at least one peer Spark node' : undefined}
							class="inline-flex min-h-8 items-center gap-1 font-semibold transition hover:underline disabled:opacity-45"
							style="color: var(--c-cyan)"
							onclick={() => onRelocate(item.dir_name, 'node')}
						>
							Move to {relocateNode || 'peer'}
						</button>
						<button
							type="button"
							disabled={relocatingDir === item.dir_name}
							class="inline-flex min-h-8 items-center gap-1 font-medium transition hover:underline disabled:opacity-45"
							style="color: var(--c-subtext)"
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

<!-- Active Download / Push Job (visible while running or for 5 minutes after finish) -->
{#if currentDl && cardVisible}
	{@const tierLabel = currentDl.target === 'cores'
		? 'Local NVMe'
		: currentDl.target === 'flare_cache'
			? 'Flare Cache'
			: currentDl.target === 'orbit_nodes'
				? `Orbit Push · ${(currentDl.target_nodes ?? []).join(', ') || 'Spark nodes'}`
				: 'Cold NFS'}
	{@const logLines = currentDl.log ?? []}
	{@const stateColor = dlRunning
		? 'var(--c-accent)'
		: currentDl.state === 'succeeded'
			? 'var(--c-ok)'
			: 'var(--c-crimson)'}
	{@const dlStats = [
		progress && progress.percent !== null
			? { text: `${progress.percent}%`, color: 'var(--c-accent)', bold: true }
			: null,
		progress && progress.filesDone !== null && progress.filesTotal !== null
			? {
					text: `${progress.filesDone}/${progress.filesTotal} files`,
					color: 'var(--c-subtext)',
					bold: false
				}
			: null,
		progress && progress.bytesDone !== null && progress.bytesTotal !== null
			? {
					text: `${fmtBytes(progress.bytesDone, 1)} / ${fmtBytes(progress.bytesTotal, 1)}`,
					color: 'var(--c-subtext)',
					bold: false
				}
			: null,
		dlRunning && rateLabel ? { text: rateLabel, color: 'var(--c-ok)', bold: false } : null,
		dlRunning && etaLabel
			? { text: `ETA ${etaLabel}`, color: 'var(--c-amber)', bold: false }
			: null
	].filter((x): x is { text: string; color: string; bold: boolean } => x !== null)}
	<section class="cockpit-card overflow-hidden">
		<div
			class="flex flex-wrap items-center justify-between gap-2 border-b px-4 py-3 text-xs"
			style="border-color: color-mix(in srgb, var(--c-border) 40%, transparent)"
		>
			<div class="flex min-w-0 flex-1 items-center gap-2 font-semibold">
				<Download class="h-4 w-4 shrink-0" style="color: var(--c-accent)" />
				<div class="min-w-0 flex-1">
					<div class="flex flex-wrap items-baseline gap-x-2 gap-y-0.5">
						<span class="break-all font-mono text-sm font-bold" style="color: var(--c-text)">
							{currentDl.repository}
						</span>
						<span class="font-mono text-[11px] font-normal" style="color: var(--c-cyan)">
							@{currentDl.revision}
						</span>
						<span
							class="inline-flex items-center gap-1 font-mono text-[11px] font-semibold"
							style="color: {stateColor}"
						>
							<span class="h-1.5 w-1.5 rounded-full" style="background: {stateColor}"></span>
							{currentDl.state}
						</span>
					</div>
					<div class="mt-0.5 break-all font-mono text-[11px] font-normal" style="color: var(--c-muted)">
						{currentDl.mode} · {tierLabel} · {currentDl.target_dir}
					</div>
				</div>
			</div>
			<div class="flex shrink-0 items-center gap-1.5">
				{#if dlRunning}
					<button
						type="button"
						class="inline-flex min-h-8 items-center gap-1 rounded-md px-2.5 text-xs font-semibold transition hover:bg-[color-mix(in_srgb,var(--c-crimson)_12%,transparent)]"
						style="color: var(--c-crimson)"
						onclick={onCancelDownload}
					>
						<Square class="h-3 w-3" /> Cancel
					</button>
				{:else}
					<button
						type="button"
						class="inline-flex h-8 w-8 items-center justify-center rounded-md transition hover:bg-[color-mix(in_srgb,var(--c-text)_8%,transparent)]"
						style="color: var(--c-subtext)"
						title="Dismiss finished download"
						aria-label="Dismiss finished download"
						onclick={() => (cluster.downloadDismissedId = currentDl?.id ?? null)}
					>
						<X class="h-3.5 w-3.5" />
					</button>
				{/if}
			</div>
		</div>

		<div class="space-y-2 border-b px-4 py-3" style="border-color: color-mix(in srgb, var(--c-border) 30%, transparent)">
			{#if progress && progress.percent !== null}
				<div class="h-2 w-full overflow-hidden rounded-full" style="background: var(--c-bg)">
					<div
						class="h-full rounded-full transition-all duration-500"
						style="width: {Math.max(2, Math.min(100, progress.percent))}%; background: {dlRunning ? 'var(--c-accent)' : 'var(--c-ok)'}"
					></div>
				</div>
			{/if}
			{#if dlStats.length > 0}
				<div class="tabular flex flex-wrap items-center gap-x-2 gap-y-0.5 font-mono text-[11px]">
					{#each dlStats as stat, idx (idx)}
						{#if idx > 0}
							<span style="color: var(--c-muted)">·</span>
						{/if}
						<span class={stat.bold ? 'font-semibold' : ''} style="color: {stat.color}">
							{stat.text}
						</span>
					{/each}
				</div>
			{/if}
			{#if !dlRunning && currentDl.error && !isSignatureDismissed(dismissedDlErrorSig, currentDlErrorSig)}
				<AlertBanner
					tone="error"
					message={currentDl.error}
					autoHideMs={0}
					ondismiss={() => (dismissedDlErrorSig = currentDlErrorSig)}
				/>
			{/if}
		</div>

		<div>
			<button
				type="button"
				class="flex w-full items-center justify-between px-4 py-2 text-left text-[11px] font-medium transition hover:bg-white/5"
				style="color: var(--c-subtext)"
				onclick={() => (showRawLog = !showRawLog)}
			>
				<span class="inline-flex items-center gap-1.5">
					<Terminal class="h-3.5 w-3.5" style="color: var(--c-muted)" />
					{showRawLog ? 'Hide' : 'Show'} Raw Log ({logLines.length} line{logLines.length === 1 ? '' : 's'})
				</span>
				{#if showRawLog}
					<ChevronDown class="h-3.5 w-3.5" />
				{:else}
					<ChevronRight class="h-3.5 w-3.5" />
				{/if}
			</button>
			{#if showRawLog}
				<div
					use:autoScroll={{ watch: logLines.length, enabled: dlRunning }}
					class="max-h-64 overflow-y-auto px-3.5 pb-3.5 font-mono text-[11.5px] leading-relaxed"
					style="background: var(--c-bg); color: var(--c-subtext)"
				>
					{#each logLines as line, i (i)}
						<div class="py-0.5 break-all whitespace-pre-wrap">{line}</div>
					{/each}
				</div>
			{/if}
		</div>
	</section>
{:else}
	<section class="cockpit-card p-6 text-center text-xs" style="color: var(--c-muted)">
		No active downloads. Start one from the FLARE Cores or Ignition Recipes tab.
	</section>
{/if}
