<script lang="ts">
	import {
		ArrowUpCircle,
		ChevronUp,
		Download,
		ExternalLink,
		Info,
		Search,
		Trash2
	} from '@lucide/svelte';
	import { apiPost } from '$lib/api';
	import StatusBadge from '$lib/components/StatusBadge.svelte';
	import { coreCardTone, coreLocalStatusLabel, corePrimaryAction } from '$lib/coreStatus';
	import { fmtBytes } from '$lib/format';
	import { hfRepoUrl } from '$lib/hf';
	import type { CoreBranchVariant, CoreCatalogResponse, CoreDescribeResponse } from '$lib/types';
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

	interface DescribeEntry {
		loading: boolean;
		data: CoreDescribeResponse | null;
		error: string | null;
	}

	let described = $state<Record<string, DescribeEntry>>({});
	const describeSeq = new Map<string, number>();

	function variantKey(repository: string, revision: string): string {
		return `${repository}@${revision}`;
	}

	function isLocallyInspectable(v: CoreBranchVariant): boolean {
		return v.local_status !== 'not_downloaded' || (v.cached_on_nodes?.length ?? 0) > 0;
	}

	function formatMetadataRecord(rec: Record<string, unknown>): string {
		return Object.entries(rec)
			.filter(([, val]) => val !== null && val !== undefined && val !== '')
			.map(([k, val]) => `${k}: ${Array.isArray(val) ? val.join(', ') : String(val)}`)
			.join(' · ');
	}

	async function describeVariant(repository: string, v: CoreBranchVariant, deployment?: string) {
		const key = variantKey(repository, v.revision);
		if (!deployment && described[key] && !described[key].loading) {
			describeSeq.set(key, (describeSeq.get(key) ?? 0) + 1);
			const next = { ...described };
			delete next[key];
			described = next;
			return;
		}
		const seq = (describeSeq.get(key) ?? 0) + 1;
		describeSeq.set(key, seq);
		const prevData = described[key]?.data ?? null;
		described = {
			...described,
			[key]: { loading: true, data: prevData, error: null }
		};
		const node =
			v.local_status === 'not_downloaded' && v.cached_on_nodes?.length
				? v.cached_on_nodes[0]
				: undefined;
		const res = await apiPost<CoreDescribeResponse>(
			'/api/catalog/cores/describe',
			{
				core: `${repository}@${v.revision}`,
				...(node ? { node } : {}),
				...(deployment ? { deployment } : {})
			},
			{ fallbackError: 'Offline core inspection failed' }
		);
		if (describeSeq.get(key) !== seq) return;
		if (!res.ok) {
			described = {
				...described,
				[key]: { loading: false, data: described[key]?.data ?? null, error: res.error }
			};
			return;
		}
		const latestPrev = described[key]?.data ?? prevData;
		let mergedDeployments = res.data.deployments;
		if (mergedDeployments.length <= 1 && (latestPrev?.deployments.length ?? 0) > 1) {
			const combined = [...latestPrev!.deployments];
			for (const dep of [res.data.deployment, ...mergedDeployments]) {
				if (dep && !combined.includes(dep)) combined.push(dep);
			}
			mergedDeployments = combined;
		}
		described = {
			...described,
			[key]: {
				loading: false,
				data: { ...res.data, deployments: mergedDeployments },
				error: null
			}
		};
	}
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
					{@const dKey = variantKey(repo.repository, v.revision)}
					{@const descState = described[dKey]}
					{@const canDescribe = isLocallyInspectable(v)}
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
							{#if canDescribe}
								<button
									type="button"
									class="inline-flex min-h-8 items-center gap-1 rounded-lg border px-2.5 text-[11px] font-medium transition hover:bg-white/5 disabled:opacity-50"
									style="border-color: var(--c-border); color: {descState
										? 'var(--c-accent)'
										: 'var(--c-cyan)'}"
									disabled={descState?.loading}
									title="Run offline flare inspect --frontend --json to inspect reasoning_effort, deployments, and speech metadata"
									onclick={() => void describeVariant(repo.repository, v)}
								>
									{#if descState && !descState.loading}
										<ChevronUp class="h-3 w-3" />
										Hide
									{:else}
										<Info class="h-3 w-3" />
										{descState?.loading ? 'Inspecting…' : 'Inspect'}
									{/if}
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

						{#if descState}
							<div
								class="mt-1 space-y-2 border-t pt-2.5 text-[11px]"
								style="border-color: color-mix(in srgb, var(--c-border) 45%, transparent)"
							>
								{#if descState.error}
									<p class="font-mono" style="color: var(--c-crimson)">{descState.error}</p>
								{:else if descState.loading && !descState.data}
									<p style="color: var(--c-muted)">Running offline core inspection…</p>
								{:else if descState.data}
									{@const info = descState.data}
									<div class="flex flex-wrap items-center justify-between gap-2">
										<span class="font-mono" style="color: var(--c-muted)">
											Node: <strong style="color: var(--c-subtext)">{info.node}</strong>
										</span>
										{#if info.deployments.length > 1}
											<label class="inline-flex items-center gap-1.5" style="color: var(--c-muted)">
												<span>Deployment</span>
												<select
													class="rounded border px-1.5 py-0.5 font-mono text-[11px] outline-none"
													style="background: var(--c-surface); border-color: var(--c-border); color: var(--c-text)"
													value={info.deployment ?? info.deployments[0]}
													disabled={descState.loading}
													onchange={(e) =>
														void describeVariant(
															repo.repository,
															v,
															(e.currentTarget as HTMLSelectElement).value
														)}
												>
													{#each info.deployments as dep (dep)}
														<option value={dep}>{dep}</option>
													{/each}
												</select>
											</label>
										{:else if info.deployment}
											<span class="font-mono" style="color: var(--c-subtext)">
												{info.deployment}
											</span>
										{/if}
									</div>

									<div class="space-y-1">
										<div class="text-[10px] font-semibold uppercase" style="color: var(--c-muted)">
											Reasoning Effort
										</div>
										{#if info.reasoning_effort && info.reasoning_effort.values.length > 0}
											<div class="flex flex-wrap items-center gap-x-2 gap-y-1 font-mono">
												{#each info.reasoning_effort.values as val (val)}
													{@const isDefault = info.reasoning_effort.default_value === val}
													<span
														class="border-b pb-0.5"
														style="
															border-color: {isDefault ? 'var(--c-accent)' : 'transparent'};
															color: {isDefault ? 'var(--c-accent)' : 'var(--c-text)'};
															font-weight: {isDefault ? 600 : 400};
														"
													>
														{val}{#if isDefault}
															<span style="color: var(--c-muted)"> (default)</span>{/if}
													</span>
												{/each}
											</div>
										{:else}
											<p style="color: var(--c-muted)">No reasoning_effort vocabulary declared.</p>
										{/if}
									</div>

									{#if info.reasoning}
										<div class="font-mono" style="color: var(--c-subtext)">
											<span style="color: var(--c-muted)">Reasoning:</span>
											{formatMetadataRecord(info.reasoning)}
										</div>
									{/if}

									{#if info.speech}
										<div class="font-mono" style="color: var(--c-subtext)">
											<span style="color: var(--c-muted)">Speech:</span>
											{formatMetadataRecord(info.speech)}
										</div>
									{/if}
								{/if}
							</div>
						{/if}
					</div>
				{/each}
			</div>
		</article>
	{/each}
</div>
