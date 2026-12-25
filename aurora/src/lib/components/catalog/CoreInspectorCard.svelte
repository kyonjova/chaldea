<script lang="ts">
	import { goto } from '$app/navigation';
	import {
		AlertTriangle,
		CheckCircle2,
		Download,
		Search,
		ShieldAlert,
		Sparkles,
		Terminal
	} from '@lucide/svelte';
	import { apiGet } from '$lib/api';
	import AlertBanner from '$lib/components/AlertBanner.svelte';
	import { fmtBytes } from '$lib/format';
	import type { CoreInspectResponse } from '$lib/types';

	export interface DownloadRequest {
		repository: string;
		revision: string;
		mode?: 'hf' | 'flare';
		target?: 'models' | 'cores';
		dir_name?: string;
		nodes?: string[];
	}

	let {
		allClusterNodes,
		onDownload
	}: {
		allClusterNodes: string[];
		onDownload: (payload: DownloadRequest) => void | Promise<void>;
	} = $props();

	let inspectUrl = $state('');
	let inspecting = $state(false);
	let inspectResult = $state<CoreInspectResponse | null>(null);
	let inspectError = $state<string | null>(null);
	let inspectStageNodes = $state<string[]>([]);
	let inspectSeq = 0;

	export async function inspect(urlOverride?: string) {
		const target = (urlOverride ?? inspectUrl).trim();
		if (!target) return;
		const seq = ++inspectSeq;
		inspectUrl = target;
		inspecting = true;
		inspectError = null;
		try {
			const res = await apiGet<CoreInspectResponse>(
				`/api/catalog/cores/inspect?url=${encodeURIComponent(target)}`,
				{ fallbackError: 'Inspect failed' }
			);
			if (seq !== inspectSeq) return;
			if (!res.ok) {
				inspectError = res.error;
				inspectResult = null;
				return;
			}
			const data = res.data;
			inspectResult = data;
			const suggested = data.report.suggested_nodes ?? [];
			if (data.report.suggested_tp === 1 && suggested.length > 0) {
				inspectStageNodes = [suggested[0]];
			} else if (suggested.length > 0) {
				inspectStageNodes = [...suggested];
			} else if (allClusterNodes.length > 0) {
				inspectStageNodes = [allClusterNodes[0]];
			} else {
				inspectStageNodes = [];
			}
		} finally {
			if (seq === inspectSeq) inspecting = false;
		}
	}

	function toggleInspectStageNode(nodeName: string, singleNodePreferred: boolean) {
		if (singleNodePreferred) {
			inspectStageNodes = [nodeName];
			return;
		}
		if (inspectStageNodes.includes(nodeName)) {
			if (inspectStageNodes.length > 1) {
				inspectStageNodes = inspectStageNodes.filter((n) => n !== nodeName);
			}
		} else {
			inspectStageNodes = [...inspectStageNodes, nodeName];
		}
	}

	function openInCommandBuilder(ins: CoreInspectResponse) {
		const rev = ins.report.recommended_revision;
		const coreSpec = rev ? `${ins.repo.repository}@${rev}` : ins.repo.repository;
		const params = new URLSearchParams({ core: coreSpec });
		const targetNodes =
			inspectStageNodes.length > 0 ? inspectStageNodes : (ins.report.suggested_nodes ?? []);
		if (targetNodes.length > 0) {
			params.set('nodes', targetNodes.join(','));
		}
		const flags = ins.report.recommended_flags ?? {};
		if (flags.embedding_table_storage) params.set('engram', '1');
		if (typeof flags.lossless_kv_compression === 'string') {
			params.set('kv', flags.lossless_kv_compression);
		}
		void goto(`/models?${params.toString()}`);
	}
</script>

<!-- Paste Hugging Face FLARE Link Inspector -->
<section class="cockpit-card space-y-3 p-4">
	<div
		class="flex items-center gap-2 text-xs font-bold tracking-wider uppercase"
		style="color: var(--c-accent)"
	>
		<Sparkles class="h-3.5 w-3.5" />
		Paste Hugging Face FLARE Link (Pre-Download Inspector)
	</div>

	<form
		class="flex flex-col gap-2 sm:flex-row"
		onsubmit={(e) => {
			e.preventDefault();
			void inspect();
		}}
	>
		<input
			bind:value={inspectUrl}
			oninput={() => {
				if (inspectError) inspectError = null;
			}}
			placeholder="local-inference-lab/DeepSeek-V4.1-Flash-1017-FLARE or https://huggingface.co/…"
			class="min-h-10 flex-1 rounded-md border px-3 font-mono text-xs outline-none sm:min-h-9"
			style="background: var(--c-bg); border-color: var(--c-border); color: var(--c-text)"
		/>
		<button
			type="submit"
			disabled={inspecting || !inspectUrl.trim()}
			class="inline-flex min-h-10 items-center justify-center gap-1.5 rounded-lg px-4 text-xs font-semibold transition hover:brightness-110 disabled:opacity-45 sm:min-h-9"
			style="background: var(--c-accent); color: var(--c-bg)"
		>
			<Search class="h-3.5 w-3.5" />
			{inspecting ? 'Inspecting…' : 'Inspect Core'}
		</button>
	</form>

	{#if inspectError}
		<AlertBanner tone="error" message={inspectError} ondismiss={() => (inspectError = null)} />
	{/if}

	{#if inspectResult}
		{@const ins = inspectResult}
		{@const rep = ins.report}
		{@const recVar =
			ins.repo.variants.find((v) => v.revision === rep.recommended_revision) ?? ins.repo.variants[0]}
		{@const metaItems = [
			ins.repo.modality === 'diffusion'
				? 'Diffusion'
				: ins.repo.modality === 'omni'
					? 'Omni'
					: null,
			rep.recommended_revision ? `rev: ${rep.recommended_revision}` : null,
			recVar?.total_bytes ? fmtBytes(recVar.total_bytes, 1) : null,
			recVar?.has_engram ? 'Engram' : null,
			rep.suggested_tp ? `Suggested TP${rep.suggested_tp}` : null,
			rep.suggested_roce_flag ?? null
		].filter(Boolean)}
		<div
			class="space-y-3 border-t pt-3 text-xs"
			style="border-color: color-mix(in srgb, var(--c-border) 40%, transparent)"
		>
			<div class="flex flex-wrap items-start justify-between gap-2">
				<div class="min-w-0 space-y-0.5">
					<div class="break-all font-mono text-sm font-bold" style="color: var(--c-text)">
						{ins.repo.repository}
					</div>
					{#if metaItems.length > 0}
						<div class="tabular font-mono text-[11px]" style="color: var(--c-subtext)">
							{metaItems.join(' · ')}
						</div>
					{/if}
				</div>

				{#if rep.fits_disk === true}
					<span
						class="tabular inline-flex shrink-0 items-center gap-1 font-mono text-[11px] font-semibold"
						style="color: var(--c-ok)"
					>
						<CheckCircle2 class="h-3.5 w-3.5" />
						Fits NVMe ({fmtBytes(ins.disk_free_bytes, 1)} free)
					</span>
				{:else if rep.fits_disk === false}
					<span
						class="inline-flex shrink-0 items-center gap-1 font-mono text-[11px] font-semibold"
						style="color: var(--c-crimson)"
					>
						<AlertTriangle class="h-3.5 w-3.5" />
						Exceeds free space
					</span>
				{/if}
			</div>

			<!-- Memory-aware Suggested Placement & Target Node Picker -->
			{#if allClusterNodes.length > 0}
				{@const isSingleGpu = rep.suggested_tp === 1}
				<div class="flex flex-wrap items-center gap-2 font-mono text-[11px]">
					<span style="color: var(--c-muted)">
						{isSingleGpu ? 'Target Spark (1-GPU):' : 'Target Sparks:'}
					</span>
					{#each allClusterNodes as n (n)}
						{@const selected = inspectStageNodes.includes(n)}
						<button
							type="button"
							class="border-b-2 px-1 py-0.5 transition"
							style="
								border-color: {selected ? 'var(--c-accent)' : 'transparent'};
								color: {selected ? 'var(--c-accent)' : 'var(--c-muted)'};
								font-weight: {selected ? 600 : 400};
							"
							onclick={() => toggleInspectStageNode(n, isSingleGpu)}
						>
							{n}
						</button>
					{/each}
					{#if rep.suggested_tp && inspectStageNodes.length !== rep.suggested_tp}
						<span class="text-[11px]" style="color: var(--c-amber)">
							· Selected {inspectStageNodes.length} Spark{inspectStageNodes.length === 1 ? '' : 's'} (expects TP{rep.suggested_tp})
						</span>
					{/if}
				</div>
			{:else if rep.suggested_nodes && rep.suggested_nodes.length > 0}
				<div class="font-mono text-[11px]" style="color: var(--c-subtext)">
					Nodes: {rep.suggested_nodes.join(', ')}
				</div>
			{/if}

			{#if rep.storage_warning}
				<div class="flex items-start gap-1.5 text-[11px]" style="color: var(--c-amber)">
					<AlertTriangle class="mt-0.5 h-3.5 w-3.5 shrink-0" />
					<span>{rep.storage_warning}</span>
				</div>
			{/if}

			{#if rep.publisher_profile || rep.publisher_warning}
				<div
					class="space-y-1 border-l-2 pl-2.5 text-[11px]"
					style="border-color: var(--c-amber)"
				>
					{#if rep.publisher_profile}
						<div class="flex flex-wrap items-center gap-x-2 gap-y-0.5 font-mono" style="color: var(--c-text)">
							<ShieldAlert class="h-3.5 w-3.5 shrink-0" style="color: var(--c-amber)" />
							<span>
								Publisher: <strong>{rep.publisher_profile.name || rep.publisher_profile.namespace || 'third-party'}</strong>
							</span>
							{#if rep.publisher_profile.branch}
								<span style="color: var(--c-cyan)">
									· publisher.json on {rep.publisher_profile.branch}
								</span>
							{/if}
						</div>
					{/if}
					{#if rep.publisher_warning}
						<div style="color: var(--c-amber)">{rep.publisher_warning}</div>
					{/if}
				</div>
			{/if}

			<div
				class="flex flex-wrap items-center gap-4 border-t pt-2.5"
				style="border-color: color-mix(in srgb, var(--c-border) 30%, transparent)"
			>
				<button
					type="button"
					class="inline-flex min-h-8 items-center gap-1.5 font-semibold transition hover:underline"
					style="color: var(--c-accent)"
					onclick={() =>
						onDownload({
							repository: ins.repo.repository,
							revision: rep.recommended_revision || recVar?.revision || 'gb10',
							mode: 'flare',
							nodes: inspectStageNodes.length > 0 ? inspectStageNodes : rep.suggested_nodes
						})}
				>
					<Download class="h-3.5 w-3.5" />
					Stage to {inspectStageNodes.length === 1 ? inspectStageNodes[0] : 'Selected Sparks'}
				</button>

				<button
					type="button"
					class="inline-flex min-h-8 items-center gap-1.5 font-medium transition hover:underline"
					style="color: var(--c-text)"
					onclick={() =>
						onDownload({
							repository: ins.repo.repository,
							revision: rep.recommended_revision || recVar?.revision || 'gb10',
							mode: 'hf',
							target: 'cores'
						})}
				>
					<Download class="h-3.5 w-3.5" />
					Download to Local NVMe
				</button>

				<button
					type="button"
					class="inline-flex min-h-8 items-center gap-1.5 font-medium transition hover:underline"
					style="color: var(--c-cyan)"
					onclick={() => openInCommandBuilder(ins)}
				>
					<Terminal class="h-3.5 w-3.5" />
					Open in Command Builder
				</button>
			</div>
		</div>
	{/if}
</section>
