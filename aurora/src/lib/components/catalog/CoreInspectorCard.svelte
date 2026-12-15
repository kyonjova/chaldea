<script lang="ts">
	import { goto } from '$app/navigation';
	import {
		AlertTriangle,
		CheckCircle2,
		Download,
		Search,
		ShieldAlert,
		Sparkles,
		Terminal,
		X
	} from '@lucide/svelte';
	import { apiGet } from '$lib/api';
	import StatusBadge from '$lib/components/StatusBadge.svelte';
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
	<div class="flex items-center gap-2 text-xs font-bold tracking-wider uppercase" style="color: var(--c-accent)">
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
			class="min-h-11 flex-1 rounded-xl border px-3.5 font-mono text-xs outline-none sm:min-h-10"
			style="background: var(--c-bg); border-color: var(--c-border); color: var(--c-text)"
		/>
		<button
			type="submit"
			disabled={inspecting || !inspectUrl.trim()}
			class="inline-flex min-h-11 items-center justify-center gap-1.5 rounded-xl px-4 text-xs font-semibold transition hover:brightness-110 disabled:opacity-45 sm:min-h-10"
			style="background: var(--c-accent); color: var(--c-bg)"
		>
			<Search class="h-3.5 w-3.5" />
			{inspecting ? 'Inspecting…' : 'Inspect Core'}
		</button>
	</form>

	{#if inspectError}
		<div
			class="flex items-start justify-between gap-2 rounded-xl border p-3 text-xs"
			style="border-color: var(--c-crimson); color: var(--c-crimson)"
		>
			<span class="min-w-0 flex-1 break-words">{inspectError}</span>
			<button
				type="button"
				class="inline-flex h-5 w-5 shrink-0 items-center justify-center rounded-md transition hover:bg-white/10"
				style="color: var(--c-crimson)"
				title="Dismiss error"
				aria-label="Dismiss inspect error"
				onclick={() => (inspectError = null)}
			>
				<X class="h-3.5 w-3.5" />
			</button>
		</div>
	{/if}

	{#if inspectResult}
		{@const ins = inspectResult}
		{@const rep = ins.report}
		{@const recVar =
			ins.repo.variants.find((v) => v.revision === rep.recommended_revision) ?? ins.repo.variants[0]}
		<div
			class="space-y-3 rounded-xl border p-3.5 text-xs"
			style="background: var(--c-bg); border-color: color-mix(in srgb, var(--c-accent) 45%, transparent)"
		>
			<div class="flex flex-wrap items-start justify-between gap-2">
				<div>
					<div class="flex flex-wrap items-center gap-1.5 font-mono text-sm font-bold" style="color: var(--c-text)">
						<span>{ins.repo.repository}</span>
						{#if ins.repo.modality === 'diffusion'}
							<StatusBadge tone="violet" size="xs">Diffusion</StatusBadge>
						{:else if ins.repo.modality === 'omni'}
							<StatusBadge tone="cyan" size="xs">Omni</StatusBadge>
						{/if}
					</div>
					<div class="mt-0.5 flex flex-wrap gap-2" style="color: var(--c-muted)">
						{#if rep.recommended_revision}
							<span>Recommended rev: <strong style="color: var(--c-cyan)">{rep.recommended_revision}</strong></span>
						{/if}
						{#if recVar?.total_bytes}
							<span>Size: <strong style="color: var(--c-text)">{fmtBytes(recVar.total_bytes, 1)}</strong></span>
						{/if}
						{#if recVar?.has_engram}
							<span style="color: var(--c-violet)">Engram detected</span>
						{/if}
					</div>
				</div>

				{#if rep.fits_disk === true}
					<span class="inline-flex items-center gap-1 rounded-full px-2.5 py-0.5 font-semibold" style="background: color-mix(in srgb, var(--c-ok) 18%, transparent); color: var(--c-ok)">
						<CheckCircle2 class="h-3.5 w-3.5" /> Fits NVMe ({fmtBytes(ins.disk_free_bytes, 1)} free)
					</span>
				{:else if rep.fits_disk === false}
					<span class="inline-flex items-center gap-1 rounded-full px-2.5 py-0.5 font-semibold" style="background: color-mix(in srgb, var(--c-crimson) 18%, transparent); color: var(--c-crimson)">
						<AlertTriangle class="h-3.5 w-3.5" /> Exceeds free space
					</span>
				{/if}
			</div>

			<!-- Memory-aware Suggested Placement & Target Node Picker -->
			<div class="flex flex-wrap items-center gap-2 font-mono text-[11px]">
				{#if rep.suggested_tp}
					<span class="cockpit-pill px-2.5 py-0.5 font-semibold" style="color: var(--c-accent)">
						Suggested TP{rep.suggested_tp}
					</span>
				{/if}
				{#if allClusterNodes.length > 0}
					{@const isSingleGpu = rep.suggested_tp === 1}
					<span style="color: var(--c-muted)">
						{isSingleGpu ? 'Target Spark (1-GPU):' : 'Target Sparks:'}
					</span>
					{#each allClusterNodes as n (n)}
						{@const selected = inspectStageNodes.includes(n)}
						<button
							type="button"
							class="rounded-md border px-2 py-0.5 transition"
							style="
								background: {selected ? 'color-mix(in srgb, var(--c-accent) 18%, var(--c-surface))' : 'var(--c-surface)'};
								border-color: {selected ? 'var(--c-accent)' : 'var(--c-border)'};
								color: {selected ? 'var(--c-accent)' : 'var(--c-subtext)'};
							"
							onclick={() => toggleInspectStageNode(n, isSingleGpu)}
						>
							{n}
						</button>
					{/each}
					{#if rep.suggested_tp && inspectStageNodes.length !== rep.suggested_tp}
						<span
							class="rounded-md px-2 py-0.5 text-[10px]"
							style="background: color-mix(in srgb, var(--c-amber) 14%, var(--c-surface)); color: var(--c-amber)"
						>
							Selected {inspectStageNodes.length} Spark{inspectStageNodes.length === 1 ? '' : 's'} (core expects TP{rep.suggested_tp})
						</span>
					{/if}
				{:else if rep.suggested_nodes && rep.suggested_nodes.length > 0}
					<span class="rounded-md px-2 py-0.5" style="background: var(--c-surface); color: var(--c-text)">
						Nodes: {rep.suggested_nodes.join(', ')}
					</span>
				{/if}
				{#if rep.suggested_roce_flag}
					<span class="rounded-md px-2 py-0.5" style="background: var(--c-surface); color: var(--c-cyan)">
						{rep.suggested_roce_flag}
					</span>
				{/if}
			</div>

			{#if rep.storage_warning}
				<div class="flex items-start gap-1.5 text-[11px]" style="color: var(--c-amber)">
					<AlertTriangle class="mt-0.5 h-3.5 w-3.5 shrink-0" />
					<span>{rep.storage_warning}</span>
				</div>
			{/if}

			{#if rep.publisher_profile || rep.publisher_warning}
				<div
					class="space-y-1 rounded-xl border p-2.5 text-[11px]"
					style="background: color-mix(in srgb, var(--c-amber) 8%, var(--c-surface)); border-color: color-mix(in srgb, var(--c-amber) 45%, transparent)"
				>
					{#if rep.publisher_profile}
						<div class="flex flex-wrap items-center gap-2 font-mono" style="color: var(--c-text)">
							<ShieldAlert class="h-3.5 w-3.5 shrink-0" style="color: var(--c-amber)" />
							<span>Publisher: <strong>{rep.publisher_profile.name || rep.publisher_profile.namespace || 'third-party'}</strong></span>
							{#if rep.publisher_profile.branch}
								<span class="cockpit-pill px-2 py-0.5 text-[10px]" style="color: var(--c-cyan)">
									publisher.json on {rep.publisher_profile.branch}
								</span>
							{/if}
						</div>
					{/if}
					{#if rep.publisher_warning}
						<div style="color: var(--c-amber)">{rep.publisher_warning}</div>
					{/if}
				</div>
			{/if}

			<div class="flex flex-wrap gap-2 pt-1">
				<button
					type="button"
					class="inline-flex min-h-9 items-center gap-1.5 rounded-xl px-3.5 font-semibold transition hover:brightness-110"
					style="background: var(--c-accent); color: var(--c-bg)"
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
					class="inline-flex min-h-9 items-center gap-1.5 rounded-xl border px-3.5 font-medium transition hover:bg-white/5"
					style="border-color: var(--c-border); color: var(--c-text)"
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
					class="inline-flex min-h-9 items-center gap-1.5 rounded-xl border px-3.5 font-medium transition hover:bg-white/5"
					style="border-color: var(--c-cyan); color: var(--c-cyan)"
					onclick={() => openInCommandBuilder(ins)}
				>
					<Terminal class="h-3.5 w-3.5" />
					Open in Command Builder
				</button>
			</div>
		</div>
	{/if}
</section>
