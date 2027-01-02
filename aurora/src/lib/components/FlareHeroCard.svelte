<script lang="ts">
	import {
		Activity,
		Gauge,
		Image,
		Layers,
		Moon,
		Radio,
		Square,
		Sun,
		Terminal,
		Video,
		Zap
	} from '@lucide/svelte';
	import StatusBadge from '$lib/components/StatusBadge.svelte';
	import {
		classifyModelModalities,
		fmtBytes,
		fmtRateBps,
		fmtTokens,
		fmtTps,
		fmtUptime
	} from '$lib/format';
	import { cluster } from '$lib/stores/cluster.svelte';
	import type { PingResult } from '$lib/types';

	let pinging = $state(false);
	let lastPing = $state<PingResult | null>(null);

	let liveGroupNames = $derived(cluster.runningGroupNames);
	let activeName = $derived(cluster.activeGroupName);
	let activeOp = $derived(
		cluster.operation?.state === 'running' &&
			(cluster.operation.kind === 'start' ||
				cluster.operation.kind === 'stop' ||
				cluster.operation.kind === 'switch' ||
				cluster.operation.kind === 'launch' ||
				cluster.operation.kind === 'full_start' ||
				cluster.operation.kind === 'full_stop' ||
				cluster.operation.kind === 'full_restart' ||
				cluster.operation.kind === 'sleep' ||
				cluster.operation.kind === 'wake')
			? cluster.operation
			: null
	);
	let activeOpActionLabel = $derived(
		activeOp
			? activeOp.kind === 'stop' || activeOp.kind === 'full_stop'
				? `Stopping ${activeOp.group || 'model'}…`
				: activeOp.kind === 'sleep'
					? `Sleeping ${activeOp.group || 'model'}…`
					: activeOp.kind === 'wake'
						? `Waking ${activeOp.group || 'model'}…`
						: activeOp.kind === 'switch'
							? `Switching to ${activeOp.group || 'model'}…`
							: `Starting ${activeOp.group || 'model'}…`
			: ''
	);
	let activePing = $derived(lastPing?.group === activeName ? lastPing : null);
	let group = $derived(cluster.activeGroupMetrics);
	let latest = $derived(group?.latest ?? null);
	let detail = $derived(group?.detail ?? null);
	let sleeping = $derived(Boolean(group?.sleeping));
	let busyRequests = $derived((latest?.active ?? 0) + (latest?.pending ?? 0));
	let sleepLevel = $derived(group?.sleep_level ?? null);
	let mod = $derived(classifyModelModalities(detail?.model));
	let isZeroKv = $derived(mod.isPureDiffusion || mod.isAudioDiffusion || mod.isEncode);
	let diffusion = $derived(detail?.diffusion ?? null);
	let encodeDetail = $derived(detail?.encode ?? null);
	let videoTotal = $derived(Math.max(diffusion?.videos_total ?? 0, latest?.completed ?? 0));

	let kvTotal = $derived(latest?.kv_total_tokens ?? 0);
	let kvFree = $derived(latest?.kv_free_tokens ?? 0);
	let kvCached = $derived(latest?.kv_cached_tokens ?? 0);
	let kvActive = $derived(Math.max(0, kvTotal - kvFree - kvCached));
	let kvActivePct = $derived(kvTotal > 0 ? Math.min(100, (kvActive / kvTotal) * 100) : 0);
	let kvCachedPct = $derived(
		kvTotal > 0 ? Math.min(100 - kvActivePct, (kvCached / kvTotal) * 100) : 0
	);
	let kvUsedPct = $derived(kvTotal > 0 ? Math.round(((kvActive + kvCached) / kvTotal) * 100) : 0);
	let mtpTau = $derived(
		latest?.mean_toks_per_step ??
			detail?.mean_toks_per_step ??
			(latest?.acceptance != null ? 1 + latest.acceptance : null)
	);
	let mtpAcceptRate = $derived(latest?.accept_rate ?? detail?.mtp_accept_rate ?? null);
	let mtpActive = $derived(
		(latest?.verify_per_second ?? 0) > 0 ||
			mtpTau != null ||
			mtpAcceptRate != null ||
			(detail?.draft_rounds ?? 0) > 0
	);

	function fmtLatencySec(sec?: number | null): string {
		if (sec == null || !Number.isFinite(sec) || sec < 0) return '—';
		if (sec >= 1) return `${sec.toFixed(2)}s`;
		const ms = sec * 1000;
		if (ms >= 100) return `${ms.toFixed(0)}ms`;
		return `${ms.toFixed(1)}ms`;
	}

	function fmtRejectionTooltip(rejections?: Record<string, number>): string {
		const entries = Object.entries(rejections ?? {}).filter(([, count]) => count > 0);
		if (entries.length === 0) return 'No admission rejections recorded';
		return entries.map(([reason, count]) => `${reason}: ${count}`).join('\n');
	}

	async function runPing() {
		if (!activeName || pinging) return;
		const target = activeName;
		pinging = true;
		lastPing = null;
		try {
			const res = await cluster.pingGroup(target);
			if (res && activeName === target) {
				lastPing = { ...res, group: target };
			}
		} finally {
			pinging = false;
		}
	}
</script>

<section class="cockpit-card p-4 sm:p-5">
	<!-- Header -->
	<div class="flex flex-col gap-3 sm:flex-row sm:items-start sm:justify-between">
		<div class="min-w-0 flex-1 space-y-1">
			<div class="flex flex-wrap items-center gap-2">
				<span class="text-xs font-bold tracking-wider uppercase" style="color: var(--c-accent)">
					✦ Flare Engine
				</span>
				{#if group}
					<StatusBadge tone={group.serving ? (sleeping ? 'cyan' : 'ok') : 'amber'}>
						{sleeping
							? `Sleeping${sleepLevel != null ? ` L${sleepLevel}` : ''}`
							: group.serving
								? 'Serving'
								: 'Loading'}
					</StatusBadge>
					{#if activeOp}
						<span class="font-mono text-[11px]" style="color: var(--c-amber)">
							· {activeOp.phase || activeOp.kind}: {activeOp.group || 'cluster'}
						</span>
					{/if}
				{:else if activeOp}
					<StatusBadge tone="amber">
						{activeOp.phase || activeOp.kind}
					</StatusBadge>
				{:else}
					<span class="text-xs" style="color: var(--c-muted)">No active model</span>
				{/if}
			</div>

			<h2
				class="break-words text-base font-bold sm:truncate sm:text-lg"
				style="color: var(--c-text)"
				title={group ? group.model || activeName || undefined : undefined}
			>
				{#if group}
					{group.model || activeName}
					{#if activeName && group.model && group.model !== activeName}
						<span class="ml-1.5 font-mono text-xs font-normal" style="color: var(--c-muted)">
							({activeName})
						</span>
					{/if}
				{:else if activeOp}
					{activeOpActionLabel}
				{:else}
					Cluster idle — start a model from Models
				{/if}
			</h2>

			{#if group}
				<div
					class="tabular flex flex-wrap items-center gap-x-1.5 gap-y-0.5 font-mono text-[11px]"
					style="color: var(--c-subtext)"
				>
					<span>TP{group.ranks?.length || 1}</span>
					{#if mod.isPureVideo}
						<span style="color: var(--c-muted)">·</span>
						<span style="color: var(--c-violet)">Video</span>
					{:else if mod.isPureDiffusion}
						<span style="color: var(--c-muted)">·</span>
						<span style="color: var(--c-violet)">Diffusion</span>
					{:else if mod.isAudioDiffusion}
						<span style="color: var(--c-muted)">·</span>
						<span style="color: var(--c-violet)" title="Standalone zero-KV audio diffusion core">
							Audio Diff
						</span>
					{:else if mod.isDedicatedAsr}
						<span style="color: var(--c-muted)">·</span>
						<span
							style="color: var(--c-cyan)"
							title="Dedicated audio transcription core (/v1/audio/transcriptions, /v1/audio/translations)"
						>
							ASR
						</span>
					{:else if mod.isOmni}
						<span style="color: var(--c-muted)">·</span>
						<span style="color: var(--c-cyan)">Omni</span>
					{:else if mod.isEncode}
						<span style="color: var(--c-muted)">·</span>
						<span style="color: var(--c-cyan)">
							{#if mod.servesEmbeddings && mod.servesRerank}
								Embed + Rerank
							{:else if mod.servesEmbeddings}
								Embeddings{#if detail?.model?.embedding_dim}
									({detail.model.embedding_dim}d){/if}
							{:else}
								Rerank{#if detail?.model?.score_dim}
									({detail.model.score_dim}d){/if}
							{/if}
						</span>
					{/if}
					{#if encodeDetail && (encodeDetail.embeddings_total > 0 || encodeDetail.rerank_total > 0 || encodeDetail.encode_launches > 0)}
						<span style="color: var(--c-muted)">·</span>
						<span style="color: var(--c-subtext)">
							{#if encodeDetail.embeddings_total > 0}{encodeDetail.embeddings_total} embed{/if}{#if encodeDetail.embeddings_total > 0 && encodeDetail.rerank_total > 0}
								/
							{/if}{#if encodeDetail.rerank_total > 0}{encodeDetail.rerank_total} rerank{/if}{#if encodeDetail.encode_launches > 0}
								({encodeDetail.encode_launches} encode){/if}
						</span>
					{/if}
					{#if detail?.model?.video_i2v}
						<span style="color: var(--c-muted)">·</span>
						<span style="color: var(--c-ok)">I2V</span>
					{/if}
					{#if mod.producesAudioSpeech && !mod.isAudioDiffusion}
						<span style="color: var(--c-muted)">·</span>
						<span style="color: var(--c-cyan)">TTS</span>
					{:else if mod.producesAudio && !mod.isAudioDiffusion}
						<span style="color: var(--c-muted)">·</span>
						<span style="color: var(--c-cyan)">Audio</span>
					{/if}
					{#if detail?.model?.image_editing && !mod.isPureVideo}
						<span style="color: var(--c-muted)">·</span>
						<span style="color: var(--c-ok)">Edit</span>
					{/if}
					{#if detail?.model?.preview_images === true && !mod.isPureVideo}
						<span style="color: var(--c-muted)">·</span>
						<span
							style="color: var(--c-cyan)"
							title="Streams intermediate diffusion preview images during generation"
						>
							Previews
						</span>
					{/if}
					{#if !mod.isPureDiffusion && mod.acceptsImage}
						<span style="color: var(--c-muted)">·</span>
						<span title="Accepts image inputs (Vision)">Vision</span>
					{/if}
					{#if mod.acceptsVideo}
						<span style="color: var(--c-muted)">·</span>
						<span
							style="color: var(--c-cyan)"
							title="Accepts video_url inputs in multimodal chat requests"
						>
							Video-In
						</span>
					{/if}
					{#if mod.acceptsAudio && !mod.isDedicatedAsr}
						<span style="color: var(--c-muted)">·</span>
						<span
							style="color: var(--c-cyan)"
							title="Accepts audio inputs in multimodal chat and transcription requests"
						>
							Audio-In
						</span>
					{/if}
					{#if detail?.mtp_depths && detail.mtp_depths.length > 0}
						<span style="color: var(--c-muted)">·</span>
						<span>
							MTP{#if (detail?.speculative_draft_tokens ?? 0) > 0}
								d{detail.speculative_draft_tokens}{/if}
						</span>
					{/if}
					{#if detail?.engram}
						<span style="color: var(--c-muted)">·</span>
						<span style="color: var(--c-violet)">Engram</span>
					{/if}
					{#if detail?.kv_codec?.compression_ratio}
						<span style="color: var(--c-muted)">·</span>
						<span style="color: var(--c-ok)">
							KV-Codec {detail.kv_codec.compression_ratio.toFixed(2)}×
						</span>
					{/if}
					{#if detail?.model?.default_video_size}
						<span style="color: var(--c-muted)">·</span>
						<span>
							{detail.model.default_video_size}{#if detail.model.default_video_seconds}
								({detail.model.default_video_seconds}s){/if}
						</span>
					{:else if detail?.model?.default_resolution}
						<span style="color: var(--c-muted)">·</span>
						<span>{detail.model.default_resolution}</span>
					{/if}
					<span style="color: var(--c-muted)">·</span>
					<span style="color: var(--c-muted)">up {fmtUptime(group.uptime_seconds)}</span>
				</div>
			{/if}
		</div>

		<!-- Multi-group selector + quick actions -->
		<div class="flex shrink-0 flex-wrap items-center gap-1">
			{#if liveGroupNames.length > 1}
				<div
					class="mr-1.5 flex items-center gap-0.5 border-b"
					style="border-color: color-mix(in srgb, var(--c-border) 35%, transparent)"
				>
					{#each liveGroupNames as gname (gname)}
						<button
							type="button"
							class="-mb-px border-b-2 px-2.5 py-1.5 text-xs font-semibold transition"
							style="
								border-color: {activeName === gname ? 'var(--c-accent)' : 'transparent'};
								color: {activeName === gname ? 'var(--c-accent)' : 'var(--c-muted)'};
							"
							onclick={() => (cluster.selectedGroup = gname)}
						>
							{gname}
						</button>
					{/each}
				</div>
			{/if}

			{#if activeOp}
				<button
					type="button"
					class="inline-flex min-h-9 items-center gap-1.5 px-2.5 text-xs font-medium transition hover:bg-[color-mix(in_srgb,var(--c-text)_8%,transparent)]"
					style="color: var(--c-amber)"
					onclick={() => cluster.openOperationLogs()}
				>
					<Terminal class="h-3.5 w-3.5" />
					{group ? 'Op Logs' : 'View Logs'}
				</button>
			{/if}

			{#if group && activeName}
				<button
					type="button"
					class="inline-flex min-h-9 items-center gap-1.5 px-2.5 text-xs font-medium transition hover:bg-[color-mix(in_srgb,var(--c-text)_8%,transparent)] disabled:opacity-45"
					style="color: var(--c-text)"
					disabled={pinging || !group.serving || sleeping}
					onclick={runPing}
				>
					<Radio class="h-3.5 w-3.5" style="color: var(--c-ok)" />
					{pinging ? 'Pinging…' : activePing?.ok ? `${activePing.latency_ms}ms` : 'Ping'}
				</button>

				{#if sleeping}
					<button
						type="button"
						class="inline-flex min-h-9 items-center gap-1.5 px-2.5 text-xs font-medium transition hover:bg-[color-mix(in_srgb,var(--c-text)_8%,transparent)] disabled:opacity-45"
						style="color: var(--c-cyan)"
						disabled={cluster.operation?.state === 'running' || cluster.actionBusy}
						onclick={() => cluster.wakeGroup(activeName)}
					>
						<Sun class="h-3.5 w-3.5" />
						Wake
					</button>
				{:else if group.serving}
					<button
						type="button"
						class="inline-flex min-h-9 items-center gap-1.5 px-2.5 text-xs font-medium transition hover:bg-[color-mix(in_srgb,var(--c-text)_8%,transparent)] disabled:opacity-45"
						style="color: var(--c-cyan)"
						disabled={cluster.operation?.state === 'running' || cluster.actionBusy}
						onclick={() => {
							if (
								busyRequests > 0 &&
								!window.confirm(
									`${activeName} has ${busyRequests} active/queued request(s). Helios drains requests before sleeping (up to the sleep timeout); continue?`
								)
							) {
								return;
							}
							void cluster.sleepGroup(activeName);
						}}
					>
						<Moon class="h-3.5 w-3.5" />
						Sleep
					</button>
				{/if}

				<button
					type="button"
					class="inline-flex min-h-9 items-center gap-1.5 px-2.5 text-xs font-medium transition hover:bg-[color-mix(in_srgb,var(--c-text)_8%,transparent)]"
					style="color: var(--c-subtext)"
					onclick={() => cluster.openGroupLogs(activeName)}
				>
					<Terminal class="h-3.5 w-3.5" />
					Logs
				</button>

				<button
					type="button"
					class="inline-flex min-h-9 items-center gap-1.5 px-2.5 text-xs font-semibold transition hover:bg-[color-mix(in_srgb,var(--c-crimson)_12%,transparent)] disabled:opacity-45"
					style="color: var(--c-crimson)"
					disabled={cluster.operation?.state === 'running' || cluster.actionBusy}
					onclick={() => cluster.stopGroup(activeName)}
				>
					<Square class="h-3.5 w-3.5" />
					Stop
				</button>
			{/if}
		</div>
	</div>

	{#if group}
		<!-- Borderless Typographic KPI Band -->
		<dl
			class="mt-4 grid grid-cols-2 gap-x-5 gap-y-3 border-t pt-3.5 {isZeroKv
				? 'sm:grid-cols-4'
				: 'sm:grid-cols-3 lg:grid-cols-5'}"
			style="border-color: color-mix(in srgb, var(--c-border) 35%, transparent)"
		>
			{#if mod.isPureVideo}
				<div>
					<dt class="text-[11px] font-medium tracking-wide uppercase" style="color: var(--c-muted)">
						Videos
					</dt>
					<dd
						class="tabular mt-0.5 flex items-baseline gap-1 font-mono text-xl font-bold"
						style="color: var(--c-violet)"
					>
						{videoTotal}
						<span class="text-[11px] font-normal" style="color: var(--c-muted)">clips</span>
					</dd>
					<dd class="tabular mt-0.5 font-mono text-[11px]" style="color: var(--c-subtext)">
						{detail?.model?.default_video_size ??
							'NVENC MP4'}{#if detail?.model?.default_video_seconds}
							· {detail.model.default_video_seconds}s{/if}
					</dd>
				</div>

				<div>
					<dt class="text-[11px] font-medium tracking-wide uppercase" style="color: var(--c-muted)">
						Capabilities
					</dt>
					<dd
						class="tabular mt-0.5 flex items-baseline gap-1 font-mono text-xl font-bold"
						style="color: var(--c-cyan)"
					>
						{detail?.model?.video_variants?.length ?? 0}
						<span class="text-[11px] font-normal" style="color: var(--c-muted)">variants</span>
					</dd>
					<dd class="tabular mt-0.5 font-mono text-[11px]" style="color: var(--c-subtext)">
						{detail?.model?.video_i2v ? 'T2V + I2V' : 'T2V'}{mod.producesAudio
							? ' · FLAC audio'
							: ' · H.264'}
					</dd>
				</div>
			{:else if mod.isPureDiffusion}
				<div>
					<dt class="text-[11px] font-medium tracking-wide uppercase" style="color: var(--c-muted)">
						Generations
					</dt>
					<dd
						class="tabular mt-0.5 flex items-baseline gap-1 font-mono text-xl font-bold"
						style="color: var(--c-violet)"
					>
						{diffusion?.images_generations_total ?? 0}
						<span class="text-[11px] font-normal" style="color: var(--c-muted)">images</span>
					</dd>
					<dd class="tabular mt-0.5 font-mono text-[11px]" style="color: var(--c-subtext)">
						{detail?.model?.default_resolution ?? 'diffusion'}
					</dd>
				</div>

				<div>
					<dt class="text-[11px] font-medium tracking-wide uppercase" style="color: var(--c-muted)">
						Image Edits
					</dt>
					<dd
						class="tabular mt-0.5 flex items-baseline gap-1 font-mono text-xl font-bold"
						style="color: var(--c-cyan)"
					>
						{diffusion?.images_edits_total ?? 0}
						<span class="text-[11px] font-normal" style="color: var(--c-muted)">edits</span>
					</dd>
					<dd class="tabular mt-0.5 font-mono text-[11px]" style="color: var(--c-subtext)">
						{detail?.model?.image_editing ? 'editing enabled' : 'generate only'}
					</dd>
				</div>
			{:else if mod.isAudioDiffusion}
				<div>
					<dt class="text-[11px] font-medium tracking-wide uppercase" style="color: var(--c-muted)">
						Audio Clips
					</dt>
					<dd
						class="tabular mt-0.5 flex items-baseline gap-1 font-mono text-xl font-bold"
						style="color: var(--c-violet)"
					>
						{latest?.completed ?? 0}
						<span class="text-[11px] font-normal" style="color: var(--c-muted)">clips</span>
					</dd>
					<dd class="tabular mt-0.5 font-mono text-[11px]" style="color: var(--c-subtext)">
						{detail?.model?.modality ?? 'audio diffusion'}
					</dd>
				</div>

				<div>
					<dt class="text-[11px] font-medium tracking-wide uppercase" style="color: var(--c-muted)">
						Denoise
					</dt>
					<dd
						class="tabular mt-0.5 flex items-baseline gap-1 font-mono text-xl font-bold"
						style="color: var(--c-cyan)"
					>
						{diffusion?.denoise_launches ?? 0}
						<span class="text-[11px] font-normal" style="color: var(--c-muted)">runs</span>
					</dd>
					<dd class="tabular mt-0.5 font-mono text-[11px]" style="color: var(--c-subtext)">
						zero-KV audio diffusion
					</dd>
				</div>
			{:else if mod.isEncode}
				{@const encodeDimSummary = [
					detail?.model?.embedding_dim ? `${detail.model.embedding_dim}d` : null,
					detail?.model?.score_dim ? `${detail.model.score_dim}d` : null
				].filter(Boolean)}
				<div>
					<dt class="text-[11px] font-medium tracking-wide uppercase" style="color: var(--c-muted)">
						{#if mod.servesEmbeddings && mod.servesRerank}
							Embed / Rerank
						{:else if mod.servesEmbeddings}
							Embeddings
						{:else}
							Rerank
						{/if}
					</dt>
					<dd
						class="tabular mt-0.5 flex items-baseline gap-1 font-mono text-xl font-bold"
						style="color: var(--c-cyan)"
					>
						{#if mod.servesEmbeddings && mod.servesRerank}
							{encodeDetail?.embeddings_total ?? 0} / {encodeDetail?.rerank_total ?? 0}
						{:else if mod.servesEmbeddings}
							{encodeDetail?.embeddings_total ?? 0}
						{:else}
							{encodeDetail?.rerank_total ?? 0}
						{/if}
						<span class="text-[11px] font-normal" style="color: var(--c-muted)">req</span>
					</dd>
					<dd class="tabular mt-0.5 font-mono text-[11px]" style="color: var(--c-subtext)">
						{encodeDimSummary.length > 0
							? encodeDimSummary.join(' · ')
							: mod.servesEmbeddings && mod.servesRerank
								? 'embeddings · rerank'
								: mod.servesEmbeddings
									? 'embeddings'
									: 'rerank'}
					</dd>
				</div>

				<div>
					<dt class="text-[11px] font-medium tracking-wide uppercase" style="color: var(--c-muted)">
						Encode Launches
					</dt>
					<dd
						class="tabular mt-0.5 flex items-baseline gap-1 font-mono text-xl font-bold"
						style="color: var(--c-violet)"
					>
						{encodeDetail?.encode_launches ?? 0}
						<span class="text-[11px] font-normal" style="color: var(--c-muted)">runs</span>
					</dd>
					<dd class="tabular mt-0.5 font-mono text-[11px]" style="color: var(--c-subtext)">
						{#if detail?.model?.max_model_len}
							max ctx {fmtTokens(detail.model.max_model_len)}
						{:else}
							stateless encode
						{/if}
					</dd>
				</div>
			{:else}
				<div>
					<dt class="text-[11px] font-medium tracking-wide uppercase" style="color: var(--c-muted)">
						Decode
					</dt>
					<dd
						class="tabular mt-0.5 flex items-baseline gap-1 font-mono text-xl font-bold"
						style="color: var(--c-accent)"
					>
						{fmtTps(latest?.generation_tps)}
						<span class="text-[11px] font-normal" style="color: var(--c-muted)">tok/s</span>
					</dd>
					<dd
						class="tabular mt-0.5 font-mono text-[11px]"
						style="color: var(--c-subtext)"
						title="Peak single-stream (c=1) decode and peak total batched decode for this launch"
					>
						peak c1 {fmtTps(group.peaks?.c1_generation_tps?.value)} · total {fmtTps(
							group.peaks?.generation_tps?.value
						)}
					</dd>
				</div>

				<div>
					<dt class="text-[11px] font-medium tracking-wide uppercase" style="color: var(--c-muted)">
						Prefill
					</dt>
					<dd
						class="tabular mt-0.5 flex items-baseline gap-1 font-mono text-xl font-bold"
						style="color: var(--c-cyan)"
					>
						{fmtTps(latest?.prefill_tps)}
						<span class="text-[11px] font-normal" style="color: var(--c-muted)">tok/s</span>
					</dd>
					<dd class="tabular mt-0.5 font-mono text-[11px]" style="color: var(--c-subtext)">
						peak {fmtTps(group.peaks?.prefill_tps?.value)}
					</dd>
				</div>
			{/if}

			<div>
				<dt class="text-[11px] font-medium tracking-wide uppercase" style="color: var(--c-muted)">
					Active / Queue
				</dt>
				<dd class="tabular mt-0.5 flex items-baseline gap-2 font-mono text-xl font-bold">
					<span style="color: {(latest?.active ?? 0) > 0 ? 'var(--c-ok)' : 'var(--c-text)'}">
						{latest?.active ?? 0}
					</span>
					<span class="text-xs font-normal" style="color: var(--c-muted)">
						active · {latest?.pending ?? 0} q{#if (detail?.swapped_requests ?? 0) > 0}
							· <span style="color: var(--c-amber)">{detail?.swapped_requests} swap</span>
						{/if}
					</span>
				</dd>
				<dd class="tabular mt-0.5 font-mono text-[11px]" style="color: var(--c-subtext)">
					{latest?.completed ?? 0} done{#if detail?.max_concurrency}
						/ {detail.max_concurrency} max{/if}
				</dd>
			</div>

			{#if !isZeroKv}
				<div>
					<dt class="text-[11px] font-medium tracking-wide uppercase" style="color: var(--c-muted)">
						KV Cache
					</dt>
					<dd
						class="tabular mt-0.5 flex items-baseline gap-1 font-mono text-xl font-bold"
						style="color: var(--c-text)"
					>
						{kvUsedPct}%
					</dd>
					<dd class="tabular mt-0.5 font-mono text-[11px]" style="color: var(--c-subtext)">
						{fmtTokens(kvTotal)} total{#if detail?.cache_hit_rate != null}
							· {(detail.cache_hit_rate * 100).toFixed(0)}% hit{/if}
					</dd>
				</div>
			{/if}

			<div>
				<dt class="text-[11px] font-medium tracking-wide uppercase" style="color: var(--c-muted)">
					{isZeroKv ? 'Step Latency' : 'Latency / MTP'}
				</dt>
				<dd
					class="tabular mt-0.5 flex items-baseline gap-1.5 font-mono text-xl font-bold"
					style="color: var(--c-violet)"
				>
					{detail?.step_ms != null ? `${detail.step_ms.toFixed(1)}` : '—'}
					<span class="text-[11px] font-normal" style="color: var(--c-muted)">ms/step</span>
				</dd>
				<dd class="tabular mt-0.5 font-mono text-[11px]" style="color: var(--c-subtext)">
					{#if (mod.isPureDiffusion || mod.isAudioDiffusion) && detail?.model?.steps}
						{detail.model.steps.default} steps ({detail.model.steps.min}–{detail.model.steps.max})
					{:else if mod.isEncode}
						{#if latest?.first_response_median_seconds != null}
							median {(latest.first_response_median_seconds * 1000).toFixed(0)}ms
						{:else}
							zero-KV encode
						{/if}
					{:else if mtpTau != null}
						τ={mtpTau.toFixed(2)}{#if mtpAcceptRate != null}
							· acc {(Math.min(1, Math.max(0, mtpAcceptRate)) * 100).toFixed(
								0
							)}%{:else if latest?.depth != null}
							· d={latest.depth.toFixed(2)}{/if}
					{:else if latest?.depth != null}
						depth {latest.depth.toFixed(2)}
					{:else if latest?.first_response_median_seconds != null}
						TTFT {(latest.first_response_median_seconds * 1000).toFixed(0)}ms
					{:else}
						idle
					{/if}
				</dd>
			</div>
		</dl>

		{#if mod.isPureDiffusion}
			<!-- Pure-Diffusion Engine Band (Zero-KV) -->
			<div
				class="mt-4 space-y-2 border-t pt-3.5"
				style="border-color: color-mix(in srgb, var(--c-border) 35%, transparent)"
			>
				<div class="flex flex-wrap items-center justify-between gap-2 text-xs">
					<div
						class="flex flex-wrap items-center gap-1.5 font-semibold"
						style="color: var(--c-text)"
					>
						{#if mod.isPureVideo}
							<Video class="h-3.5 w-3.5" style="color: var(--c-violet)" />
							<span>Video Diffusion Engine</span>
						{:else}
							<Image class="h-3.5 w-3.5" style="color: var(--c-violet)" />
							<span>Diffusion Engine</span>
						{/if}
						{#if detail?.model?.modality}
							<span class="font-mono text-[11px] font-normal" style="color: var(--c-violet)">
								· {detail.model.modality}
							</span>
						{/if}
					</div>
					<span class="tabular font-mono text-[11px]" style="color: var(--c-muted)">
						{mod.isPureVideo ? 'Zero-KV NVENC H.264/MP4 runtime' : 'Zero-KV iterative runtime'}
					</span>
				</div>

				{#if detail?.model?.video_variants && detail.model.video_variants.length > 0}
					<div class="flex flex-wrap items-center gap-x-2 gap-y-1 font-mono text-[11px]">
						<span style="color: var(--c-muted)">Variants:</span>
						{#each detail.model.video_variants as v, i (i)}
							{#if i > 0}<span style="color: var(--c-muted)">·</span>{/if}
							<span
								class={v.default ? 'font-semibold' : ''}
								style="color: {v.default ? 'var(--c-violet)' : 'var(--c-subtext)'}"
							>
								{v.size}{#if v.seconds}
									{v.seconds}s{/if}{#if v.fps}
									@{v.fps}fps{/if}{#if v.has_audio}
									+audio{/if}
							</span>
						{/each}
					</div>
				{:else if detail?.model?.resolutions && detail.model.resolutions.length > 0}
					<div class="flex flex-wrap items-center gap-x-2 gap-y-1 font-mono text-[11px]">
						<span style="color: var(--c-muted)">Resolutions:</span>
						{#each detail.model.resolutions as res, i (i)}
							{#if i > 0}<span style="color: var(--c-muted)">·</span>{/if}
							<span
								class={res === detail.model.default_resolution ? 'font-semibold' : ''}
								style="color: {res === detail.model.default_resolution
									? 'var(--c-violet)'
									: 'var(--c-subtext)'}"
							>
								{res}
							</span>
						{/each}
					</div>
				{/if}

				<div
					class="tabular flex flex-wrap items-center gap-x-5 gap-y-1 font-mono text-[11px]"
					style="color: var(--c-subtext)"
				>
					<span>
						Encode launches <strong style="color: var(--c-text)">
							{diffusion?.encode_launches ?? 0}
						</strong>
					</span>
					<span>
						Denoise launches <strong style="color: var(--c-violet)">
							{diffusion?.denoise_launches ?? 0}
						</strong>
					</span>
					<span>
						Decode launches <strong style="color: var(--c-cyan)">
							{diffusion?.decode_launches ?? 0}
						</strong>
					</span>
				</div>
			</div>
		{:else if mod.isAudioDiffusion}
			<!-- Zero-KV Audio Diffusion Engine Band -->
			<div
				class="mt-4 space-y-2 border-t pt-3.5"
				style="border-color: color-mix(in srgb, var(--c-border) 35%, transparent)"
			>
				<div class="flex flex-wrap items-center justify-between gap-2 text-xs">
					<div
						class="flex flex-wrap items-center gap-1.5 font-semibold"
						style="color: var(--c-text)"
					>
						<Activity class="h-3.5 w-3.5" style="color: var(--c-violet)" />
						<span>Audio Diffusion Engine</span>
						{#if detail?.model?.modality}
							<span class="font-mono text-[11px] font-normal" style="color: var(--c-violet)">
								· {detail.model.modality}
							</span>
						{/if}
					</div>
					<span class="tabular font-mono text-[11px]" style="color: var(--c-muted)">
						Zero-KV iterative audio runtime
					</span>
				</div>

				<div
					class="tabular flex flex-wrap items-center gap-x-5 gap-y-1 font-mono text-[11px]"
					style="color: var(--c-subtext)"
				>
					<span>
						Encode launches <strong style="color: var(--c-text)">
							{diffusion?.encode_launches ?? 0}
						</strong>
					</span>
					<span>
						Denoise launches <strong style="color: var(--c-violet)">
							{diffusion?.denoise_launches ?? 0}
						</strong>
					</span>
					<span>
						Decode launches <strong style="color: var(--c-cyan)">
							{diffusion?.decode_launches ?? 0}
						</strong>
					</span>
					{#if detail?.model?.steps}
						<span>
							Steps <strong style="color: var(--c-text)">
								{detail.model.steps.default}
							</strong>
							({detail.model.steps.min}–{detail.model.steps.max})
						</span>
					{/if}
				</div>
			</div>
		{:else if mod.isEncode}
			<!-- Zero-KV Encoder Engine Band -->
			<div
				class="mt-4 space-y-2 border-t pt-3.5"
				style="border-color: color-mix(in srgb, var(--c-border) 35%, transparent)"
			>
				<div class="flex flex-wrap items-center justify-between gap-2 text-xs">
					<div
						class="flex flex-wrap items-center gap-1.5 font-semibold"
						style="color: var(--c-text)"
					>
						<Layers class="h-3.5 w-3.5" style="color: var(--c-cyan)" />
						<span>Zero-KV Encoder Engine</span>
						{#if detail?.model?.modality}
							<span class="font-mono text-[11px] font-normal" style="color: var(--c-cyan)">
								· {detail.model.modality}
							</span>
						{/if}
					</div>
					<span class="tabular font-mono text-[11px]" style="color: var(--c-muted)">
						Stateless encoder runtime (no KV cache)
					</span>
				</div>

				<div
					class="tabular flex flex-wrap items-center gap-x-5 gap-y-1 font-mono text-[11px]"
					style="color: var(--c-subtext)"
				>
					<span>
						Embeddings <strong style="color: var(--c-text)">
							{encodeDetail?.embeddings_total ?? 0}
						</strong>
					</span>
					<span>
						Rerank <strong style="color: var(--c-cyan)">
							{encodeDetail?.rerank_total ?? 0}
						</strong>
					</span>
					<span>
						Encode launches <strong style="color: var(--c-violet)">
							{encodeDetail?.encode_launches ?? 0}
						</strong>
					</span>
					{#if detail?.model?.embedding_dim}
						<span>
							Embed dim <strong style="color: var(--c-text)">{detail.model.embedding_dim}d</strong>
						</span>
					{/if}
					{#if detail?.model?.score_dim}
						<span>
							Score dim <strong style="color: var(--c-text)">{detail.model.score_dim}d</strong>
						</span>
					{/if}
					{#if detail?.model?.max_model_len}
						<span>
							Max context <strong style="color: var(--c-text)">
								{fmtTokens(detail.model.max_model_len)}
							</strong>
						</span>
					{/if}
				</div>
			</div>
		{:else}
			<!-- Stacked KV Cache Bar + Per-Depth MTP Meters -->
			<div
				class="mt-4 grid gap-5 border-t pt-3.5 lg:grid-cols-2"
				style="border-color: color-mix(in srgb, var(--c-border) 35%, transparent)"
			>
				<!-- KV Cache -->
				<div>
					<div class="flex flex-wrap items-center justify-between gap-2 text-xs">
						<div
							class="flex flex-wrap items-center gap-1.5 font-semibold"
							style="color: var(--c-text)"
						>
							<Layers class="h-3.5 w-3.5" style="color: var(--c-cyan)" />
							<span>KV Cache Pool</span>
							{#if detail?.kv_codec?.compression_ratio}
								<span class="font-mono text-[11px] font-medium" style="color: var(--c-ok)">
									· KV-Codec {detail.kv_codec.compression_ratio.toFixed(2)}× ({detail.kv_codec.placement.toUpperCase()})
								</span>
							{/if}
						</div>
						<span class="tabular font-mono text-[11px]" style="color: var(--c-subtext)">
							{kvUsedPct}% · {fmtTokens(kvTotal)} total
						</span>
					</div>

					<div class="mt-2 flex h-2 overflow-hidden" style="background: var(--c-bg)">
						<div
							class="h-full transition-[width] duration-300"
							style="width: {kvActivePct}%; background: var(--c-accent)"
							title="Active KV tokens"
						></div>
						<div
							class="h-full transition-[width] duration-300"
							style="width: {kvCachedPct}%; background: var(--c-cyan)"
							title="Prefix-cached KV tokens"
						></div>
					</div>

					<div
						class="tabular mt-2 flex flex-wrap items-center gap-x-4 gap-y-1 font-mono text-[11px]"
						style="color: var(--c-muted)"
					>
						<span class="inline-flex items-center gap-1.5">
							<span class="h-2 w-2 rounded-full" style="background: var(--c-accent)"></span>
							Active {fmtTokens(kvActive)}
						</span>
						<span class="inline-flex items-center gap-1.5">
							<span class="h-2 w-2 rounded-full" style="background: var(--c-cyan)"></span>
							Prefix {fmtTokens(kvCached)}
						</span>
						<span>Free {fmtTokens(kvFree)}</span>
						{#if detail?.cache_hit_rate != null}
							<span class="ml-auto" style="color: var(--c-ok)">
								hit {(detail.cache_hit_rate * 100).toFixed(0)}%
							</span>
						{/if}
					</div>
				</div>

				<!-- Per-Depth MTP Acceptance -->
				<div>
					<div class="flex items-center justify-between text-xs">
						<div
							class="flex flex-wrap items-center gap-1.5 font-semibold"
							style="color: var(--c-text)"
						>
							<Zap class="h-3.5 w-3.5" style="color: var(--c-accent)" />
							<span>Speculative Decoding (MTP)</span>
							{#if (detail?.speculative_draft_tokens ?? 0) > 0}
								<span
									class="font-mono text-[11px] font-normal"
									style="color: var(--c-cyan)"
									title="Maximum speculative draft tokens per request in selected CUDA graphs"
								>
									· max d{detail?.speculative_draft_tokens}
								</span>
							{/if}
						</div>
						<span class="tabular font-mono text-[11px]" style="color: var(--c-muted)">
							{#if latest?.verify_per_second}
								{latest.verify_per_second.toFixed(1)} verify/s
							{:else}
								standby
							{/if}
						</span>
					</div>

					{#if detail?.mtp_depths && detail.mtp_depths.length > 0}
						<div class="mt-2.5 grid grid-cols-2 gap-3 sm:grid-cols-4">
							{#each detail.mtp_depths as d (d.depth)}
								{@const pct = Math.round(d.rate * 100)}
								<div>
									<div class="tabular flex justify-between font-mono text-[11px]">
										<span style="color: var(--c-muted)">d{d.depth}</span>
										<span style="color: {d.live ? 'var(--c-text)' : 'var(--c-subtext)'}">
											{pct}%
										</span>
									</div>
									<div class="mt-1 h-1.5 overflow-hidden" style="background: var(--c-bg)">
										<div
											class="h-full transition-[width] duration-300"
											style="width: {pct}%; background: {d.live
												? 'var(--c-accent)'
												: 'var(--c-blue)'}"
										></div>
									</div>
								</div>
							{/each}
						</div>
					{:else if mtpActive}
						<div class="mt-2 space-y-1">
							<div
								class="tabular flex flex-wrap items-center gap-x-2 gap-y-0.5 font-mono text-xs"
								style="color: var(--c-subtext)"
							>
								{#if mtpTau != null}
									<span>
										τ=<strong style="color: var(--c-text)">{mtpTau.toFixed(2)}</strong> tok/step
									</span>
								{/if}
								{#if mtpAcceptRate != null}
									<span style="color: var(--c-muted)">·</span>
									<span>
										accept
										<strong style="color: var(--c-ok)">
											{(Math.min(1, Math.max(0, mtpAcceptRate)) * 100).toFixed(1)}%
										</strong>
									</span>
								{/if}
								{#if latest?.depth != null}
									<span style="color: var(--c-muted)">·</span>
									<span>planned depth {latest.depth.toFixed(2)}</span>
								{/if}
							</div>
							<p class="text-[11px]" style="color: var(--c-muted)">
								{#if detail == null}
									Per-depth breakdown (d1–dN) and ms/step require rank-0 Prometheus /metrics.
								{:else}
									Per-depth breakdown appears once depth-labeled draft counters advance.
								{/if}
							</p>
						</div>
					{:else}
						<p class="mt-2 text-xs" style="color: var(--c-muted)">
							MTP depth breakdown appears when speculative decoding counters are active.
						</p>
					{/if}
				</div>
			</div>

			{#if detail && (detail.request_kv_pages != null || detail.reserved_kv_pages != null || detail.kv_cache_usage_ratio != null || detail.process_resident_memory_bytes != null || detail.process_cpu_seconds_total != null)}
				<div
					class="tabular mt-3.5 flex flex-wrap items-center gap-x-5 gap-y-1 border-t pt-2.5 font-mono text-[11px]"
					style="border-color: color-mix(in srgb, var(--c-border) 28%, transparent); color: var(--c-muted)"
				>
					{#if detail.kv_cache_usage_ratio != null}
						<span>
							KV pages <strong style="color: var(--c-text)">
								{(detail.kv_cache_usage_ratio * 100).toFixed(0)}%
							</strong>
						</span>
					{/if}
					{#if detail.request_kv_pages != null}
						<span>
							in flight <strong style="color: var(--c-text)">{detail.request_kv_pages}</strong>
							pages
							{#if detail.request_kv_tokens != null}({fmtTokens(detail.request_kv_tokens)}){/if}
						</span>
					{/if}
					{#if detail.reserved_kv_pages != null}
						<span>
							reserved <strong style="color: var(--c-text)">{detail.reserved_kv_pages}</strong> pages
						</span>
					{/if}
					{#if detail.cached_kv_pages_pinned != null || detail.cached_kv_pages_idle != null}
						<span>
							cache pinned <strong style="color: var(--c-text)">
								{detail.cached_kv_pages_pinned ?? 0}
							</strong>
							· idle
							<strong style="color: var(--c-text)">{detail.cached_kv_pages_idle ?? 0}</strong>
						</span>
					{/if}
					{#if detail.process_resident_memory_bytes != null}
						<span>
							RSS <strong style="color: var(--c-text)">
								{fmtBytes(detail.process_resident_memory_bytes, 1)}
							</strong>
						</span>
					{/if}
					{#if detail.process_virtual_memory_bytes != null}
						<span>
							VSZ <strong style="color: var(--c-text)">
								{fmtBytes(detail.process_virtual_memory_bytes, 1)}
							</strong>
						</span>
					{/if}
					{#if detail.process_cpu_seconds_total != null}
						<span>
							CPU <strong style="color: var(--c-text)">
								{detail.process_cpu_seconds_total.toFixed(1)}s
							</strong>
						</span>
					{/if}
					{#if detail.process_open_fds != null || detail.process_max_fds != null}
						<span>
							fds <strong style="color: var(--c-text)">{detail.process_open_fds ?? '?'}</strong>
							/ {detail.process_max_fds ?? '?'}
						</span>
					{/if}
				</div>
			{/if}

			{@const finishEntries = Object.entries(detail?.finish_reasons ?? {}).filter(([, v]) => v > 0)}
			{@const clampEntries = Object.entries(detail?.sampling_clamps ?? {}).filter(([, v]) => v > 0)}
			{#if finishEntries.length > 0 || clampEntries.length > 0}
				<div
					class="mt-3 flex flex-wrap items-center gap-x-4 gap-y-1 border-t pt-2.5 font-mono text-[11px]"
					style="border-color: color-mix(in srgb, var(--c-border) 28%, transparent); color: var(--c-subtext)"
				>
					{#if finishEntries.length > 0}
						<span style="color: var(--c-muted)">Finish:</span>
						<span class="tabular flex flex-wrap items-center gap-x-3 gap-y-1">
							{#each finishEntries as [reason, count] (reason)}
								<span>
									{reason}
									<strong
										style="color: {reason === 'error'
											? 'var(--c-crimson)'
											: reason === 'length' || reason === 'abort'
												? 'var(--c-amber)'
												: 'var(--c-text)'}"
									>
										{count}
									</strong>
								</span>
							{/each}
						</span>
					{/if}
					{#if clampEntries.length > 0}
						<span
							class="tabular inline-flex flex-wrap items-center gap-x-1.5 font-medium"
							style="color: var(--c-amber)"
							title="Sampling parameters clamped by HyperFlare server bounds"
						>
							clamped:
							{#each clampEntries as [param, count], idx (param)}
								<span>{param}={count}{idx < clampEntries.length - 1 ? ',' : ''}</span>
							{/each}
						</span>
					{/if}
				</div>
			{/if}

			{#if mod.isOmni}
				<!-- Omni Diffusion Telemetry Strip -->
				<div
					class="mt-3 flex flex-wrap items-center gap-x-5 gap-y-1.5 border-t pt-2.5 font-mono text-[11.5px]"
					style="border-color: color-mix(in srgb, var(--c-border) 35%, transparent)"
				>
					<span class="inline-flex items-center gap-1.5 font-semibold" style="color: var(--c-cyan)">
						{#if mod.producesVideo && !mod.producesImage}
							<Video class="h-3.5 w-3.5" />
						{:else}
							<Image class="h-3.5 w-3.5" />
						{/if}
						Omni Diffusion{#if detail?.model?.modality}
							· {detail.model.modality}{/if}
					</span>
					{#if mod.producesImage}
						<span style="color: var(--c-subtext)">
							gen <strong style="color: var(--c-text)">
								{diffusion?.images_generations_total ?? 0}
							</strong>
							· edit
							<strong style="color: var(--c-text)">{diffusion?.images_edits_total ?? 0}</strong>
						</span>
					{/if}
					{#if mod.producesVideo}
						<span style="color: var(--c-subtext)">
							vid <strong style="color: var(--c-text)">
								{diffusion?.videos_total ?? 0}
							</strong>{#if detail?.model?.default_video_size}
								({detail.model.default_video_size}{#if detail.model.default_video_seconds}
									· {detail.model.default_video_seconds}s{/if}){/if}
						</span>
					{/if}
					{#if detail?.model?.resolutions && detail.model.resolutions.length > 0}
						<span style="color: var(--c-muted)">
							{detail.model.resolutions.slice(0, 3).join(', ')}
						</span>
					{/if}
					<span class="tabular" style="color: var(--c-muted)">
						enc:{diffusion?.encode_launches ?? 0} · den:{diffusion?.denoise_launches ?? 0} · dec:{diffusion?.decode_launches ??
							0}
					</span>
				</div>
			{/if}
		{/if}

		<!-- Request Latency & Pressure Band -->
		{#if detail?.request_metrics}
			{@const rm = detail.request_metrics}
			{@const prefixHitRate = rm.prefix_cache_live_token_hit_rate ?? rm.prefix_cache_token_hit_rate}
			{@const prefixHitLive = rm.prefix_cache_live_token_hit_rate != null}
			{@const hostHitRate = rm.host_cache_live_token_hit_rate ?? rm.host_cache_token_hit_rate}
			{@const hostHitLive = rm.host_cache_live_token_hit_rate != null}
			{@const hasHostHit = hostHitRate != null}
			{@const rejectionTooltip = fmtRejectionTooltip(rm.admission_rejections)}
			{@const preemptionTotal = rm.preemptions ? Math.round(rm.preemptions.sum) : 0}
			<div
				class="mt-4 border-t pt-3.5"
				style="border-color: color-mix(in srgb, var(--c-border) 35%, transparent)"
			>
				<div class="flex flex-wrap items-center justify-between gap-2 text-xs">
					<div class="flex items-center gap-1.5 font-semibold" style="color: var(--c-text)">
						<Gauge class="h-3.5 w-3.5" style="color: var(--c-cyan)" />
						<span>Request Latency &amp; Pressure</span>
					</div>
					{#if rm.e2e_seconds?.count || rm.ttft_seconds?.count}
						<span class="tabular font-mono text-[11px]" style="color: var(--c-muted)">
							{rm.e2e_seconds?.count ?? rm.ttft_seconds?.count} req sampled
						</span>
					{/if}
				</div>

				<dl
					class="mt-2.5 grid grid-cols-2 gap-x-5 gap-y-2.5 {hasHostHit
						? 'sm:grid-cols-3 lg:grid-cols-5'
						: 'sm:grid-cols-4'}"
				>
					<div
						title={rm.ttft_seconds
							? `TTFT mean ${fmtLatencySec(rm.ttft_seconds.mean)} · p99 ${fmtLatencySec(rm.ttft_seconds.p99)}`
							: 'Time to first token'}
					>
						<dt
							class="text-[10px] font-medium tracking-wide uppercase"
							style="color: var(--c-muted)"
						>
							TTFT
						</dt>
						<dd class="tabular mt-0.5 font-mono text-sm font-bold" style="color: var(--c-accent)">
							{fmtLatencySec(rm.ttft_seconds?.p50)}
						</dd>
						<dd class="tabular font-mono text-[10.5px]" style="color: var(--c-subtext)">
							p50 · p95 {fmtLatencySec(rm.ttft_seconds?.p95)}
						</dd>
					</div>

					<div
						title={`TPOT p95 ${fmtLatencySec(rm.tpot_seconds?.p95)} · ITL p95 ${fmtLatencySec(rm.itl_seconds?.p95)}`}
					>
						<dt
							class="text-[10px] font-medium tracking-wide uppercase"
							style="color: var(--c-muted)"
						>
							TPOT / ITL
						</dt>
						<dd class="tabular mt-0.5 font-mono text-sm font-bold" style="color: var(--c-violet)">
							{fmtLatencySec(rm.tpot_seconds?.p50 ?? rm.itl_seconds?.p50)}
						</dd>
						<dd class="tabular font-mono text-[10.5px]" style="color: var(--c-subtext)">
							{rm.tpot_seconds?.p50 != null && rm.itl_seconds?.p50 != null
								? `ITL p50 ${fmtLatencySec(rm.itl_seconds.p50)}`
								: `p95 ${fmtLatencySec(rm.tpot_seconds?.p95 ?? rm.itl_seconds?.p95)}`}
						</dd>
					</div>

					<div
						title={`Prefill p50 ${fmtLatencySec(rm.prefill_seconds?.p50)} · Decode p50 ${fmtLatencySec(rm.decode_seconds?.p50)} · E2E p95 ${fmtLatencySec(rm.e2e_seconds?.p95)}`}
					>
						<dt
							class="text-[10px] font-medium tracking-wide uppercase"
							style="color: var(--c-muted)"
						>
							Queue / E2E
						</dt>
						<dd class="tabular mt-0.5 font-mono text-sm font-bold" style="color: var(--c-cyan)">
							{fmtLatencySec(rm.e2e_seconds?.p50)}
						</dd>
						<dd class="tabular font-mono text-[10.5px]" style="color: var(--c-subtext)">
							queue p50 {fmtLatencySec(rm.queue_seconds?.p50)}
						</dd>
					</div>

					<div
						title={`Prefix cache tokens reused: ${fmtTokens(rm.cache_reused_tokens_total)} / ${fmtTokens(rm.cache_lookup_tokens_total)} looked up${prefixHitLive && rm.prefix_cache_token_hit_rate != null ? ` (cumulative ${(rm.prefix_cache_token_hit_rate * 100).toFixed(1)}%)` : ''}`}
					>
						<dt
							class="text-[10px] font-medium tracking-wide uppercase"
							style="color: var(--c-muted)"
						>
							Prefix Token Hit
						</dt>
						<dd
							class="tabular mt-0.5 font-mono text-sm font-bold"
							style="color: {prefixHitRate != null ? 'var(--c-ok)' : 'var(--c-text)'}"
						>
							{prefixHitRate != null ? `${(prefixHitRate * 100).toFixed(1)}%` : '—'}
						</dd>
						<dd class="tabular font-mono text-[10.5px]" style="color: var(--c-subtext)">
							{fmtTokens(rm.cache_reused_tokens_total)} / {fmtTokens(rm.cache_lookup_tokens_total)} tok
						</dd>
					</div>

					{#if hasHostHit}
						<div
							title={`Host-tier prefix cache tokens reused: ${fmtTokens(rm.host_cache_reused_tokens_total ?? 0)} / ${fmtTokens(rm.host_cache_lookup_tokens_total ?? 0)} looked up${hostHitLive && rm.host_cache_token_hit_rate != null ? ` (cumulative ${(rm.host_cache_token_hit_rate * 100).toFixed(1)}%)` : ''}`}
						>
							<dt
								class="text-[10px] font-medium tracking-wide uppercase"
								style="color: var(--c-muted)"
							>
								Host Hit
							</dt>
							<dd class="tabular mt-0.5 font-mono text-sm font-bold" style="color: var(--c-cyan)">
								{(hostHitRate * 100).toFixed(1)}%
							</dd>
							<dd class="tabular font-mono text-[10.5px]" style="color: var(--c-subtext)">
								{#if rm.host_cache_lookup_tokens_total != null || rm.host_cache_reused_tokens_total != null}
									{fmtTokens(rm.host_cache_reused_tokens_total ?? 0)} / {fmtTokens(
										rm.host_cache_lookup_tokens_total ?? 0
									)} tok
								{:else}
									{hostHitLive ? 'live' : 'cumulative'}
								{/if}
							</dd>
						</div>
					{/if}
				</dl>

				<div
					class="tabular mt-2.5 flex flex-wrap items-center gap-x-4 gap-y-1 font-mono text-[11px]"
					style="color: var(--c-subtext)"
				>
					<span style="color: {rm.parked_requests > 0 ? 'var(--c-amber)' : 'var(--c-muted)'}">
						Parked <strong
							style="color: {rm.parked_requests > 0 ? 'var(--c-amber)' : 'var(--c-text)'}"
						>
							{rm.parked_requests}
						</strong>
					</span>

					<span
						style="color: {rm.admission_rejections_total > 0
							? 'var(--c-crimson)'
							: 'var(--c-muted)'}"
						title={rejectionTooltip}
					>
						Rejections
						<strong
							style="color: {rm.admission_rejections_total > 0
								? 'var(--c-crimson)'
								: 'var(--c-text)'}"
						>
							{rm.admission_rejections_total}
						</strong>
					</span>

					{#if rm.preemptions != null && (preemptionTotal > 0 || rm.preemptions.count > 0)}
						<span
							style="color: {preemptionTotal > 0 ? 'var(--c-amber)' : 'var(--c-muted)'}"
							title={`Preemptions across ${rm.preemptions.count} requests (p95 ${rm.preemptions.p95 ?? 0})`}
						>
							Preemptions
							<strong style="color: {preemptionTotal > 0 ? 'var(--c-amber)' : 'var(--c-text)'}">
								{preemptionTotal}
							</strong>
						</span>
					{/if}

					<span style="color: {rm.output_limited_total > 0 ? 'var(--c-amber)' : 'var(--c-muted)'}">
						Output-limited
						<strong
							style="color: {rm.output_limited_total > 0 ? 'var(--c-amber)' : 'var(--c-text)'}"
						>
							{rm.output_limited_total}
						</strong>
					</span>
				</div>
			</div>
		{/if}

		<!-- Dynamic Engram / PLE Telemetry Band -->
		{#if detail?.engram}
			{@const eg = detail.engram}
			{@const fillPct =
				eg.row_cache_capacity_rows > 0
					? Math.round((eg.row_cache_resident_rows / eg.row_cache_capacity_rows) * 100)
					: 0}
			{@const hitRate = eg.row_cache_live_hit_rate ?? eg.row_cache_hit_rate}
			<div
				class="mt-4 flex flex-wrap items-center gap-x-5 gap-y-1.5 border-t pt-3 font-mono text-[11.5px]"
				style="border-color: color-mix(in srgb, var(--c-border) 35%, transparent)"
			>
				<span class="inline-flex items-center gap-1.5 font-semibold" style="color: var(--c-violet)">
					<Activity class="h-3.5 w-3.5" />
					ENGRAM ({eg.storage.toUpperCase()}{#if eg.resident_scales}+SCALES{/if})
				</span>
				<span class="tabular" style="color: var(--c-subtext)">
					cache <strong style="color: var(--c-text)">{fillPct}%</strong> ({fmtBytes(
						eg.row_cache_bytes,
						1
					)})
				</span>
				{#if hitRate != null}
					<span class="tabular" style="color: var(--c-ok)">
						hit {(hitRate * 100).toFixed(1)}%
					</span>
				{/if}
				{#if eg.avg_gather_ms != null}
					<span class="tabular" style="color: var(--c-subtext)">
						gather <strong style="color: var(--c-text)">{eg.avg_gather_ms.toFixed(2)}ms</strong>
					</span>
				{/if}
				<span class="tabular" style="color: var(--c-muted)">
					NVMe {fmtRateBps(eg.disk_read_bps)} · {Math.round(eg.disk_read_iops)} IOPS
				</span>
			</div>
		{/if}
	{/if}
</section>
