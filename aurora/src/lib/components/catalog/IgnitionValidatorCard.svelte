<script lang="ts">
	import { AlertTriangle, CheckCircle2, Flame, Loader2, Search, XCircle } from '@lucide/svelte';
	import { apiPost } from '$lib/api';
	import AlertBanner from '$lib/components/AlertBanner.svelte';
	import StatusBadge from '$lib/components/StatusBadge.svelte';
	import { fmtBytes } from '$lib/format';
	import type { IgnitionValidateResponse } from '$lib/types';

	let {
		onIgniteValidated
	}: {
		onIgniteValidated: (result: IgnitionValidateResponse) => void;
	} = $props();

	let modelInput = $state('');
	let revInput = $state('');
	let loading = $state(false);
	let error = $state<string | null>(null);
	let result = $state<IgnitionValidateResponse | null>(null);
	let reqSeq = 0;

	async function validate() {
		const q = modelInput.trim();
		if (!q) return;
		loading = true;
		error = null;
		const seq = ++reqSeq;
		try {
			const res = await apiPost<IgnitionValidateResponse>(
				'/api/catalog/ignition/validate',
				{
					model: q,
					revision: revInput.trim() || undefined
				},
				{ fallbackError: 'Ignition validation failed', networkError: 'Validation request failed' }
			);
			if (seq !== reqSeq) return;
			if (!res.ok) {
				error = res.error;
				result = null;
				return;
			}
			result = res.data;
		} finally {
			if (seq === reqSeq) loading = false;
		}
	}

	function tpToneColor(verdict: string): string {
		if (verdict === 'fits') return 'var(--c-ok)';
		if (verdict === 'tight') return 'var(--c-amber)';
		if (verdict === 'exceeds_node_mem' || verdict === 'exceeds_cluster') return 'var(--c-crimson)';
		return 'var(--c-muted)';
	}

	function statusTone(status: string): 'ok' | 'amber' | 'crimson' {
		if (status === 'ready') return 'ok';
		if (
			status === 'revision_mismatch' ||
			status === 'architecture_match' ||
			status === 'ambiguous_architecture'
		) {
			return 'amber';
		}
		return 'crimson';
	}
</script>

<section class="cockpit-card space-y-3 p-3.5 sm:p-4">
	<div class="flex flex-wrap items-center justify-between gap-2">
		<div>
			<h2 class="flex items-center gap-1.5 text-sm font-bold" style="color: var(--c-text)">
				<Flame class="h-4 w-4" style="color: var(--c-amber)" />
				Validate Model for Ignition
			</h2>
			<p class="text-[11px]" style="color: var(--c-muted)">
				Check whether a Hugging Face model ID + SHA or recipe alias can be ignited across configured
				<code class="font-mono">main</code> / fork recipes and estimate per-Spark VRAM &amp; TP fit.
			</p>
		</div>
	</div>

	<form
		class="flex flex-col gap-2 sm:flex-row"
		onsubmit={(e) => {
			e.preventDefault();
			void validate();
		}}
	>
		<div class="relative min-w-0 flex-1">
			<Search
				class="pointer-events-none absolute top-1/2 left-3 h-3.5 w-3.5 -translate-y-1/2"
				style="color: var(--c-muted)"
			/>
			<input
				bind:value={modelInput}
				placeholder="Recipe alias, org/repo[@sha], or https://huggingface.co/..."
				class="min-h-9 w-full rounded-md border pr-3 pl-8 font-mono text-xs outline-none"
				style="background: var(--c-bg); border-color: var(--c-border); color: var(--c-text)"
			/>
		</div>
		<input
			bind:value={revInput}
			placeholder="Optional SHA / revision"
			class="min-h-9 w-full rounded-md border px-3 font-mono text-xs outline-none sm:w-48"
			style="background: var(--c-bg); border-color: var(--c-border); color: var(--c-text)"
		/>
		<button
			type="submit"
			disabled={loading || !modelInput.trim()}
			class="inline-flex min-h-9 shrink-0 items-center justify-center gap-1.5 rounded-md px-4 text-xs font-semibold transition hover:brightness-110 disabled:opacity-50"
			style="background: var(--c-accent); color: var(--c-bg)"
		>
			{#if loading}
				<Loader2 class="h-3.5 w-3.5 animate-spin" /> Validating…
			{:else}
				<Flame class="h-3.5 w-3.5" /> Validate
			{/if}
		</button>
	</form>

	{#if error}
		<AlertBanner tone="error" message={error} ondismiss={() => (error = null)} />
	{/if}

	{#if result}
		<div
			class="space-y-3 border-t pt-3"
			style="border-color: color-mix(in srgb, var(--c-border) 35%, transparent)"
		>
			<div class="flex flex-wrap items-start justify-between gap-2">
				<div class="min-w-0 space-y-1">
					<div class="flex flex-wrap items-center gap-x-2 gap-y-1">
						{#if result.status === 'ready'}
							<CheckCircle2 class="h-4 w-4 shrink-0" style="color: var(--c-ok)" />
						{:else if result.status === 'revision_mismatch' || result.status === 'architecture_match' || result.status === 'ambiguous_architecture'}
							<AlertTriangle class="h-4 w-4 shrink-0" style="color: var(--c-amber)" />
						{:else}
							<XCircle class="h-4 w-4 shrink-0" style="color: var(--c-crimson)" />
						{/if}
						<StatusBadge tone={statusTone(result.status)} size="xs">
							{result.status.replaceAll('_', ' ')}
						</StatusBadge>
						{#if result.primary_match}
							<span class="text-xs font-bold" style="color: var(--c-text)">
								{result.primary_match.served_model_name}
							</span>
							<span class="font-mono text-[11px]" style="color: var(--c-muted)">
								{result.primary_match.alias} · {result.primary_match.source_name}
							</span>
						{/if}
						{#if result.recommended_tp}
							<span
								class="tabular font-mono text-[11px] font-semibold"
								style="color: {result.fit_verdict === 'tight' ? 'var(--c-amber)' : 'var(--c-cyan)'}"
							>
								· Recommended TP{result.recommended_tp}
							</span>
						{/if}
					</div>
					<p class="text-xs" style="color: var(--c-subtext)">{result.summary}</p>
					<dl
						class="tabular flex flex-wrap gap-x-4 gap-y-1 font-mono text-[11px]"
						style="color: var(--c-muted)"
					>
						{#if result.estimated_device_bytes}
							<div class="inline-flex items-baseline gap-1">
								<dt>VRAM</dt>
								<dd style="color: var(--c-subtext)">
									~{fmtBytes(result.estimated_device_bytes, 1)} ({result.memory_source.replaceAll(
										'_',
										' '
									)})
								</dd>
							</div>
						{/if}
						{#if result.per_node_mem_bytes}
							<div class="inline-flex items-baseline gap-1">
								<dt>Node RAM</dt>
								<dd style="color: var(--c-subtext)">
									{fmtBytes(result.per_node_mem_bytes, 0)} × {result.cluster_nodes}
								</dd>
							</div>
						{/if}
						<div class="inline-flex items-baseline gap-1">
							<dt>Local weights</dt>
							<dd style="color: var(--c-subtext)">{result.local_status.replaceAll('_', ' ')}</dd>
						</div>
					</dl>
				</div>

				{#if result.ignitable && result.primary_match}
					<button
						type="button"
						class="inline-flex min-h-8 shrink-0 items-center gap-1.5 rounded-md px-3 text-xs font-semibold transition hover:brightness-110"
						style="background: color-mix(in srgb, var(--c-amber) 18%, transparent); color: var(--c-amber)"
						onclick={() => result && onIgniteValidated(result)}
					>
						<Flame class="h-3.5 w-3.5" />
						Configure &amp; Ignite{result.recommended_tp ? ` (TP${result.recommended_tp})` : ''}
					</button>
				{/if}
			</div>

			{#if (result.tp_estimates?.length ?? 0) > 0}
				<dl
					class="tabular grid grid-cols-1 gap-x-5 gap-y-1.5 border-t pt-2.5 font-mono text-[11px] sm:grid-cols-3"
					style="border-color: color-mix(in srgb, var(--c-border) 30%, transparent)"
				>
					{#each result.tp_estimates ?? [] as est (est.tp_size)}
						<div class="flex items-baseline justify-between gap-2">
							<dt class="flex items-baseline gap-1.5">
								<span class="font-bold" style="color: var(--c-text)">TP{est.tp_size}</span>
								{#if est.estimated_peak_per_rank}
									<span style="color: var(--c-muted)">
										~{fmtBytes(est.estimated_peak_per_rank, 1)}/node
									</span>
								{/if}
							</dt>
							<dd class="font-semibold" style="color: {tpToneColor(est.verdict)}">
								{est.verdict.replaceAll('_', ' ')}
							</dd>
						</div>
					{/each}
				</dl>
			{/if}

			{#if (result.warnings?.length ?? 0) > 0}
				<div
					class="space-y-1 border-t pt-2.5"
					style="border-color: color-mix(in srgb, var(--c-border) 30%, transparent)"
				>
					{#each result.warnings ?? [] as w}
						<p class="flex items-start gap-1.5 text-[11px]" style="color: var(--c-amber)">
							<AlertTriangle class="mt-0.5 h-3.5 w-3.5 shrink-0" />
							<span>{w}</span>
						</p>
					{/each}
				</div>
			{/if}
		</div>
	{/if}
</section>
