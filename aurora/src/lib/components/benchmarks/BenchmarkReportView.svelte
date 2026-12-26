<script lang="ts">
	import { CheckCircle2, Clock, Copy, Download, Gauge, XCircle, Zap } from '@lucide/svelte';
	import { errorSignature, isSignatureDismissed } from '$lib/banners';
	import AlertBanner from '$lib/components/AlertBanner.svelte';
	import StatusBadge from '$lib/components/StatusBadge.svelte';
	import { fmtBytes } from '$lib/format';
	import type { BenchmarkRun } from '$lib/types';

	let {
		run,
		oncopy
	}: {
		run: BenchmarkRun;
		oncopy: (text: string) => void;
	} = $props();

	let p = $derived(run.parsed);
	let dismissedRunErrorSig = $state<string | null>(null);
	let runErrorSig = $derived(run.error ? errorSignature(run.id, run.error) : null);
</script>

<section class="cockpit-card space-y-4 p-4 sm:p-5">
	<div class="flex flex-wrap items-start justify-between gap-2">
		<div class="min-w-0">
			<div class="flex flex-wrap items-center gap-2">
				<span class="tabular inline-flex items-center gap-1.5 text-xs font-bold uppercase" style="color: var(--c-accent)">
					<Gauge class="h-3.5 w-3.5" />
					Run #{run.id}
				</span>
				<StatusBadge
					tone={run.state === 'succeeded'
						? 'ok'
						: run.state === 'running'
							? 'amber'
							: 'crimson'}
				>
					{run.state}
				</StatusBadge>
				<span class="font-mono text-[11px]" style="color: var(--c-muted)">
					{run.profile} · {run.suites.join(', ')}
				</span>
			</div>
			<h2 class="mt-1 text-base font-bold" style="color: var(--c-text)">
				{run.model || run.group}
			</h2>
		</div>

		{#if run.discord_card}
			<button
				type="button"
				class="inline-flex min-h-8 items-center gap-1.5 rounded-md px-2.5 text-xs font-semibold transition hover:bg-[color-mix(in_srgb,var(--c-accent)_10%,transparent)]"
				style="color: var(--c-accent)"
				onclick={() => oncopy(run.discord_card!)}
			>
				<Copy class="h-3.5 w-3.5" />
				Copy Discord Card
			</button>
		{/if}
	</div>

	{#if run.error && !isSignatureDismissed(dismissedRunErrorSig, runErrorSig)}
		<AlertBanner
			tone="error"
			message={run.error}
			autoHideMs={0}
			ondismiss={() => (dismissedRunErrorSig = runErrorSig)}
		/>
	{/if}

	<!-- Headline Digest -->
	{#if p?.headline && p.headline.length > 0}
		<div
			class="tabular flex flex-wrap items-center gap-x-2.5 gap-y-1 border-t pt-3 font-mono text-xs"
			style="border-color: color-mix(in srgb, var(--c-border) 35%, transparent); color: var(--c-text)"
		>
			{#each p.headline as h, idx (`${idx}:${h}`)}
				{#if idx > 0}
					<span style="color: var(--c-muted)">·</span>
				{/if}
				<span>{h}</span>
			{/each}
		</div>
	{/if}

	<!-- Generated Artifacts -->
	{#if run.artifacts && run.artifacts.length > 0}
		<div
			class="flex flex-wrap items-center gap-x-4 gap-y-1.5 border-t pt-3"
			style="border-color: color-mix(in srgb, var(--c-border) 35%, transparent)"
		>
			{#each run.artifacts as art (art.name)}
				<a
					href={`/api/benchmark/artifacts/${encodeURIComponent(art.name)}`}
					download={art.name}
					class="tabular inline-flex min-h-7 items-center gap-1.5 font-mono text-xs transition hover:underline"
					style="color: var(--c-accent)"
				>
					<Download class="h-3.5 w-3.5 shrink-0" />
					<span>{art.name}</span>
					<span style="color: var(--c-muted)">({fmtBytes(art.bytes)})</span>
				</a>
			{/each}
		</div>
	{/if}

	<!-- Structured KPI Band -->
	{#if p}
		{#if p.smoke || p.prefill || p.decode || p.mixed}
			<dl
				class="grid grid-cols-1 gap-x-6 gap-y-3.5 border-t pt-3.5 sm:grid-cols-2 lg:grid-cols-4"
				style="border-color: color-mix(in srgb, var(--c-border) 35%, transparent)"
			>
				{#if p.smoke}
					<div>
						<dt class="flex items-center gap-1.5 text-[11px] font-bold uppercase" style="color: var(--c-muted)">
							<span>Smoke Checks</span>
							{#if p.smoke.ok}
								<CheckCircle2 class="h-3.5 w-3.5" style="color: var(--c-ok)" />
							{:else}
								<XCircle class="h-3.5 w-3.5" style="color: var(--c-crimson)" />
							{/if}
						</dt>
						<dd
							class="tabular mt-1 font-mono text-xl font-bold"
							style="color: {p.smoke.ok ? 'var(--c-ok)' : 'var(--c-crimson)'}"
						>
							{p.smoke.passed}/{p.smoke.total} {p.smoke.ok ? 'PASS' : 'FAIL'}
						</dd>
					</div>
				{/if}

				{#if p.prefill}
					<div>
						<dt class="text-[11px] font-bold uppercase" style="color: var(--c-muted)">Prefill</dt>
						<dd class="tabular mt-1 font-mono text-xl font-bold" style="color: var(--c-cyan)">
							{p.prefill.peak_prefill_tok_s?.toFixed(0) ?? '—'}
							<span class="text-xs font-normal" style="color: var(--c-muted)">tok/s</span>
						</dd>
						<dd class="tabular mt-0.5 font-mono text-[11px]" style="color: var(--c-subtext)">
							{p.prefill.points_ok}/{p.prefill.points_total} pts{#if p.prefill.prefix_cache_speedup_x} · {p.prefill.prefix_cache_speedup_x.toFixed(1)}× prefix{/if}
						</dd>
					</div>
				{/if}

				{#if p.decode}
					<div>
						<dt class="text-[11px] font-bold uppercase" style="color: var(--c-muted)">Decode</dt>
						<dd class="tabular mt-1 font-mono text-xl font-bold" style="color: var(--c-accent)">
							{p.decode.c1_tok_s?.toFixed(1) ?? '—'}
							<span class="text-xs font-normal" style="color: var(--c-muted)">c1 tok/s</span>
						</dd>
						<dd class="tabular mt-0.5 font-mono text-[11px]" style="color: var(--c-subtext)">
							peak agg {p.decode.peak_agg_tok_s?.toFixed(0) ?? '—'} tok/s{#if p.decode.mtp_acceptance_rate != null} · MTP {(p.decode.mtp_acceptance_rate * 100).toFixed(1)}%{/if}
						</dd>
					</div>
				{/if}

				{#if p.mixed}
					<div>
						<dt class="text-[11px] font-bold uppercase" style="color: var(--c-muted)">Mixed Traffic</dt>
						<dd class="tabular mt-1 font-mono text-xl font-bold" style="color: var(--c-violet)">
							{p.mixed.aggregate_tok_s.toFixed(1)}
							<span class="text-xs font-normal" style="color: var(--c-muted)">tok/s</span>
						</dd>
						<dd class="tabular mt-0.5 font-mono text-[11px]" style="color: var(--c-subtext)">
							{p.mixed.requests_ok} ok · {p.mixed.needle_checks_passed}/{p.mixed.needle_checks_total} needles
						</dd>
					</div>
				{/if}
			</dl>
		{/if}

		<!-- Per-Request Timings Band -->
		{#if p.timings}
			{@const t = p.timings}
			<div
				class="space-y-2 border-t pt-3.5"
				style="border-color: color-mix(in srgb, var(--c-border) 35%, transparent)"
			>
				<div class="flex flex-wrap items-center justify-between gap-2">
					<div class="flex items-center gap-1.5 text-xs font-bold uppercase" style="color: var(--c-muted)">
						<Clock class="h-3.5 w-3.5" style="color: var(--c-cyan)" />
						Per-Request Timings
					</div>
					<span class="tabular font-mono text-[11px]" style="color: var(--c-subtext)">
						{t.samples} req
					</span>
				</div>
				<dl class="grid grid-cols-1 gap-x-6 gap-y-2 font-mono text-xs sm:grid-cols-2">
					{#if t.prompt_ms_mean != null || t.prompt_ms_p50 != null || t.prompt_ms_p95 != null || t.prompt_per_second_mean != null}
						<div>
							<dt class="text-[10px] font-bold uppercase" style="color: var(--c-cyan)">
								Prefill / Prompt
							</dt>
							<dd class="tabular mt-0.5 flex flex-wrap gap-x-3 gap-y-0.5 text-[11px]" style="color: var(--c-text)">
								{#if t.prompt_ms_mean != null}
									<span>mean {t.prompt_ms_mean.toFixed(1)}ms</span>
								{/if}
								{#if t.prompt_ms_p50 != null}
									<span>p50 {t.prompt_ms_p50.toFixed(1)}ms</span>
								{/if}
								{#if t.prompt_ms_p95 != null}
									<span>p95 {t.prompt_ms_p95.toFixed(1)}ms</span>
								{/if}
								{#if t.prompt_per_second_mean != null}
									<span style="color: var(--c-cyan)">{t.prompt_per_second_mean.toFixed(0)} tok/s</span>
								{/if}
							</dd>
						</div>
					{/if}
					{#if t.predicted_ms_mean != null || t.predicted_ms_p50 != null || t.predicted_ms_p95 != null || t.predicted_per_second_mean != null}
						<div>
							<dt class="text-[10px] font-bold uppercase" style="color: var(--c-accent)">
								Decode / Predicted
							</dt>
							<dd class="tabular mt-0.5 flex flex-wrap gap-x-3 gap-y-0.5 text-[11px]" style="color: var(--c-text)">
								{#if t.predicted_ms_mean != null}
									<span>mean {t.predicted_ms_mean.toFixed(1)}ms</span>
								{/if}
								{#if t.predicted_ms_p50 != null}
									<span>p50 {t.predicted_ms_p50.toFixed(1)}ms</span>
								{/if}
								{#if t.predicted_ms_p95 != null}
									<span>p95 {t.predicted_ms_p95.toFixed(1)}ms</span>
								{/if}
								{#if t.predicted_per_second_mean != null}
									<span style="color: var(--c-ok)">{t.predicted_per_second_mean.toFixed(1)} tok/s</span>
								{/if}
							</dd>
						</div>
					{/if}
				</dl>
			</div>
		{/if}

		<!-- SPEED-Bench Detailed Section -->
		{#if p.speed_bench}
			{@const sb = p.speed_bench}
			<div
				class="space-y-2.5 border-t pt-3.5"
				style="border-color: color-mix(in srgb, var(--c-border) 35%, transparent)"
			>
				<div class="flex flex-wrap items-center justify-between gap-2">
					<div class="flex items-center gap-2 text-xs font-bold uppercase" style="color: var(--c-accent)">
						<Zap class="h-3.5 w-3.5" />
						NVIDIA SPEED-Bench
					</div>
					<div class="tabular flex flex-wrap gap-3 font-mono text-xs">
						{#if sb.macro_acceptance_len != null}
							<span style="color: var(--c-text)">macro τ=<strong>{sb.macro_acceptance_len.toFixed(2)}</strong></span>
						{/if}
						{#if sb.macro_mtp_acceptance_rate != null}
							<span style="color: var(--c-cyan)">MTP <strong>{(sb.macro_mtp_acceptance_rate * 100).toFixed(1)}%</strong></span>
						{/if}
						{#if sb.macro_decode_tok_s != null}
							<span style="color: var(--c-ok)"><strong>{sb.macro_decode_tok_s.toFixed(1)}</strong> tok/s</span>
						{/if}
					</div>
				</div>

				{#if sb.qualitative && sb.qualitative.length > 0}
					<div class="overflow-x-auto">
						<table class="w-full text-left font-mono text-xs">
							<thead>
								<tr class="border-b" style="border-color: color-mix(in srgb, var(--c-border) 35%, transparent); color: var(--c-muted)">
									<th class="py-1.5 pr-3">Domain</th>
									<th class="py-1.5 pr-3 text-right">τ</th>
									<th class="py-1.5 pr-3 text-right">MTP%</th>
									<th class="py-1.5 pr-3 text-right">Decode</th>
									<th class="py-1.5 text-right">TTFT</th>
								</tr>
							</thead>
							<tbody class="tabular">
								{#each sb.qualitative as row (row.category)}
									<tr class="border-b last:border-0" style="border-color: color-mix(in srgb, var(--c-border) 20%, transparent)">
										<td class="py-1.5 pr-3 font-semibold" style="color: var(--c-text)">{row.category}</td>
										<td class="py-1.5 pr-3 text-right" style="color: var(--c-accent)">
											{row.mean_acceptance_len?.toFixed(2) ?? '—'}
										</td>
										<td class="py-1.5 pr-3 text-right" style="color: var(--c-cyan)">
											{row.mtp_acceptance_rate != null ? `${(row.mtp_acceptance_rate * 100).toFixed(1)}%` : '—'}
										</td>
										<td class="py-1.5 pr-3 text-right" style="color: var(--c-ok)">
											{row.median_decode_tok_s?.toFixed(1) ?? row.aggregate_tok_s.toFixed(1)} tok/s
										</td>
										<td class="py-1.5 text-right" style="color: var(--c-muted)">
											{row.median_ttft_ms != null ? `${Math.round(row.median_ttft_ms)}ms` : '—'}
										</td>
									</tr>
								{/each}
							</tbody>
						</table>
					</div>
				{/if}
			</div>
		{/if}
	{/if}

	<!-- Discord Summary Card Preview -->
	{#if run.discord_card}
		<div
			class="border-t pt-3.5"
			style="border-color: color-mix(in srgb, var(--c-border) 35%, transparent)"
		>
			<div class="mb-1.5 text-[11px] font-bold uppercase" style="color: var(--c-muted)">
				Discord Card
			</div>
			<pre class="overflow-x-auto font-mono text-xs leading-relaxed whitespace-pre-wrap" style="color: var(--c-subtext)">{run.discord_card}</pre>
		</div>
	{/if}
</section>
