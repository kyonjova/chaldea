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
		<div>
			<div class="flex flex-wrap items-center gap-2">
				<span class="inline-flex items-center gap-1.5 text-xs font-bold uppercase" style="color: var(--c-accent)">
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
				<span class="cockpit-pill px-2 py-0.5 font-mono text-[11px]" style="color: var(--c-subtext)">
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
				class="inline-flex min-h-9 items-center gap-1.5 rounded-xl border px-3 text-xs font-semibold transition hover:bg-white/5"
				style="border-color: var(--c-accent); color: var(--c-accent)"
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
		<div class="flex flex-wrap gap-2">
			{#each p.headline as h (h)}
				<div
					class="rounded-xl border px-3 py-1.5 font-mono text-xs"
					style="background: var(--c-bg); border-color: color-mix(in srgb, var(--c-border) 40%, transparent); color: var(--c-text)"
				>
					{h}
				</div>
			{/each}
		</div>
	{/if}

	<!-- Generated Artifacts -->
	{#if run.artifacts && run.artifacts.length > 0}
		<div class="flex flex-wrap items-center gap-2">
			{#each run.artifacts as art (art.name)}
				<a
					href={`/api/benchmark/artifacts/${encodeURIComponent(art.name)}`}
					download={art.name}
					class="inline-flex min-h-8 items-center gap-1.5 rounded-xl border px-3 py-1 font-mono text-xs transition hover:bg-white/5"
					style="background: var(--c-bg); border-color: color-mix(in srgb, var(--c-accent) 45%, transparent); color: var(--c-accent)"
				>
					<Download class="h-3.5 w-3.5" />
					<span>{art.name}</span>
					<span style="color: var(--c-muted)">({fmtBytes(art.bytes)})</span>
				</a>
			{/each}
		</div>
	{/if}

	<!-- Structured Cards -->
	{#if p}
		<div class="grid grid-cols-1 gap-3 sm:grid-cols-2">
			{#if p.smoke}
				<div class="rounded-xl p-3.5" style="background: var(--c-bg)">
					<div class="flex items-center justify-between">
						<span class="text-xs font-bold uppercase" style="color: var(--c-muted)">Smoke Checks</span>
						{#if p.smoke.ok}
							<CheckCircle2 class="h-4 w-4" style="color: var(--c-ok)" />
						{:else}
							<XCircle class="h-4 w-4" style="color: var(--c-crimson)" />
						{/if}
					</div>
					<div
						class="tabular mt-1 font-mono text-xl font-bold"
						style="color: {p.smoke.ok ? 'var(--c-ok)' : 'var(--c-crimson)'}"
					>
						{p.smoke.passed}/{p.smoke.total} {p.smoke.ok ? 'PASS' : 'FAIL'}
					</div>
				</div>
			{/if}

			{#if p.prefill}
				<div class="rounded-xl p-3.5" style="background: var(--c-bg)">
					<div class="text-xs font-bold uppercase" style="color: var(--c-muted)">Prefill</div>
					<div class="tabular mt-1 font-mono text-xl font-bold" style="color: var(--c-cyan)">
						{p.prefill.peak_prefill_tok_s?.toFixed(0) ?? '—'} <span class="text-xs font-normal" style="color: var(--c-muted)">tok/s</span>
					</div>
					<div class="tabular mt-0.5 font-mono text-[11px]" style="color: var(--c-subtext)">
						{p.prefill.points_ok}/{p.prefill.points_total} pts{#if p.prefill.prefix_cache_speedup_x} · {p.prefill.prefix_cache_speedup_x.toFixed(1)}× prefix{/if}
					</div>
				</div>
			{/if}

			{#if p.decode}
				<div class="rounded-xl p-3.5" style="background: var(--c-bg)">
					<div class="text-xs font-bold uppercase" style="color: var(--c-muted)">Decode</div>
					<div class="tabular mt-1 font-mono text-xl font-bold" style="color: var(--c-accent)">
						{p.decode.c1_tok_s?.toFixed(1) ?? '—'} <span class="text-xs font-normal" style="color: var(--c-muted)">c1 tok/s</span>
					</div>
					<div class="tabular mt-0.5 font-mono text-[11px]" style="color: var(--c-subtext)">
						peak agg {p.decode.peak_agg_tok_s?.toFixed(0) ?? '—'} tok/s{#if p.decode.mtp_acceptance_rate != null} · MTP {(p.decode.mtp_acceptance_rate * 100).toFixed(1)}%{/if}
					</div>
				</div>
			{/if}

			{#if p.mixed}
				<div class="rounded-xl p-3.5" style="background: var(--c-bg)">
					<div class="text-xs font-bold uppercase" style="color: var(--c-muted)">Mixed Traffic</div>
					<div class="tabular mt-1 font-mono text-xl font-bold" style="color: var(--c-violet)">
						{p.mixed.aggregate_tok_s.toFixed(1)} <span class="text-xs font-normal" style="color: var(--c-muted)">tok/s</span>
					</div>
					<div class="tabular mt-0.5 font-mono text-[11px]" style="color: var(--c-subtext)">
						{p.mixed.requests_ok} ok · {p.mixed.needle_checks_passed}/{p.mixed.needle_checks_total} needles
					</div>
				</div>
			{/if}

			{#if p.timings}
				{@const t = p.timings}
				<div class="rounded-xl p-3.5 sm:col-span-2" style="background: var(--c-bg)">
					<div class="flex flex-wrap items-center justify-between gap-2">
						<div class="flex items-center gap-1.5 text-xs font-bold uppercase" style="color: var(--c-muted)">
							<Clock class="h-3.5 w-3.5" style="color: var(--c-cyan)" />
							Per-Request Timings
						</div>
						<span class="tabular font-mono text-[11px]" style="color: var(--c-subtext)">
							{t.samples} req
						</span>
					</div>
					<div class="mt-2 grid grid-cols-1 gap-2 font-mono text-xs sm:grid-cols-2">
						{#if t.prompt_ms_mean != null || t.prompt_ms_p50 != null || t.prompt_ms_p95 != null || t.prompt_per_second_mean != null}
							<div
								class="rounded-lg border px-2.5 py-2"
								style="background: var(--c-surface); border-color: color-mix(in srgb, var(--c-border) 35%, transparent)"
							>
								<div class="text-[10px] font-bold uppercase" style="color: var(--c-cyan)">
									Prefill / Prompt
								</div>
								<div class="tabular mt-1 flex flex-wrap gap-x-3 gap-y-0.5 text-[11px]" style="color: var(--c-text)">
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
								</div>
							</div>
						{/if}
						{#if t.predicted_ms_mean != null || t.predicted_ms_p50 != null || t.predicted_ms_p95 != null || t.predicted_per_second_mean != null}
							<div
								class="rounded-lg border px-2.5 py-2"
								style="background: var(--c-surface); border-color: color-mix(in srgb, var(--c-border) 35%, transparent)"
							>
								<div class="text-[10px] font-bold uppercase" style="color: var(--c-accent)">
									Decode / Predicted
								</div>
								<div class="tabular mt-1 flex flex-wrap gap-x-3 gap-y-0.5 text-[11px]" style="color: var(--c-text)">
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
								</div>
							</div>
						{/if}
					</div>
				</div>
			{/if}
		</div>

		<!-- SPEED-Bench Detailed Section -->
		{#if p.speed_bench}
			{@const sb = p.speed_bench}
			<div class="space-y-3 rounded-xl p-3.5" style="background: var(--c-bg)">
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
		<div class="rounded-xl p-3.5" style="background: var(--c-bg)">
			<div class="mb-1.5 text-[11px] font-bold uppercase" style="color: var(--c-muted)">
				Discord Card
			</div>
			<pre class="overflow-x-auto font-mono text-xs leading-relaxed whitespace-pre-wrap" style="color: var(--c-subtext)">{run.discord_card}</pre>
		</div>
	{/if}
</section>
