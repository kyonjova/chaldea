<script lang="ts">
	import AlertBanner from '$lib/components/AlertBanner.svelte';
	import UPlotChart from '$lib/components/UPlotChart.svelte';
	import { fmtDateTime, fmtTokens } from '$lib/format';
	import { cluster } from '$lib/stores/cluster.svelte';
	import type { GatewayStatus, GatewayUsageSummary } from '$lib/types';
	import {
		buildDenseHourlySeries,
		formatAvgLatencyMs,
		formatAvgTtftMs,
		formatCount,
		formatErrorRatePct,
		formatKvPrefixReusePct,
		USAGE_WINDOW_OPTIONS,
		type UsageWindowKey
	} from './gateway-helpers';

	let {
		status,
		usage,
		loading = false,
		windowKey,
		loadedWindowKey = null,
		error = null,
		onWindowChange,
		onRetry
	}: {
		status: GatewayStatus;
		usage: GatewayUsageSummary | null;
		loading?: boolean;
		windowKey: UsageWindowKey;
		loadedWindowKey?: UsageWindowKey | null;
		error?: string | null;
		onWindowChange: (next: UsageWindowKey) => void;
		onRetry?: () => void;
	} = $props();

	let usageMatchesWindow = $derived(usage !== null && loadedWindowKey === windowKey);
	let visibleUsage = $derived(usageMatchesWindow ? usage : null);
	let totals = $derived(visibleUsage?.totals ?? null);
	let dense = $derived(buildDenseHourlySeries(visibleUsage));
	let theme = $derived(cluster.activeTheme);
	let topModels = $derived(visibleUsage?.top_models ?? []);
	let topKeys = $derived(visibleUsage?.top_keys ?? []);

	let requestSpecs = $derived([
		{
			label: 'Requests',
			color: theme.accent,
			fill: `${theme.accent}1f`,
			width: 2
		},
		{
			label: 'Errors',
			color: theme.crimson,
			width: 1.75
		}
	]);

	let tokenSpecs = $derived([
		{
			label: 'Total tokens',
			color: theme.cyan,
			fill: `${theme.cyan}1f`,
			width: 2
		},
		{
			label: 'KV cached',
			color: theme.ok,
			fill: `${theme.ok}18`,
			width: 2
		}
	]);
</script>

<div class="space-y-4">
	<!-- Window Selector directly on canvas -->
	<div class="flex flex-wrap items-center justify-between gap-2 text-xs">
		<div class="flex items-center gap-4">
			<span class="font-medium" style="color: var(--c-muted)">Window</span>
			<div class="flex items-center gap-3" role="group" aria-label="Usage time window">
				{#each USAGE_WINDOW_OPTIONS as opt (opt.key)}
					<button
						type="button"
						class="inline-flex min-h-9 items-center border-b-2 pb-1 font-mono transition"
						style="
							border-color: {windowKey === opt.key ? 'var(--c-accent)' : 'transparent'};
							color: {windowKey === opt.key ? 'var(--c-accent)' : 'var(--c-muted)'};
							font-weight: {windowKey === opt.key ? 600 : 400};
						"
						aria-pressed={windowKey === opt.key}
						onclick={() => onWindowChange(opt.key)}
					>
						{opt.label}
					</button>
				{/each}
			</div>
		</div>

		{#if visibleUsage}
			<span class="tabular font-mono text-[11px]" style="color: var(--c-muted)">
				{fmtDateTime(visibleUsage.effective_from_ms ?? visibleUsage.from_ms)} – {fmtDateTime(
					visibleUsage.effective_to_ms ?? visibleUsage.to_ms
				)}
			</span>
		{:else if loading}
			<span class="font-mono text-[11px]" style="color: var(--c-muted)">
				Loading {windowKey}…
			</span>
		{/if}
	</div>

	{#if error}
		<AlertBanner
			tone="error"
			title={`Could not load ${windowKey} usage metrics`}
			message={usageMatchesWindow ? `${error} — showing last loaded ${windowKey} snapshot.` : error}
			autoHideMs={0}
		>
			{#snippet actions()}
				{#if onRetry}
					<button
						type="button"
						class="text-xs font-semibold underline"
						style="color: var(--c-text)"
						onclick={onRetry}
					>
						Retry
					</button>
				{/if}
			{/snippet}
		</AlertBanner>
	{/if}

	<!-- Single-border KPI band (zero nested metric boxes) -->
	<section class="cockpit-card overflow-hidden" aria-label="Gateway usage summary">
		<dl
			class="grid grid-cols-2 gap-x-4 gap-y-4 p-4 sm:grid-cols-3 lg:grid-cols-6 lg:gap-0 lg:divide-x lg:p-0"
			style="--tw-divide-color: color-mix(in srgb, var(--c-border) 35%, transparent)"
		>
			<div class="lg:px-4 lg:py-3.5">
				<dt class="text-[11px] font-medium tracking-wide uppercase" style="color: var(--c-muted)">
					Total Requests
				</dt>
				<dd class="tabular mt-1 text-xl font-semibold tracking-tight" style="color: var(--c-text)">
					{loading && !totals ? '…' : formatCount(totals?.requests)}
				</dd>
				<dd class="tabular mt-0.5 text-[11px]" style="color: var(--c-muted)">
					Window {windowKey}
				</dd>
			</div>

			<div class="lg:px-4 lg:py-3.5">
				<dt class="text-[11px] font-medium tracking-wide uppercase" style="color: var(--c-muted)">
					Total Tokens
				</dt>
				<dd class="tabular mt-1 text-xl font-semibold tracking-tight" style="color: var(--c-text)">
					{loading && !totals ? '…' : fmtTokens(totals?.total_tokens)}
				</dd>
				<dd class="tabular mt-0.5 text-[11px]" style="color: var(--c-muted)">
					{fmtTokens(totals?.prompt_tokens)} in · {fmtTokens(totals?.completion_tokens)} out
				</dd>
			</div>

			<div class="lg:px-4 lg:py-3.5">
				<dt class="text-[11px] font-medium tracking-wide uppercase" style="color: var(--c-muted)">
					KV Prefix Reuse
				</dt>
				<dd class="tabular mt-1 text-xl font-semibold tracking-tight" style="color: var(--c-ok)">
					{loading && !totals ? '…' : formatKvPrefixReusePct(totals)}
				</dd>
				<dd class="tabular mt-0.5 text-[11px]" style="color: var(--c-muted)">
					{fmtTokens(totals?.cached_tokens)} cached prompt
				</dd>
			</div>

			<div class="lg:px-4 lg:py-3.5">
				<dt class="text-[11px] font-medium tracking-wide uppercase" style="color: var(--c-muted)">
					Error Rate
				</dt>
				<dd
					class="tabular mt-1 text-xl font-semibold tracking-tight"
					style="color: {(totals?.errors ?? 0) > 0 ? 'var(--c-crimson)' : 'var(--c-text)'}"
				>
					{loading && !totals ? '…' : formatErrorRatePct(totals)}
				</dd>
				<dd class="tabular mt-0.5 text-[11px]" style="color: var(--c-muted)">
					{formatCount(totals?.errors)} failed
				</dd>
			</div>

			<div class="lg:px-4 lg:py-3.5">
				<dt class="text-[11px] font-medium tracking-wide uppercase" style="color: var(--c-muted)">
					Avg TTFT
				</dt>
				<dd class="tabular mt-1 text-xl font-semibold tracking-tight" style="color: var(--c-text)">
					{loading && !totals ? '…' : formatAvgTtftMs(totals)}
				</dd>
				<dd class="tabular mt-0.5 text-[11px]" style="color: var(--c-muted)">
					Avg latency: {formatAvgLatencyMs(totals)}
				</dd>
			</div>

			<div class="lg:px-4 lg:py-3.5">
				<dt class="text-[11px] font-medium tracking-wide uppercase" style="color: var(--c-muted)">
					Active Streams
				</dt>
				<dd
					class="tabular mt-1 text-xl font-semibold tracking-tight"
					style="color: {status.active_streams > 0 ? 'var(--c-accent)' : 'var(--c-text)'}"
				>
					{formatCount(status.active_streams)}
				</dd>
				<dd class="tabular mt-0.5 text-[11px]" style="color: var(--c-muted)">
					{status.active_keys} / {status.total_keys} keys active
				</dd>
			</div>
		</dl>
	</section>

	<!-- Hourly time-series charts directly on layout grid (UPlotChart owns its .cockpit-card) -->
	<div class="grid grid-cols-1 gap-4 lg:grid-cols-2">
		<UPlotChart
			title="Requests / Hour"
			subtitle="Hourly totals & errors"
			timestamps={dense.timestamps}
			seriesData={[dense.requests, dense.errors]}
			specs={requestSpecs}
			height={210}
			timeFormat={fmtDateTime}
			emptyLabel="No inference traffic in this window"
		/>

		<UPlotChart
			title="Tokens / Hour"
			subtitle="Total vs KV prefix reused"
			timestamps={dense.timestamps}
			seriesData={[dense.totalTokens, dense.cachedTokens]}
			specs={tokenSpecs}
			height={210}
			timeFormat={fmtDateTime}
			emptyLabel="No inference traffic in this window"
		/>
	</div>

	<!-- Top Models & Top Virtual Keys hairline tables -->
	<div class="grid grid-cols-1 gap-4 lg:grid-cols-2">
		<section class="cockpit-card overflow-hidden">
			<div
				class="flex items-baseline justify-between border-b px-4 py-3"
				style="border-color: color-mix(in srgb, var(--c-border) 35%, transparent)"
			>
				<h2 class="text-xs font-bold tracking-wider uppercase" style="color: var(--c-subtext)">
					Top Models
				</h2>
				<span class="tabular text-[11px]" style="color: var(--c-muted)">
					{topModels.length} shown
				</span>
			</div>

			{#if topModels.length === 0}
				<div class="px-4 py-8 text-center text-xs" style="color: var(--c-muted)">
					No model usage recorded in this window.
				</div>
			{:else}
				<div class="overflow-x-auto">
					<table class="w-full text-left text-xs">
						<thead>
							<tr
								class="border-b text-[11px] font-medium"
								style="border-color: color-mix(in srgb, var(--c-border) 30%, transparent); color: var(--c-muted)"
							>
								<th class="px-2.5 py-2 font-medium sm:px-4">Model</th>
								<th class="px-2 py-2 text-right font-medium sm:px-3">Reqs</th>
								<th class="px-2 py-2 text-right font-medium sm:px-3">Tokens</th>
								<th class="px-2 py-2 text-right font-medium sm:px-3">
									<span class="sm:hidden">KV</span>
									<span class="hidden sm:inline">KV Cached</span>
								</th>
								<th class="px-2.5 py-2 text-right font-medium sm:px-4">
									<span class="sm:hidden">Err</span>
									<span class="hidden sm:inline">Errors</span>
								</th>
							</tr>
						</thead>
						<tbody
							class="divide-y"
							style="--tw-divide-color: color-mix(in srgb, var(--c-border) 25%, transparent)"
						>
							{#each topModels as item (item.model)}
								<tr>
									<td
										class="max-w-[135px] truncate px-2.5 py-2.5 font-mono font-medium sm:max-w-[200px] sm:px-4"
										style="color: var(--c-text)"
										title={item.model}
									>
										{item.model}
									</td>
									<td
										class="tabular px-2 py-2.5 text-right sm:px-3"
										style="color: var(--c-subtext)"
									>
										{formatCount(item.requests)}
									</td>
									<td
										class="tabular px-2 py-2.5 text-right sm:px-3"
										style="color: var(--c-subtext)"
									>
										{fmtTokens(item.total_tokens)}
									</td>
									<td class="tabular px-2 py-2.5 text-right sm:px-3" style="color: var(--c-ok)">
										{fmtTokens(item.cached_tokens)}
									</td>
									<td
										class="tabular px-2.5 py-2.5 text-right sm:px-4"
										style="color: {item.errors > 0 ? 'var(--c-crimson)' : 'var(--c-muted)'}"
									>
										{formatCount(item.errors)}
									</td>
								</tr>
							{/each}
						</tbody>
					</table>
				</div>
			{/if}
		</section>

		<section class="cockpit-card overflow-hidden">
			<div
				class="flex items-baseline justify-between border-b px-4 py-3"
				style="border-color: color-mix(in srgb, var(--c-border) 35%, transparent)"
			>
				<h2 class="text-xs font-bold tracking-wider uppercase" style="color: var(--c-subtext)">
					Top Virtual Keys
				</h2>
				<span class="tabular text-[11px]" style="color: var(--c-muted)">
					{topKeys.length} shown
				</span>
			</div>

			{#if topKeys.length === 0}
				<div class="px-4 py-8 text-center text-xs" style="color: var(--c-muted)">
					No key usage recorded in this window.
				</div>
			{:else}
				<div class="overflow-x-auto">
					<table class="w-full text-left text-xs">
						<thead>
							<tr
								class="border-b text-[11px] font-medium"
								style="border-color: color-mix(in srgb, var(--c-border) 30%, transparent); color: var(--c-muted)"
							>
								<th class="px-2.5 py-2 font-medium sm:px-4">Key</th>
								<th class="px-2 py-2 text-right font-medium sm:px-3">Reqs</th>
								<th class="px-2 py-2 text-right font-medium sm:px-3">Tokens</th>
								<th class="px-2 py-2 text-right font-medium sm:px-3">
									<span class="sm:hidden">KV</span>
									<span class="hidden sm:inline">KV Cached</span>
								</th>
								<th class="px-2.5 py-2 text-right font-medium sm:px-4">
									<span class="sm:hidden">Err</span>
									<span class="hidden sm:inline">Errors</span>
								</th>
							</tr>
						</thead>
						<tbody
							class="divide-y"
							style="--tw-divide-color: color-mix(in srgb, var(--c-border) 25%, transparent)"
						>
							{#each topKeys as item (item.key_id)}
								<tr>
									<td class="max-w-[140px] px-2.5 py-2.5 sm:max-w-[220px] sm:px-4">
										<div class="truncate font-medium" style="color: var(--c-text)">
											{item.key_name ?? item.key_id}
										</div>
										{#if item.key_prefix}
											<div class="truncate font-mono text-[11px]" style="color: var(--c-muted)">
												{item.key_prefix}
											</div>
										{/if}
									</td>
									<td
										class="tabular px-2 py-2.5 text-right sm:px-3"
										style="color: var(--c-subtext)"
									>
										{formatCount(item.requests)}
									</td>
									<td
										class="tabular px-2 py-2.5 text-right sm:px-3"
										style="color: var(--c-subtext)"
									>
										{fmtTokens(item.total_tokens)}
									</td>
									<td class="tabular px-2 py-2.5 text-right sm:px-3" style="color: var(--c-ok)">
										{fmtTokens(item.cached_tokens)}
									</td>
									<td
										class="tabular px-2.5 py-2.5 text-right sm:px-4"
										style="color: {item.errors > 0 ? 'var(--c-crimson)' : 'var(--c-muted)'}"
									>
										{formatCount(item.errors)}
									</td>
								</tr>
							{/each}
						</tbody>
					</table>
				</div>
			{/if}
		</section>
	</div>
</div>
