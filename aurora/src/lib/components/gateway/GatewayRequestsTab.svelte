<script lang="ts">
	import { ChevronDown, ChevronRight, Search, X } from '@lucide/svelte';
	import AlertBanner from '$lib/components/AlertBanner.svelte';
	import { fmtBytes, fmtDateTime, fmtTokens } from '$lib/format';
	import type { GatewayRequestLog, VirtualKeyRecord } from '$lib/types';
	import {
		formatCount,
		formatDurationMs,
		isRequestError,
		parseStatusFilter,
		type GatewayRequestFilters
	} from './gateway-helpers';

	const PROTOCOL_OPTIONS = [
		{ value: '', label: 'All protocols' },
		{ value: 'openai', label: 'openai' },
		{ value: 'anthropic', label: 'anthropic' },
		{ value: 'responses', label: 'responses' },
		{ value: 'continuations', label: 'continuations (gRPC)' },
		{ value: 'media', label: 'media' },
		{ value: 'tokenize', label: 'tokenize' }
	];

	let {
		keys,
		requests,
		nextCursor,
		loading = false,
		loadingMore = false,
		filters,
		loadedQuery = null,
		currentQuery = '',
		error = null,
		onFilterChange,
		onLoadOlder,
		onRetry
	}: {
		keys: VirtualKeyRecord[];
		requests: GatewayRequestLog[];
		nextCursor: string | null;
		loading?: boolean;
		loadingMore?: boolean;
		filters: GatewayRequestFilters;
		loadedQuery?: string | null;
		currentQuery?: string;
		error?: string | null;
		onFilterChange: (next: GatewayRequestFilters) => void;
		onLoadOlder: () => void;
		onRetry?: () => void;
	} = $props();

	let modelDraft = $state('');
	let statusDraft = $state('');
	let expandedId = $state<number | null>(null);

	$effect(() => {
		modelDraft = filters.model;
	});

	$effect(() => {
		statusDraft = filters.status;
	});

	let statusValidation = $derived(parseStatusFilter(statusDraft));
	let queryMatches = $derived(loadedQuery !== null && loadedQuery === currentQuery);
	let visibleRequests = $derived(queryMatches ? requests : []);
	let visibleNextCursor = $derived(queryMatches ? nextCursor : null);

	let hasActiveFilters = $derived(
		Boolean(
			filters.keyId || filters.model || filters.protocol || filters.status || filters.errorsOnly
		)
	);
	let requestRows = $derived(
		visibleRequests.map((row) => ({
			row,
			err: isRequestError(row),
			modelName: displayModel(row),
			mediaMeta: formatMediaMeta(row.media_meta_json)
		}))
	);

	function commitModelFilter() {
		const trimmed = modelDraft.trim();
		if (trimmed !== filters.model) {
			onFilterChange({ ...filters, model: trimmed });
		}
	}

	function applyModelFilter(e: SubmitEvent) {
		e.preventDefault();
		commitModelFilter();
	}

	function commitStatusFilter() {
		const parsed = parseStatusFilter(statusDraft);
		if (parsed.error) return;
		const normalized = parsed.value !== null ? String(parsed.value) : '';
		statusDraft = normalized;
		if (normalized !== filters.status) {
			onFilterChange({ ...filters, status: normalized });
		}
	}

	function applyStatusFilter(e: SubmitEvent) {
		e.preventDefault();
		commitStatusFilter();
	}

	function clearFilters() {
		modelDraft = '';
		statusDraft = '';
		onFilterChange({ keyId: '', model: '', protocol: '', status: '', errorsOnly: false });
	}

	function toggleRow(id: number) {
		expandedId = expandedId === id ? null : id;
	}

	function displayModel(row: GatewayRequestLog): string {
		return row.served_model || row.requested_model || '_unknown';
	}

	function displayKey(row: GatewayRequestLog): string {
		return row.key_name_snapshot || row.key_id;
	}

	function formatMediaMeta(raw: string | null): string | null {
		if (!raw) return null;
		try {
			return JSON.stringify(JSON.parse(raw));
		} catch {
			return raw;
		}
	}
</script>

<div class="space-y-4">
	<!-- Canvas-first filter bar -->
	<div
		class="flex flex-wrap items-center gap-2.5 border-b pb-3 text-xs"
		style="border-color: color-mix(in srgb, var(--c-border) 35%, transparent)"
	>
		<select
			class="min-h-9 rounded-md border px-2.5 text-xs"
			style="background: var(--c-bg); border-color: var(--c-border); color: var(--c-text)"
			aria-label="Filter by virtual key"
			value={filters.keyId}
			onchange={(e) => onFilterChange({ ...filters, keyId: e.currentTarget.value })}
		>
			<option value="">All keys</option>
			{#each keys as key (key.id)}
				<option value={key.id}>{key.name}</option>
			{/each}
		</select>

		<select
			class="min-h-9 rounded-md border px-2.5 text-xs"
			style="background: var(--c-bg); border-color: var(--c-border); color: var(--c-text)"
			aria-label="Filter by protocol"
			value={filters.protocol}
			onchange={(e) => onFilterChange({ ...filters, protocol: e.currentTarget.value })}
		>
			{#each PROTOCOL_OPTIONS as opt (opt.value)}
				<option value={opt.value}>{opt.label}</option>
			{/each}
		</select>

		<form
			class="relative flex min-w-[160px] flex-1 items-center sm:min-w-0 sm:flex-none"
			onsubmit={applyModelFilter}
		>
			<Search
				class="pointer-events-none absolute left-2.5 h-3.5 w-3.5"
				style="color: var(--c-muted)"
			/>
			<input
				type="text"
				placeholder="Filter model…"
				aria-label="Filter by model"
				class="min-h-9 w-full rounded-md border py-1 pr-2.5 pl-8 font-mono text-xs sm:w-56"
				style="background: var(--c-bg); border-color: var(--c-border); color: var(--c-text)"
				bind:value={modelDraft}
				onchange={commitModelFilter}
			/>
		</form>

		<form class="flex items-center" onsubmit={applyStatusFilter}>
			<input
				type="text"
				inputmode="numeric"
				maxlength="3"
				placeholder="Status (100–599)"
				aria-label="Filter by HTTP status code"
				aria-invalid={statusValidation.error ? 'true' : undefined}
				title={statusValidation.error ?? 'Exact HTTP status code (100–599)'}
				class="min-h-9 w-32 rounded-md border px-2.5 py-1 font-mono text-xs"
				style="background: var(--c-bg); border-color: {statusValidation.error
					? 'var(--c-crimson)'
					: 'var(--c-border)'}; color: var(--c-text)"
				bind:value={statusDraft}
				onchange={commitStatusFilter}
			/>
		</form>

		<button
			type="button"
			class="inline-flex min-h-9 items-center gap-1.5 rounded-md border px-2.5 text-xs font-medium transition"
			style="
				border-color: {filters.errorsOnly ? 'var(--c-crimson)' : 'var(--c-border)'};
				background: {filters.errorsOnly
				? 'color-mix(in srgb, var(--c-crimson) 14%, var(--c-bg))'
				: 'transparent'};
				color: {filters.errorsOnly ? 'var(--c-crimson)' : 'var(--c-subtext)'};
			"
			aria-pressed={filters.errorsOnly}
			onclick={() => onFilterChange({ ...filters, errorsOnly: !filters.errorsOnly })}
		>
			Errors only
		</button>

		{#if hasActiveFilters}
			<button
				type="button"
				class="inline-flex min-h-9 items-center gap-1 px-2 text-xs font-medium transition hover:underline"
				style="color: var(--c-muted)"
				onclick={clearFilters}
			>
				<X class="h-3.5 w-3.5" />
				Reset
			</button>
		{/if}
		{#if statusValidation.error}
			<span class="w-full text-[11px]" style="color: var(--c-crimson)" role="alert">
				{statusValidation.error}
			</span>
		{/if}
	</div>

	{#if error}
		<AlertBanner
			tone="error"
			title="Could not load request logs"
			message={queryMatches ? `${error} — showing previously loaded rows.` : error}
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

	<!-- Flat divide-y request list (desktop columns + compact mobile stacked rows) -->
	<section class="cockpit-card overflow-hidden">
		{#if loading && visibleRequests.length === 0}
			<div class="px-4 py-10 text-center text-xs" style="color: var(--c-muted)">
				Loading request logs…
			</div>
		{:else if error && visibleRequests.length === 0}
			<div class="px-4 py-10 text-center text-xs" style="color: var(--c-muted)">
				Request logs for the selected filters could not be loaded.
			</div>
		{:else if visibleRequests.length === 0}
			<div class="px-4 py-10 text-center text-xs" style="color: var(--c-muted)">
				No requests match the current filters.
			</div>
		{:else}
			<!-- Desktop column header -->
			<div
				class="hidden border-b px-4 py-2 text-[11px] font-medium md:grid md:grid-cols-[120px_130px_minmax(0,1.4fr)_minmax(0,1fr)_120px_110px_84px_20px] md:items-center md:gap-3"
				style="border-color: color-mix(in srgb, var(--c-border) 30%, transparent); color: var(--c-muted)"
			>
				<span>Time</span>
				<span>Status</span>
				<span>Protocol &amp; Endpoint</span>
				<span>Model</span>
				<span>Key</span>
				<span class="text-right">Tokens / KV</span>
				<span class="text-right">Latency</span>
				<span></span>
			</div>

			<ul
				class="divide-y"
				style="--tw-divide-color: color-mix(in srgb, var(--c-border) 28%, transparent)"
			>
				{#each requestRows as { row, err, modelName, mediaMeta } (row.id)}
					<li>
						<button
							type="button"
							class="block w-full px-4 py-2.5 text-left text-xs transition"
							aria-expanded={expandedId === row.id}
							onclick={() => toggleRow(row.id)}
						>
							<!-- Desktop structured row -->
							<div
								class="hidden md:grid md:grid-cols-[120px_130px_minmax(0,1.4fr)_minmax(0,1fr)_120px_110px_84px_20px] md:items-center md:gap-3"
							>
								<span class="tabular truncate font-mono text-[11px]" style="color: var(--c-muted)">
									{fmtDateTime(row.started_at_ms)}
								</span>

								<!-- Single status signal; clearly highlights gRPC HTTP 200 + error_code -->
								<span
									class="tabular inline-flex min-w-0 items-center gap-1.5 font-mono font-semibold"
									style="color: {err ? 'var(--c-crimson)' : 'var(--c-ok)'}"
									title={row.error_code
										? `HTTP ${row.status} (${row.error_code})`
										: `HTTP ${row.status}`}
								>
									<span
										class="h-1.5 w-1.5 shrink-0 rounded-full"
										style="background: {err ? 'var(--c-crimson)' : 'var(--c-ok)'}"
									></span>
									<span class="truncate">
										{row.status}{row.error_code ? ` · ${row.error_code}` : ''}
									</span>
								</span>

								<div class="min-w-0">
									<div class="truncate font-mono" style="color: var(--c-text)" title={row.endpoint}>
										{row.endpoint}
									</div>
									<div class="text-[11px]" style="color: var(--c-muted)">
										{row.protocol}{row.streaming ? ' · stream' : ''}{row.chaldea_group
											? ` · ${row.chaldea_group}`
											: ''}
									</div>
								</div>

								<span
									class="truncate font-mono"
									style="color: {modelName === '_unknown' ? 'var(--c-muted)' : 'var(--c-subtext)'}"
									title={modelName}
								>
									{modelName}
								</span>

								<span class="truncate" style="color: var(--c-subtext)" title={displayKey(row)}>
									{displayKey(row)}
								</span>

								<div class="tabular text-right">
									<div style="color: var(--c-text)">
										{row.total_tokens !== null
											? fmtTokens(row.total_tokens)
											: fmtBytes(row.bytes_out)}
									</div>
									{#if (row.cached_tokens ?? 0) > 0}
										<div class="text-[11px]" style="color: var(--c-ok)">
											{fmtTokens(row.cached_tokens)} KV
										</div>
									{/if}
								</div>

								<div class="tabular text-right">
									<div style="color: var(--c-text)">{formatDurationMs(row.duration_ms)}</div>
									{#if row.ttft_ms !== null}
										<div class="text-[11px]" style="color: var(--c-muted)">
											{row.ttft_ms}ms TTFT
										</div>
									{/if}
								</div>

								<span class="flex justify-end" style="color: var(--c-muted)">
									{#if expandedId === row.id}
										<ChevronDown class="h-3.5 w-3.5" />
									{:else}
										<ChevronRight class="h-3.5 w-3.5" />
									{/if}
								</span>
							</div>

							<!-- Mobile compact stacked summary row (< md, zero horizontal overflow) -->
							<div class="space-y-1 md:hidden">
								<div class="flex items-center justify-between gap-2">
									<div class="flex min-w-0 items-center gap-2">
										<span
											class="tabular inline-flex shrink-0 items-center gap-1 font-mono font-semibold"
											style="color: {err ? 'var(--c-crimson)' : 'var(--c-ok)'}"
										>
											<span
												class="h-1.5 w-1.5 rounded-full"
												style="background: {err ? 'var(--c-crimson)' : 'var(--c-ok)'}"
											></span>
											{row.status}{row.error_code ? ` · ${row.error_code}` : ''}
										</span>
										<span class="truncate font-mono font-medium" style="color: var(--c-text)">
											{modelName}
										</span>
									</div>
									<span
										class="tabular shrink-0 font-mono text-[11px]"
										style="color: var(--c-subtext)"
									>
										{formatDurationMs(row.duration_ms)}
									</span>
								</div>

								<div
									class="tabular flex flex-wrap items-center gap-x-1.5 gap-y-0.5 text-[11px]"
									style="color: var(--c-muted)"
								>
									<span>{fmtDateTime(row.started_at_ms)}</span>
									<span aria-hidden="true">·</span>
									<span>{row.protocol}</span>
									<span aria-hidden="true">·</span>
									<span class="truncate">{displayKey(row)}</span>
									{#if row.total_tokens !== null}
										<span aria-hidden="true">·</span>
										<span>{fmtTokens(row.total_tokens)} tok</span>
									{/if}
								</div>
							</div>
						</button>

						<!-- Expandable hairline detail drawer -->
						{#if expandedId === row.id}
							<div
								class="border-t px-4 py-3 text-xs"
								style="border-color: color-mix(in srgb, var(--c-border) 25%, transparent); background: color-mix(in srgb, var(--c-bg) 55%, var(--c-surface))"
							>
								<dl class="grid grid-cols-2 gap-x-4 gap-y-2 sm:grid-cols-3 lg:grid-cols-4">
									<div class="col-span-2 sm:col-span-1">
										<dt class="text-[11px]" style="color: var(--c-muted)">Request ID</dt>
										<dd class="font-mono break-all" style="color: var(--c-text)">
											{row.request_id}
										</dd>
									</div>

									<div>
										<dt class="text-[11px]" style="color: var(--c-muted)">Chaldea Group</dt>
										<dd class="font-mono" style="color: var(--c-text)">
											{row.chaldea_group ?? '—'}
										</dd>
									</div>

									<div>
										<dt class="text-[11px]" style="color: var(--c-muted)">Protocol / Stream</dt>
										<dd class="font-mono" style="color: var(--c-text)">
											{row.protocol} · {row.streaming ? 'streaming' : 'buffered'}
										</dd>
									</div>

									<div>
										<dt class="text-[11px]" style="color: var(--c-muted)">Timing</dt>
										<dd class="tabular font-mono" style="color: var(--c-text)">
											{formatDurationMs(row.duration_ms)} total · TTFT {row.ttft_ms !== null
												? `${row.ttft_ms} ms`
												: '—'}
										</dd>
									</div>

									<div class="col-span-2">
										<dt class="text-[11px]" style="color: var(--c-muted)">Endpoint</dt>
										<dd class="font-mono break-all" style="color: var(--c-subtext)">
											{row.endpoint}
										</dd>
									</div>

									<div>
										<dt class="text-[11px]" style="color: var(--c-muted)">
											Tokens (Prompt / Comp / Total)
										</dt>
										<dd class="tabular font-mono" style="color: var(--c-text)">
											{formatCount(row.prompt_tokens)} / {formatCount(row.completion_tokens)} / {formatCount(
												row.total_tokens
											)}
										</dd>
									</div>

									<div>
										<dt class="text-[11px]" style="color: var(--c-muted)">KV Cached / Reasoning</dt>
										<dd class="tabular font-mono" style="color: var(--c-text)">
											<span style="color: var(--c-ok)">{formatCount(row.cached_tokens)}</span>
											{#if row.prompt_tokens && row.prompt_tokens > 0 && row.cached_tokens !== null}
												<span style="color: var(--c-muted)">
													({((row.cached_tokens / row.prompt_tokens) * 100).toFixed(0)}%)
												</span>
											{/if}
											/ {formatCount(row.reasoning_tokens)}
										</dd>
									</div>

									<div>
										<dt class="text-[11px]" style="color: var(--c-muted)">Bytes (In / Out)</dt>
										<dd class="tabular font-mono" style="color: var(--c-text)">
											{fmtBytes(row.bytes_in)} / {fmtBytes(row.bytes_out)}
										</dd>
									</div>

									{#if row.error_code}
										<div>
											<dt class="text-[11px]" style="color: var(--c-muted)">Error Code</dt>
											<dd class="font-mono font-semibold" style="color: var(--c-crimson)">
												HTTP {row.status} · {row.error_code}
											</dd>
										</div>
									{/if}

									{#if row.media_kind || mediaMeta}
										<div class="col-span-2">
											<dt class="text-[11px]" style="color: var(--c-muted)">
												Media{row.media_kind ? ` (${row.media_kind})` : ''}
											</dt>
											<dd class="font-mono break-all" style="color: var(--c-subtext)">
												{mediaMeta ?? row.media_kind}
											</dd>
										</div>
									{/if}
								</dl>
							</div>
						{/if}
					</li>
				{/each}
			</ul>

			{#if visibleNextCursor}
				<div
					class="flex justify-center border-t px-4 py-3"
					style="border-color: color-mix(in srgb, var(--c-border) 30%, transparent)"
				>
					<button
						type="button"
						class="min-h-9 px-4 text-xs font-medium transition hover:underline disabled:opacity-45"
						style="color: var(--c-accent)"
						disabled={loadingMore}
						onclick={onLoadOlder}
					>
						{loadingMore ? 'Loading older requests…' : 'Load older'}
					</button>
				</div>
			{/if}
		{/if}
	</section>
</div>
