<script lang="ts">
	import { onMount } from 'svelte';
	import { RefreshCw, ShieldAlert } from '@lucide/svelte';
	import { apiGet } from '$lib/api';
	import { errorSignature, isSignatureDismissed } from '$lib/banners';
	import AlertBanner from '$lib/components/AlertBanner.svelte';
	import GatewayKeysTab from '$lib/components/gateway/GatewayKeysTab.svelte';
	import GatewayRequestsTab from '$lib/components/gateway/GatewayRequestsTab.svelte';
	import GatewayUsageTab from '$lib/components/gateway/GatewayUsageTab.svelte';
	import {
		buildRequestsQueryParams,
		serializeRequestFilters,
		windowMsFor,
		type GatewayRequestFilters,
		type UsageWindowKey
	} from '$lib/components/gateway/gateway-helpers';
	import { fmtTs, fmtUptime } from '$lib/format';
	import { cluster } from '$lib/stores/cluster.svelte';
	import type {
		GatewayRequestLog,
		GatewayRequestsPage,
		GatewayStatus,
		GatewayUsageSummary,
		VirtualKeyRecord
	} from '$lib/types';

	type GatewayTab = 'usage' | 'keys' | 'requests';

	let activeTab = $state<GatewayTab>('usage');
	let status = $state<GatewayStatus | null>(null);
	let statusError = $state<string | null>(null);
	let initialLoading = $state(true);
	let refreshInFlight = $state(0);
	let refreshing = $derived(refreshInFlight > 0);
	let statusSeq = 0;

	// Degraded banner dismissal keyed on (state, last_error, restart_count)
	let dismissedDegradedSig = $state<string | null>(null);

	// Sub-tab data
	let usageWindow = $state<UsageWindowKey>('24h');
	let loadedUsageWindow = $state<UsageWindowKey | null>(null);
	let usage = $state<GatewayUsageSummary | null>(null);
	let usageError = $state<string | null>(null);
	let usageLoading = $state(false);
	let usageSeq = 0;

	let keys = $state<VirtualKeyRecord[]>([]);
	let keysLoading = $state(false);
	let keysSeq = 0;

	let requestFilters = $state<GatewayRequestFilters>({
		keyId: '',
		model: '',
		protocol: '',
		status: '',
		errorsOnly: false
	});
	let loadedRequestsQuery = $state<string | null>(null);
	let requests = $state<GatewayRequestLog[]>([]);
	let requestsError = $state<string | null>(null);
	let nextCursor = $state<string | null>(null);
	let requestsLoading = $state(false);
	let loadingMoreRequests = $state(false);
	let requestsSeq = 0;

	let currentRequestsQuery = $derived(serializeRequestFilters(requestFilters));

	let degradedSig = $derived(
		status?.state === 'degraded'
			? errorSignature(status.state, status.last_error ?? null, status.restart_count ?? 0)
			: ''
	);
	let showDegradedBanner = $derived(
		status?.state === 'degraded' && !isSignatureDismissed(dismissedDegradedSig, degradedSig)
	);

	function buildRequestsQuery(cursor: string | null): string {
		return buildRequestsQueryParams(requestFilters, cursor);
	}

	async function fetchStatus(): Promise<{ seq: number; status: GatewayStatus } | null> {
		const seq = ++statusSeq;
		const res = await apiGet<GatewayStatus>('/api/inference/status', {
			cache: 'no-store',
			fallbackError: 'Failed to load inference gateway status'
		});
		if (seq !== statusSeq) return null;
		if (!res.ok) {
			statusError = res.error;
			return null;
		}
		statusError = null;
		status = res.data;
		return { seq, status: res.data };
	}

	async function fetchKeys(silentOn503 = false) {
		const seq = ++keysSeq;
		keysLoading = true;
		try {
			const res = await apiGet<{ keys: VirtualKeyRecord[] }>('/api/inference/keys', {
				cache: 'no-store',
				fallbackError: 'Failed to load virtual keys'
			});
			if (seq !== keysSeq) return;
			if (!res.ok) {
				if (!(silentOn503 && res.status === 503)) {
					cluster.pushToast('err', res.error);
				}
				return;
			}
			keys = res.data.keys ?? [];
		} finally {
			if (seq === keysSeq) {
				keysLoading = false;
			}
		}
	}

	async function fetchUsage(win: UsageWindowKey = usageWindow, silentOn503 = false) {
		const seq = ++usageSeq;
		usageLoading = true;
		usageError = null;
		try {
			const toMs = Date.now();
			const fromMs = toMs - windowMsFor(win);
			const res = await apiGet<GatewayUsageSummary>(
				`/api/inference/usage?from_ms=${fromMs}&to_ms=${toMs}`,
				{
					cache: 'no-store',
					fallbackError: 'Failed to load usage metrics'
				}
			);
			if (seq !== usageSeq) return;
			if (!res.ok) {
				usageError = res.error;
				if (!(silentOn503 && res.status === 503)) {
					cluster.pushToast('err', res.error);
				}
				return;
			}
			usageError = null;
			usage = res.data;
			loadedUsageWindow = win;
		} finally {
			if (seq === usageSeq) {
				usageLoading = false;
			}
		}
	}

	async function fetchRequests(append = false, silentOn503 = false) {
		const queryKey = serializeRequestFilters(requestFilters);
		if (append) {
			if (
				!nextCursor ||
				loadingMoreRequests ||
				requestsLoading ||
				loadedRequestsQuery !== queryKey
			) {
				return;
			}
			loadingMoreRequests = true;
		} else {
			requestsLoading = true;
			loadingMoreRequests = false;
			requestsError = null;
		}
		const seq = ++requestsSeq;
		const cursor = append ? nextCursor : null;

		try {
			const qs = buildRequestsQuery(cursor);
			const res = await apiGet<GatewayRequestsPage>(`/api/inference/requests?${qs}`, {
				cache: 'no-store',
				fallbackError: 'Failed to load gateway request logs'
			});
			if (seq !== requestsSeq) return;
			if (!res.ok) {
				requestsError = res.error;
				if (!(silentOn503 && res.status === 503)) {
					cluster.pushToast('err', res.error);
				}
				return;
			}
			requestsError = null;
			if (append) {
				const seen = new Set(requests.map((r) => r.id));
				const fresh = (res.data.requests ?? []).filter((r) => !seen.has(r.id));
				requests = [...requests, ...fresh];
			} else {
				requests = res.data.requests ?? [];
			}
			nextCursor = res.data.next_cursor ?? null;
			loadedRequestsQuery = queryKey;
		} finally {
			if (seq === requestsSeq) {
				if (append) {
					loadingMoreRequests = false;
				} else {
					requestsLoading = false;
				}
			}
		}
	}

	async function refreshAll() {
		refreshInFlight += 1;
		try {
			const current = await fetchStatus();
			// Never fire sibling fetches in standby, degraded, or shutting_down states,
			// and abort if a newer status fetch superseded this one.
			if (!current || current.seq !== statusSeq || current.status.state !== 'running') {
				return;
			}
			await Promise.all([
				fetchKeys(true),
				fetchUsage(usageWindow, true),
				fetchRequests(false, true)
			]);
		} finally {
			initialLoading = false;
			refreshInFlight = Math.max(0, refreshInFlight - 1);
		}
	}

	async function handleWindowChange(next: UsageWindowKey) {
		usageWindow = next;
		if (status?.state === 'running') {
			await fetchUsage(next, false);
		}
	}

	async function handleFilterChange(next: GatewayRequestFilters) {
		requestFilters = next;
		if (status?.state === 'running') {
			await fetchRequests(false, false);
		}
	}

	async function handleKeysChanged() {
		const current = await fetchStatus();
		if (current && current.seq === statusSeq && current.status.state === 'running') {
			await Promise.all([fetchKeys(true), fetchUsage(usageWindow, true)]);
		}
	}

	onMount(() => {
		void refreshAll();
	});
</script>

<div class="mx-auto max-w-7xl space-y-4 sm:space-y-5">
	<!-- Canvas-first Page Header -->
	<div class="flex flex-wrap items-start justify-between gap-3">
		<div class="min-w-0 space-y-1">
			<h1 class="text-lg font-bold tracking-tight sm:text-xl" style="color: var(--c-text)">
				Inference Gateway
			</h1>

			{#if status}
				<div
					class="tabular flex flex-wrap items-center gap-x-2 gap-y-0.5 text-xs"
					style="color: var(--c-muted)"
				>
					<span
						class="inline-flex items-center gap-1.5 font-medium"
						style="color: {status.state === 'running'
							? 'var(--c-ok)'
							: status.state === 'degraded'
								? 'var(--c-crimson)'
								: 'var(--c-amber)'}"
					>
						<span
							class="h-1.5 w-1.5 rounded-full"
							style="background: {status.state === 'running'
								? 'var(--c-ok)'
								: status.state === 'degraded'
									? 'var(--c-crimson)'
									: 'var(--c-amber)'}"
						></span>
						{status.state === 'running'
							? 'Running'
							: status.state === 'degraded'
								? 'Degraded'
								: status.state === 'shutting_down'
									? 'Shutting down'
									: 'Standby'}
					</span>

					{#if status.listen_addr}
						<span aria-hidden="true">·</span>
						<span class="font-mono" style="color: var(--c-subtext)">{status.listen_addr}</span>
					{/if}

					{#if status.model_prefix}
						<span aria-hidden="true">·</span>
						<span>
							Prefix: <code class="font-mono" style="color: var(--c-subtext)">
								{status.model_prefix}
							</code>
						</span>
					{/if}

					<span aria-hidden="true">·</span>
					<span>
						{status.retention_days === 0
							? 'Log retention: unlimited'
							: `Log retention: ${status.retention_days}d`}
					</span>

					{#if typeof status.usage_retention_days === 'number'}
						<span aria-hidden="true">·</span>
						<span>
							{status.usage_retention_days === 0
								? 'Usage retention: unlimited'
								: `Usage retention: ${status.usage_retention_days}d`}
						</span>
					{/if}

					{#if status.state === 'running' && status.uptime_secs > 0}
						<span aria-hidden="true">·</span>
						<span>Uptime {fmtUptime(status.uptime_secs)}</span>
					{/if}
				</div>
			{:else}
				<p class="text-xs" style="color: var(--c-muted)">
					Virtual API keys, request logs, and KV prefix-reuse telemetry for port 3001
				</p>
			{/if}
		</div>

		<button
			type="button"
			class="inline-flex min-h-9 items-center gap-1.5 px-2.5 text-xs font-medium transition hover:underline disabled:opacity-45"
			style="color: var(--c-subtext)"
			disabled={refreshing}
			onclick={refreshAll}
		>
			<RefreshCw class="h-3.5 w-3.5 {refreshing ? 'animate-spin' : ''}" />
			Refresh
		</button>
	</div>

	{#if statusError}
		<AlertBanner
			tone="error"
			title="Could not reach gateway status endpoint"
			message={statusError}
			autoHideMs={0}
		>
			{#snippet actions()}
				<button
					type="button"
					class="text-xs font-semibold underline disabled:opacity-45"
					style="color: var(--c-text)"
					disabled={refreshing}
					onclick={refreshAll}
				>
					Retry
				</button>
			{/snippet}
		</AlertBanner>
	{/if}

	{#if showDegradedBanner && status}
		<AlertBanner
			tone="warn"
			title="Inference gateway is degraded"
			message={`${status.last_error ?? 'The local chaldea-gateway sidecar is currently unavailable or restarting.'}${
				status.restart_count ? ` (restarts: ${status.restart_count})` : ''
			}${status.next_retry_at ? ` · next retry ${fmtTs(status.next_retry_at)}` : ''}`}
			autoHideMs={0}
			ondismiss={() => {
				dismissedDegradedSig = degradedSig;
			}}
		>
			{#snippet actions()}
				<button
					type="button"
					class="text-xs font-semibold underline disabled:opacity-45"
					style="color: var(--c-text)"
					disabled={refreshing}
					onclick={refreshAll}
				>
					Check status
				</button>
			{/snippet}
		</AlertBanner>
	{/if}

	{#if status?.state === 'running' && (status.log_dropped_total > 0 || status.store_errors_total > 0)}
		<AlertBanner
			tone="warn"
			title="Gateway logging warnings"
			message={`Dropped logs: ${status.log_dropped_total} · Store errors: ${status.store_errors_total}. Inference traffic continues uninterrupted.`}
			autoHideMs={0}
		/>
	{/if}

	{#if initialLoading && !status}
		<div class="cockpit-card px-4 py-12 text-center text-xs" style="color: var(--c-muted)">
			Checking inference gateway status…
		</div>
	{:else if status?.state === 'standby'}
		<!-- Clean single-card Standby Setup view (zero sibling fetches) -->
		<section class="cockpit-card p-5 sm:p-6">
			<div class="max-w-2xl space-y-3">
				<div class="flex items-center gap-2">
					<ShieldAlert class="h-4 w-4 shrink-0" style="color: var(--c-amber)" />
					<h2 class="text-sm font-semibold" style="color: var(--c-text)">
						Inference Gateway is in Standby Mode
					</h2>
				</div>

				<p class="text-xs leading-relaxed" style="color: var(--c-subtext)">
					Aurora launches its built-in <code class="font-mono">chaldea-gateway</code> listener on
					port <code class="font-mono">3001</code> once an upstream Uplink OpenAI inference endpoint
					and dedicated inference key are configured. Keeping
					<code class="font-mono">UPLINK_INFERENCE_KEY</code> separate from your admin
					<code class="font-mono">UPLINK_API_KEY</code> isolates inference clients from cluster control
					routes.
				</p>

				<ol
					class="list-decimal space-y-2 pl-4 text-xs leading-relaxed"
					style="color: var(--c-subtext)"
				>
					<li>
						On your Orbit controller (<code class="font-mono">spark-0</code>), enable
						<code class="font-mono">[openai]</code> on port <code class="font-mono">7979</code> and
						generate a dedicated inference key:
						<code class="font-mono">chaldea openai keygen --write-env</code>.
					</li>
					<li>
						Add <code class="font-mono">UPLINK_INFERENCE_URL</code> (for example
						<code class="font-mono">https://192.0.2.10:7979</code>) and
						<code class="font-mono">UPLINK_INFERENCE_KEY</code> to Aurora's
						<code class="font-mono">.env</code> file.
					</li>
					<li>
						Restart Aurora (<code class="font-mono">docker compose up -d</code>) and refresh this
						page to mint per-client <code class="font-mono">sk-chaldea-vk_…</code> virtual keys.
					</li>
				</ol>
			</div>
		</section>
	{:else if status?.state === 'shutting_down'}
		<section class="cockpit-card p-5 sm:p-6">
			<div class="max-w-2xl space-y-2">
				<h2 class="text-sm font-semibold" style="color: var(--c-text)">Aurora Is Shutting Down</h2>
				<p class="text-xs leading-relaxed" style="color: var(--c-subtext)">
					The inference gateway is draining active streams and shutting down. Refresh this page once
					Aurora finishes restarting.
				</p>
			</div>
		</section>
	{:else if status?.state === 'degraded'}
		<section class="cockpit-card p-5 sm:p-6">
			<div class="max-w-2xl space-y-2">
				<h2 class="text-sm font-semibold" style="color: var(--c-text)">
					Waiting for Inference Gateway to Recover
				</h2>
				<p class="text-xs leading-relaxed" style="color: var(--c-subtext)">
					Aurora's supervisor is monitoring <code class="font-mono">chaldea-gateway</code>. Verify
					<code class="font-mono">UPLINK_INFERENCE_URL</code>,
					<code class="font-mono">UPLINK_INFERENCE_KEY</code>, and container logs if the gateway
					stays degraded.
				</p>
			</div>
		</section>
	{:else if status?.state === 'running'}
		<!-- Canvas-first underline tabs (flex-nowrap + overflow-x-auto for clean mobile scroll) -->
		<nav
			class="flex flex-nowrap gap-5 overflow-x-auto border-b text-xs"
			style="border-color: color-mix(in srgb, var(--c-border) 35%, transparent)"
			aria-label="Gateway sections"
		>
			{#each [{ id: 'usage', label: 'Overview & Usage' }, { id: 'keys', label: `Virtual Keys (${keys.length})` }, { id: 'requests', label: 'Requests' }] as tab (tab.id)}
				<button
					type="button"
					class="inline-flex min-h-9 shrink-0 items-center border-b-2 pb-2.5 whitespace-nowrap transition"
					style="
						border-color: {activeTab === tab.id ? 'var(--c-accent)' : 'transparent'};
						color: {activeTab === tab.id ? 'var(--c-accent)' : 'var(--c-muted)'};
						font-weight: {activeTab === tab.id ? 600 : 500};
					"
					aria-current={activeTab === tab.id ? 'page' : undefined}
					onclick={() => (activeTab = tab.id as GatewayTab)}
				>
					{tab.label}
				</button>
			{/each}
		</nav>

		{#if activeTab === 'usage'}
			<GatewayUsageTab
				{status}
				{usage}
				loading={usageLoading}
				windowKey={usageWindow}
				loadedWindowKey={loadedUsageWindow}
				error={usageError}
				onWindowChange={handleWindowChange}
				onRetry={() => fetchUsage(usageWindow, false)}
			/>
		{:else if activeTab === 'keys'}
			<GatewayKeysTab {keys} loading={keysLoading} onChanged={handleKeysChanged} />
		{:else}
			<GatewayRequestsTab
				{keys}
				{requests}
				{nextCursor}
				loading={requestsLoading}
				loadingMore={loadingMoreRequests}
				filters={requestFilters}
				loadedQuery={loadedRequestsQuery}
				currentQuery={currentRequestsQuery}
				error={requestsError}
				onFilterChange={handleFilterChange}
				onLoadOlder={() => fetchRequests(true, false)}
				onRetry={() => fetchRequests(false, false)}
			/>
		{/if}
	{/if}
</div>
