<script lang="ts">
	import { onDestroy, onMount, untrack } from 'svelte';
	import {
		ExternalLink,
		Layers,
		Play,
		Plus,
		RefreshCw,
		RotateCw,
		Search,
		Square,
		Terminal,
		Trash2,
		X
	} from '@lucide/svelte';
	import { apiDelete, apiPost, fetchJsonOrNull } from '$lib/api';
	import AlertBanner from '$lib/components/AlertBanner.svelte';
	import ModalShell from '$lib/components/ModalShell.svelte';
	import { cluster } from '$lib/stores/cluster.svelte';
	import type { CreateServiceRequest, ServiceStatus } from '$lib/types';

	let services = $state<ServiceStatus[]>([]);
	let loaded = $state(false);
	let loading = $state(true);
	let refreshInFlight = $state(0);
	let refreshing = $derived(refreshInFlight > 0);
	let refreshSeq = 0;
	let refreshTimer: ReturnType<typeof setTimeout> | null = null;
	let actionId = $state<string | null>(null);
	let nodeFilter = $state<string>('all');
	let stateFilter = $state<'all' | 'ready' | 'stopped'>('all');
	let kindFilter = $state<'all' | 'comfy' | 'http' | 'tcp'>('all');
	let serviceSearch = $state('');
	let serviceSort = $state<'state' | 'name' | 'kind'>('state');
	let fullGroup = $state<string>('');
	let addOpen = $state(false);
	let addError = $state<string | null>(null);
	let addBusy = $state(false);

	// New dynamic service form
	let formId = $state('');
	let formName = $state('');
	let formDriver = $state<'monitor' | 'docker' | 'systemd'>('monitor');
	let formKind = $state<'http' | 'comfy' | 'tcp'>('http');
	let formNode = $state('');
	let formUrl = $state('');
	let formHealthPath = $state('/health');
	let formContainer = $state('');
	let formUnit = $state('');
	let formWarnOverlap = $state(true);
	let formStopOnQuietHours = $state(true);

	let nodeNames = $derived(cluster.sortedNodes.map(([n]) => n));
	let liveServices = $derived(loaded ? services : (cluster.sample?.services ?? []));
	let effectiveNodeFilter = $derived(
		nodeFilter !== 'all' && nodeNames.length > 1 && nodeNames.includes(nodeFilter)
			? nodeFilter
			: 'all'
	);
	let comfyState = $derived(cluster.sample?.comfy ?? null);
	let opRunning = $derived(cluster.operation?.state === 'running');

	$effect(() => {
		if (nodeFilter !== 'all' && effectiveNodeFilter === 'all') {
			nodeFilter = 'all';
		}
	});

	$effect(() => {
		if (!fullGroup && cluster.groups.length > 0) {
			fullGroup = cluster.activeGroupName ?? cluster.groups[0].name;
		}
		if (!formNode && nodeNames.length > 0) {
			formNode = nodeNames[0];
		}
	});

	// Keep list synced with 1 Hz SSE service updates without replaying stale snapshots on refresh completion.
	$effect(() => {
		const fromSample = cluster.sample?.services;
		if (fromSample === undefined) return;
		untrack(() => {
			if (refreshTimer === null && !refreshing) {
				services = fromSample;
				loaded = true;
				loading = false;
			}
		});
	});

	let filteredServices = $derived.by(() => {
		const q = serviceSearch.trim().toLowerCase();
		return liveServices.filter((svc) => {
			if (stateFilter === 'ready' && svc.state !== 'ready') return false;
			if (stateFilter === 'stopped' && svc.state !== 'stopped') return false;
			if (kindFilter !== 'all' && svc.kind !== kindFilter) return false;
			if (!q) return true;
			return (
				svc.id.toLowerCase().includes(q) ||
				svc.name.toLowerCase().includes(q) ||
				(svc.url ?? '').toLowerCase().includes(q) ||
				(svc.node ?? '').toLowerCase().includes(q) ||
				svc.kind.toLowerCase().includes(q)
			);
		});
	});

	let groupedByNode = $derived.by(() => {
		const map = new Map<string, ServiceStatus[]>();
		for (const n of nodeNames) map.set(n, []);
		for (const svc of filteredServices) {
			const key = svc.node || 'controller';
			const arr = map.get(key) ?? [];
			arr.push(svc);
			map.set(key, arr);
		}
		const stateRank = (s: ServiceStatus['state']) =>
			s === 'ready' ? 0 : s === 'starting' || s === 'stopping' ? 1 : 2;
		return [...map.entries()]
			.filter(([k, list]) => {
				if (effectiveNodeFilter !== 'all' && k !== effectiveNodeFilter) return false;
				return list.length > 0;
			})
			.map(([k, list]) => {
				const sorted = [...list].sort((a, b) => {
					if (serviceSort === 'name') return a.name.localeCompare(b.name);
					if (serviceSort === 'kind') {
						return a.kind.localeCompare(b.kind) || a.name.localeCompare(b.name);
					}
					return stateRank(a.state) - stateRank(b.state) || a.name.localeCompare(b.name);
				});
				return [k, sorted] as [string, ServiceStatus[]];
			});
	});

	onMount(() => {
		void fetchServices(false);
	});

	onDestroy(() => {
		if (refreshTimer) {
			clearTimeout(refreshTimer);
			refreshTimer = null;
		}
	});

	async function fetchServices(forceRefresh: boolean) {
		const seq = ++refreshSeq;
		refreshInFlight++;
		try {
			const data = await fetchJsonOrNull<{ services?: ServiceStatus[] }>(
				`/api/services${forceRefresh ? '?refresh=1' : ''}`
			);
			if (seq === refreshSeq && data) {
				services = data.services ?? [];
				loaded = true;
			}
		} finally {
			loading = false;
			refreshInFlight = Math.max(0, refreshInFlight - 1);
		}
	}

	async function controlService(svc: ServiceStatus, action: 'start' | 'stop') {
		actionId = svc.id;
		try {
			const res = await apiPost(`/api/services/${encodeURIComponent(svc.id)}/${action}`, {}, {
				fallbackError: `Failed to ${action} ${svc.name}`
			});
			if (!res.ok) {
				cluster.pushToast('err', res.error);
				return;
			}
			cluster.pushToast('ok', `${action === 'start' ? 'Starting' : 'Stopping'} ${svc.name}…`);
			if (refreshTimer) clearTimeout(refreshTimer);
			refreshTimer = setTimeout(() => {
				refreshTimer = null;
				void fetchServices(true);
			}, 1200);
		} finally {
			actionId = null;
		}
	}

	async function deleteService(svc: ServiceStatus) {
		actionId = svc.id;
		try {
			const res = await apiDelete(`/api/services/${encodeURIComponent(svc.id)}`, {
				fallbackError: 'Delete failed'
			});
			if (!res.ok) {
				cluster.pushToast('err', res.error);
				return;
			}
			cluster.pushToast('ok', `Removed service ${svc.id}`);
			await fetchServices(true);
		} finally {
			actionId = null;
		}
	}

	async function runFullAction(act: 'start' | 'stop' | 'restart') {
		actionId = `full-${act}`;
		try {
			const payload =
				act === 'stop'
					? { drain: true, drain_timeout_seconds: 60 }
					: act === 'restart'
						? { group: fullGroup || undefined, drain: true, drain_timeout_seconds: 60 }
						: { group: fullGroup || undefined };
			const res = await apiPost(`/api/full/${act}`, payload, {
				fallbackError: `Full ${act} failed`
			});
			if (!res.ok) {
				cluster.pushToast('err', res.error);
				return;
			}
			cluster.pushToast('ok', `Full stack ${act} started…`);
			cluster.openOperationLogs();
		} finally {
			actionId = null;
		}
	}

	async function submitNewService(e: SubmitEvent) {
		e.preventDefault();
		addError = null;
		addBusy = true;
		try {
			const payload: CreateServiceRequest = {
				id: formId.trim(),
				name: formName.trim() || formId.trim(),
				kind: formKind,
				driver: formDriver,
				node: formNode || undefined,
				url: formUrl.trim(),
				health_path: formKind === 'tcp' ? undefined : formHealthPath.trim() || undefined,
				warn_on_flare_overlap: formWarnOverlap,
				stop_on_quiet_hours: formStopOnQuietHours
			};
			if (formDriver === 'docker' && formContainer.trim()) {
				payload.container = formContainer.trim();
			}
			if (formDriver === 'systemd' && formUnit.trim()) {
				payload.unit = formUnit.trim();
			}

			const res = await apiPost('/api/services', payload, { fallbackError: 'Create failed' });
			if (!res.ok) {
				addError = res.error;
				return;
			}
			cluster.pushToast('ok', `Registered service ${payload.id}`);
			addOpen = false;
			formId = '';
			formName = '';
			formKind = 'http';
			formUrl = '';
			formHealthPath = '/health';
			formContainer = '';
			formUnit = '';
			formWarnOverlap = true;
			formStopOnQuietHours = true;
			await fetchServices(true);
		} finally {
			addBusy = false;
		}
	}
</script>

<div class="mx-auto max-w-7xl space-y-4 sm:space-y-5">
	<!-- Header -->
	<div class="flex flex-wrap items-center justify-between gap-2">
		<div>
			<h1 class="text-lg font-bold tracking-tight sm:text-xl" style="color: var(--c-text)">
				Services &amp; ComfyUI
			</h1>
			<p class="text-xs" style="color: var(--c-muted)">
				Multi-node ComfyUI, auxiliary GPU services, and full-stack orchestration
			</p>
		</div>

		<div class="flex flex-wrap items-center gap-2">
			<button
				type="button"
				class="inline-flex min-h-9 items-center gap-1.5 rounded-lg px-3.5 text-xs font-semibold transition hover:brightness-110"
				style="background: var(--c-accent); color: var(--c-bg)"
				onclick={() => {
					addError = null;
					addOpen = true;
				}}
			>
				<Plus class="h-3.5 w-3.5" />
				Add Service
			</button>

			<button
				type="button"
				class="inline-flex min-h-9 items-center gap-1.5 px-2.5 text-xs font-medium transition hover:underline disabled:opacity-45"
				style="color: var(--c-subtext)"
				disabled={refreshing}
				onclick={() => fetchServices(true)}
			>
				<RefreshCw class="h-3.5 w-3.5 {refreshing ? 'animate-spin' : ''}" />
				Refresh
			</button>
		</div>
	</div>

	<!-- Full Stack Card (Flare + ComfyUI Combined Controls) -->
	<section class="cockpit-card p-4">
		<div class="flex flex-col justify-between gap-3 lg:flex-row lg:items-center">
			<div class="space-y-1">
				<div class="flex flex-wrap items-center gap-2">
					<span
						class="inline-flex items-center gap-1.5 text-xs font-bold tracking-wider uppercase"
						style="color: var(--c-accent)"
					>
						<Layers class="h-3.5 w-3.5" />
						Full Stack (Flare + ComfyUI)
					</span>
					{#if comfyState}
						<span
							class="inline-flex items-center gap-1.5 font-mono text-[11px]"
							style="color: {comfyState.state === 'ready' ? 'var(--c-ok)' : 'var(--c-muted)'}"
						>
							<span
								class="h-1.5 w-1.5 rounded-full"
								style="background: {comfyState.state === 'ready'
									? 'var(--c-ok)'
									: 'var(--c-border)'}"
							></span>
							ComfyUI: {comfyState.state}{comfyState.busy ? ` (${comfyState.running} active)` : ''}
						</span>
					{/if}
				</div>
				<p class="text-xs" style="color: var(--c-muted)">
					Starts Flare first so KV pools size cleanly before ComfyUI; stops ComfyUI first on teardown.
				</p>
			</div>

			<div class="flex flex-wrap items-center gap-2">
				{#if cluster.groups.length > 0}
					<select
						class="min-h-9 rounded-md border px-2.5 text-xs font-medium outline-none"
						style="background: var(--c-bg); border-color: var(--c-border); color: var(--c-text)"
						bind:value={fullGroup}
						aria-label="Full stack target group"
					>
						{#each cluster.groups as g (g.name)}
							<option value={g.name}>{g.name} ({g.state})</option>
						{/each}
					</select>
				{/if}

				<button
					type="button"
					class="inline-flex min-h-9 items-center gap-1.5 px-2.5 text-xs font-semibold transition hover:underline disabled:opacity-45"
					style="color: var(--c-accent)"
					disabled={opRunning || actionId !== null}
					onclick={() => runFullAction('start')}
				>
					<Play class="h-3.5 w-3.5" />
					Full Start
				</button>

				<button
					type="button"
					class="inline-flex min-h-9 items-center gap-1.5 px-2.5 text-xs font-medium transition hover:underline disabled:opacity-45"
					style="color: var(--c-cyan)"
					disabled={opRunning || actionId !== null}
					onclick={() => runFullAction('restart')}
				>
					<RotateCw class="h-3.5 w-3.5" />
					Restart
				</button>

				<button
					type="button"
					class="inline-flex min-h-9 items-center gap-1.5 px-2.5 text-xs font-semibold transition hover:underline disabled:opacity-45"
					style="color: var(--c-crimson)"
					disabled={opRunning || actionId !== null}
					onclick={() => runFullAction('stop')}
				>
					<Square class="h-3.5 w-3.5" />
					Full Stop
				</button>
			</div>
		</div>
	</section>

	<!-- Canvas-first Filter, Search & Sort Toolbar -->
	<div
		class="flex flex-wrap items-center justify-between gap-3 border-b pb-2.5 text-xs"
		style="border-color: color-mix(in srgb, var(--c-border) 40%, transparent)"
	>
		<div class="flex flex-wrap items-center gap-x-4 gap-y-2">
			{#if nodeNames.length > 1}
				<div class="flex flex-wrap items-center gap-x-2.5 gap-y-1">
					<button
						type="button"
						aria-pressed={effectiveNodeFilter === 'all'}
						class="inline-flex min-h-8 items-center border-b-2 pb-1 font-medium transition"
						style="
							border-color: {effectiveNodeFilter === 'all' ? 'var(--c-accent)' : 'transparent'};
							color: {effectiveNodeFilter === 'all' ? 'var(--c-accent)' : 'var(--c-muted)'};
						"
						onclick={() => (nodeFilter = 'all')}
					>
						All Nodes&nbsp;<span class="tabular">({liveServices.length})</span>
					</button>
					{#each nodeNames as n (n)}
						{@const count = liveServices.filter((s) => (s.node || 'controller') === n).length}
						<button
							type="button"
							aria-pressed={effectiveNodeFilter === n}
							class="inline-flex min-h-8 items-center border-b-2 pb-1 font-mono font-medium transition"
							style="
								border-color: {effectiveNodeFilter === n ? 'var(--c-accent)' : 'transparent'};
								color: {effectiveNodeFilter === n ? 'var(--c-accent)' : 'var(--c-muted)'};
							"
							onclick={() => (nodeFilter = n)}
						>
							{n}&nbsp;<span class="tabular">({count})</span>
						</button>
					{/each}
				</div>
				<span
					class="hidden h-3.5 w-px sm:inline-block"
					style="background: color-mix(in srgb, var(--c-border) 50%, transparent)"
					aria-hidden="true"
				></span>
			{/if}

			<div class="flex flex-wrap items-center gap-x-3 gap-y-1">
				<div class="flex flex-wrap items-center gap-2.5">
					{#each [
						{ id: 'all', label: 'All States' },
						{ id: 'ready', label: 'Ready' },
						{ id: 'stopped', label: 'Stopped' }
					] as st (st.id)}
						<button
							type="button"
							aria-pressed={stateFilter === st.id}
							class="inline-flex min-h-8 items-center pb-1 transition"
							style="
								color: {stateFilter === st.id ? 'var(--c-text)' : 'var(--c-muted)'};
								font-weight: {stateFilter === st.id ? 600 : 400};
							"
							onclick={() => (stateFilter = st.id as typeof stateFilter)}
						>
							{st.label}
						</button>
					{/each}
				</div>

				<span
					class="inline-block h-3.5 w-px"
					style="background: color-mix(in srgb, var(--c-border) 50%, transparent)"
					aria-hidden="true"
				></span>

				<div class="flex flex-wrap items-center gap-2.5 font-mono">
					{#each [
						{ id: 'all', label: 'All Kinds' },
						{ id: 'comfy', label: 'Comfy' },
						{ id: 'http', label: 'HTTP' },
						{ id: 'tcp', label: 'TCP' }
					] as kd (kd.id)}
						<button
							type="button"
							aria-pressed={kindFilter === kd.id}
							class="inline-flex min-h-8 items-center pb-1 transition"
							style="
								color: {kindFilter === kd.id ? 'var(--c-text)' : 'var(--c-muted)'};
								font-weight: {kindFilter === kd.id ? 600 : 400};
							"
							onclick={() => (kindFilter = kd.id as typeof kindFilter)}
						>
							{kd.label}
						</button>
					{/each}
				</div>
			</div>
		</div>

		<div class="flex w-full flex-wrap items-center gap-2 sm:w-auto">
			<div class="relative flex-1 sm:w-52 sm:flex-none">
				<Search
					class="pointer-events-none absolute top-1/2 left-2.5 h-3.5 w-3.5 -translate-y-1/2"
					style="color: var(--c-muted)"
				/>
				<input
					bind:value={serviceSearch}
					placeholder="Search services…"
					class="min-h-8 w-full rounded-md border pr-2.5 pl-8 text-xs outline-none"
					style="background: var(--c-surface); border-color: var(--c-border); color: var(--c-text)"
				/>
			</div>
			<select
				bind:value={serviceSort}
				aria-label="Sort services"
				class="min-h-8 rounded-md border px-2 text-xs outline-none"
				style="background: var(--c-surface); border-color: var(--c-border); color: var(--c-text)"
			>
				<option value="state">Sort: State</option>
				<option value="name">Sort: Name (A–Z)</option>
				<option value="kind">Sort: Kind</option>
			</select>
		</div>
	</div>

	<!-- Per-Node Services Grid -->
	{#if loading && liveServices.length === 0}
		<div class="cockpit-card p-8 text-center text-sm" style="color: var(--c-muted)">
			Loading services…
		</div>
	{:else if liveServices.length === 0}
		<div class="cockpit-card p-8 text-center text-sm" style="color: var(--c-muted)">
			No services registered yet. Click <strong>Add Service</strong> to monitor or manage one.
		</div>
	{:else if groupedByNode.length === 0}
		<div class="cockpit-card p-8 text-center text-sm" style="color: var(--c-muted)">
			No services match the current filter.
		</div>
	{:else}
		<div class="grid min-w-0 grid-cols-1 gap-4 xl:grid-cols-2">
			{#each groupedByNode as [nodeName, list] (nodeName)}
				<section class="cockpit-card flex min-w-0 flex-col overflow-hidden">
					<div
						class="flex items-center justify-between border-b px-4 py-2.5"
						style="border-color: color-mix(in srgb, var(--c-border) 35%, transparent)"
					>
						<h2 class="font-mono text-sm font-bold" style="color: var(--c-text)">{nodeName}</h2>
						<span class="tabular font-mono text-xs" style="color: var(--c-muted)">
							{list.filter((s) => s.state === 'ready').length}/{list.length} ready
						</span>
					</div>

					<div
						class="divide-y"
						style="border-color: color-mix(in srgb, var(--c-border) 30%, transparent)"
					>
						{#each list as svc (svc.id)}
							{@const ready = svc.state === 'ready'}
							{@const isMonitor = svc.driver === 'monitor'}
							{@const metaParts = [
								svc.driver,
								svc.kind === 'tcp' ? 'tcp' : null,
								svc.source === 'dynamic' ? 'dynamic' : null,
								svc.stop_on_quiet_hours === false ? 'quiet-exempt' : null
							].filter(Boolean)}
							<div
								class="flex flex-col justify-between gap-2 px-4 py-3 sm:flex-row sm:items-start"
								style="border-color: color-mix(in srgb, var(--c-border) 30%, transparent)"
							>
								<div class="min-w-0 flex-1 space-y-1">
									<div class="flex flex-wrap items-center gap-x-2 gap-y-0.5">
										<span
											class="h-2 w-2 shrink-0 rounded-full"
											style="background: {ready ? 'var(--c-ok)' : 'var(--c-border)'}"
											title={svc.state}
										></span>
										<span class="text-sm font-semibold" style="color: var(--c-text)">
											{svc.name}
										</span>
										<span class="font-mono text-[11px]" style="color: var(--c-muted)">
											{metaParts.join(' · ')}
										</span>
										{#if ready && svc.latency_ms != null}
											<span class="tabular font-mono text-[11px]" style="color: var(--c-ok)">
												· {svc.latency_ms}ms{svc.http_status ? ` (${svc.http_status})` : ''}
											</span>
										{/if}
									</div>

									{#if svc.url}
										{#if /^https?:\/\//i.test(svc.url)}
											<a
												href={svc.url}
												target="_blank"
												rel="noreferrer"
												class="inline-flex max-w-full items-center gap-1 truncate font-mono text-[11px] hover:underline"
												style="color: var(--c-subtext)"
											>
												<span class="truncate">{svc.url}</span>
												<ExternalLink class="h-3 w-3 shrink-0 opacity-70" />
											</a>
										{:else}
											<span
												class="inline-flex max-w-full items-center truncate font-mono text-[11px]"
												style="color: var(--c-subtext)"
											>
												{svc.url}
											</span>
										{/if}
									{/if}

									{#if svc.busy || (svc.running ?? 0) > 0 || (svc.pending ?? 0) > 0}
										<div class="tabular font-mono text-[11px]" style="color: var(--c-amber)">
											Queue: {svc.running ?? 0} running · {svc.pending ?? 0} pending
										</div>
									{/if}

									{#if svc.models && svc.models.length > 0}
										<div class="truncate font-mono text-[11px]" style="color: var(--c-muted)">
											Models: <span style="color: var(--c-subtext)">{svc.models.join(' · ')}</span>
										</div>
									{/if}

									{#if svc.last_error}
										<div class="text-[11px]" style="color: var(--c-crimson)">{svc.last_error}</div>
									{/if}
								</div>

								<div class="flex flex-wrap items-center gap-3 pt-0.5 text-xs sm:shrink-0 sm:pt-0">
									{#if !isMonitor}
										{#if ready}
											<button
												type="button"
												class="inline-flex min-h-8 items-center gap-1 font-semibold transition hover:underline disabled:opacity-45"
												style="color: var(--c-crimson)"
												disabled={opRunning || actionId === svc.id}
												onclick={() => controlService(svc, 'stop')}
											>
												<Square class="h-3 w-3" />
												Stop
											</button>
										{:else}
											<button
												type="button"
												class="inline-flex min-h-8 items-center gap-1 font-semibold transition hover:underline disabled:opacity-45"
												style="color: var(--c-accent)"
												disabled={opRunning || actionId === svc.id}
												onclick={() => controlService(svc, 'start')}
											>
												<Play class="h-3 w-3" />
												Start
											</button>
										{/if}
									{/if}

									<button
										type="button"
										class="inline-flex min-h-8 items-center gap-1 font-medium transition hover:underline"
										style="color: var(--c-subtext)"
										onclick={() => cluster.openServiceLogs(svc.id)}
									>
										<Terminal class="h-3 w-3" />
										Logs
									</button>

									{#if svc.source === 'dynamic'}
										<button
											type="button"
											class="inline-flex min-h-8 items-center p-1 transition hover:opacity-80 disabled:opacity-45"
											style="color: var(--c-crimson)"
											disabled={actionId === svc.id}
											onclick={() => deleteService(svc)}
											title="Remove dynamic service"
											aria-label="Remove {svc.name}"
										>
											<Trash2 class="h-3.5 w-3.5" />
										</button>
									{/if}
								</div>
							</div>
						{/each}
					</div>
				</section>
			{/each}
		</div>
	{/if}
</div>

<!-- Add Dynamic Service Modal -->
<ModalShell
	open={addOpen}
	busy={addBusy}
	onclose={() => (addOpen = false)}
	ariaLabel="Register Service"
	panelClass="flex max-h-[90dvh] flex-col overflow-hidden sm:max-w-lg"
>
	<div
		class="flex items-center justify-between border-b px-4 py-3"
		style="border-color: color-mix(in srgb, var(--c-border) 45%, transparent)"
	>
		<h2 class="text-sm font-semibold tracking-wide uppercase">Register Auxiliary Service</h2>
		<button
			type="button"
			class="p-1.5 transition hover:opacity-75"
			onclick={() => (addOpen = false)}
			aria-label="Close"
		>
			<X class="h-4 w-4" />
		</button>
	</div>

	<form class="space-y-3 overflow-y-auto p-4 text-xs" onsubmit={submitNewService}>
		<div class="grid grid-cols-1 gap-3 sm:grid-cols-2">
			<div>
				<label class="mb-1 block font-medium" style="color: var(--c-subtext)" for="svc-id">
					Service ID *
				</label>
				<input
					id="svc-id"
					required
					bind:value={formId}
					placeholder="nemotron-embed"
					class="min-h-9 w-full rounded-md border px-3 text-sm outline-none"
					style="background: var(--c-bg); border-color: var(--c-border); color: var(--c-text)"
				/>
			</div>
			<div>
				<label class="mb-1 block font-medium" style="color: var(--c-subtext)" for="svc-name">
					Display Name
				</label>
				<input
					id="svc-name"
					bind:value={formName}
					placeholder="Nemotron Embed"
					class="min-h-9 w-full rounded-md border px-3 text-sm outline-none"
					style="background: var(--c-bg); border-color: var(--c-border); color: var(--c-text)"
				/>
			</div>
		</div>

		<div class="grid grid-cols-1 gap-3 sm:grid-cols-3">
			<div>
				<label class="mb-1 block font-medium" style="color: var(--c-subtext)" for="svc-driver">
					Driver
				</label>
				<select
					id="svc-driver"
					bind:value={formDriver}
					class="min-h-9 w-full rounded-md border px-2.5 text-sm outline-none"
					style="background: var(--c-bg); border-color: var(--c-border); color: var(--c-text)"
				>
					<option value="monitor">monitor (read-only)</option>
					<option value="docker">docker</option>
					<option value="systemd">systemd (user)</option>
				</select>
			</div>
			<div>
				<label class="mb-1 block font-medium" style="color: var(--c-subtext)" for="svc-kind">
					Kind
				</label>
				<select
					id="svc-kind"
					bind:value={formKind}
					class="min-h-9 w-full rounded-md border px-2.5 text-sm outline-none"
					style="background: var(--c-bg); border-color: var(--c-border); color: var(--c-text)"
				>
					<option value="http">HTTP / OpenAI</option>
					<option value="comfy">ComfyUI</option>
					<option value="tcp">TCP port</option>
				</select>
			</div>
			<div>
				<label class="mb-1 block font-medium" style="color: var(--c-subtext)" for="svc-node">
					Node
				</label>
				<select
					id="svc-node"
					bind:value={formNode}
					class="min-h-9 w-full rounded-md border px-2.5 text-sm outline-none"
					style="background: var(--c-bg); border-color: var(--c-border); color: var(--c-text)"
				>
					{#each nodeNames as n (n)}
						<option value={n}>{n}</option>
					{/each}
				</select>
			</div>
		</div>

		<div>
			<label class="mb-1 block font-medium" style="color: var(--c-subtext)" for="svc-url">
				{formKind === 'tcp'
					? 'TCP Endpoint (tcp://host:port) *'
					: 'Endpoint URL (http:// or https://) *'}
			</label>
			<input
				id="svc-url"
				required
				bind:value={formUrl}
				placeholder={formKind === 'tcp'
					? 'tcp://127.0.0.1:6768'
					: 'http://192.0.2.10:8010 or https://127.0.0.1:7575'}
				class="min-h-9 w-full rounded-md border px-3 font-mono text-sm outline-none"
				style="background: var(--c-bg); border-color: var(--c-border); color: var(--c-text)"
			/>
		</div>

		{#if formKind !== 'tcp' || formDriver === 'docker' || formDriver === 'systemd'}
			<div class="grid grid-cols-1 gap-3 sm:grid-cols-2">
				{#if formKind !== 'tcp'}
					<div>
						<label class="mb-1 block font-medium" style="color: var(--c-subtext)" for="svc-hp">
							Health Path
						</label>
						<input
							id="svc-hp"
							bind:value={formHealthPath}
							placeholder="/health"
							class="min-h-9 w-full rounded-md border px-3 font-mono text-sm outline-none"
							style="background: var(--c-bg); border-color: var(--c-border); color: var(--c-text)"
						/>
					</div>
				{/if}

				{#if formDriver === 'docker'}
					<div>
						<label class="mb-1 block font-medium" style="color: var(--c-subtext)" for="svc-ctr">
							Container Name
						</label>
						<input
							id="svc-ctr"
							required
							bind:value={formContainer}
							placeholder="my-container"
							class="min-h-9 w-full rounded-md border px-3 font-mono text-sm outline-none"
							style="background: var(--c-bg); border-color: var(--c-border); color: var(--c-text)"
						/>
					</div>
				{:else if formDriver === 'systemd'}
					<div>
						<label class="mb-1 block font-medium" style="color: var(--c-subtext)" for="svc-unit">
							User Unit
						</label>
						<input
							id="svc-unit"
							required
							bind:value={formUnit}
							placeholder="my-service.service"
							class="min-h-9 w-full rounded-md border px-3 font-mono text-sm outline-none"
							style="background: var(--c-bg); border-color: var(--c-border); color: var(--c-text)"
						/>
					</div>
				{/if}
			</div>
		{/if}

		<div
			class="space-y-2 border-t pt-3"
			style="border-color: color-mix(in srgb, var(--c-border) 35%, transparent)"
		>
			<label
				class="flex cursor-pointer items-center gap-2 select-none"
				style="color: var(--c-subtext)"
			>
				<input type="checkbox" bind:checked={formWarnOverlap} class="accent-[var(--c-accent)]" />
				<span>Warn when Flare launches on the same node (shared GPU memory)</span>
			</label>

			<label
				class="flex cursor-pointer items-center gap-2 select-none"
				style="color: var(--c-subtext)"
			>
				<input
					type="checkbox"
					bind:checked={formStopOnQuietHours}
					class="accent-[var(--c-accent)]"
				/>
				<span>Stop during Quiet Hours</span>
			</label>
		</div>

		{#if addError}
			<AlertBanner tone="error" message={addError} ondismiss={() => (addError = null)} />
		{/if}

		<div
			class="pb-safe flex justify-end gap-3 border-t pt-3"
			style="border-color: color-mix(in srgb, var(--c-border) 35%, transparent)"
		>
			<button
				type="button"
				class="min-h-9 px-3 text-xs font-medium transition hover:underline"
				style="color: var(--c-subtext)"
				onclick={() => (addOpen = false)}
			>
				Cancel
			</button>
			<button
				type="submit"
				disabled={addBusy}
				class="min-h-9 rounded-lg px-4 text-xs font-semibold transition hover:brightness-110 disabled:opacity-50"
				style="background: var(--c-accent); color: var(--c-bg)"
			>
				{addBusy ? 'Registering…' : 'Register Service'}
			</button>
		</div>
	</form>
</ModalShell>
