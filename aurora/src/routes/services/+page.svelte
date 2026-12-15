<script lang="ts">
	import { onDestroy, onMount, untrack } from 'svelte';
	import {
		Boxes,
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
	import ModalShell from '$lib/components/ModalShell.svelte';
	import StatusBadge from '$lib/components/StatusBadge.svelte';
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
	let comfyState = $derived(cluster.sample?.comfy ?? null);
	let opRunning = $derived(cluster.operation?.state === 'running');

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
				if (nodeFilter !== 'all' && k !== nodeFilter) return false;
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
				class="inline-flex min-h-9 items-center gap-1.5 rounded-xl px-3.5 text-xs font-semibold transition hover:brightness-110"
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
				class="inline-flex min-h-9 items-center gap-1.5 rounded-xl border px-3 text-xs font-medium transition hover:bg-white/5"
				style="border-color: var(--c-border); color: var(--c-subtext)"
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
					<span class="inline-flex items-center gap-1.5 text-xs font-bold tracking-wider uppercase" style="color: var(--c-accent)">
						<Layers class="h-3.5 w-3.5" />
						Full Stack (Flare + ComfyUI)
					</span>
					{#if comfyState}
						<StatusBadge tone={comfyState.state === 'ready' ? 'ok' : 'muted'}>
							ComfyUI: {comfyState.state}{comfyState.busy ? ` (${comfyState.running} active)` : ''}
						</StatusBadge>
					{/if}
				</div>
				<p class="text-xs" style="color: var(--c-muted)">
					Starts Flare first so KV pools size cleanly before ComfyUI; stops ComfyUI first on teardown.
				</p>
			</div>

			<div class="flex flex-wrap items-center gap-2">
				{#if cluster.groups.length > 0}
					<select
						class="min-h-10 rounded-xl border px-3 text-xs font-medium outline-none sm:min-h-9"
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
					class="inline-flex min-h-10 flex-1 items-center justify-center gap-1.5 rounded-xl px-3.5 text-xs font-semibold transition hover:brightness-110 disabled:opacity-45 sm:min-h-9 sm:flex-none"
					style="background: var(--c-accent); color: var(--c-bg)"
					disabled={opRunning || actionId !== null}
					onclick={() => runFullAction('start')}
				>
					<Play class="h-3.5 w-3.5" />
					Full Start
				</button>

				<button
					type="button"
					class="inline-flex min-h-10 flex-1 items-center justify-center gap-1.5 rounded-xl border px-3.5 text-xs font-medium transition hover:bg-white/5 disabled:opacity-45 sm:min-h-9 sm:flex-none"
					style="border-color: var(--c-border); color: var(--c-text)"
					disabled={opRunning || actionId !== null}
					onclick={() => runFullAction('restart')}
				>
					<RotateCw class="h-3.5 w-3.5" style="color: var(--c-cyan)" />
					Restart
				</button>

				<button
					type="button"
					class="inline-flex min-h-10 flex-1 items-center justify-center gap-1.5 rounded-xl border px-3.5 text-xs font-semibold transition hover:bg-white/5 disabled:opacity-45 sm:min-h-9 sm:flex-none"
					style="border-color: var(--c-crimson); color: var(--c-crimson)"
					disabled={opRunning || actionId !== null}
					onclick={() => runFullAction('stop')}
				>
					<Square class="h-3.5 w-3.5" />
					Full Stop
				</button>
			</div>
		</div>
	</section>

	<!-- Filter, Search & Sort Bar -->
	<div class="flex flex-wrap items-center justify-between gap-2 text-xs">
		<div class="flex flex-wrap items-center gap-1.5">
			{#if nodeNames.length > 1}
				<button
					type="button"
					class="rounded-full px-3 py-1 font-medium transition"
					style="
						background: {nodeFilter === 'all' ? 'var(--c-surface-alt)' : 'var(--c-surface)'};
						color: {nodeFilter === 'all' ? 'var(--c-accent)' : 'var(--c-muted)'};
						border: 1px solid {nodeFilter === 'all' ? 'var(--c-accent)' : 'color-mix(in srgb, var(--c-border) 40%, transparent)'};
					"
					onclick={() => (nodeFilter = 'all')}
				>
					All Nodes ({liveServices.length})
				</button>
				{#each nodeNames as n (n)}
					{@const count = liveServices.filter((s) => (s.node || 'controller') === n).length}
					<button
						type="button"
						class="rounded-full px-3 py-1 font-mono font-medium transition"
						style="
							background: {nodeFilter === n ? 'var(--c-surface-alt)' : 'var(--c-surface)'};
							color: {nodeFilter === n ? 'var(--c-accent)' : 'var(--c-muted)'};
							border: 1px solid {nodeFilter === n ? 'var(--c-accent)' : 'color-mix(in srgb, var(--c-border) 40%, transparent)'};
						"
						onclick={() => (nodeFilter = n)}
					>
						{n} ({count})
					</button>
				{/each}
			{/if}
			{#each [
				{ id: 'all', label: 'All States' },
				{ id: 'ready', label: 'Ready' },
				{ id: 'stopped', label: 'Stopped' }
			] as st (st.id)}
				<button
					type="button"
					class="rounded-full px-2.5 py-1 font-medium transition"
					style="
						background: {stateFilter === st.id ? 'var(--c-surface-alt)' : 'var(--c-surface)'};
						color: {stateFilter === st.id ? 'var(--c-cyan)' : 'var(--c-muted)'};
						border: 1px solid {stateFilter === st.id ? 'var(--c-cyan)' : 'color-mix(in srgb, var(--c-border) 40%, transparent)'};
					"
					onclick={() => (stateFilter = st.id as typeof stateFilter)}
				>
					{st.label}
				</button>
			{/each}
			{#each [
				{ id: 'all', label: 'All Kinds' },
				{ id: 'comfy', label: 'Comfy' },
				{ id: 'http', label: 'HTTP' },
				{ id: 'tcp', label: 'TCP' }
			] as kd (kd.id)}
				<button
					type="button"
					class="rounded-full px-2.5 py-1 font-mono font-medium transition"
					style="
						background: {kindFilter === kd.id ? 'var(--c-surface-alt)' : 'var(--c-surface)'};
						color: {kindFilter === kd.id ? 'var(--c-violet)' : 'var(--c-muted)'};
						border: 1px solid {kindFilter === kd.id ? 'var(--c-violet)' : 'color-mix(in srgb, var(--c-border) 40%, transparent)'};
					"
					onclick={() => (kindFilter = kd.id as typeof kindFilter)}
				>
					{kd.label}
				</button>
			{/each}
		</div>

		<div class="flex w-full flex-wrap items-center gap-2 sm:w-auto">
			<div class="relative flex-1 sm:w-52 sm:flex-none">
				<Search class="pointer-events-none absolute top-1/2 left-3 h-3.5 w-3.5 -translate-y-1/2" style="color: var(--c-muted)" />
				<input
					bind:value={serviceSearch}
					placeholder="Search services…"
					class="min-h-8 w-full rounded-xl border pr-3 pl-8 text-xs outline-none"
					style="background: var(--c-surface); border-color: var(--c-border); color: var(--c-text)"
				/>
			</div>
			<select
				bind:value={serviceSort}
				aria-label="Sort services"
				class="min-h-8 rounded-xl border px-2.5 text-xs outline-none"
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
				<section class="cockpit-card flex min-w-0 flex-col gap-3 overflow-hidden p-3.5 sm:p-4">
					<div class="flex items-center justify-between border-b pb-2" style="border-color: color-mix(in srgb, var(--c-border) 35%, transparent)">
						<div class="flex items-center gap-2">
							<Boxes class="h-4 w-4" style="color: var(--c-accent)" />
							<h2 class="font-mono text-sm font-bold" style="color: var(--c-text)">{nodeName}</h2>
						</div>
						<span class="text-xs" style="color: var(--c-muted)">
							{list.filter((s) => s.state === 'ready').length}/{list.length} ready
						</span>
					</div>

					<div class="space-y-2.5">
						{#each list as svc (svc.id)}
							{@const ready = svc.state === 'ready'}
							{@const isMonitor = svc.driver === 'monitor'}
							<div
								class="rounded-xl border p-3"
								style="
									background: var(--c-bg);
									border-color: {ready
									? 'color-mix(in srgb, var(--c-ok) 45%, transparent)'
									: 'color-mix(in srgb, var(--c-border) 35%, transparent)'};
								"
							>
								<div class="flex flex-col justify-between gap-2.5 sm:flex-row sm:items-start">
									<div class="min-w-0 space-y-1">
										<div class="flex flex-wrap items-center gap-2">
											<span
												class="h-2 w-2 shrink-0 rounded-full"
												style="background: {ready ? 'var(--c-ok)' : 'var(--c-border)'}"
											></span>
											<span class="text-sm font-semibold" style="color: var(--c-text)">{svc.name}</span>
											<span class="cockpit-pill px-2 py-0.5 font-mono text-[10px] uppercase" style="color: var(--c-subtext)">
												{svc.driver}
											</span>
											{#if svc.kind === 'tcp'}
												<span class="cockpit-pill px-2 py-0.5 font-mono text-[10px] uppercase" style="color: var(--c-subtext)">
													tcp
												</span>
											{/if}
											{#if svc.source === 'dynamic'}
												<span
													class="rounded-full px-2 py-0.5 text-[10px] font-medium"
													style="background: color-mix(in srgb, var(--c-cyan) 18%, transparent); color: var(--c-cyan)"
												>
													dynamic
												</span>
											{/if}
											{#if svc.stop_on_quiet_hours === false}
												<span
													class="cockpit-pill px-2 py-0.5 font-mono text-[10px]"
													style="color: var(--c-muted)"
													title="Exempt from Quiet Hours automatic service unload"
												>
													quiet-exempt
												</span>
											{/if}
											{#if ready && svc.latency_ms != null}
												<span class="tabular font-mono text-[11px]" style="color: var(--c-ok)">
													{svc.latency_ms}ms{svc.http_status ? ` · ${svc.http_status}` : ''}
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
													style="color: var(--c-muted)"
												>
													<span class="truncate">{svc.url}</span>
													<ExternalLink class="h-3 w-3 shrink-0" />
												</a>
											{:else}
												<span
													class="inline-flex max-w-full items-center truncate font-mono text-[11px]"
													style="color: var(--c-muted)"
												>
													{svc.url}
												</span>
											{/if}
										{/if}

										{#if svc.busy || (svc.running ?? 0) > 0 || (svc.pending ?? 0) > 0}
											<div class="font-mono text-[11px]" style="color: var(--c-amber)">
												Queue: {svc.running ?? 0} running · {svc.pending ?? 0} pending
											</div>
										{/if}

										{#if svc.models && svc.models.length > 0}
											<div class="flex flex-wrap gap-1 pt-0.5">
												{#each svc.models as m (m)}
													<span class="rounded px-1.5 py-0.5 font-mono text-[10px]" style="background: var(--c-surface); color: var(--c-subtext)">
														{m}
													</span>
												{/each}
											</div>
										{/if}

										{#if svc.last_error}
											<div class="text-[11px]" style="color: var(--c-crimson)">{svc.last_error}</div>
										{/if}
									</div>

									<div class="flex flex-wrap items-center gap-1.5 sm:shrink-0">
										{#if !isMonitor}
											{#if ready}
												<button
													type="button"
													class="inline-flex min-h-9 items-center gap-1 rounded-lg border px-2.5 text-xs font-semibold transition hover:bg-white/5 disabled:opacity-45"
													style="border-color: var(--c-crimson); color: var(--c-crimson)"
													disabled={opRunning || actionId === svc.id}
													onclick={() => controlService(svc, 'stop')}
												>
													<Square class="h-3 w-3" />
													Stop
												</button>
											{:else}
												<button
													type="button"
													class="inline-flex min-h-9 items-center gap-1 rounded-lg px-2.5 text-xs font-semibold transition hover:brightness-110 disabled:opacity-45"
													style="background: var(--c-accent); color: var(--c-bg)"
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
											class="inline-flex min-h-9 items-center gap-1 rounded-lg border px-2.5 text-xs font-medium transition hover:bg-white/5"
											style="border-color: var(--c-border); color: var(--c-subtext)"
											onclick={() => cluster.openServiceLogs(svc.id)}
										>
											<Terminal class="h-3 w-3" />
											Logs
										</button>

										{#if svc.source === 'dynamic'}
											<button
												type="button"
												class="inline-flex min-h-9 items-center rounded-lg border p-2 transition hover:bg-white/5 disabled:opacity-45"
												style="border-color: color-mix(in srgb, var(--c-crimson) 50%, transparent); color: var(--c-crimson)"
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
					class="rounded-lg p-1.5 transition hover:bg-white/10"
					onclick={() => (addOpen = false)}
					aria-label="Close"
				>
					<X class="h-4 w-4" />
				</button>
			</div>

			<form class="space-y-3 overflow-y-auto p-4 text-xs" onsubmit={submitNewService}>
				<div class="grid grid-cols-1 gap-3 sm:grid-cols-2">
					<div>
						<label class="mb-1 block font-medium" style="color: var(--c-subtext)" for="svc-id">Service ID *</label>
						<input
							id="svc-id"
							required
							bind:value={formId}
							placeholder="nemotron-embed"
							class="min-h-10 w-full rounded-xl border px-3 text-sm outline-none"
							style="background: var(--c-bg); border-color: var(--c-border); color: var(--c-text)"
						/>
					</div>
					<div>
						<label class="mb-1 block font-medium" style="color: var(--c-subtext)" for="svc-name">Display Name</label>
						<input
							id="svc-name"
							bind:value={formName}
							placeholder="Nemotron Embed"
							class="min-h-10 w-full rounded-xl border px-3 text-sm outline-none"
							style="background: var(--c-bg); border-color: var(--c-border); color: var(--c-text)"
						/>
					</div>
				</div>

				<div class="grid grid-cols-1 gap-3 sm:grid-cols-3">
					<div>
						<label class="mb-1 block font-medium" style="color: var(--c-subtext)" for="svc-driver">Driver</label>
						<select
							id="svc-driver"
							bind:value={formDriver}
							class="min-h-10 w-full rounded-xl border px-2.5 text-sm outline-none"
							style="background: var(--c-bg); border-color: var(--c-border); color: var(--c-text)"
						>
							<option value="monitor">monitor (read-only)</option>
							<option value="docker">docker</option>
							<option value="systemd">systemd (user)</option>
						</select>
					</div>
					<div>
						<label class="mb-1 block font-medium" style="color: var(--c-subtext)" for="svc-kind">Kind</label>
						<select
							id="svc-kind"
							bind:value={formKind}
							class="min-h-10 w-full rounded-xl border px-2.5 text-sm outline-none"
							style="background: var(--c-bg); border-color: var(--c-border); color: var(--c-text)"
						>
							<option value="http">HTTP / OpenAI</option>
							<option value="comfy">ComfyUI</option>
							<option value="tcp">TCP port</option>
						</select>
					</div>
					<div>
						<label class="mb-1 block font-medium" style="color: var(--c-subtext)" for="svc-node">Node</label>
						<select
							id="svc-node"
							bind:value={formNode}
							class="min-h-10 w-full rounded-xl border px-2.5 text-sm outline-none"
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
						class="min-h-10 w-full rounded-xl border px-3 font-mono text-sm outline-none"
						style="background: var(--c-bg); border-color: var(--c-border); color: var(--c-text)"
					/>
				</div>

				{#if formKind !== 'tcp' || formDriver === 'docker' || formDriver === 'systemd'}
					<div class="grid grid-cols-1 gap-3 sm:grid-cols-2">
						{#if formKind !== 'tcp'}
							<div>
								<label class="mb-1 block font-medium" style="color: var(--c-subtext)" for="svc-hp">Health Path</label>
								<input
									id="svc-hp"
									bind:value={formHealthPath}
									placeholder="/health"
									class="min-h-10 w-full rounded-xl border px-3 font-mono text-sm outline-none"
									style="background: var(--c-bg); border-color: var(--c-border); color: var(--c-text)"
								/>
							</div>
						{/if}

						{#if formDriver === 'docker'}
							<div>
								<label class="mb-1 block font-medium" style="color: var(--c-subtext)" for="svc-ctr">Container Name</label>
								<input
									id="svc-ctr"
									required
									bind:value={formContainer}
									placeholder="my-container"
									class="min-h-10 w-full rounded-xl border px-3 font-mono text-sm outline-none"
									style="background: var(--c-bg); border-color: var(--c-border); color: var(--c-text)"
								/>
							</div>
						{:else if formDriver === 'systemd'}
							<div>
								<label class="mb-1 block font-medium" style="color: var(--c-subtext)" for="svc-unit">User Unit</label>
								<input
									id="svc-unit"
									required
									bind:value={formUnit}
									placeholder="my-service.service"
									class="min-h-10 w-full rounded-xl border px-3 font-mono text-sm outline-none"
									style="background: var(--c-bg); border-color: var(--c-border); color: var(--c-text)"
								/>
							</div>
						{/if}
					</div>
				{/if}

				<label class="flex cursor-pointer items-center gap-2 pt-1 select-none" style="color: var(--c-subtext)">
					<input type="checkbox" bind:checked={formWarnOverlap} class="accent-[var(--c-accent)]" />
					<span>Warn when Flare launches on the same node (shared GPU memory)</span>
				</label>

				<label class="flex cursor-pointer items-center gap-2 select-none" style="color: var(--c-subtext)">
					<input type="checkbox" bind:checked={formStopOnQuietHours} class="accent-[var(--c-accent)]" />
					<span>Stop during Quiet Hours</span>
				</label>

				{#if addError}
					<div
						class="rounded-xl border px-3 py-2 text-xs font-medium"
						style="background: color-mix(in srgb, var(--c-crimson) 14%, transparent); border-color: var(--c-crimson); color: var(--c-crimson)"
					>
						{addError}
					</div>
				{/if}

				<div class="pb-safe flex justify-end gap-2 pt-2">
					<button
						type="button"
						class="min-h-10 rounded-xl border px-4 text-xs font-medium transition hover:bg-white/5"
						style="border-color: var(--c-border); color: var(--c-subtext)"
						onclick={() => (addOpen = false)}
					>
						Cancel
					</button>
					<button
						type="submit"
						disabled={addBusy}
						class="min-h-10 rounded-xl px-4 text-xs font-semibold transition hover:brightness-110 disabled:opacity-50"
						style="background: var(--c-accent); color: var(--c-bg)"
					>
						{addBusy ? 'Registering…' : 'Register Service'}
					</button>
				</div>
			</form>
</ModalShell>
