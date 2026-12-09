<script lang="ts">
	import { onDestroy, onMount } from 'svelte';
	import {
		AlertTriangle,
		CheckCircle2,
		FileCode2,
		History,
		Info,
		Link2,
		Package,
		Play,
		Power,
		RefreshCw,
		ShieldCheck,
		Square,
		Unlink2,
		XCircle
	} from '@lucide/svelte';
	import { cluster } from '$lib/stores/cluster.svelte';
	import type { AuditEntry, DoctorReport, MaintenanceJob, ToolStatus } from '$lib/types';

	let tab = $state<'maintenance' | 'doctor' | 'audit'>('maintenance');

	// Maintenance state
	let maintJob = $state<MaintenanceJob | null>(null);
	let maintBusy = $state(false);
	let forceUpdate = $state(false);
	let mobileMaintNode = $state<string>('');
	let syncScrollEnabled = $state(true);
	let hoveredPeer = $state<string | null>(null);
	let syncSlider = $state(1000);
	let syncingNow = false;
	let peerEls: Record<string, HTMLDivElement | null> = {};
	let controllerEl = $state<HTMLDivElement | null>(null);

	// Doctor & Tools state
	let doctor = $state<DoctorReport | null>(null);
	let tools = $state<ToolStatus[]>([]);
	let checkingUpdates = $state(false);
	let loadingDoctor = $state(false);

	// Audit & Config state
	let auditEntries = $state<AuditEntry[]>([]);
	let auditCategory = $state<string>('all');
	let redactedConfig = $state<Record<string, unknown> | null>(null);
	let showConfig = $state(false);

	let maintEs: EventSource | null = null;
	let auditEs: EventSource | null = null;

	const auditCategories = ['all', 'control', 'gateway', 'maintenance', 'downloads', 'benchmarks', 'services', 'cores'];

	let peerNames = $derived.by(() => {
		if (!maintJob) return [];
		return maintJob.order.filter((n) => maintJob!.nodes[n]?.role === 'peer');
	});

	let controllerName = $derived.by(() => {
		if (!maintJob) return null;
		return maintJob.order.find((n) => maintJob!.nodes[n]?.role === 'controller') ?? null;
	});

	let maintActive = $derived(
		Boolean(
			maintJob &&
				['upgrading_peers', 'upgrading_controller', 'rebooting_peers', 'rebooting_controller'].includes(
					maintJob.state
				)
		)
	);

	let filteredAudit = $derived(
		auditCategory === 'all'
			? auditEntries
			: auditEntries.filter((e) => e.category === auditCategory)
	);

	$effect(() => {
		if (maintJob && !mobileMaintNode && maintJob.order.length > 0) {
			mobileMaintNode = maintJob.order[0];
		}
	});

	// Auto-scroll controller log while upgrading controller
	$effect(() => {
		const ctrl = controllerName ? maintJob?.nodes[controllerName] : null;
		if (ctrl && controllerEl && maintJob?.state === 'upgrading_controller' && ctrl.log.length > 0) {
			controllerEl.scrollTop = controllerEl.scrollHeight;
		}
	});

	// Auto-scroll peers when synced & at bottom
	$effect(() => {
		const _total = peerNames.reduce((acc, n) => acc + (maintJob?.nodes[n]?.log.length ?? 0), 0);
		if (_total > 0 && syncScrollEnabled && !hoveredPeer && syncSlider >= 980) {
			for (const n of peerNames) {
				const el = peerEls[n];
				if (el) el.scrollTop = el.scrollHeight;
			}
		}
	});

	onMount(() => {
		void loadMaintenance();
		void loadDoctorAndTools(false);
		void loadAuditAndConfig();
		connectMaintStream();
		connectAuditStream();
	});

	onDestroy(() => {
		maintEs?.close();
		auditEs?.close();
	});

	async function loadMaintenance() {
		const res = await fetch('/api/maintenance');
		if (res.ok) {
			const data = (await res.json()) as { job?: MaintenanceJob | null };
			maintJob = data.job ?? null;
		}
	}

	function connectMaintStream() {
		maintEs?.close();
		const src = new EventSource('/api/maintenance/stream');
		maintEs = src;
		src.addEventListener('state', (ev) => {
			try {
				const job = JSON.parse((ev as MessageEvent).data) as MaintenanceJob;
				maintJob = job;
				if (job.state === 'upgrading_controller' && controllerName) {
					mobileMaintNode = controllerName;
				}
			} catch {
				// Ignore
			}
		});
		src.addEventListener('line', (ev) => {
			try {
				const payload = JSON.parse((ev as MessageEvent).data) as {
					job: number;
					node: string;
					line: string;
				};
				if (maintJob && maintJob.id === payload.job && maintJob.nodes[payload.node]) {
					const prev = maintJob.nodes[payload.node];
					maintJob = {
						...maintJob,
						nodes: {
							...maintJob.nodes,
							[payload.node]: { ...prev, log: [...prev.log.slice(-1500), payload.line] }
						}
					};
				}
			} catch {
				// Ignore
			}
		});
	}

	function handleSyncSlider(val: number) {
		syncSlider = val;
		const frac = val / 1000;
		syncingNow = true;
		for (const n of peerNames) {
			const el = peerEls[n];
			if (!el) continue;
			const max = Math.max(0, el.scrollHeight - el.clientHeight);
			el.scrollTop = Math.round(max * frac);
		}
		requestAnimationFrame(() => {
			syncingNow = false;
		});
	}

	function handlePeerScroll(nodeName: string, el: HTMLDivElement) {
		if (syncingNow) return;
		const max = Math.max(1, el.scrollHeight - el.clientHeight);
		const frac = el.scrollTop / max;
		// When hovering over a specific pane, scroll only that pane individually!
		if (!syncScrollEnabled || hoveredPeer === nodeName) return;

		syncSlider = Math.round(frac * 1000);
		syncingNow = true;
		for (const other of peerNames) {
			if (other === nodeName) continue;
			const target = peerEls[other];
			if (!target) continue;
			const oMax = Math.max(0, target.scrollHeight - target.clientHeight);
			target.scrollTop = Math.round(oMax * frac);
		}
		requestAnimationFrame(() => {
			syncingNow = false;
		});
	}

	async function startMaintenanceUpdate() {
		maintBusy = true;
		try {
			const res = await fetch('/api/maintenance/update', {
				method: 'POST',
				headers: { 'Content-Type': 'application/json' },
				body: JSON.stringify({ force: forceUpdate })
			});
			const data = (await res.json().catch(() => ({}))) as { error?: string; job?: MaintenanceJob };
			if (!res.ok) {
				cluster.pushToast('err', data.error || `Update refused (${res.status})`);
				return;
			}
			if (data.job) maintJob = data.job;
			cluster.pushToast('ok', 'Started fleet OS & firmware upgrade (peers first, controller last)');
		} finally {
			maintBusy = false;
		}
	}

	async function dismissReboot() {
		maintBusy = true;
		try {
			const res = await fetch('/api/maintenance/dismiss', { method: 'POST' });
			const data = (await res.json().catch(() => ({}))) as { error?: string; job?: MaintenanceJob };
			if (!res.ok) {
				cluster.pushToast('err', data.error || 'Dismiss failed');
				return;
			}
			if (data.job) maintJob = data.job;
			cluster.pushToast('ok', 'Reboot gate dismissed — cluster left online');
		} finally {
			maintBusy = false;
		}
	}

	async function confirmReboot() {
		maintBusy = true;
		try {
			const res = await fetch('/api/maintenance/reboot', {
				method: 'POST',
				headers: { 'Content-Type': 'application/json' },
				body: '{}'
			});
			const data = (await res.json().catch(() => ({}))) as { error?: string; job?: MaintenanceJob };
			if (!res.ok) {
				cluster.pushToast('err', data.error || 'Reboot failed');
				return;
			}
			if (data.job) maintJob = data.job;
			cluster.pushToast('warn', 'Rebooting peers first, then controller — auto-reconnect active');
		} finally {
			maintBusy = false;
		}
	}

	async function cancelMaintenance() {
		await fetch('/api/maintenance/cancel', { method: 'POST' });
		cluster.pushToast('warn', 'Maintenance cancellation requested');
	}

	async function loadDoctorAndTools(checkUpdates: boolean) {
		loadingDoctor = true;
		if (checkUpdates) checkingUpdates = true;
		try {
			const [dRes, tRes] = await Promise.all([
				fetch('/api/doctor?ssh=1'),
				fetch(`/api/tools${checkUpdates ? '?check_updates=1' : ''}`)
			]);
			if (dRes.ok) doctor = (await dRes.json()) as DoctorReport;
			if (tRes.ok) {
				const data = (await tRes.json()) as { tools?: ToolStatus[] };
				tools = data.tools ?? [];
			}
		} finally {
			loadingDoctor = false;
			checkingUpdates = false;
		}
	}

	async function loadAuditAndConfig() {
		const [aRes, cRes] = await Promise.all([fetch('/api/audit?limit=100'), fetch('/api/config')]);
		if (aRes.ok) {
			const data = (await aRes.json()) as { entries?: AuditEntry[] };
			auditEntries = data.entries ?? [];
		}
		if (cRes.ok) {
			redactedConfig = (await cRes.json()) as Record<string, unknown>;
		}
	}

	function connectAuditStream() {
		auditEs?.close();
		const src = new EventSource('/api/audit/stream');
		auditEs = src;
		src.addEventListener('entry', (ev) => {
			try {
				const entry = JSON.parse((ev as MessageEvent).data) as AuditEntry;
				auditEntries = [entry, ...auditEntries.slice(0, 199)];
			} catch {
				// Ignore
			}
		});
	}

	function statusColor(status: string): string {
		if (status === 'upgraded' || status === 'rebooted' || status === 'pass') return 'var(--c-ok)';
		if (status === 'upgrading' || status === 'rebooting' || status === 'warn') return 'var(--c-amber)';
		if (status === 'failed' || status === 'fail') return 'var(--c-crimson)';
		return 'var(--c-muted)';
	}

	function fmtTs(ms?: number): string {
		if (!ms) return '—';
		return new Date(ms).toLocaleTimeString([], { hour: '2-digit', minute: '2-digit', second: '2-digit' });
	}
</script>

<div class="mx-auto max-w-7xl space-y-4 sm:space-y-5">
	<!-- Header -->
	<div class="flex flex-wrap items-center justify-between gap-2">
		<div>
			<h1 class="text-lg font-bold tracking-tight sm:text-xl" style="color: var(--c-text)">
				Maintenance &amp; System
			</h1>
			<p class="text-xs" style="color: var(--c-muted)">
				Fleet OS/firmware upgrades, preflight doctor diagnostics, companion tools, and audit timeline
			</p>
		</div>

		<div class="flex items-center gap-1 rounded-xl p-1 text-xs" style="background: var(--c-surface)">
			<button
				type="button"
				class="rounded-lg px-3 py-1.5 font-semibold transition"
				style="
					background: {tab === 'maintenance' ? 'var(--c-surface-alt)' : 'transparent'};
					color: {tab === 'maintenance' ? 'var(--c-accent)' : 'var(--c-muted)'};
				"
				onclick={() => (tab = 'maintenance')}
			>
				Fleet Update
			</button>
			<button
				type="button"
				class="rounded-lg px-3 py-1.5 font-semibold transition"
				style="
					background: {tab === 'doctor' ? 'var(--c-surface-alt)' : 'transparent'};
					color: {tab === 'doctor' ? 'var(--c-accent)' : 'var(--c-muted)'};
				"
				onclick={() => (tab = 'doctor')}
			>
				Doctor &amp; Tools
			</button>
			<button
				type="button"
				class="rounded-lg px-3 py-1.5 font-semibold transition"
				style="
					background: {tab === 'audit' ? 'var(--c-surface-alt)' : 'transparent'};
					color: {tab === 'audit' ? 'var(--c-accent)' : 'var(--c-muted)'};
				"
				onclick={() => (tab = 'audit')}
			>
				Audit &amp; Config
			</button>
		</div>
	</div>

	<!-- TAB 1: Fleet OS & Firmware Maintenance -->
	{#if tab === 'maintenance'}
		<section class="cockpit-card space-y-3 p-4">
			<div class="flex flex-col justify-between gap-3 sm:flex-row sm:items-center">
				<div class="space-y-1">
					<div class="flex flex-wrap items-center gap-2">
						<span class="text-xs font-bold tracking-wider uppercase" style="color: var(--c-accent)">
							✦ Spark Fleet OS &amp; Firmware Updater
						</span>
						{#if maintJob}
							<span
								class="rounded-full px-2.5 py-0.5 font-mono text-[11px] font-semibold uppercase"
								style="background: var(--c-surface-alt); color: {maintJob.state === 'awaiting_reboot' ? 'var(--c-amber)' : maintJob.state === 'succeeded' || maintJob.state === 'completed_no_reboot' ? 'var(--c-ok)' : 'var(--c-cyan)'}"
							>
								{maintJob.state.replaceAll('_', ' ')}
							</span>
						{/if}
					</div>
					<p class="text-xs" style="color: var(--c-muted)">
						Upgrades peer Sparks in parallel first, then the controller, pausing in
						<code class="font-mono">awaiting_reboot</code> for log review before any reboot.
					</p>
				</div>

				<div class="flex flex-wrap items-center gap-2">
					<label class="flex cursor-pointer items-center gap-1.5 text-xs select-none" style="color: var(--c-muted)">
						<input type="checkbox" bind:checked={forceUpdate} class="accent-[var(--c-accent)]" />
						<span>Force while serving</span>
					</label>

					{#if maintActive}
						<button
							type="button"
							class="inline-flex min-h-10 items-center gap-1.5 rounded-xl border px-3.5 text-xs font-semibold"
							style="border-color: var(--c-crimson); color: var(--c-crimson)"
							onclick={cancelMaintenance}
						>
							<Square class="h-3.5 w-3.5" /> Cancel
						</button>
					{:else}
						<button
							type="button"
							class="inline-flex min-h-10 items-center gap-1.5 rounded-xl px-4 text-xs font-semibold transition hover:brightness-110 disabled:opacity-45"
							style="background: var(--c-accent); color: var(--c-bg)"
							disabled={maintBusy}
							onclick={startMaintenanceUpdate}
						>
							<Play class="h-3.5 w-3.5" />
							Run Fleet Upgrade
						</button>
					{/if}
				</div>
			</div>

			<!-- Gated "Reboot Now?" Confirmation Prompt -->
			{#if maintJob?.state === 'awaiting_reboot'}
				<div
					class="flex flex-col justify-between gap-3 rounded-xl border p-3.5 sm:flex-row sm:items-center"
					style="background: color-mix(in srgb, var(--c-amber) 12%, var(--c-bg)); border-color: var(--c-amber)"
				>
					<div class="flex items-start gap-2.5 text-xs">
						<Power class="mt-0.5 h-4 w-4 shrink-0" style="color: var(--c-amber)" />
						<div>
							<div class="font-bold" style="color: var(--c-text)">
								Upgrade complete — Reboot fleet now?
							</div>
							<p class="mt-0.5" style="color: var(--c-subtext)">
								Review every node’s log below. Rebooting restarts peers first, then the controller
								(Aurora auto-reconnects when Uplink returns).
							</p>
						</div>
					</div>
					<div class="flex shrink-0 flex-wrap gap-2">
						<button
							type="button"
							class="min-h-10 rounded-xl border px-3.5 text-xs font-medium transition hover:bg-white/5"
							style="border-color: var(--c-border); color: var(--c-text)"
							disabled={maintBusy}
							onclick={dismissReboot}
						>
							Dismiss (No Reboot)
						</button>
						<button
							type="button"
							class="inline-flex min-h-10 items-center gap-1.5 rounded-xl px-4 text-xs font-semibold transition hover:brightness-110"
							style="background: var(--c-amber); color: var(--c-bg)"
							disabled={maintBusy}
							onclick={confirmReboot}
						>
							<Power class="h-3.5 w-3.5" />
							Reboot Now
						</button>
					</div>
				</div>
			{/if}
		</section>

		{#if maintJob}
			<!-- Desktop: 3-Pane Peer Log Viewer with Synced Scrollbar + Hover-to-Individual Scroll -->
			{#if peerNames.length > 0}
				<section class="cockpit-card hidden space-y-3 p-4 lg:block">
					<div class="flex flex-wrap items-center justify-between gap-3 text-xs">
						<div class="flex items-center gap-2">
							<span class="font-bold uppercase" style="color: var(--c-subtext)">
								Peer Upgrade Logs ({peerNames.join(' · ')})
							</span>
							<span
								class="cockpit-pill inline-flex items-center gap-1.5 px-2.5 py-0.5 text-[11px]"
								style="color: {hoveredPeer ? 'var(--c-cyan)' : syncScrollEnabled ? 'var(--c-ok)' : 'var(--c-muted)'}"
							>
								{#if hoveredPeer}
									<Unlink2 class="h-3 w-3" />
									Hovering {hoveredPeer}: individual scroll
								{:else if syncScrollEnabled}
									<Link2 class="h-3 w-3" />
									Synced scroll active (hover a pane to scroll individually)
								{:else}
									<Unlink2 class="h-3 w-3" />
									Independent scroll
								{/if}
							</span>
						</div>

						<div class="flex items-center gap-3">
							<label class="flex items-center gap-2" style="color: var(--c-muted)">
								<span>Sync Scroll:</span>
								<input
									type="range"
									min={0}
									max={1000}
									value={syncSlider}
									oninput={(e) => handleSyncSlider(Number((e.currentTarget as HTMLInputElement).value))}
									class="w-36 accent-[var(--c-accent)]"
								/>
							</label>
							<button
								type="button"
								class="rounded-lg border px-2.5 py-1 text-[11px] font-medium"
								style="border-color: var(--c-border); color: var(--c-subtext)"
								onclick={() => (syncScrollEnabled = !syncScrollEnabled)}
							>
								{syncScrollEnabled ? 'Lock Sync: ON' : 'Lock Sync: OFF'}
							</button>
						</div>
					</div>

					<div class="grid grid-cols-3 gap-3">
						{#each peerNames as peer (peer)}
							{@const st = maintJob.nodes[peer]}
							{@const isHovered = hoveredPeer === peer}
							<div
								class="flex flex-col overflow-hidden rounded-xl border transition"
								style="
									background: var(--c-bg);
									border-color: {isHovered
									? 'var(--c-cyan)'
									: 'color-mix(in srgb, var(--c-border) 40%, transparent)'};
								"
								role="region"
								aria-label="{peer} upgrade log"
								onmouseenter={() => (hoveredPeer = peer)}
								onmouseleave={() => {
									if (hoveredPeer === peer) hoveredPeer = null;
								}}
							>
								<div
									class="flex items-center justify-between border-b px-3 py-2 text-xs"
									style="background: var(--c-surface-alt); border-color: color-mix(in srgb, var(--c-border) 35%, transparent)"
								>
									<span class="font-mono font-bold" style="color: var(--c-text)">{peer}</span>
									<div class="flex items-center gap-1.5">
										{#if isHovered}
											<span class="text-[10px]" style="color: var(--c-cyan)">solo scroll</span>
										{/if}
										<span
											class="rounded-full px-2 py-0.5 font-mono text-[10px] font-semibold uppercase"
											style="color: {statusColor(st.status)}"
										>
											{st.status}
										</span>
									</div>
								</div>
								<div
									bind:this={peerEls[peer]}
									onscroll={(e) => handlePeerScroll(peer, e.currentTarget)}
									class="h-72 overflow-y-auto p-2.5 font-mono text-[11px] leading-relaxed"
									style="color: var(--c-subtext)"
								>
									{#each st.log as line, idx (idx)}
										<div class="py-0.5 break-all whitespace-pre-wrap">{line}</div>
									{/each}
								</div>
							</div>
						{/each}
					</div>
				</section>
			{/if}

			<!-- Desktop: Controller (Node 0) Transition Log Card -->
			{#if controllerName}
				{@const ctrl = maintJob.nodes[controllerName]}
				<section
					class="cockpit-card hidden overflow-hidden lg:block"
					style="border-color: {ctrl.status === 'upgrading' ? 'var(--c-accent)' : 'color-mix(in srgb, var(--c-border) 45%, transparent)'}"
				>
					<div
						class="flex items-center justify-between border-b px-4 py-2.5 text-xs"
						style="background: var(--c-surface-alt); border-color: color-mix(in srgb, var(--c-border) 35%, transparent)"
					>
						<div class="flex items-center gap-2">
							<span class="font-mono font-bold" style="color: var(--c-accent)">{controllerName}</span>
							<span class="text-[11px]" style="color: var(--c-muted)">(Controller — upgraded last)</span>
						</div>
						<span class="font-mono text-[11px] font-semibold uppercase" style="color: {statusColor(ctrl.status)}">
							{ctrl.status}{#if ctrl.needs_reboot} · REBOOT REQUIRED{/if}
						</span>
					</div>
					<div
						bind:this={controllerEl}
						class="max-h-56 overflow-y-auto p-3 font-mono text-[11.5px] leading-relaxed"
						style="background: var(--c-bg); color: var(--c-subtext)"
					>
						{#if ctrl.log.length === 0}
							<p class="py-4 text-center text-xs" style="color: var(--c-muted)">
								Waiting for peer upgrades to finish before starting controller…
							</p>
						{:else}
							{#each ctrl.log as line, idx (idx)}
								<div class="py-0.5 break-all whitespace-pre-wrap">{line}</div>
							{/each}
						{/if}
					</div>
				</section>
			{/if}

			<!-- Mobile: Tabbed Node Logs (clean on S23 Ultra 412px) -->
			<section class="cockpit-card overflow-hidden lg:hidden">
				<div class="flex gap-1 overflow-x-auto border-b p-2" style="border-color: color-mix(in srgb, var(--c-border) 40%, transparent)">
					{#each maintJob.order as nodeName (nodeName)}
						{@const st = maintJob.nodes[nodeName]}
						<button
							type="button"
							class="flex shrink-0 items-center gap-1.5 rounded-lg px-3 py-1.5 font-mono text-xs font-semibold"
							style="
								background: {mobileMaintNode === nodeName ? 'var(--c-surface-alt)' : 'var(--c-bg)'};
								color: {mobileMaintNode === nodeName ? 'var(--c-accent)' : 'var(--c-muted)'};
							"
							onclick={() => (mobileMaintNode = nodeName)}
						>
							<span class="h-2 w-2 rounded-full" style="background: {statusColor(st.status)}"></span>
							{nodeName}
						</button>
					{/each}
				</div>
				{#if mobileMaintNode && maintJob.nodes[mobileMaintNode]}
					{@const st = maintJob.nodes[mobileMaintNode]}
					<div class="max-h-80 overflow-y-auto p-3 font-mono text-[11px] leading-relaxed" style="background: var(--c-bg); color: var(--c-subtext)">
						{#if st.log.length === 0}
							<p class="py-6 text-center text-xs" style="color: var(--c-muted)">Status: {st.status}</p>
						{:else}
							{#each st.log as line, idx (idx)}
								<div class="py-0.5 break-all whitespace-pre-wrap">{line}</div>
							{/each}
						{/if}
					</div>
				{/if}
			</section>
		{/if}
	{:else if tab === 'doctor'}
		<!-- TAB 2: Doctor & Companion Tools -->
		<div class="grid grid-cols-1 gap-4 lg:grid-cols-2">
			<!-- Doctor Preflight -->
			<section class="cockpit-card space-y-3 p-4">
				<div class="flex items-center justify-between">
					<div class="flex items-center gap-2 text-xs font-bold uppercase" style="color: var(--c-accent)">
						<ShieldCheck class="h-4 w-4" />
						Chaldea Doctor ({doctor?.host ?? 'controller'})
					</div>
					<button
						type="button"
						class="inline-flex min-h-8 items-center gap-1 rounded-lg border px-2.5 text-xs transition hover:bg-white/5"
						style="border-color: var(--c-border); color: var(--c-subtext)"
						disabled={loadingDoctor}
						onclick={() => loadDoctorAndTools(false)}
					>
						<RefreshCw class="h-3 w-3 {loadingDoctor ? 'animate-spin' : ''}" />
						Re-run
					</button>
				</div>

				<div class="space-y-2">
					{#each doctor?.checks ?? [] as chk (chk.name)}
						<div class="rounded-xl p-2.5 text-xs" style="background: var(--c-bg)">
							<div class="flex items-start gap-2">
								{#if chk.status === 'pass'}
									<CheckCircle2 class="mt-0.5 h-4 w-4 shrink-0" style="color: var(--c-ok)" />
								{:else if chk.status === 'warn'}
									<AlertTriangle class="mt-0.5 h-4 w-4 shrink-0" style="color: var(--c-amber)" />
								{:else if chk.status === 'fail'}
									<XCircle class="mt-0.5 h-4 w-4 shrink-0" style="color: var(--c-crimson)" />
								{:else}
									<Info class="mt-0.5 h-4 w-4 shrink-0" style="color: var(--c-cyan)" />
								{/if}
								<div class="min-w-0 flex-1">
									<div class="font-mono font-semibold" style="color: var(--c-text)">{chk.name}</div>
									<div class="mt-0.5 break-words" style="color: var(--c-subtext)">{chk.detail}</div>
									{#if chk.hint}
										<div class="mt-1 font-mono text-[11px]" style="color: var(--c-amber)">Hint: {chk.hint}</div>
									{/if}
								</div>
							</div>
						</div>
					{/each}
				</div>
			</section>

			<!-- Companion Tools -->
			<section class="cockpit-card space-y-3 p-4">
				<div class="flex items-center justify-between">
					<div class="flex items-center gap-2 text-xs font-bold uppercase" style="color: var(--c-cyan)">
						<Package class="h-4 w-4" />
						Companion Tools
					</div>
					<button
						type="button"
						class="inline-flex min-h-8 items-center gap-1 rounded-lg border px-2.5 text-xs font-medium transition hover:bg-white/5"
						style="border-color: var(--c-cyan); color: var(--c-cyan)"
						disabled={checkingUpdates}
						onclick={() => loadDoctorAndTools(true)}
					>
						<RefreshCw class="h-3 w-3 {checkingUpdates ? 'animate-spin' : ''}" />
						{checkingUpdates ? 'Checking…' : 'Check Updates'}
					</button>
				</div>

				<div class="space-y-2">
					{#each tools as tool (tool.name)}
						<div class="rounded-xl p-3 text-xs" style="background: var(--c-bg)">
							<div class="flex flex-wrap items-center justify-between gap-2">
								<span class="font-mono text-sm font-bold" style="color: var(--c-text)">{tool.name}</span>
								<div class="flex items-center gap-1.5">
									{#if tool.update_available === true}
										<span
											class="rounded-full px-2 py-0.5 font-mono text-[10px] font-semibold"
											style="background: color-mix(in srgb, var(--c-amber) 18%, transparent); color: var(--c-amber)"
										>
											Update: {tool.latest}
										</span>
									{:else if tool.update_available === false}
										<span
											class="rounded-full px-2 py-0.5 font-mono text-[10px] font-semibold"
											style="background: color-mix(in srgb, var(--c-ok) 18%, transparent); color: var(--c-ok)"
										>
											Up to date ({tool.latest})
										</span>
									{/if}
									<span class="cockpit-pill px-2 py-0.5 font-mono text-[11px]" style="color: var(--c-subtext)">
										{tool.installed ? tool.version || 'installed' : 'missing'}
									</span>
								</div>
							</div>
							<p class="mt-1 text-[11px]" style="color: var(--c-muted)">{tool.description}</p>
							{#if tool.update_error}
								<p class="mt-1 text-[11px]" style="color: var(--c-amber)">{tool.update_error}</p>
							{/if}
						</div>
					{/each}
				</div>
			</section>
		</div>
	{:else}
		<!-- TAB 3: Live Audit Timeline & Redacted Config -->
		<section class="cockpit-card space-y-3 p-4">
			<div class="flex flex-wrap items-center justify-between gap-2">
				<div class="flex items-center gap-2 text-xs font-bold uppercase" style="color: var(--c-accent)">
					<History class="h-4 w-4" />
					Live Activity &amp; Audit Timeline
				</div>
				<div class="flex flex-wrap gap-1">
					{#each auditCategories as cat (cat)}
						<button
							type="button"
							class="rounded-lg px-2.5 py-1 text-[11px] font-medium capitalize transition"
							style="
								background: {auditCategory === cat ? 'var(--c-surface-alt)' : 'var(--c-bg)'};
								color: {auditCategory === cat ? 'var(--c-accent)' : 'var(--c-muted)'};
							"
							onclick={() => (auditCategory = cat)}
						>
							{cat}
						</button>
					{/each}
				</div>
			</div>

			<div class="divide-y rounded-xl" style="background: var(--c-bg); border-color: color-mix(in srgb, var(--c-border) 30%, transparent)">
				{#if filteredAudit.length === 0}
					<p class="p-6 text-center text-xs" style="color: var(--c-muted)">No audit entries in this category.</p>
				{:else}
					{#each filteredAudit as entry, idx (idx)}
						<div class="flex flex-wrap items-center justify-between gap-2 px-3.5 py-2.5 font-mono text-xs">
							<div class="flex flex-wrap items-center gap-2">
								<span class="tabular text-[11px]" style="color: var(--c-muted)">{fmtTs(entry.at)}</span>
								{#if entry.category}
									<span class="cockpit-pill px-2 py-0.5 text-[10px]" style="color: var(--c-cyan)">{entry.category}</span>
								{/if}
								<span class="font-semibold" style="color: var(--c-text)">
									{entry.kind || entry.event || 'action'}
								</span>
								{#if entry.group}
									<span style="color: var(--c-accent)">{entry.group}</span>
								{/if}
								{#if entry.state}
									<span style="color: {entry.state === 'succeeded' ? 'var(--c-ok)' : 'var(--c-amber)'}">
										({entry.state})
									</span>
								{/if}
							</div>
							{#if entry.key}
								<span class="text-[11px]" style="color: var(--c-muted)">by {entry.key}</span>
							{/if}
						</div>
					{/each}
				{/if}
			</div>
		</section>

		<!-- Redacted Uplink Config -->
		<section class="cockpit-card overflow-hidden">
			<button
				type="button"
				class="flex w-full items-center justify-between px-4 py-3 text-xs font-bold uppercase"
				style="color: var(--c-subtext)"
				onclick={() => (showConfig = !showConfig)}
			>
				<span class="inline-flex items-center gap-2">
					<FileCode2 class="h-4 w-4" style="color: var(--c-cyan)" />
					Active Uplink Config (Secrets Redacted)
				</span>
				<span style="color: var(--c-muted)">{showConfig ? 'Hide' : 'Show'}</span>
			</button>
			{#if showConfig && redactedConfig}
				<pre
					class="max-h-80 overflow-auto border-t p-4 font-mono text-xs"
					style="background: var(--c-bg); border-color: color-mix(in srgb, var(--c-border) 35%, transparent); color: var(--c-subtext)"
				>{JSON.stringify(redactedConfig, null, 2)}</pre>
			{/if}
		</section>
	{/if}
</div>
