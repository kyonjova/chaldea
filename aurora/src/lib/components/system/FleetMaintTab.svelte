<script lang="ts">
	import { onMount, untrack } from 'svelte';
	import { autoScroll } from '$lib/actions/autoScroll';
	import { apiPost, fetchJsonOrNull } from '$lib/api';
	import ArmedConfirmButton from '$lib/components/ArmedConfirmButton.svelte';
	import StatusBadge from '$lib/components/StatusBadge.svelte';
	import { subscribeNodeLogs, type SseHandle } from '$lib/sse';
	import {
		AlertTriangle,
		ChevronDown,
		ChevronUp,
		Link2,
		Play,
		Power,
		RefreshCw,
		Square,
		Trash2,
		Unlink2
	} from '@lucide/svelte';
	import { cluster } from '$lib/stores/cluster.svelte';
	import type { MaintenanceClearResponse, MaintenanceJob } from '$lib/types';
	import { statusColor } from './helpers';
	import FlareUpdatePanel from './FlareUpdatePanel.svelte';
	import PowerUpsPanel from './PowerUpsPanel.svelte';
	import StandalonePowerCard from './StandalonePowerCard.svelte';

	let { active = true }: { active?: boolean } = $props();

	// Maintenance & Fleet Power state
	let maintJob = $state<MaintenanceJob | null>(null);
	let maintBusy = $state(false);
	let standalonePowerBusy = $state(false);
	let anyMaintBusy = $derived(maintBusy || standalonePowerBusy);
	let forceUpdate = $state(false);
	let gateConfirmShutdown = $state(false);
	let mobileMaintNode = $state<string>('');
	let syncScrollEnabled = $state(true);
	let hoveredPeer = $state<string | null>(null);
	let syncSlider = $state(1000);
	let syncingNow = false;
	let peerEls: Record<string, HTMLDivElement | null> = {};
	let showFinishedLogs = $state(false);
	let lastTrackedJobKey = $state<string>('');

	let maintEs: SseHandle | null = null;

	let peerNames = $derived.by(() => {
		if (!maintJob) return [];
		return maintJob.order.filter((n) => maintJob!.nodes[n]?.role === 'peer');
	});

	let controllerName = $derived.by(() => {
		if (!maintJob) return null;
		return maintJob.order.find((n) => maintJob!.nodes[n]?.role === 'controller') ?? null;
	});

	// Down Fleet state (two-click armed unload of idle Flare groups & controllable services)
	let fleetDownBusy = $state(false);
	let fleetDownConfirm = $state(false);
	let fleetDownActiveNotice = $state<string[]>([]);

	let runningFlareNames = $derived.by(() => {
		const groups = cluster.sample?.groups ?? {};
		return Object.entries(groups)
			.filter(([, g]) => g.running)
			.map(([name]) => name);
	});
	let runningControllableServices = $derived.by(() => {
		const out: string[] = [];
		const comfyRunning = Boolean(cluster.sample?.comfy && cluster.sample.comfy.state !== 'stopped');
		if (comfyRunning) out.push('comfy');
		for (const svc of cluster.sample?.services ?? []) {
			if (svc.driver === 'monitor') continue;
			if (svc.id === 'comfy' && comfyRunning) continue;
			if (svc.state !== 'stopped') out.push(svc.id);
		}
		return out;
	});
	let fleetHasWorkloads = $derived(
		runningFlareNames.length > 0 || runningControllableServices.length > 0
	);

	async function downFleet() {
		fleetDownConfirm = false;
		fleetDownBusy = true;
		fleetDownActiveNotice = [];
		try {
			const res = await apiPost<{
				already_idle?: boolean;
				message?: string;
				stopping_groups?: string[];
				stopping_services?: string[];
				active_workloads?: string[];
			}>('/api/fleet/down', undefined, { fallbackError: 'Down Fleet failed' });
			if (!res.ok) {
				if (Array.isArray(res.data.active_workloads) && res.data.active_workloads.length > 0) {
					fleetDownActiveNotice = res.data.active_workloads;
					cluster.pushToast(
						'err',
						`Active workloads blocked Down Fleet: ${res.data.active_workloads.join('; ')}`
					);
				} else {
					cluster.pushToast('err', res.error);
				}
				return;
			}
			const data = res.data;
			if (data.already_idle) {
				cluster.pushToast('ok', data.message || 'Fleet is already idle.');
				return;
			}
			const parts: string[] = [];
			if (data.stopping_groups?.length) {
				parts.push(`${data.stopping_groups.length} Flare model${data.stopping_groups.length === 1 ? '' : 's'}`);
			}
			if (data.stopping_services?.length) {
				parts.push(`${data.stopping_services.length} service${data.stopping_services.length === 1 ? '' : 's'}`);
			}
			cluster.pushToast('ok', `Down Fleet started — unloading ${parts.join(' and ') || 'workloads'}.`);
		} finally {
			fleetDownBusy = false;
		}
	}

	let maintActive = $derived(
		Boolean(
			maintJob &&
				[
					'upgrading_peers',
					'upgrading_controller',
					'rebooting_peers',
					'rebooting_controller',
					'verifying_reboot',
					'shutting_down_peers',
					'shutting_down_controller'
				].includes(maintJob.state)
		)
	);

	let maintFinished = $derived(
		Boolean(maintJob && !maintActive && maintJob.state !== 'awaiting_reboot')
	);
	let logsExpanded = $derived(!maintFinished || showFinishedLogs);

	$effect(() => {
		const key = maintJob ? `${maintJob.id}:${maintJob.state}` : '';
		if (key !== lastTrackedJobKey) {
			lastTrackedJobKey = key;
			if (maintJob && (maintActive || maintJob.state === 'awaiting_reboot')) {
				showFinishedLogs = false;
			}
		}
	});

	async function clearMaintenanceJob() {
		maintBusy = true;
		try {
			const res = await apiPost<MaintenanceClearResponse>('/api/maintenance/clear', undefined, {
				fallbackError: 'Clear failed'
			});
			if (!res.ok) {
				cluster.pushToast('err', res.error);
				return;
			}
			maintJob = null;
			showFinishedLogs = false;
			cluster.pushToast('ok', 'Cleared finished maintenance logs');
		} finally {
			maintBusy = false;
		}
	}

	let fleetNodeNames = $derived.by(() => {
		const set = new Set<string>();
		for (const name of Object.keys(cluster.sample?.nodes ?? {})) {
			set.add(name);
		}
		for (const name of maintJob?.order ?? []) {
			set.add(name);
		}
		return [...set].sort();
	});

	$effect(() => {
		if (maintJob && !mobileMaintNode && maintJob.order.length > 0) {
			mobileMaintNode = maintJob.order[0];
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

	async function loadMaintenance() {
		const data = await fetchJsonOrNull<{ job?: MaintenanceJob | null }>('/api/maintenance');
		if (data) maintJob = data.job ?? null;
	}

	function connectMaintStream() {
		maintEs?.close();
		maintEs = subscribeNodeLogs(
			'/api/maintenance/stream',
			() => maintJob,
			(next) => {
				maintJob = next;
			},
			(job) => {
				if (job.state === 'upgrading_controller' && controllerName) {
					mobileMaintNode = controllerName;
				}
			},
			{
				beforeReconnect: () => cluster.ensureSessionAlive(),
				onOpen: (isReconnect) => {
					if (isReconnect) void loadMaintenance();
				},
				onCleared: () => {
					maintJob = null;
					showFinishedLogs = false;
				}
			}
		);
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
			const res = await apiPost<{ job?: MaintenanceJob }>(
				'/api/maintenance/update',
				{ force: forceUpdate },
				{ fallbackError: 'Update refused' }
			);
			if (!res.ok) {
				cluster.pushToast('err', res.error);
				return;
			}
			if (res.data.job) maintJob = res.data.job;
			cluster.pushToast('ok', 'Started fleet OS & firmware upgrade (peers first, controller last)');
		} finally {
			maintBusy = false;
		}
	}

	async function dismissReboot() {
		maintBusy = true;
		try {
			const res = await apiPost<{ job?: MaintenanceJob }>('/api/maintenance/dismiss', undefined, {
				fallbackError: 'Dismiss failed'
			});
			if (!res.ok) {
				cluster.pushToast('err', res.error);
				return;
			}
			if (res.data.job) maintJob = res.data.job;
			cluster.pushToast('ok', 'Reboot gate dismissed — cluster left online');
		} finally {
			maintBusy = false;
		}
	}

	async function confirmReboot() {
		maintBusy = true;
		gateConfirmShutdown = false;
		try {
			const res = await apiPost<{ job?: MaintenanceJob }>(
				'/api/maintenance/reboot',
				{},
				{ fallbackError: 'Reboot failed' }
			);
			if (!res.ok) {
				cluster.pushToast('err', res.error);
				return;
			}
			if (res.data.job) maintJob = res.data.job;
			cluster.pushToast('warn', 'Rebooting peers first, then controller — auto-reconnect active');
		} finally {
			maintBusy = false;
		}
	}

	async function confirmPostUpgradeShutdown() {
		maintBusy = true;
		gateConfirmShutdown = false;
		try {
			const res = await apiPost<{ job?: MaintenanceJob }>(
				'/api/maintenance/shutdown',
				{},
				{ fallbackError: 'Shutdown failed' }
			);
			if (!res.ok) {
				cluster.pushToast('err', res.error);
				return;
			}
			if (res.data.job) maintJob = res.data.job;
			cluster.pushToast('warn', 'Shutting down peers first, then controller');
		} finally {
			maintBusy = false;
		}
	}

	async function cancelMaintenance() {
		const res = await apiPost('/api/maintenance/cancel', undefined, {
			fallbackError: 'Cancel failed'
		});
		if (!res.ok) {
			cluster.pushToast('err', res.error);
			return;
		}
		cluster.pushToast('warn', 'Maintenance cancellation requested');
	}

	onMount(() => {
		void loadMaintenance();
	});

	$effect(() => {
		if (!active) return;
		untrack(() => {
			void loadMaintenance();
			connectMaintStream();
		});
		return () => {
			maintEs?.close();
			maintEs = null;
		};
	});
</script>

		<section class="cockpit-card space-y-2.5 p-3.5">
			<div class="flex flex-col justify-between gap-2.5 sm:flex-row sm:items-center">
				<div class="flex flex-wrap items-center gap-2 text-xs">
					<span
						class="inline-flex items-center gap-1.5 rounded-full px-2.5 py-0.5 font-mono text-[11px] font-semibold"
						style="
							background: color-mix(in srgb, {fleetHasWorkloads ? 'var(--c-amber)' : 'var(--c-ok)'} 16%, transparent);
							color: {fleetHasWorkloads ? 'var(--c-amber)' : 'var(--c-ok)'};
						"
					>
						{fleetHasWorkloads ? 'Workloads Running' : 'Fleet Idle'}
					</span>
					<span style="color: var(--c-subtext)">
						{#if fleetHasWorkloads}
							{[
								runningFlareNames.length
									? `${runningFlareNames.length} Flare (${runningFlareNames.join(', ')})`
									: null,
								runningControllableServices.length
									? `${runningControllableServices.length} service${runningControllableServices.length === 1 ? '' : 's'} (${runningControllableServices.join(', ')})`
									: null
							]
								.filter(Boolean)
								.join(' · ')}
						{:else}
							No Flare models or controllable services running — ready for upgrades or power actions.
						{/if}
					</span>
				</div>
				<ArmedConfirmButton
					bind:armed={fleetDownConfirm}
					label={fleetDownBusy ? 'Checking…' : 'Down Fleet'}
					confirmLabel={fleetDownBusy
						? 'Unloading…'
						: `Confirm Down (${[...runningFlareNames, ...runningControllableServices].join(', ')})`}
					tone="amber"
					disabled={fleetDownBusy || !fleetHasWorkloads}
					title="Gracefully unload all idle Flare models and controllable services (refuses if any workload is actively serving)"
					onconfirm={downFleet}
				>
					{#snippet icon()}<Square class="h-3.5 w-3.5" />{/snippet}
				</ArmedConfirmButton>
			</div>
			{#if fleetDownActiveNotice.length > 0}
				<div
					class="flex items-start justify-between gap-2 rounded-xl border px-3 py-2 text-xs"
					style="background: color-mix(in srgb, var(--c-amber) 12%, var(--c-bg)); border-color: var(--c-amber)"
				>
					<div class="flex items-start gap-2">
						<AlertTriangle class="mt-0.5 h-3.5 w-3.5 shrink-0" style="color: var(--c-amber)" />
						<div>
							<span class="font-semibold" style="color: var(--c-text)">
								Down Fleet refused — currently active:
							</span>
							<span class="font-mono" style="color: var(--c-subtext)">
								{fleetDownActiveNotice.join(' · ')}
							</span>
						</div>
					</div>
					<button
						type="button"
						class="shrink-0 text-[11px] font-medium hover:underline"
						style="color: var(--c-muted)"
						onclick={() => (fleetDownActiveNotice = [])}
					>
						Dismiss
					</button>
				</div>
			{/if}
		</section>

		<section class="cockpit-card space-y-3 p-4">
			<div class="flex flex-col justify-between gap-3 sm:flex-row sm:items-center">
				<div class="space-y-1">
					<div class="flex flex-wrap items-center gap-2">
						<span class="text-xs font-bold tracking-wider uppercase" style="color: var(--c-accent)">
							✦ Spark Fleet OS &amp; Firmware Updater
						</span>
						{#if maintJob}
							<StatusBadge
								tone={maintJob.state === 'awaiting_reboot'
									? 'amber'
									: maintJob.state === 'succeeded' || maintJob.state === 'completed_no_reboot'
										? 'ok'
										: maintJob.state === 'failed'
											? 'crimson'
											: maintJob.state === 'cancelled'
												? 'muted'
												: 'cyan'}
								size="md"
								mono
							>
								{maintJob.state.replaceAll('_', ' ')}
							</StatusBadge>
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
							class="inline-flex min-h-10 items-center gap-1.5 rounded-xl border px-3.5 text-xs font-semibold disabled:opacity-45"
							style="border-color: var(--c-crimson); color: var(--c-crimson)"
							disabled={anyMaintBusy}
							onclick={cancelMaintenance}
						>
							<Square class="h-3.5 w-3.5" /> Cancel
						</button>
					{:else}
						<button
							type="button"
							class="inline-flex min-h-10 items-center gap-1.5 rounded-xl px-4 text-xs font-semibold transition hover:brightness-110 disabled:opacity-45"
							style="background: var(--c-accent); color: var(--c-bg)"
							disabled={anyMaintBusy}
							onclick={startMaintenanceUpdate}
						>
							<Play class="h-3.5 w-3.5" />
							Run Fleet Upgrade
						</button>
					{/if}
				</div>
			</div>

			<!-- Post-Reboot Readiness Verification Banner -->
			{#if maintJob?.state === 'verifying_reboot'}
				<div
					class="flex items-start gap-2.5 rounded-xl border p-3.5 text-xs"
					style="background: color-mix(in srgb, var(--c-cyan) 10%, var(--c-bg)); border-color: var(--c-cyan)"
				>
					<RefreshCw class="mt-0.5 h-4 w-4 shrink-0 animate-spin" style="color: var(--c-cyan)" />
					<div>
						<div class="font-bold" style="color: var(--c-text)">
							Verifying post-reboot readiness…
						</div>
						<p class="mt-0.5" style="color: var(--c-subtext)">
							Polling rebooted Sparks for fresh kernel boot IDs (persisted across controller restart).
						</p>
					</div>
				</div>
			{/if}

			<!-- Gated "Reboot or Shutdown Now?" Confirmation Prompt -->
			{#if maintJob?.state === 'awaiting_reboot'}
				<div
					class="flex flex-col justify-between gap-3 rounded-xl border p-3.5 sm:flex-row sm:items-center"
					style="background: color-mix(in srgb, var(--c-amber) 12%, var(--c-bg)); border-color: var(--c-amber)"
				>
					<div class="flex items-start gap-2.5 text-xs">
						<Power class="mt-0.5 h-4 w-4 shrink-0" style="color: var(--c-amber)" />
						<div>
							<div class="font-bold" style="color: var(--c-text)">
								Upgrade complete — Reboot or shut down fleet?
							</div>
							<p class="mt-0.5" style="color: var(--c-subtext)">
								Review every node’s log below. Peers are acted on first, then the controller last
								(Aurora auto-reconnects after reboot).
							</p>
						</div>
					</div>
					<div class="flex shrink-0 flex-wrap gap-2">
						<button
							type="button"
							class="min-h-10 rounded-xl border px-3.5 text-xs font-medium transition hover:bg-white/5"
							style="border-color: var(--c-border); color: var(--c-text)"
							disabled={anyMaintBusy}
							onclick={dismissReboot}
						>
							Dismiss (Keep Online)
						</button>
						<button
							type="button"
							class="inline-flex min-h-10 items-center gap-1.5 rounded-xl px-4 text-xs font-semibold transition hover:brightness-110"
							style="background: var(--c-amber); color: var(--c-bg)"
							disabled={anyMaintBusy}
							onclick={confirmReboot}
						>
							<Power class="h-3.5 w-3.5" />
							Reboot Now
						</button>
						<ArmedConfirmButton
							bind:armed={gateConfirmShutdown}
							label="Shutdown Fleet"
							confirmLabel="Confirm Shutdown"
							tone="crimson"
							sizeClass="min-h-10"
							disabled={anyMaintBusy}
							onconfirm={confirmPostUpgradeShutdown}
						>
							{#snippet icon()}<Power class="h-3.5 w-3.5" />{/snippet}
						</ArmedConfirmButton>
					</div>
				</div>
			{/if}
		</section>

	<FlareUpdatePanel {maintActive} {active} />

	{#if maintJob}
		{#if maintFinished}
			<section class="cockpit-card flex flex-wrap items-center justify-between gap-2 px-4 py-2.5 text-xs">
				<div class="flex flex-wrap items-center gap-2">
					<span class="font-bold uppercase" style="color: var(--c-subtext)">
						Last OS / Firmware Job (#{maintJob.id})
					</span>
					<StatusBadge
						tone={maintJob.state === 'succeeded' || maintJob.state === 'completed_no_reboot'
							? 'ok'
							: maintJob.state === 'failed'
								? 'crimson'
								: 'muted'}
						mono
					>
						{maintJob.state.replaceAll('_', ' ')}
					</StatusBadge>
					<span class="font-mono text-[11px]" style="color: var(--c-muted)">
						{maintJob.order.join(' · ')}
					</span>
				</div>
				<div class="flex items-center gap-2">
					<button
						type="button"
						class="inline-flex items-center gap-1 rounded-lg border px-2.5 py-1 text-[11px] font-medium transition hover:bg-white/5"
						style="border-color: var(--c-border); color: var(--c-subtext)"
						onclick={() => (showFinishedLogs = !showFinishedLogs)}
					>
						{#if logsExpanded}
							<ChevronUp class="h-3.5 w-3.5" /> Hide Logs
						{:else}
							<ChevronDown class="h-3.5 w-3.5" /> Show Logs
						{/if}
					</button>
					<button
						type="button"
						disabled={anyMaintBusy}
						class="inline-flex items-center gap-1 rounded-lg border px-2.5 py-1 text-[11px] font-medium transition hover:bg-white/5 disabled:opacity-45"
						style="border-color: var(--c-border); color: var(--c-muted)"
						onclick={clearMaintenanceJob}
					>
						<Trash2 class="h-3 w-3" /> Clear
					</button>
				</div>
			</section>
		{/if}

		{#if logsExpanded}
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
							{ctrl.status}{#if ctrl.needs_reboot && ctrl.status !== 'verified'} · REBOOT REQUIRED{/if}
						</span>
					</div>
					<div
						use:autoScroll={{ watch: ctrl.log.length, enabled: maintJob?.state === 'upgrading_controller' }}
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
	{/if}

	<StandalonePowerCard
		{fleetNodeNames}
		bind:busy={standalonePowerBusy}
		disabled={maintBusy || maintActive || maintJob?.state === 'awaiting_reboot'}
		onJob={(job) => (maintJob = job)}
	/>

	<PowerUpsPanel {active} />
