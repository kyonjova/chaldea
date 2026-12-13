<script lang="ts">
	import { onMount, untrack } from 'svelte';
	import { subscribeNodeLogs } from '$lib/sse';
	import {
		AlertTriangle,
		Link2,
		Play,
		Power,
		RefreshCw,
		Square,
		Unlink2
	} from '@lucide/svelte';
	import { cluster } from '$lib/stores/cluster.svelte';
	import type { MaintenanceJob } from '$lib/types';
	import { statusColor } from './helpers';
	import FlareUpdatePanel from './FlareUpdatePanel.svelte';
	import PowerUpsPanel from './PowerUpsPanel.svelte';

	let { active = true }: { active?: boolean } = $props();

	// Maintenance & Fleet Power state
	let maintJob = $state<MaintenanceJob | null>(null);
	let maintBusy = $state(false);
	let forceUpdate = $state(false);
	let powerForce = $state(false);
	let powerTargetAll = $state(true);
	let powerSelectedNodes = $state<string[]>([]);
	let powerConfirmAction = $state<'reboot' | 'shutdown' | null>(null);
	let gateConfirmShutdown = $state(false);
	let mobileMaintNode = $state<string>('');
	let syncScrollEnabled = $state(true);
	let hoveredPeer = $state<string | null>(null);
	let syncSlider = $state(1000);
	let syncingNow = false;
	let peerEls: Record<string, HTMLDivElement | null> = {};
	let controllerEl = $state<HTMLDivElement | null>(null);

	let maintEs: EventSource | null = null;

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
			const res = await fetch('/api/fleet/down', { method: 'POST' });
			const data = (await res.json().catch(() => ({}))) as {
				already_idle?: boolean;
				message?: string;
				stopping_groups?: string[];
				stopping_services?: string[];
				active_workloads?: string[];
				error?: string;
			};
			if (!res.ok) {
				if (Array.isArray(data.active_workloads) && data.active_workloads.length > 0) {
					fleetDownActiveNotice = data.active_workloads;
					cluster.pushToast(
						'err',
						`Active workloads blocked Down Fleet: ${data.active_workloads.join('; ')}`
					);
				} else {
					cluster.pushToast('err', data.error || `Down Fleet failed (${res.status})`);
				}
				return;
			}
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

	async function loadMaintenance() {
		const res = await fetch('/api/maintenance');
		if (res.ok) {
			const data = (await res.json()) as { job?: MaintenanceJob | null };
			maintJob = data.job ?? null;
		}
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
		gateConfirmShutdown = false;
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

	async function confirmPostUpgradeShutdown() {
		maintBusy = true;
		gateConfirmShutdown = false;
		try {
			const res = await fetch('/api/maintenance/shutdown', {
				method: 'POST',
				headers: { 'Content-Type': 'application/json' },
				body: '{}'
			});
			const data = (await res.json().catch(() => ({}))) as { error?: string; job?: MaintenanceJob };
			if (!res.ok) {
				cluster.pushToast('err', data.error || 'Shutdown failed');
				return;
			}
			if (data.job) maintJob = data.job;
			cluster.pushToast('warn', 'Shutting down peers first, then controller');
		} finally {
			maintBusy = false;
		}
	}

	function togglePowerNode(name: string) {
		if (powerSelectedNodes.includes(name)) {
			powerSelectedNodes = powerSelectedNodes.filter((n) => n !== name);
		} else {
			powerSelectedNodes = [...powerSelectedNodes, name];
		}
		powerConfirmAction = null;
	}

	async function executeStandalonePower(action: 'reboot' | 'shutdown') {
		maintBusy = true;
		powerConfirmAction = null;
		try {
			const payload: { nodes?: string[]; force: boolean } = { force: powerForce };
			if (!powerTargetAll) {
				if (powerSelectedNodes.length === 0) {
					cluster.pushToast('err', 'Select at least one Spark node first');
					return;
				}
				payload.nodes = powerSelectedNodes;
			}
			const res = await fetch(`/api/maintenance/${action}`, {
				method: 'POST',
				headers: { 'Content-Type': 'application/json' },
				body: JSON.stringify(payload)
			});
			const data = (await res.json().catch(() => ({}))) as { error?: string; job?: MaintenanceJob };
			if (!res.ok) {
				cluster.pushToast('err', data.error || `${action} refused (${res.status})`);
				return;
			}
			if (data.job) maintJob = data.job;
			const targetDesc = powerTargetAll
				? 'fleet (peers first, controller last)'
				: powerSelectedNodes.join(', ');
			cluster.pushToast(
				'warn',
				action === 'reboot' ? `Rebooting ${targetDesc}` : `Shutting down ${targetDesc}`
			);
		} finally {
			maintBusy = false;
		}
	}

	async function cancelMaintenance() {
		await fetch('/api/maintenance/cancel', { method: 'POST' });
		cluster.pushToast('warn', 'Maintenance cancellation requested');
	}

	onMount(() => {
		void loadMaintenance();
	});

	$effect(() => {
		if (!active) return;
		untrack(() => connectMaintStream());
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
				{#if fleetDownConfirm && fleetHasWorkloads}
					<div class="flex shrink-0 flex-wrap items-center gap-2">
						<button
							type="button"
							class="inline-flex min-h-9 items-center gap-1.5 rounded-xl px-3.5 text-xs font-semibold transition hover:brightness-110 disabled:opacity-45"
							style="background: var(--c-amber); color: var(--c-bg)"
							disabled={fleetDownBusy}
							onclick={downFleet}
						>
							<Square class="h-3.5 w-3.5" />
							{fleetDownBusy
								? 'Unloading…'
								: `Confirm Down (${[...runningFlareNames, ...runningControllableServices].join(', ')})`}
						</button>
						<button
							type="button"
							class="min-h-9 rounded-xl border px-3 text-xs font-medium"
							style="border-color: var(--c-border); color: var(--c-muted)"
							disabled={fleetDownBusy}
							onclick={() => (fleetDownConfirm = false)}
						>
							Cancel
						</button>
					</div>
				{:else}
					<button
						type="button"
						class="inline-flex min-h-9 shrink-0 items-center gap-1.5 rounded-xl border px-3.5 text-xs font-semibold transition hover:bg-white/5 disabled:opacity-45"
						style="border-color: var(--c-amber); color: var(--c-amber)"
						disabled={fleetDownBusy || !fleetHasWorkloads}
						title="Gracefully unload all idle Flare models and controllable services (refuses if any workload is actively serving)"
						onclick={() => (fleetDownConfirm = true)}
					>
						<Square class="h-3.5 w-3.5" />
						{fleetDownBusy ? 'Checking…' : 'Down Fleet'}
					</button>
				{/if}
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
							disabled={maintBusy}
							onclick={dismissReboot}
						>
							Dismiss (Keep Online)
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
						{#if gateConfirmShutdown}
							<button
								type="button"
								class="inline-flex min-h-10 items-center gap-1.5 rounded-xl px-4 text-xs font-semibold transition hover:brightness-110"
								style="background: var(--c-crimson); color: var(--c-bg)"
								disabled={maintBusy}
								onclick={confirmPostUpgradeShutdown}
							>
								<Power class="h-3.5 w-3.5" />
								Confirm Shutdown
							</button>
							<button
								type="button"
								class="min-h-10 rounded-xl border px-3 text-xs font-medium"
								style="border-color: var(--c-border); color: var(--c-muted)"
								onclick={() => (gateConfirmShutdown = false)}
							>
								Cancel
							</button>
						{:else}
							<button
								type="button"
								class="inline-flex min-h-10 items-center gap-1.5 rounded-xl border px-3.5 text-xs font-semibold transition hover:bg-white/5"
								style="border-color: var(--c-crimson); color: var(--c-crimson)"
								disabled={maintBusy}
								onclick={() => (gateConfirmShutdown = true)}
							>
								<Power class="h-3.5 w-3.5" />
								Shutdown Fleet
							</button>
						{/if}
					</div>
				</div>
			{/if}
		</section>

	<FlareUpdatePanel {maintActive} {active} />

		<!-- Decoupled Standalone Fleet & Node Power Controls -->
		<section class="cockpit-card space-y-3 p-4">
			<div class="flex flex-col justify-between gap-3 sm:flex-row sm:items-start">
				<div class="space-y-1">
					<div class="flex items-center gap-2">
						<Power class="h-4 w-4" style="color: var(--c-amber)" />
						<span class="text-xs font-bold tracking-wider uppercase" style="color: var(--c-accent)">
							Fleet Power Controls (Reboot &amp; Shutdown)
						</span>
					</div>
					<p class="text-xs" style="color: var(--c-muted)">
						Independently reboot or cleanly power off individual Sparks or the full fleet without running an OS upgrade.
						Always executes <strong style="color: var(--c-subtext)">peers first → controller last</strong> and refuses while models or services are active unless forced.
					</p>
				</div>

				<div class="flex flex-wrap items-center gap-2">
					<label class="flex cursor-pointer items-center gap-1.5 text-xs select-none" style="color: var(--c-muted)">
						<input type="checkbox" bind:checked={powerForce} class="accent-[var(--c-accent)]" />
						<span>Force while serving</span>
					</label>
				</div>
			</div>

			<div class="flex flex-col justify-between gap-3 rounded-xl border p-3 sm:flex-row sm:items-center" style="background: var(--c-bg); border-color: color-mix(in srgb, var(--c-border) 40%, transparent)">
				<div class="space-y-2 text-xs">
					<div class="flex flex-wrap items-center gap-2">
						<button
							type="button"
							class="rounded-lg border px-2.5 py-1 font-semibold transition"
							style="
								background: {powerTargetAll ? 'color-mix(in srgb, var(--c-accent) 16%, var(--c-surface))' : 'transparent'};
								border-color: {powerTargetAll ? 'var(--c-accent)' : 'var(--c-border)'};
								color: {powerTargetAll ? 'var(--c-accent)' : 'var(--c-muted)'};
							"
							onclick={() => {
								powerTargetAll = true;
								powerConfirmAction = null;
							}}
						>
							Full Fleet
						</button>
						<button
							type="button"
							class="rounded-lg border px-2.5 py-1 font-semibold transition"
							style="
								background: {!powerTargetAll ? 'color-mix(in srgb, var(--c-accent) 16%, var(--c-surface))' : 'transparent'};
								border-color: {!powerTargetAll ? 'var(--c-accent)' : 'var(--c-border)'};
								color: {!powerTargetAll ? 'var(--c-accent)' : 'var(--c-muted)'};
							"
							onclick={() => {
								powerTargetAll = false;
								powerConfirmAction = null;
							}}
						>
							Select Spark(s)
						</button>
					</div>

					{#if !powerTargetAll}
						<div class="flex flex-wrap gap-1.5 pt-1">
							{#each fleetNodeNames as nodeName (nodeName)}
								{@const picked = powerSelectedNodes.includes(nodeName)}
								<button
									type="button"
									class="rounded-lg border px-2.5 py-1 font-mono text-[11px] font-semibold transition"
									style="
										background: {picked ? 'color-mix(in srgb, var(--c-cyan) 18%, var(--c-surface))' : 'var(--c-surface)'};
										border-color: {picked ? 'var(--c-cyan)' : 'color-mix(in srgb, var(--c-border) 50%, transparent)'};
										color: {picked ? 'var(--c-cyan)' : 'var(--c-muted)'};
									"
									onclick={() => togglePowerNode(nodeName)}
								>
									{nodeName}
								</button>
							{/each}
							{#if fleetNodeNames.length === 0}
								<span class="text-[11px]" style="color: var(--c-muted)">Waiting for cluster node list…</span>
							{/if}
						</div>
					{/if}
				</div>

				<div class="flex shrink-0 flex-wrap items-center gap-2">
					{#if powerConfirmAction === 'reboot'}
						<button
							type="button"
							class="inline-flex min-h-9 items-center gap-1.5 rounded-xl px-3.5 text-xs font-semibold transition hover:brightness-110 disabled:opacity-45"
							style="background: var(--c-amber); color: var(--c-bg)"
							disabled={maintBusy || maintActive || maintJob?.state === 'awaiting_reboot'}
							onclick={() => executeStandalonePower('reboot')}
						>
							<Power class="h-3.5 w-3.5" />
							Confirm Reboot {powerTargetAll ? 'Fleet' : `(${powerSelectedNodes.length})`}
						</button>
						<button
							type="button"
							class="min-h-9 rounded-xl border px-3 text-xs font-medium"
							style="border-color: var(--c-border); color: var(--c-muted)"
							onclick={() => (powerConfirmAction = null)}
						>
							Cancel
						</button>
					{:else if powerConfirmAction === 'shutdown'}
						<button
							type="button"
							class="inline-flex min-h-9 items-center gap-1.5 rounded-xl px-3.5 text-xs font-semibold transition hover:brightness-110 disabled:opacity-45"
							style="background: var(--c-crimson); color: var(--c-bg)"
							disabled={maintBusy || maintActive || maintJob?.state === 'awaiting_reboot'}
							onclick={() => executeStandalonePower('shutdown')}
						>
							<Power class="h-3.5 w-3.5" />
							Confirm Shutdown {powerTargetAll ? 'Fleet' : `(${powerSelectedNodes.length})`}
						</button>
						<button
							type="button"
							class="min-h-9 rounded-xl border px-3 text-xs font-medium"
							style="border-color: var(--c-border); color: var(--c-muted)"
							onclick={() => (powerConfirmAction = null)}
						>
							Cancel
						</button>
					{:else}
						<button
							type="button"
							class="inline-flex min-h-9 items-center gap-1.5 rounded-xl border px-3.5 text-xs font-semibold transition hover:bg-white/5 disabled:opacity-45"
							style="border-color: var(--c-amber); color: var(--c-amber)"
							disabled={maintBusy || maintActive || maintJob?.state === 'awaiting_reboot' || (!powerTargetAll && powerSelectedNodes.length === 0)}
							onclick={() => (powerConfirmAction = 'reboot')}
						>
							<Power class="h-3.5 w-3.5" />
							Reboot {powerTargetAll ? 'Fleet' : 'Selected'}
						</button>
						<button
							type="button"
							class="inline-flex min-h-9 items-center gap-1.5 rounded-xl border px-3.5 text-xs font-semibold transition hover:bg-white/5 disabled:opacity-45"
							style="border-color: var(--c-crimson); color: var(--c-crimson)"
							disabled={maintBusy || maintActive || maintJob?.state === 'awaiting_reboot' || (!powerTargetAll && powerSelectedNodes.length === 0)}
							onclick={() => (powerConfirmAction = 'shutdown')}
						>
							<Power class="h-3.5 w-3.5" />
							Shutdown {powerTargetAll ? 'Fleet' : 'Selected'}
						</button>
					{/if}
				</div>
			</div>
		</section>

	<PowerUpsPanel {active} />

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
