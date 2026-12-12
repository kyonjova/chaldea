<script lang="ts">
	import { onDestroy, onMount } from 'svelte';
	import {
		BatteryCharging,
		RefreshCw,
		Zap
	} from '@lucide/svelte';
	import { cluster } from '$lib/stores/cluster.svelte';
	import type { AuroraPowerJob, AuroraPowerStatus, UplinkUpsStatus } from '$lib/types';

	// UPS & Aurora Wake / Graceful Power-Cycle state
	let auroraPower = $state<AuroraPowerStatus | null>(null);
	let uplinkUps = $state<UplinkUpsStatus | null>(null);
	let upsBusy = $state(false);
	let wakeConfirm = $state(false);
	let cycleConfirm = $state(false);
	let cycleBusyPrompt = $state<{
		error: string;
		active_groups: string[];
		active_services: string[];
	} | null>(null);
	let powerPollTimer: ReturnType<typeof setInterval> | null = null;

	let primaryPowerTarget = $derived(auroraPower?.targets?.[0] ?? null);
	let powerJobActive = $derived(
		Boolean(auroraPower?.job && !['succeeded', 'failed'].includes(auroraPower.job.phase))
	);

	async function loadUpsAndPower() {
		const [pRes, uRes] = await Promise.all([
			fetch('/api/aurora/power').catch(() => null),
			fetch('/api/ups').catch(() => null)
		]);
		if (pRes?.ok) {
			auroraPower = (await pRes.json()) as AuroraPowerStatus;
			if (auroraPower.job && !['succeeded', 'failed'].includes(auroraPower.job.phase)) {
				ensurePowerPolling();
			}
		}
		if (uRes?.ok) {
			uplinkUps = (await uRes.json()) as UplinkUpsStatus;
		}
	}

	function ensurePowerPolling() {
		if (powerPollTimer) return;
		powerPollTimer = setInterval(async () => {
			const res = await fetch('/api/aurora/power').catch(() => null);
			if (res?.ok) {
				auroraPower = (await res.json()) as AuroraPowerStatus;
				if (!auroraPower.job || ['succeeded', 'failed'].includes(auroraPower.job.phase)) {
					if (powerPollTimer) {
						clearInterval(powerPollTimer);
						powerPollTimer = null;
					}
					void loadUpsAndPower();
				}
			}
		}, 2000);
	}

	async function triggerAuroraWake() {
		upsBusy = true;
		wakeConfirm = false;
		try {
			const res = await fetch('/api/aurora/power/wake', {
				method: 'POST',
				headers: { 'Content-Type': 'application/json' },
				body: JSON.stringify({ target_id: primaryPowerTarget?.id })
			});
			const data = (await res.json().catch(() => ({}))) as {
				error?: string;
				job?: AuroraPowerJob;
			};
			if (!res.ok) {
				cluster.pushToast('err', data.error || `Wake refused (${res.status})`);
				return;
			}
			if (auroraPower && data.job) auroraPower = { ...auroraPower, job: data.job };
			cluster.pushToast('ok', 'UPS wake cycle dispatched — polling for Uplink boot');
			ensurePowerPolling();
		} finally {
			upsBusy = false;
		}
	}

	async function triggerGracefulPowerCycle(opts: { unloadFirst?: boolean; forceShutdown?: boolean } = {}) {
		upsBusy = true;
		cycleConfirm = false;
		try {
			const res = await fetch('/api/aurora/power/cycle', {
				method: 'POST',
				headers: { 'Content-Type': 'application/json' },
				body: JSON.stringify({
					target_id: primaryPowerTarget?.id,
					unload_first: Boolean(opts.unloadFirst),
					force_shutdown: Boolean(opts.forceShutdown)
				})
			});
			const data = (await res.json().catch(() => ({}))) as {
				error?: string;
				code?: string;
				active_groups?: string[];
				active_services?: string[];
				job?: AuroraPowerJob;
			};
			if (res.status === 409 && data.code === 'active_workloads') {
				cycleBusyPrompt = {
					error: data.error || 'Active workloads detected',
					active_groups: data.active_groups ?? [],
					active_services: data.active_services ?? []
				};
				return;
			}
			cycleBusyPrompt = null;
			if (!res.ok) {
				cluster.pushToast('err', data.error || `Power-cycle refused (${res.status})`);
				return;
			}
			if (auroraPower && data.job) auroraPower = { ...auroraPower, job: data.job };
			cluster.pushToast('warn', 'Graceful fleet power-cycle started (Shutdown → UPS Cycle → Boot)');
			ensurePowerPolling();
		} finally {
			upsBusy = false;
		}
	}

	function fmtRuntime(secs?: number | null): string {
		if (secs === null || secs === undefined) return '—';
		const mins = Math.floor(secs / 60);
		if (mins < 60) return `${mins}m`;
		const hrs = Math.floor(mins / 60);
		return `${hrs}h ${mins % 60}m`;
	}

	onMount(() => {
		void loadUpsAndPower();
	});

	onDestroy(() => {
		if (powerPollTimer) {
			clearInterval(powerPollTimer);
			powerPollTimer = null;
		}
	});
</script>

		<!-- UPS Telemetry, Battery Protection & Aurora Wake / Graceful Power-Cycle -->
		{#if auroraPower?.configured || uplinkUps?.enabled}
			{@const liveUps = primaryPowerTarget?.ups ?? null}
			{@const statusText = liveUps?.status_label ?? uplinkUps?.status_label ?? 'Configured'}
			{@const isOnBatt = Boolean(liveUps?.on_battery ?? uplinkUps?.on_battery)}
			{@const isStaleOrDown =
				(liveUps && liveUps.connection_state !== 'ok') ||
				(!liveUps && uplinkUps && uplinkUps.connection_state !== 'ok')}
			{@const charge = liveUps?.battery_charge ?? uplinkUps?.battery_charge}
			{@const loadPct = liveUps?.load_pct ?? uplinkUps?.load_pct}
			{@const loadW = liveUps?.estimated_load_w ?? uplinkUps?.estimated_load_w}
			{@const runtime = liveUps?.battery_runtime_secs ?? uplinkUps?.battery_runtime_secs}
			{@const model = liveUps?.model ?? uplinkUps?.model}
			<section class="cockpit-card space-y-3 p-4">
				<div class="flex flex-col justify-between gap-3 sm:flex-row sm:items-start">
					<div class="space-y-1.5">
						<div class="flex flex-wrap items-center gap-2">
							<BatteryCharging
								class="h-4 w-4"
								style="color: {isOnBatt ? 'var(--c-crimson)' : isStaleOrDown ? 'var(--c-amber)' : 'var(--c-ok)'}"
							/>
							<span class="text-xs font-bold tracking-wider uppercase" style="color: var(--c-accent)">
								UPS Battery Protection &amp; Wake ({model || primaryPowerTarget?.ups_name || uplinkUps?.ups_name || 'NUT'})
							</span>
							<span
								class="rounded-full px-2.5 py-0.5 font-mono text-[11px] font-semibold"
								style="
									background: color-mix(in srgb, {isOnBatt ? 'var(--c-crimson)' : isStaleOrDown ? 'var(--c-amber)' : 'var(--c-ok)'} 18%, transparent);
									color: {isOnBatt ? 'var(--c-crimson)' : isStaleOrDown ? 'var(--c-amber)' : 'var(--c-ok)'};
								"
							>
								{statusText}
							</span>
						</div>
						<div class="flex flex-wrap items-center gap-x-4 gap-y-1 font-mono text-[11px]" style="color: var(--c-subtext)">
							<span>Battery: <strong style="color: var(--c-text)">{charge ?? '—'}%</strong></span>
							<span>
								Load: <strong style="color: var(--c-text)">{loadPct ?? '—'}%{#if loadW !== null && loadW !== undefined} (~{loadW} W){/if}</strong>
							</span>
							<span>Est. Runtime: <strong style="color: var(--c-text)">{fmtRuntime(runtime)}</strong></span>
							{#if uplinkUps?.shutdown_in_seconds !== null && uplinkUps?.shutdown_in_seconds !== undefined}
								<span style="color: var(--c-crimson)">
									Auto-shutdown in {uplinkUps.shutdown_in_seconds}s
								</span>
							{/if}
							{#if uplinkUps?.restore_in_seconds !== null && uplinkUps?.restore_in_seconds !== undefined}
								<span style="color: var(--c-cyan)">
									Auto-resume in {uplinkUps.restore_in_seconds}s
								</span>
							{/if}
						</div>
						{#if uplinkUps?.enabled && uplinkUps.policy}
							<p class="text-[11px]" style="color: var(--c-muted)">
								Uplink policy: unload after {uplinkUps.policy.debounce_seconds}s on battery
								{#if uplinkUps.policy.shutdown_after_seconds > 0}
									· shutdown at {Math.round(uplinkUps.policy.shutdown_after_seconds / 60)}m (or ≤{uplinkUps.policy.low_battery_pct}%)
								{/if}
								· on restore: <code class="font-mono">{uplinkUps.policy.on_restore}</code>
							</p>
						{/if}
					</div>

					<div class="flex shrink-0 flex-wrap items-center gap-2">
						<button
							type="button"
							class="inline-flex min-h-9 items-center gap-1 rounded-xl border px-2.5 text-xs transition hover:bg-white/5"
							style="border-color: var(--c-border); color: var(--c-subtext)"
							onclick={loadUpsAndPower}
						>
							<RefreshCw class="h-3.5 w-3.5" />
							Refresh
						</button>

						{#if primaryPowerTarget?.can_wake}
							{#if !auroraPower?.uplink_online}
								{#if wakeConfirm}
									<button
										type="button"
										class="inline-flex min-h-9 items-center gap-1.5 rounded-xl px-3.5 text-xs font-semibold transition hover:brightness-110 disabled:opacity-45"
										style="background: var(--c-ok); color: var(--c-bg)"
										disabled={upsBusy || powerJobActive || isOnBatt || Boolean(isStaleOrDown)}
										onclick={triggerAuroraWake}
									>
										<Zap class="h-3.5 w-3.5" />
										Confirm Wake Fleet
									</button>
									<button
										type="button"
										class="min-h-9 rounded-xl border px-3 text-xs font-medium"
										style="border-color: var(--c-border); color: var(--c-muted)"
										onclick={() => (wakeConfirm = false)}
									>
										Cancel
									</button>
								{:else}
									<button
										type="button"
										class="inline-flex min-h-9 items-center gap-1.5 rounded-xl px-3.5 text-xs font-semibold transition hover:brightness-110 disabled:opacity-45"
										style="background: var(--c-ok); color: var(--c-bg)"
										disabled={upsBusy || powerJobActive || isOnBatt || Boolean(isStaleOrDown)}
										onclick={() => (wakeConfirm = true)}
									>
										<Zap class="h-3.5 w-3.5" />
										Wake Fleet (UPS Cycle)
									</button>
								{/if}
							{:else if cycleConfirm}
								<button
									type="button"
									class="inline-flex min-h-9 items-center gap-1.5 rounded-xl px-3.5 text-xs font-semibold transition hover:brightness-110 disabled:opacity-45"
									style="background: var(--c-amber); color: var(--c-bg)"
									disabled={upsBusy || powerJobActive || isOnBatt || Boolean(isStaleOrDown)}
									onclick={() => triggerGracefulPowerCycle()}
								>
									<Zap class="h-3.5 w-3.5" />
									Confirm Power-Cycle
								</button>
								<button
									type="button"
									class="min-h-9 rounded-xl border px-3 text-xs font-medium"
									style="border-color: var(--c-border); color: var(--c-muted)"
									onclick={() => (cycleConfirm = false)}
								>
									Cancel
								</button>
							{:else}
								<button
									type="button"
									class="inline-flex min-h-9 items-center gap-1.5 rounded-xl border px-3.5 text-xs font-semibold transition hover:bg-white/5 disabled:opacity-45"
									style="border-color: var(--c-cyan); color: var(--c-cyan)"
									disabled={upsBusy || powerJobActive || isOnBatt || Boolean(isStaleOrDown)}
									onclick={() => {
										cycleBusyPrompt = null;
										cycleConfirm = true;
									}}
								>
									<Zap class="h-3.5 w-3.5" />
									Graceful Power-Cycle Fleet
								</button>
							{/if}
						{/if}
					</div>
				</div>

				<!-- Active workload confirmation gate for Graceful Power-Cycle -->
				{#if cycleBusyPrompt}
					<div
						class="flex flex-col justify-between gap-3 rounded-xl border p-3 text-xs sm:flex-row sm:items-center"
						style="background: color-mix(in srgb, var(--c-amber) 12%, var(--c-bg)); border-color: var(--c-amber)"
					>
						<div class="space-y-1">
							<div class="font-bold" style="color: var(--c-text)">
								Active workloads running — how should Aurora shut down before cycling the UPS?
							</div>
							<p style="color: var(--c-subtext)">{cycleBusyPrompt.error}</p>
						</div>
						<div class="flex shrink-0 flex-wrap gap-2">
							<button
								type="button"
								class="inline-flex min-h-9 items-center gap-1.5 rounded-xl px-3.5 text-xs font-semibold"
								style="background: var(--c-cyan); color: var(--c-bg)"
								disabled={upsBusy}
								onclick={() => triggerGracefulPowerCycle({ unloadFirst: true })}
							>
								Unload First &amp; Cycle
							</button>
							<button
								type="button"
								class="inline-flex min-h-9 items-center gap-1.5 rounded-xl px-3.5 text-xs font-semibold"
								style="background: var(--c-crimson); color: var(--c-bg)"
								disabled={upsBusy}
								onclick={() => triggerGracefulPowerCycle({ forceShutdown: true })}
							>
								Force Shutdown &amp; Cycle
							</button>
							<button
								type="button"
								class="min-h-9 rounded-xl border px-3 text-xs font-medium"
								style="border-color: var(--c-border); color: var(--c-muted)"
								onclick={() => (cycleBusyPrompt = null)}
							>
								Cancel
							</button>
						</div>
					</div>
				{/if}

				<!-- Live Aurora Power Job Progress -->
				{#if auroraPower?.job}
					<div class="space-y-1.5 rounded-xl border p-3 font-mono text-[11px]" style="background: var(--c-bg); border-color: color-mix(in srgb, var(--c-border) 40%, transparent)">
						<div class="flex items-center justify-between gap-2">
							<span class="font-semibold uppercase" style="color: var(--c-text)">
								{auroraPower.job.kind.replaceAll('_', ' ')} · {auroraPower.job.phase.replaceAll('_', ' ')}
							</span>
							{#if auroraPower.job.error}
								<span style="color: var(--c-crimson)">{auroraPower.job.error}</span>
							{/if}
						</div>
						{#each auroraPower.job.log as line, idx (idx)}
							<div style="color: var(--c-subtext)">{line}</div>
						{/each}
					</div>
				{/if}
			</section>
		{/if}
