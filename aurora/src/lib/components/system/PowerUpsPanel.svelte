<script lang="ts">
	import { onMount } from 'svelte';
	import {
		BatteryCharging,
		RefreshCw,
		Zap
	} from '@lucide/svelte';
	import { apiPost, fetchJsonOrNull } from '$lib/api';
	import ArmedConfirmButton from '$lib/components/ArmedConfirmButton.svelte';
	import { cluster } from '$lib/stores/cluster.svelte';
	import type { AuroraPowerJob, AuroraPowerStatus, UplinkUpsStatus } from '$lib/types';

	let { active = true }: { active?: boolean } = $props();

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

	let primaryPowerTarget = $derived(
		auroraPower?.targets?.find((t) => t.scope === 'fleet') ?? null
	);
	let powerJobActive = $derived(
		Boolean(auroraPower?.job && !['succeeded', 'failed'].includes(auroraPower.job.phase))
	);

	async function loadUpsAndPower() {
		const [pData, uData] = await Promise.all([
			fetchJsonOrNull<AuroraPowerStatus>('/api/aurora/power'),
			fetchJsonOrNull<UplinkUpsStatus>('/api/ups')
		]);
		if (pData) auroraPower = pData;
		if (uData) uplinkUps = uData;
	}

	async function triggerAuroraWake() {
		upsBusy = true;
		wakeConfirm = false;
		try {
			const res = await apiPost<{ job?: AuroraPowerJob }>(
				'/api/aurora/power/wake',
				{ target_id: primaryPowerTarget?.id },
				{ fallbackError: 'Wake refused' }
			);
			if (!res.ok) {
				cluster.pushToast('err', res.error);
				return;
			}
			if (auroraPower && res.data.job) auroraPower = { ...auroraPower, job: res.data.job };
			cluster.pushToast('ok', 'UPS wake cycle dispatched — polling for Uplink boot');
		} finally {
			upsBusy = false;
		}
	}

	async function triggerGracefulPowerCycle(opts: { unloadFirst?: boolean; forceShutdown?: boolean } = {}) {
		upsBusy = true;
		cycleConfirm = false;
		try {
			const res = await apiPost<{
				code?: string;
				active_groups?: string[];
				active_services?: string[];
				job?: AuroraPowerJob;
			}>(
				'/api/aurora/power/cycle',
				{
					target_id: primaryPowerTarget?.id,
					unload_first: Boolean(opts.unloadFirst),
					force_shutdown: Boolean(opts.forceShutdown)
				},
				{ fallbackError: 'Power-cycle refused' }
			);
			if (!res.ok) {
				if (res.status === 409 && res.data.code === 'active_workloads') {
					cycleBusyPrompt = {
						error: res.data.error || 'Active workloads detected',
						active_groups: res.data.active_groups ?? [],
						active_services: res.data.active_services ?? []
					};
					return;
				}
				cycleBusyPrompt = null;
				cluster.pushToast('err', res.error);
				return;
			}
			cycleBusyPrompt = null;
			if (auroraPower && res.data.job) auroraPower = { ...auroraPower, job: res.data.job };
			cluster.pushToast('warn', 'Graceful fleet power-cycle started (Shutdown → UPS Cycle → Boot)');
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

	$effect(() => {
		if (!active || !powerJobActive) return;
		let cancelled = false;
		const timer = setInterval(async () => {
			const next = await fetchJsonOrNull<AuroraPowerStatus>('/api/aurora/power');
			if (cancelled || !next) return;
			auroraPower = next;
			if (!next.job || ['succeeded', 'failed'].includes(next.job.phase)) {
				void loadUpsAndPower();
			}
		}, 2000);
		return () => {
			cancelled = true;
			clearInterval(timer);
		};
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
								class="inline-flex items-center gap-1.5 font-mono text-[11px] font-semibold"
								style="color: {isOnBatt ? 'var(--c-crimson)' : isStaleOrDown ? 'var(--c-amber)' : 'var(--c-ok)'}"
							>
								<span
									class="h-1.5 w-1.5 rounded-full"
									style="background: {isOnBatt ? 'var(--c-crimson)' : isStaleOrDown ? 'var(--c-amber)' : 'var(--c-ok)'}"
								></span>
								{statusText}
							</span>
						</div>
						<div class="tabular flex flex-wrap items-center gap-x-4 gap-y-1 font-mono text-[11px]" style="color: var(--c-subtext)">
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
							<p class="tabular text-[11px]" style="color: var(--c-muted)">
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
							class="inline-flex min-h-8 items-center gap-1.5 rounded-md px-2.5 text-xs font-medium transition hover:bg-[color-mix(in_srgb,var(--c-text)_8%,transparent)]"
							style="color: var(--c-subtext)"
							onclick={loadUpsAndPower}
						>
							<RefreshCw class="h-3.5 w-3.5" />
							Refresh
						</button>

						{#if primaryPowerTarget?.can_wake}
							{#if !auroraPower?.uplink_online}
								<ArmedConfirmButton
									bind:armed={wakeConfirm}
									label="Wake Fleet (UPS Cycle)"
									confirmLabel="Confirm Wake Fleet"
									tone="ok"
									idleVariant="solid"
									disabled={upsBusy || powerJobActive || isOnBatt || Boolean(isStaleOrDown)}
									onconfirm={triggerAuroraWake}
								>
									{#snippet icon()}<Zap class="h-3.5 w-3.5" />{/snippet}
								</ArmedConfirmButton>
							{:else}
								<ArmedConfirmButton
									bind:armed={cycleConfirm}
									label="Graceful Power-Cycle Fleet"
									confirmLabel="Confirm Power-Cycle"
									tone="amber"
									idleTone="cyan"
									disabled={upsBusy || powerJobActive || isOnBatt || Boolean(isStaleOrDown)}
									onarm={() => (cycleBusyPrompt = null)}
									onconfirm={() => triggerGracefulPowerCycle()}
								>
									{#snippet icon()}<Zap class="h-3.5 w-3.5" />{/snippet}
								</ArmedConfirmButton>
							{/if}
						{/if}
					</div>
				</div>

				<!-- Active workload confirmation gate for Graceful Power-Cycle -->
				{#if cycleBusyPrompt}
					<div
						class="flex flex-col justify-between gap-3 border-t pt-3 text-xs sm:flex-row sm:items-center"
						style="border-color: color-mix(in srgb, var(--c-amber) 45%, transparent)"
					>
						<div class="space-y-1">
							<div class="font-bold" style="color: var(--c-amber)">
								Active workloads running — how should Aurora shut down before cycling the UPS?
							</div>
							<p style="color: var(--c-subtext)">{cycleBusyPrompt.error}</p>
						</div>
						<div class="flex shrink-0 flex-wrap items-center gap-2">
							<button
								type="button"
								class="inline-flex min-h-8 items-center gap-1.5 rounded-md px-3 text-xs font-semibold transition hover:brightness-110 disabled:opacity-50"
								style="background: var(--c-cyan); color: var(--c-bg)"
								disabled={upsBusy}
								onclick={() => triggerGracefulPowerCycle({ unloadFirst: true })}
							>
								Unload First &amp; Cycle
							</button>
							<button
								type="button"
								class="inline-flex min-h-8 items-center gap-1.5 rounded-md px-3 text-xs font-semibold transition hover:bg-[color-mix(in_srgb,var(--c-crimson)_14%,transparent)] disabled:opacity-50"
								style="color: var(--c-crimson)"
								disabled={upsBusy}
								onclick={() => triggerGracefulPowerCycle({ forceShutdown: true })}
							>
								Force Shutdown &amp; Cycle
							</button>
							<button
								type="button"
								class="min-h-8 rounded-md px-2.5 text-xs font-medium transition hover:bg-[color-mix(in_srgb,var(--c-text)_8%,transparent)]"
								style="color: var(--c-muted)"
								onclick={() => (cycleBusyPrompt = null)}
							>
								Cancel
							</button>
						</div>
					</div>
				{/if}

				<!-- Live Aurora Power Job Progress -->
				{#if auroraPower?.job}
					<div
						class="space-y-1.5 border-t pt-3 font-mono text-[11px]"
						style="border-color: color-mix(in srgb, var(--c-border) 35%, transparent)"
					>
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
