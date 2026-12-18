<script lang="ts">
	import { onMount } from 'svelte';
	import {
		Moon
	} from '@lucide/svelte';
	import { fetchJsonOrNull } from '$lib/api';
	import { cluster } from '$lib/stores/cluster.svelte';
	import type { QuietHoursStatus } from '$lib/types';
	import FleetMaintTab from '$lib/components/system/FleetMaintTab.svelte';
	import QuietHoursPanel from '$lib/components/system/QuietHoursPanel.svelte';
	import DoctorToolsPanel from '$lib/components/system/DoctorToolsPanel.svelte';
	import AuditConfigPanel from '$lib/components/system/AuditConfigPanel.svelte';
	import SettingsPanel from '$lib/components/system/SettingsPanel.svelte';

	let fleetStripNodes = $derived.by(() => {
		const nodes = cluster.sample?.nodes ?? {};
		const streamUp = cluster.connected;
		return Object.entries(nodes)
			.sort(([a], [b]) => a.localeCompare(b))
			.map(([name, n]) => ({
				name,
				reachable: streamUp && n.reachable,
				streamUp,
				temp: n.temperature,
				util: n.utilization,
				memUsedPct:
					n.memory_total != null && n.memory_total > 0 && n.memory_free != null
						? Math.round(((n.memory_total - n.memory_free) / n.memory_total) * 100)
						: null,
				error: !streamUp ? 'Uplink SSE disconnected' : (n.error ?? null)
			}));
	});

	let tab = $state<'maintenance' | 'quiet-hours' | 'doctor' | 'audit' | 'settings'>('maintenance');
	let visited = $state({
		'quiet-hours': false,
		doctor: false,
		audit: false,
		settings: false
	});
	let qhStatus = $state<QuietHoursStatus | null>(null);

	function selectTab(next: 'maintenance' | 'quiet-hours' | 'doctor' | 'audit' | 'settings') {
		tab = next;
		if (next !== 'maintenance') visited[next] = true;
	}

	onMount(async () => {
		const data = await fetchJsonOrNull<QuietHoursStatus>('/api/quiet-hours');
		if (data && !qhStatus) {
			qhStatus = data;
		}
	});
</script>

<div class="mx-auto max-w-7xl space-y-4 sm:space-y-5">
	<!-- Header -->
	<div class="flex flex-wrap items-center justify-between gap-2">
		<div>
			<h1 class="text-lg font-bold tracking-tight sm:text-xl" style="color: var(--c-text)">
				Maintenance &amp; System
			</h1>
			<p class="text-xs" style="color: var(--c-muted)">
				Fleet OS/firmware upgrades, scheduled Quiet Hours, preflight doctor diagnostics, companion tools, and audit timeline
			</p>
		</div>

		<div class="flex flex-wrap items-center gap-1 rounded-xl p-1 text-xs" style="background: var(--c-surface)">
			<button
				type="button"
				class="rounded-lg px-3 py-1.5 font-semibold transition"
				style="
					background: {tab === 'maintenance' ? 'var(--c-surface-alt)' : 'transparent'};
					color: {tab === 'maintenance' ? 'var(--c-accent)' : 'var(--c-muted)'};
				"
				onclick={() => selectTab('maintenance')}
			>
				Fleet Update
			</button>
			<button
				type="button"
				class="inline-flex items-center gap-1.5 rounded-lg px-3 py-1.5 font-semibold transition"
				style="
					background: {tab === 'quiet-hours' ? 'var(--c-surface-alt)' : 'transparent'};
					color: {tab === 'quiet-hours' ? 'var(--c-accent)' : 'var(--c-muted)'};
				"
				onclick={() => selectTab('quiet-hours')}
			>
				<Moon class="h-3.5 w-3.5" />
				Quiet Hours
				{#if qhStatus?.config.enabled}
					<span
						class="h-1.5 w-1.5 rounded-full"
						style="background: {qhStatus.in_window ? 'var(--c-cyan)' : 'var(--c-ok)'}"
					></span>
				{/if}
			</button>
			<button
				type="button"
				class="rounded-lg px-3 py-1.5 font-semibold transition"
				style="
					background: {tab === 'doctor' ? 'var(--c-surface-alt)' : 'transparent'};
					color: {tab === 'doctor' ? 'var(--c-accent)' : 'var(--c-muted)'};
				"
				onclick={() => selectTab('doctor')}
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
				onclick={() => selectTab('audit')}
			>
				Audit &amp; Config
			</button>
			<button
				type="button"
				class="rounded-lg px-3 py-1.5 font-semibold transition"
				style="
					background: {tab === 'settings' ? 'var(--c-surface-alt)' : 'transparent'};
					color: {tab === 'settings' ? 'var(--c-accent)' : 'var(--c-muted)'};
				"
				onclick={() => selectTab('settings')}
			>
				Settings
			</button>
		</div>
	</div>

	<!-- Live Fleet Node Liveness Strip -->
	{#if fleetStripNodes.length > 0}
		<div class="grid grid-cols-2 gap-2 sm:grid-cols-4">
			{#each fleetStripNodes as node (node.name)}
				{@const dotColor = !node.streamUp
					? 'var(--c-amber)'
					: node.reachable
						? 'var(--c-ok)'
						: 'var(--c-crimson)'}
				{@const statusLabel = !node.streamUp
					? 'uplink offline'
					: node.reachable
						? 'online'
						: 'offline'}
				<div
					class="cockpit-card flex items-center justify-between gap-2 px-3 py-2 text-xs"
					style="border-color: {node.reachable ? 'var(--c-border)' : `color-mix(in srgb, ${dotColor} 55%, var(--c-border))`}"
					title={node.error ? `${node.name}: ${node.error}` : `${node.name} ${statusLabel}`}
				>
					<div class="flex min-w-0 items-center gap-2">
						<span
							class="h-2.5 w-2.5 shrink-0 rounded-full {node.reachable ? '' : 'animate-pulse'}"
							style="background: {dotColor}; box-shadow: 0 0 8px {dotColor}"
						></span>
						<div class="min-w-0">
							<div class="truncate font-mono font-bold" style="color: var(--c-text)">
								{node.name}
							</div>
							<div class="font-mono text-[10px]" style="color: {dotColor}">
								{statusLabel}
							</div>
						</div>
					</div>
					{#if node.reachable}
						<div class="shrink-0 text-right font-mono text-[10px]" style="color: var(--c-muted)">
							{#if node.memUsedPct != null}
								<div>{node.memUsedPct}% RAM{#if node.util != null} · {Math.round(node.util)}% GPU{/if}</div>
							{:else if node.util != null}
								<div>{Math.round(node.util)}% GPU</div>
							{/if}
							{#if node.temp != null}
								<div>{Math.round(node.temp)}°C</div>
							{/if}
						</div>
					{/if}
				</div>
			{/each}
		</div>
	{/if}

	<div class={tab === 'maintenance' ? 'space-y-4 sm:space-y-5' : 'hidden'}>
		<FleetMaintTab active={tab === 'maintenance'} />
	</div>
	{#if visited['quiet-hours']}
		<div class={tab === 'quiet-hours' ? 'space-y-4 sm:space-y-5' : 'hidden'}>
			<QuietHoursPanel bind:qhStatus active={tab === 'quiet-hours'} />
		</div>
	{/if}
	{#if visited.doctor}
		<div class={tab === 'doctor' ? 'space-y-4 sm:space-y-5' : 'hidden'}>
			<DoctorToolsPanel />
		</div>
	{/if}
	{#if visited.audit}
		<div class={tab === 'audit' ? 'space-y-4 sm:space-y-5' : 'hidden'}>
			<AuditConfigPanel active={tab === 'audit'} />
		</div>
	{/if}
	{#if visited.settings}
		<div class={tab === 'settings' ? 'space-y-4 sm:space-y-5' : 'hidden'}>
			<SettingsPanel active={tab === 'settings'} />
		</div>
	{/if}
</div>
