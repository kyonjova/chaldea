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
	<div>
		<h1 class="text-lg font-bold tracking-tight sm:text-xl" style="color: var(--c-text)">
			Maintenance &amp; System
		</h1>
		<p class="text-xs" style="color: var(--c-muted)">
			Fleet OS/firmware upgrades, scheduled Quiet Hours, preflight doctor diagnostics, companion tools, and audit timeline
		</p>
	</div>

	<!-- Canvas-first Underline Tab Bar -->
	<nav
		class="flex flex-wrap items-center gap-x-4 gap-y-1 border-b text-xs sm:flex-nowrap sm:gap-5 sm:overflow-x-auto"
		style="border-color: color-mix(in srgb, var(--c-border) 40%, transparent)"
		aria-label="System sections"
	>
		<button
			type="button"
			aria-current={tab === 'maintenance' ? 'page' : undefined}
			class="-mb-px shrink-0 border-b-2 pb-2.5 pt-1 font-semibold transition"
			style="
				border-color: {tab === 'maintenance' ? 'var(--c-accent)' : 'transparent'};
				color: {tab === 'maintenance' ? 'var(--c-accent)' : 'var(--c-muted)'};
			"
			onclick={() => selectTab('maintenance')}
		>
			Fleet Update
		</button>
		<button
			type="button"
			aria-current={tab === 'quiet-hours' ? 'page' : undefined}
			class="-mb-px inline-flex shrink-0 items-center gap-1.5 border-b-2 pb-2.5 pt-1 font-semibold transition"
			style="
				border-color: {tab === 'quiet-hours' ? 'var(--c-accent)' : 'transparent'};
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
			aria-current={tab === 'doctor' ? 'page' : undefined}
			class="-mb-px shrink-0 border-b-2 pb-2.5 pt-1 font-semibold transition"
			style="
				border-color: {tab === 'doctor' ? 'var(--c-accent)' : 'transparent'};
				color: {tab === 'doctor' ? 'var(--c-accent)' : 'var(--c-muted)'};
			"
			onclick={() => selectTab('doctor')}
		>
			Doctor &amp; Tools
		</button>
		<button
			type="button"
			aria-current={tab === 'audit' ? 'page' : undefined}
			class="-mb-px shrink-0 border-b-2 pb-2.5 pt-1 font-semibold transition"
			style="
				border-color: {tab === 'audit' ? 'var(--c-accent)' : 'transparent'};
				color: {tab === 'audit' ? 'var(--c-accent)' : 'var(--c-muted)'};
			"
			onclick={() => selectTab('audit')}
		>
			Audit &amp; Config
		</button>
		<button
			type="button"
			aria-current={tab === 'settings' ? 'page' : undefined}
			class="-mb-px shrink-0 border-b-2 pb-2.5 pt-1 font-semibold transition"
			style="
				border-color: {tab === 'settings' ? 'var(--c-accent)' : 'transparent'};
				color: {tab === 'settings' ? 'var(--c-accent)' : 'var(--c-muted)'};
			"
			onclick={() => selectTab('settings')}
		>
			Settings
		</button>
	</nav>

	<!-- Live Fleet Node Liveness Strip (Flat Canvas Bar, operational tabs only) -->
	{#if fleetStripNodes.length > 0 && (tab === 'maintenance' || tab === 'quiet-hours' || tab === 'doctor')}
		<div
			class="grid grid-cols-1 gap-x-4 gap-y-2 border-b pb-3 sm:grid-cols-2 lg:grid-cols-4"
			style="border-color: color-mix(in srgb, var(--c-border) 35%, transparent)"
		>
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
					class="flex min-w-0 items-center justify-between gap-2 text-xs"
					title={node.error ? `${node.name}: ${node.error}` : `${node.name} ${statusLabel}`}
				>
					<div class="flex min-w-0 items-center gap-2">
						<span
							class="h-2 w-2 shrink-0 rounded-full {node.reachable ? '' : 'animate-pulse'}"
							style="background: {dotColor}"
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
						<div class="tabular shrink-0 text-right font-mono text-[10px] sm:text-right" style="color: var(--c-muted)">
							{#if node.memUsedPct != null}
								<div>
									{node.memUsedPct}% RAM{#if node.util != null} · {Math.round(node.util)}% GPU{/if}{#if node.temp != null}<span class="sm:hidden"> · {Math.round(node.temp)}°C</span>{/if}
								</div>
							{:else if node.util != null}
								<div>
									{Math.round(node.util)}% GPU{#if node.temp != null}<span class="sm:hidden"> · {Math.round(node.temp)}°C</span>{/if}
								</div>
							{:else if node.temp != null}
								<div class="sm:hidden">{Math.round(node.temp)}°C</div>
							{/if}
							{#if node.temp != null}
								<div class="hidden sm:block">{Math.round(node.temp)}°C</div>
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
