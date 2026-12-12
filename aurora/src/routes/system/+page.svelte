<script lang="ts">
	import { onMount } from 'svelte';
	import {
		Moon
	} from '@lucide/svelte';
	import type { QuietHoursStatus } from '$lib/types';
	import FleetMaintTab from '$lib/components/system/FleetMaintTab.svelte';
	import QuietHoursPanel from '$lib/components/system/QuietHoursPanel.svelte';
	import DoctorToolsPanel from '$lib/components/system/DoctorToolsPanel.svelte';
	import AuditConfigPanel from '$lib/components/system/AuditConfigPanel.svelte';

	let tab = $state<'maintenance' | 'quiet-hours' | 'doctor' | 'audit'>('maintenance');
	let visited = $state({
		maintenance: true,
		'quiet-hours': false,
		doctor: false,
		audit: false
	});
	let qhStatus = $state<QuietHoursStatus | null>(null);

	function selectTab(next: 'maintenance' | 'quiet-hours' | 'doctor' | 'audit') {
		tab = next;
		visited[next] = true;
	}

	onMount(async () => {
		const res = await fetch('/api/quiet-hours').catch(() => null);
		if (res?.ok && !qhStatus) {
			qhStatus = (await res.json()) as QuietHoursStatus;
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
		</div>
	</div>


	{#if visited.maintenance}
		<div class={tab === 'maintenance' ? 'space-y-4 sm:space-y-5' : 'hidden'}>
			<FleetMaintTab active={tab === 'maintenance'} />
		</div>
	{/if}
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
</div>
