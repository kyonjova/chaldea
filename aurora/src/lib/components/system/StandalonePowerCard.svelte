<script lang="ts">
	import { Power } from '@lucide/svelte';
	import { apiPost } from '$lib/api';
	import { cluster } from '$lib/stores/cluster.svelte';
	import type { MaintenanceJob } from '$lib/types';

	let {
		fleetNodeNames,
		disabled = false,
		busy = $bindable(false),
		onJob
	}: {
		fleetNodeNames: string[];
		disabled?: boolean;
		busy?: boolean;
		onJob: (job: MaintenanceJob) => void;
	} = $props();

	let powerForce = $state(false);
	let powerTargetAll = $state(true);
	let powerSelectedNodes = $state<string[]>([]);
	let powerConfirmAction = $state<'reboot' | 'shutdown' | null>(null);

	let isBlocked = $derived(busy || disabled);

	function togglePowerNode(name: string) {
		if (powerSelectedNodes.includes(name)) {
			powerSelectedNodes = powerSelectedNodes.filter((n) => n !== name);
		} else {
			powerSelectedNodes = [...powerSelectedNodes, name];
		}
		powerConfirmAction = null;
	}

	async function executeStandalonePower(action: 'reboot' | 'shutdown') {
		busy = true;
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
			const res = await apiPost<{ job?: MaintenanceJob }>(`/api/maintenance/${action}`, payload, {
				fallbackError: `${action} refused`
			});
			if (!res.ok) {
				cluster.pushToast('err', res.error);
				return;
			}
			if (res.data.job) onJob(res.data.job);
			const targetDesc = powerTargetAll
				? 'fleet (peers first, controller last)'
				: powerSelectedNodes.join(', ');
			cluster.pushToast(
				'warn',
				action === 'reboot' ? `Rebooting ${targetDesc}` : `Shutting down ${targetDesc}`
			);
		} finally {
			busy = false;
		}
	}
</script>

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
					disabled={isBlocked}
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
					disabled={isBlocked}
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
					disabled={isBlocked || (!powerTargetAll && powerSelectedNodes.length === 0)}
					onclick={() => (powerConfirmAction = 'reboot')}
				>
					<Power class="h-3.5 w-3.5" />
					Reboot {powerTargetAll ? 'Fleet' : 'Selected'}
				</button>
				<button
					type="button"
					class="inline-flex min-h-9 items-center gap-1.5 rounded-xl border px-3.5 text-xs font-semibold transition hover:bg-white/5 disabled:opacity-45"
					style="border-color: var(--c-crimson); color: var(--c-crimson)"
					disabled={isBlocked || (!powerTargetAll && powerSelectedNodes.length === 0)}
					onclick={() => (powerConfirmAction = 'shutdown')}
				>
					<Power class="h-3.5 w-3.5" />
					Shutdown {powerTargetAll ? 'Fleet' : 'Selected'}
				</button>
			{/if}
		</div>
	</div>
</section>
