<script lang="ts">
	import { AlertTriangle, ArrowRightLeft, OctagonAlert, X } from '@lucide/svelte';
	import { cluster } from '$lib/stores/cluster.svelte';

	function close() {
		if (!cluster.actionBusy) cluster.confirmModal = null;
	}
</script>

{#if cluster.confirmModal}
	{@const modal = cluster.confirmModal}
	<div
		class="fixed inset-0 z-50 flex items-end justify-center bg-black/70 p-0 backdrop-blur-[2px] sm:items-center sm:p-4"
		role="dialog"
		aria-modal="true"
	>
		<button type="button" class="fixed inset-0 cursor-default" aria-label="Close" onclick={close}></button>

		<div class="cockpit-card relative z-10 w-full rounded-t-2xl p-5 sm:max-w-md sm:rounded-xl">
			<div class="flex items-start justify-between gap-3">
				<div class="flex items-center gap-2.5">
					{#if modal.kind === 'busy-stop' || (modal.kind === 'switch' && modal.busy)}
						<div
							class="flex h-9 w-9 shrink-0 items-center justify-center rounded-xl"
							style="background: color-mix(in srgb, var(--c-crimson) 18%, transparent); color: var(--c-crimson)"
						>
							<OctagonAlert class="h-5 w-5" />
						</div>
					{:else}
						<div
							class="flex h-9 w-9 shrink-0 items-center justify-center rounded-xl"
							style="background: color-mix(in srgb, var(--c-amber) 18%, transparent); color: var(--c-amber)"
						>
							<ArrowRightLeft class="h-5 w-5" />
						</div>
					{/if}
					<div>
						<h2 class="text-base font-semibold" style="color: var(--c-text)">
							{#if modal.kind === 'switch'}
								Switch to {modal.targetGroup}?
							{:else}
								{modal.targetGroup} is serving requests
							{/if}
						</h2>
						<p class="text-xs" style="color: var(--c-muted)">
							{#if modal.kind === 'switch'}
								Nodes held by {modal.holders.join(', ')}
							{:else}
								Refused unforced stop to protect active traffic
							{/if}
						</p>
					</div>
				</div>
				<button
					type="button"
					class="rounded-lg p-1 transition hover:bg-white/10"
					onclick={close}
					aria-label="Close"
				>
					<X class="h-4 w-4" />
				</button>
			</div>

			<div class="mt-4 space-y-3 text-sm" style="color: var(--c-subtext)">
				{#if modal.kind === 'switch'}
					<p>
						Stop <strong style="color: var(--c-text)">{modal.holders.join(', ')}</strong>, run the
						cache purge hook, and start <strong style="color: var(--c-accent)">{modal.targetGroup}</strong>?
					</p>
					{#if modal.busy}
						<div
							class="flex items-start gap-2.5 rounded-xl border p-3 text-xs"
							style="
								background: color-mix(in srgb, var(--c-crimson) 12%, transparent);
								border-color: color-mix(in srgb, var(--c-crimson) 45%, transparent);
								color: var(--c-text);
							"
						>
							<AlertTriangle class="mt-0.5 h-4 w-4 shrink-0" style="color: var(--c-crimson)" />
							<div>
								<strong>{modal.busy.group}</strong> currently has
								<strong>{modal.busy.active} active</strong> and
								<strong>{modal.busy.pending} queued</strong> request(s). Choose
								<strong>Drain &amp; Switch</strong> to let them finish cleanly, or
								<strong>Force Switch</strong> to cut them off immediately.
							</div>
						</div>
					{/if}
				{:else}
					<div
						class="flex items-start gap-2.5 rounded-xl border p-3 text-xs"
						style="
							background: color-mix(in srgb, var(--c-crimson) 12%, transparent);
							border-color: color-mix(in srgb, var(--c-crimson) 45%, transparent);
							color: var(--c-text);
						"
					>
						<AlertTriangle class="mt-0.5 h-4 w-4 shrink-0" style="color: var(--c-crimson)" />
						<div>
							Stopping <strong>{modal.targetGroup}</strong> immediately would cut off
							<strong>{modal.active} active</strong> and
							<strong>{modal.pending} queued</strong> request(s).
						</div>
					</div>
				{/if}
			</div>

			<div class="pb-safe mt-5 flex flex-col-reverse gap-2 sm:flex-row sm:justify-end">
				<button
					type="button"
					class="min-h-11 rounded-xl border px-4 py-2 text-sm font-medium transition hover:bg-white/5 sm:min-h-9"
					style="border-color: var(--c-border); color: var(--c-subtext)"
					disabled={cluster.actionBusy}
					onclick={close}
				>
					Cancel
				</button>

				{#if modal.kind === 'switch'}
					{#if modal.busy}
						<button
							type="button"
							class="min-h-11 rounded-xl border px-4 py-2 text-sm font-semibold transition hover:brightness-110 sm:min-h-9"
							style="
								background: color-mix(in srgb, var(--c-crimson) 20%, transparent);
								border-color: var(--c-crimson);
								color: var(--c-crimson);
							"
							disabled={cluster.actionBusy}
							onclick={() => cluster.switchGroup(modal.targetGroup, { force: true })}
						>
							Force Switch
						</button>
						<button
							type="button"
							class="min-h-11 rounded-xl px-4 py-2 text-sm font-semibold transition hover:brightness-110 sm:min-h-9"
							style="background: var(--c-accent); color: var(--c-bg)"
							disabled={cluster.actionBusy}
							onclick={() => cluster.switchGroup(modal.targetGroup, { drain: true })}
						>
							Drain &amp; Switch
						</button>
					{:else}
						<button
							type="button"
							class="min-h-11 rounded-xl px-4 py-2 text-sm font-semibold transition hover:brightness-110 sm:min-h-9"
							style="background: var(--c-accent); color: var(--c-bg)"
							disabled={cluster.actionBusy}
							onclick={() => cluster.switchGroup(modal.targetGroup, { drain: true })}
						>
							Switch Model
						</button>
					{/if}
				{:else}
					<button
						type="button"
						class="min-h-11 rounded-xl border px-4 py-2 text-sm font-semibold transition hover:brightness-110 sm:min-h-9"
						style="
							background: color-mix(in srgb, var(--c-crimson) 20%, transparent);
							border-color: var(--c-crimson);
							color: var(--c-crimson);
						"
						disabled={cluster.actionBusy}
						onclick={() => cluster.stopGroup(modal.targetGroup, { force: true })}
					>
						Force Stop
					</button>
					<button
						type="button"
						class="min-h-11 rounded-xl px-4 py-2 text-sm font-semibold transition hover:brightness-110 sm:min-h-9"
						style="background: var(--c-accent); color: var(--c-bg)"
						disabled={cluster.actionBusy}
						onclick={() => cluster.stopGroup(modal.targetGroup, { drain: true })}
					>
						Drain &amp; Stop
					</button>
				{/if}
			</div>
		</div>
	</div>
{/if}
