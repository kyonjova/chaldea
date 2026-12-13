<script lang="ts">
	import type { Snippet } from 'svelte';

	let {
		open = true,
		onclose,
		ariaLabel,
		panelClass = 'p-5 sm:max-w-md',
		backdropClass = 'bg-black/70',
		children
	}: {
		open?: boolean;
		onclose: () => void;
		ariaLabel?: string;
		panelClass?: string;
		backdropClass?: string;
		children: Snippet;
	} = $props();

	function handleKeydown(e: KeyboardEvent) {
		if (!open || e.key !== 'Escape') return;
		e.preventDefault();
		onclose();
	}
</script>

<svelte:window onkeydown={handleKeydown} />

{#if open}
	<div
		class="fixed inset-0 z-50 flex items-end justify-center p-0 backdrop-blur-[2px] sm:items-center sm:p-4 {backdropClass}"
		role="dialog"
		aria-modal="true"
		aria-label={ariaLabel}
	>
		<button
			type="button"
			class="fixed inset-0 cursor-default"
			aria-label="Close"
			onclick={onclose}
		></button>

		<div class="cockpit-card relative z-10 w-full rounded-t-2xl sm:rounded-xl {panelClass}">
			{@render children()}
		</div>
	</div>
{/if}
