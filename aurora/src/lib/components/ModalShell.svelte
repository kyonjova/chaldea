<script lang="ts" module>
	const openStack: symbol[] = [];
</script>

<script lang="ts">
	import type { Snippet } from 'svelte';

	let {
		open = true,
		busy = false,
		onclose,
		ariaLabel,
		panelClass = 'p-5 sm:max-w-md',
		backdropClass = 'bg-black/70',
		children
	}: {
		open?: boolean;
		busy?: boolean;
		onclose: () => void;
		ariaLabel: string;
		panelClass?: string;
		backdropClass?: string;
		children: Snippet;
	} = $props();

	const modalId = Symbol('modal');

	$effect(() => {
		if (!open) return;
		openStack.push(modalId);
		return () => {
			const idx = openStack.lastIndexOf(modalId);
			if (idx !== -1) openStack.splice(idx, 1);
		};
	});

	function requestClose() {
		if (!busy) onclose();
	}

	function handleKeydown(e: KeyboardEvent) {
		if (!open || busy || e.key !== 'Escape' || openStack.at(-1) !== modalId) return;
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
			onclick={requestClose}
		></button>

		<div class="cockpit-card relative z-10 w-full rounded-t-2xl sm:rounded-xl {panelClass}">
			{@render children()}
		</div>
	</div>
{/if}
