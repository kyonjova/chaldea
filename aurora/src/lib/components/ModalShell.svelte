<script lang="ts" module>
	const openStack: symbol[] = [];
	let bodyLockCount = 0;
	let savedBodyOverflow: string | null = null;

	export function lockBodyScroll(): () => void {
		if (typeof document === 'undefined') return () => {};
		if (bodyLockCount === 0) {
			savedBodyOverflow = document.body.style.overflow;
			document.body.style.overflow = 'hidden';
		}
		bodyLockCount += 1;
		let released = false;
		return () => {
			if (released) return;
			released = true;
			bodyLockCount = Math.max(0, bodyLockCount - 1);
			if (bodyLockCount === 0) {
				document.body.style.overflow = savedBodyOverflow ?? '';
				savedBodyOverflow = null;
			}
		};
	}
</script>

<script lang="ts">
	import type { Snippet } from 'svelte';

	let {
		open = true,
		busy = false,
		backdropClosable = true,
		escapeClosable = true,
		onclose,
		ariaLabel,
		panelClass = 'p-5 sm:max-w-md',
		backdropClass = 'bg-black/70',
		children
	}: {
		open?: boolean;
		busy?: boolean;
		backdropClosable?: boolean;
		escapeClosable?: boolean;
		onclose: () => void;
		ariaLabel: string;
		panelClass?: string;
		backdropClass?: string;
		children: Snippet;
	} = $props();

	const modalId = Symbol('modal');
	let panelEl = $state<HTMLDivElement | null>(null);
	let defaultSizingClass = $derived(
		/\bmax-h-/.test(panelClass) ? '' : 'max-h-[92dvh] overflow-y-auto'
	);

	const FOCUSABLE_SELECTOR =
		'a[href], button:not([disabled]), input:not([disabled]), select:not([disabled]), textarea:not([disabled]), [tabindex]:not([tabindex="-1"])';

	$effect(() => {
		if (!open) return;
		const opener =
			typeof document !== 'undefined' ? (document.activeElement as HTMLElement | null) : null;
		openStack.push(modalId);
		const releaseScrollLock = lockBodyScroll();
		queueMicrotask(() => {
			if (openStack.at(-1) === modalId && panelEl && !panelEl.contains(document.activeElement)) {
				panelEl.focus();
			}
		});
		return () => {
			const idx = openStack.lastIndexOf(modalId);
			if (idx !== -1) openStack.splice(idx, 1);
			releaseScrollLock();
			if (opener?.isConnected) opener.focus();
		};
	});

	function requestBackdropClose() {
		if (!busy && backdropClosable) onclose();
	}

	function handleKeydown(e: KeyboardEvent) {
		if (!open || openStack.at(-1) !== modalId) return;
		if (e.key === 'Escape') {
			if (busy || !escapeClosable) return;
			e.preventDefault();
			onclose();
			return;
		}
		if (e.key === 'Tab' && panelEl) {
			const focusables = [...panelEl.querySelectorAll<HTMLElement>(FOCUSABLE_SELECTOR)].filter(
				(el) => el.offsetParent !== null
			);
			if (focusables.length === 0) {
				e.preventDefault();
				panelEl.focus();
				return;
			}
			const first = focusables[0];
			const last = focusables[focusables.length - 1];
			const active = document.activeElement as HTMLElement | null;
			if (e.shiftKey) {
				if (!active || active === panelEl || active === first || !panelEl.contains(active)) {
					e.preventDefault();
					last.focus();
				}
			} else if (!active || active === last || !panelEl.contains(active)) {
				e.preventDefault();
				first.focus();
			}
		}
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
		{#if backdropClosable}
			<button
				type="button"
				tabindex="-1"
				class="fixed inset-0 cursor-default"
				aria-label="Close"
				onclick={requestBackdropClose}
			></button>
		{:else}
			<div class="fixed inset-0" aria-hidden="true"></div>
		{/if}

		<div
			bind:this={panelEl}
			tabindex="-1"
			class="cockpit-card relative z-10 w-full rounded-t-2xl outline-none sm:rounded-xl {defaultSizingClass} {panelClass}"
		>
			{@render children()}
		</div>
	</div>
{/if}
