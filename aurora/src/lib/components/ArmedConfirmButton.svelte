<script lang="ts">
	import { untrack, type Snippet } from 'svelte';

	type ButtonTone = 'ok' | 'amber' | 'crimson' | 'cyan';

	let {
		armed = $bindable(false),
		label,
		confirmLabel,
		tone = 'amber',
		idleTone,
		idleVariant = 'outline',
		sizeClass = 'min-h-9',
		disabled = false,
		confirmDisabled,
		title,
		onarm,
		onconfirm,
		icon
	}: {
		armed?: boolean;
		label: string;
		confirmLabel: string;
		tone?: ButtonTone;
		idleTone?: ButtonTone | 'muted';
		idleVariant?: 'solid' | 'outline';
		sizeClass?: string;
		disabled?: boolean;
		confirmDisabled?: boolean;
		title?: string;
		onarm?: () => void;
		onconfirm: () => void;
		icon?: Snippet;
	} = $props();

	let resolvedIdleTone = $derived(idleTone ?? tone);
	let idleStyle = $derived(
		idleVariant === 'solid'
			? `background: var(--c-${resolvedIdleTone}); color: var(--c-bg)`
			: resolvedIdleTone === 'muted'
				? 'border-color: var(--c-border); color: var(--c-subtext)'
				: `border-color: var(--c-${resolvedIdleTone}); color: var(--c-${resolvedIdleTone})`
	);
	let confirmStyle = $derived(`background: var(--c-${tone}); color: var(--c-bg)`);
	let isConfirmDisabled = $derived(confirmDisabled ?? disabled);

	// Auto-disarm if confirming becomes impossible while armed (e.g. workloads stop mid-prompt).
	$effect(() => {
		if (isConfirmDisabled && armed) {
			untrack(() => {
				armed = false;
			});
		}
	});
</script>

{#if armed}
	<div class="flex flex-wrap items-center gap-1.5">
		<button
			type="button"
			class="inline-flex {sizeClass} items-center gap-1.5 rounded-xl px-3.5 text-xs font-semibold transition hover:brightness-110 disabled:opacity-45"
			style={confirmStyle}
			disabled={isConfirmDisabled}
			{title}
			onclick={onconfirm}
		>
			{@render icon?.()}
			{confirmLabel}
		</button>
		<button
			type="button"
			class="{sizeClass} rounded-xl border px-3 text-xs font-medium"
			style="border-color: var(--c-border); color: var(--c-muted)"
			onclick={() => (armed = false)}
		>
			Cancel
		</button>
	</div>
{:else}
	<button
		type="button"
		class="inline-flex {sizeClass} shrink-0 items-center gap-1.5 rounded-xl {idleVariant === 'outline'
			? 'border hover:bg-white/5'
			: 'hover:brightness-110'} px-3.5 text-xs font-semibold transition disabled:opacity-45"
		style={idleStyle}
		{disabled}
		{title}
		onclick={() => {
			armed = true;
			onarm?.();
		}}
	>
		{@render icon?.()}
		{label}
	</button>
{/if}
