<script lang="ts">
	import type { Snippet } from 'svelte';

	export type BadgeTone = 'ok' | 'amber' | 'crimson' | 'cyan' | 'violet' | 'accent' | 'muted';

	let {
		tone = 'muted',
		size = 'sm',
		mono = false,
		uppercase = true,
		title,
		class: extraClass = '',
		children
	}: {
		tone?: BadgeTone;
		size?: 'xs' | 'sm' | 'md';
		mono?: boolean;
		uppercase?: boolean;
		title?: string;
		class?: string;
		children: Snippet;
	} = $props();

	const SIZE_CLASS: Record<'xs' | 'sm' | 'md', string> = {
		xs: 'px-2 py-0.5 text-[10px]',
		sm: 'px-2 py-0.5 text-[11px]',
		md: 'px-2.5 py-0.5 text-[11px]'
	};

	let style = $derived(
		tone === 'muted'
			? 'background: var(--c-surface-alt); color: var(--c-muted)'
			: `background: color-mix(in srgb, var(--c-${tone}) 18%, transparent); color: var(--c-${tone})`
	);
</script>

<span
	class="rounded-full font-semibold {SIZE_CLASS[size]} {mono ? 'font-mono' : ''} {uppercase
		? 'uppercase'
		: ''} {extraClass}"
	{style}
	{title}
>
	{@render children()}
</span>
