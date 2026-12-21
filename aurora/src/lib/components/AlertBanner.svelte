<script lang="ts">
	import { untrack, type Snippet } from 'svelte';
	import { AlertTriangle, CheckCircle2, Info, X } from '@lucide/svelte';
	import { defaultAutoHideMs, type BannerTone } from '$lib/banners';

	let {
		tone,
		title,
		message,
		dismissible = true,
		autoHideMs,
		ondismiss,
		actions,
		children,
		class: className = ''
	}: {
		tone: BannerTone;
		title?: string;
		message?: string;
		dismissible?: boolean;
		autoHideMs?: number;
		ondismiss?: () => void;
		actions?: Snippet;
		children?: Snippet;
		class?: string;
	} = $props();

	let effectiveAutoHideMs = $derived(autoHideMs ?? defaultAutoHideMs(tone));
	let accent = $derived(
		tone === 'error'
			? 'var(--c-crimson)'
			: tone === 'warn'
				? 'var(--c-amber)'
				: tone === 'ok'
					? 'var(--c-ok)'
					: 'var(--c-cyan)'
	);
	let role = $derived<'alert' | 'status'>(tone === 'error' || tone === 'warn' ? 'alert' : 'status');

	let localDismissed = $state(false);
	let rootEl = $state<HTMLDivElement | null>(null);
	let timer: ReturnType<typeof setTimeout> | null = null;
	let remainingMs = 0;
	let timerStartedAt: number | null = null;
	let activeDuration = 0;
	let isHovered = false;
	let isFocused = false;

	function clearTimer() {
		if (timer !== null) {
			clearTimeout(timer);
			timer = null;
		}
		timerStartedAt = null;
	}

	function dismiss() {
		clearTimer();
		if (ondismiss) {
			ondismiss();
		} else {
			localDismissed = true;
		}
	}

	function scheduleTimer() {
		clearTimer();
		if (activeDuration <= 0 || isHovered || isFocused || remainingMs <= 0) return;
		timerStartedAt = Date.now();
		timer = setTimeout(() => {
			timer = null;
			timerStartedAt = null;
			remainingMs = 0;
			dismiss();
		}, remainingMs);
	}

	function pauseTimer() {
		if (timer !== null && timerStartedAt !== null) {
			remainingMs = Math.max(0, remainingMs - (Date.now() - timerStartedAt));
			clearTimer();
		}
	}

	function resumeTimer() {
		if (activeDuration <= 0 || isHovered || isFocused) return;
		if (remainingMs <= 0) {
			dismiss();
			return;
		}
		scheduleTimer();
	}

	function handleMouseEnter() {
		isHovered = true;
		pauseTimer();
	}

	function handleMouseLeave() {
		isHovered = false;
		resumeTimer();
	}

	function handleFocusIn() {
		isFocused = true;
		pauseTimer();
	}

	function handleFocusOut(e: FocusEvent) {
		const nextTarget = e.relatedTarget as Node | null;
		if (rootEl && nextTarget && rootEl.contains(nextTarget)) {
			return;
		}
		isFocused = false;
		resumeTimer();
	}

	$effect(() => {
		const duration = effectiveAutoHideMs;
		// Restart countdown when banner tone, title, message, or autoHideMs changes.
		void tone;
		void title;
		void message;
		localDismissed = false;
		activeDuration = duration;
		remainingMs = duration;
		const el = untrack(() => rootEl);
		isFocused = Boolean(
			el &&
				typeof document !== 'undefined' &&
				document.activeElement &&
				el.contains(document.activeElement)
		);
		if (duration > 0) {
			scheduleTimer();
		} else {
			clearTimer();
		}
		return () => {
			clearTimer();
		};
	});
</script>

{#if !localDismissed}
	<div
		bind:this={rootEl}
		{role}
		class="flex items-start gap-2.5 rounded-xl border px-3 py-2.5 text-xs {className}"
		style="background: color-mix(in srgb, {accent} 10%, var(--c-bg)); border-color: color-mix(in srgb, {accent} 55%, transparent); color: var(--c-text)"
		onmouseenter={handleMouseEnter}
		onmouseleave={handleMouseLeave}
		onfocusin={handleFocusIn}
		onfocusout={handleFocusOut}
	>
		{#if tone === 'ok'}
			<CheckCircle2 class="mt-0.5 h-4 w-4 shrink-0" style="color: {accent}" />
		{:else if tone === 'info'}
			<Info class="mt-0.5 h-4 w-4 shrink-0" style="color: {accent}" />
		{:else}
			<AlertTriangle class="mt-0.5 h-4 w-4 shrink-0" style="color: {accent}" />
		{/if}

		<div class="min-w-0 flex-1 space-y-1">
			{#if title}
				<div class="font-semibold" style="color: var(--c-text)">{title}</div>
			{/if}
			{#if message}
				<p class="break-words" style="color: {title ? 'var(--c-subtext)' : accent}">{message}</p>
			{/if}
			{#if children}
				{@render children()}
			{/if}
			{#if actions}
				<div class="flex flex-wrap items-center gap-2 pt-1">
					{@render actions()}
				</div>
			{/if}
		</div>

		{#if dismissible}
			<button
				type="button"
				class="inline-flex h-5 w-5 shrink-0 items-center justify-center rounded-md transition hover:bg-white/10"
				style="color: {accent}"
				title="Dismiss"
				aria-label="Dismiss"
				onclick={dismiss}
			>
				<X class="h-3.5 w-3.5" />
			</button>
		{/if}
	</div>
{/if}
