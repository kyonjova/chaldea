<script lang="ts">
	import { page } from '$app/state';
	import { AlertTriangle, ArrowLeft, RefreshCw } from '@lucide/svelte';

	let status = $derived(page.status || 500);
	let message = $derived(page.error?.message || 'An unexpected error occurred.');
</script>

<div
	class="flex min-h-dvh items-center justify-center px-4 py-10"
	style="background: var(--c-bg); color: var(--c-text)"
>
	<div
		class="cockpit-card w-full max-w-md space-y-4 p-6 text-center"
		style="border-color: color-mix(in srgb, var(--c-crimson) 45%, var(--c-border))"
	>
		<div
			class="mx-auto flex h-12 w-12 items-center justify-center rounded-2xl"
			style="background: color-mix(in srgb, var(--c-crimson) 15%, transparent); color: var(--c-crimson)"
		>
			<AlertTriangle class="h-6 w-6" />
		</div>

		<div class="space-y-1">
			<p class="font-mono text-xs font-semibold uppercase tracking-widest" style="color: var(--c-muted)">
				HTTP {status}
			</p>
			<h1 class="text-lg font-bold tracking-tight" style="color: var(--c-text)">
				{status === 404 ? 'Page not found' : 'Something went wrong'}
			</h1>
			<p class="text-xs leading-relaxed" style="color: var(--c-subtext)">
				{message}
			</p>
		</div>

		<div class="flex flex-wrap items-center justify-center gap-2 pt-2">
			<a
				href="/"
				class="inline-flex min-h-9 items-center gap-1.5 rounded-xl border px-3.5 text-xs font-semibold transition hover:bg-white/5"
				style="border-color: var(--c-accent); color: var(--c-accent)"
			>
				<ArrowLeft class="h-3.5 w-3.5" />
				Overview
			</a>
			<button
				type="button"
				class="inline-flex min-h-9 items-center gap-1.5 rounded-xl border px-3.5 text-xs font-medium transition hover:bg-white/5"
				style="border-color: var(--c-border); color: var(--c-subtext)"
				onclick={() => window.location.reload()}
			>
				<RefreshCw class="h-3.5 w-3.5" />
				Reload
			</button>
		</div>
	</div>
</div>
