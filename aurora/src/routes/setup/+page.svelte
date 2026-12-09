<script lang="ts">
	import { goto } from '$app/navigation';
	import { ShieldCheck } from '@lucide/svelte';

	let email = $state('');
	let password = $state('');
	let confirm = $state('');
	let error = $state<string | null>(null);
	let busy = $state(false);

	async function submit(e: SubmitEvent) {
		e.preventDefault();
		error = null;
		if (password.length < 8) {
			error = 'Password must be at least 8 characters.';
			return;
		}
		if (password !== confirm) {
			error = 'Passwords do not match.';
			return;
		}
		busy = true;
		try {
			const res = await fetch('/api/auth/setup', {
				method: 'POST',
				headers: { 'Content-Type': 'application/json' },
				body: JSON.stringify({ email, password })
			});
			const data = (await res.json().catch(() => ({}))) as { error?: string };
			if (!res.ok) {
				error = data.error || `Setup failed (${res.status})`;
				return;
			}
			await goto('/', { invalidateAll: true });
		} catch {
			error = 'Could not reach Aurora server.';
		} finally {
			busy = false;
		}
	}
</script>

<div class="flex min-h-dvh items-center justify-center p-4">
	<div class="cockpit-card w-full max-w-md p-6 sm:p-8">
		<div class="flex items-center gap-3">
			<div
				class="flex h-11 w-11 items-center justify-center rounded-xl"
				style="background: color-mix(in srgb, var(--c-accent) 18%, transparent); color: var(--c-accent)"
			>
				<ShieldCheck class="h-6 w-6" />
			</div>
			<div>
				<h1 class="text-lg font-bold tracking-wide uppercase">Chaldea Aurora</h1>
				<p class="text-xs" style="color: var(--c-muted)">
					First-run setup · Register your single admin account
				</p>
			</div>
		</div>

		<p class="mt-4 text-xs leading-relaxed" style="color: var(--c-subtext)">
			Create the operator credentials for this Aurora instance. Once registered, open registration
			locks permanently and credentials are stored as a salted scrypt hash.
		</p>

		<form class="mt-5 space-y-4" onsubmit={submit}>
			<div>
				<label class="mb-1.5 block text-xs font-medium" style="color: var(--c-subtext)" for="email">
					Admin Email
				</label>
				<input
					id="email"
					type="email"
					required
					autocomplete="username"
					bind:value={email}
					placeholder="operator@example.com"
					class="min-h-11 w-full rounded-xl border px-3.5 text-sm outline-none focus:ring-2"
					style="background: var(--c-bg); border-color: var(--c-border); color: var(--c-text)"
				/>
			</div>

			<div>
				<label class="mb-1.5 block text-xs font-medium" style="color: var(--c-subtext)" for="pw">
					Password (min 8 characters)
				</label>
				<input
					id="pw"
					type="password"
					required
					minlength={8}
					autocomplete="new-password"
					bind:value={password}
					class="min-h-11 w-full rounded-xl border px-3.5 text-sm outline-none focus:ring-2"
					style="background: var(--c-bg); border-color: var(--c-border); color: var(--c-text)"
				/>
			</div>

			<div>
				<label class="mb-1.5 block text-xs font-medium" style="color: var(--c-subtext)" for="confirm">
					Confirm Password
				</label>
				<input
					id="confirm"
					type="password"
					required
					minlength={8}
					autocomplete="new-password"
					bind:value={confirm}
					class="min-h-11 w-full rounded-xl border px-3.5 text-sm outline-none focus:ring-2"
					style="background: var(--c-bg); border-color: var(--c-border); color: var(--c-text)"
				/>
			</div>

			{#if error}
				<div
					class="rounded-xl border px-3.5 py-2.5 text-xs font-medium"
					style="
						background: color-mix(in srgb, var(--c-crimson) 14%, transparent);
						border-color: color-mix(in srgb, var(--c-crimson) 45%, transparent);
						color: var(--c-crimson);
					"
				>
					{error}
				</div>
			{/if}

			<button
				type="submit"
				disabled={busy}
				class="min-h-11 w-full rounded-xl px-4 py-2.5 text-sm font-semibold transition hover:brightness-110 disabled:opacity-50"
				style="background: var(--c-accent); color: var(--c-bg)"
			>
				{busy ? 'Creating admin account…' : 'Create Admin Account & Enter'}
			</button>
		</form>
	</div>
</div>
