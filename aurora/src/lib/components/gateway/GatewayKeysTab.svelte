<script lang="ts">
	import { AlertTriangle, Check, Copy, KeyRound, Plus, X } from '@lucide/svelte';
	import { apiDelete, apiPatch, apiPost } from '$lib/api';
	import AlertBanner from '$lib/components/AlertBanner.svelte';
	import ModalShell from '$lib/components/ModalShell.svelte';
	import { fmtDateTime } from '$lib/format';
	import { cluster } from '$lib/stores/cluster.svelte';
	import type { VirtualKeyRecord, VirtualKeySecretResponse } from '$lib/types';

	const MAX_KEY_NAME = 80;
	const MAX_KEY_NOTES = 1024;

	let {
		keys,
		loading = false,
		onChanged
	}: {
		keys: VirtualKeyRecord[];
		loading?: boolean;
		onChanged: () => Promise<void> | void;
	} = $props();

	let busyKeyId = $state<string | null>(null);

	// Mint / Edit modal state
	let formMode = $state<'create' | 'edit' | null>(null);
	let editingKey = $state<VirtualKeyRecord | null>(null);
	let formName = $state('');
	let formNotes = $state('');
	let formError = $state<string | null>(null);
	let formBusy = $state(false);

	// Confirm rotate / revoke modal state
	let confirmAction = $state<{ kind: 'rotate' | 'revoke'; key: VirtualKeyRecord } | null>(null);
	let confirmBusy = $state(false);
	let confirmError = $state<string | null>(null);

	// One-time secret reveal modal state (always zeroed on close)
	let revealedSecret = $state<string | null>(null);
	let revealedKeyName = $state('');
	let revealedAction = $state<'created' | 'rotated'>('created');
	let copiedSecret = $state(false);

	let activeCount = $derived(keys.filter((k) => k.enabled && k.revoked_at_ms === null).length);
	let keyRows = $derived(
		keys.map((key) => ({
			key,
			meta: keyStatusMeta(key),
			revoked: key.revoked_at_ms !== null
		}))
	);
	let confirmIsRevoke = $derived(confirmAction?.kind === 'revoke');

	function keyStatusMeta(key: VirtualKeyRecord): { label: string; color: string } {
		if (key.revoked_at_ms !== null) {
			return { label: 'Revoked', color: 'var(--c-crimson)' };
		}
		if (!key.enabled) {
			return { label: 'Disabled', color: 'var(--c-amber)' };
		}
		return { label: 'Active', color: 'var(--c-ok)' };
	}

	function openCreateModal() {
		formMode = 'create';
		editingKey = null;
		formName = '';
		formNotes = '';
		formError = null;
	}

	function openEditModal(key: VirtualKeyRecord) {
		if (key.revoked_at_ms !== null) return;
		formMode = 'edit';
		editingKey = key;
		formName = key.name;
		formNotes = key.notes;
		formError = null;
	}

	function closeFormModal() {
		if (formBusy) return;
		formMode = null;
		editingKey = null;
		formError = null;
	}

	function closeConfirmModal() {
		if (confirmBusy) return;
		confirmAction = null;
		confirmError = null;
	}

	function closeSecretModal() {
		revealedSecret = null;
		revealedKeyName = '';
		copiedSecret = false;
	}

	async function copyRevealedSecret() {
		const secret = revealedSecret;
		if (!secret) return;
		if (typeof navigator !== 'undefined' && typeof navigator.clipboard?.writeText === 'function') {
			await cluster.copyText(secret, 'Copied virtual key to clipboard');
			copiedSecret = true;
			return;
		}
		// Fallback for plain HTTP LAN sessions where navigator.clipboard is unavailable.
		try {
			const textarea = document.createElement('textarea');
			textarea.value = secret;
			textarea.setAttribute('readonly', '');
			textarea.style.position = 'fixed';
			textarea.style.opacity = '0';
			document.body.appendChild(textarea);
			textarea.focus();
			textarea.select();
			const ok = document.execCommand('copy');
			document.body.removeChild(textarea);
			if (ok) {
				cluster.pushToast('ok', 'Copied virtual key to clipboard');
				copiedSecret = true;
			} else {
				cluster.pushToast('err', 'Clipboard copy failed — select and copy manually');
			}
		} catch {
			cluster.pushToast('err', 'Clipboard copy failed — select and copy manually');
		}
	}

	async function submitForm(e: SubmitEvent) {
		e.preventDefault();
		const trimmedName = formName.trim();
		const trimmedNotes = formNotes.trim();

		if (trimmedName.length === 0 || trimmedName.length > MAX_KEY_NAME) {
			formError = `Key name must be between 1 and ${MAX_KEY_NAME} characters.`;
			return;
		}
		if (trimmedNotes.length > MAX_KEY_NOTES) {
			formError = `Notes must be at most ${MAX_KEY_NOTES} characters.`;
			return;
		}

		formError = null;
		formBusy = true;
		try {
			if (formMode === 'create') {
				const res = await apiPost<VirtualKeySecretResponse>(
					'/api/inference/keys',
					{ name: trimmedName, notes: trimmedNotes },
					{ fallbackError: 'Failed to mint virtual key' }
				);
				if (!res.ok) {
					formError = res.error;
					return;
				}
				formMode = null;
				editingKey = null;
				revealedSecret = res.data.secret;
				revealedKeyName = res.data.key.name;
				revealedAction = 'created';
				copiedSecret = false;
				await onChanged();
			} else if (formMode === 'edit' && editingKey) {
				const res = await apiPatch<{ key: VirtualKeyRecord }>(
					`/api/inference/keys/${encodeURIComponent(editingKey.id)}`,
					{ name: trimmedName, notes: trimmedNotes },
					{ fallbackError: 'Failed to update virtual key' }
				);
				if (!res.ok) {
					formError = res.error;
					return;
				}
				cluster.pushToast('ok', `Updated key ${res.data.key.name}`);
				formMode = null;
				editingKey = null;
				await onChanged();
			}
		} finally {
			formBusy = false;
		}
	}

	async function toggleEnabled(key: VirtualKeyRecord) {
		if (key.revoked_at_ms !== null || busyKeyId !== null) return;
		busyKeyId = key.id;
		try {
			const res = await apiPatch<{ key: VirtualKeyRecord }>(
				`/api/inference/keys/${encodeURIComponent(key.id)}`,
				{ enabled: !key.enabled },
				{ fallbackError: `Failed to ${key.enabled ? 'disable' : 'enable'} virtual key` }
			);
			if (!res.ok) {
				cluster.pushToast('err', res.error);
				return;
			}
			cluster.pushToast(
				'ok',
				`${res.data.key.enabled ? 'Enabled' : 'Disabled'} key ${res.data.key.name}`
			);
			await onChanged();
		} finally {
			busyKeyId = null;
		}
	}

	async function executeConfirmAction() {
		if (!confirmAction || confirmBusy) return;
		const { kind, key } = confirmAction;
		confirmBusy = true;
		confirmError = null;
		try {
			if (kind === 'rotate') {
				const res = await apiPost<VirtualKeySecretResponse>(
					`/api/inference/keys/${encodeURIComponent(key.id)}/rotate`,
					{},
					{ fallbackError: 'Failed to rotate virtual key' }
				);
				if (!res.ok) {
					confirmError = res.error;
					return;
				}
				confirmAction = null;
				revealedSecret = res.data.secret;
				revealedKeyName = res.data.key.name;
				revealedAction = 'rotated';
				copiedSecret = false;
				await onChanged();
			} else {
				const res = await apiDelete<{ key: VirtualKeyRecord }>(
					`/api/inference/keys/${encodeURIComponent(key.id)}`,
					{ fallbackError: 'Failed to revoke virtual key' }
				);
				if (!res.ok) {
					confirmError = res.error;
					return;
				}
				confirmAction = null;
				cluster.pushToast('ok', `Revoked key ${res.data.key.name}`);
				await onChanged();
			}
		} finally {
			confirmBusy = false;
		}
	}
</script>

<div class="space-y-4">
	<!-- Action bar directly on canvas (1 primary CTA) -->
	<div class="flex flex-wrap items-center justify-between gap-2">
		<p class="tabular text-xs" style="color: var(--c-muted)">
			{activeCount} active · {keys.length} total virtual {keys.length === 1 ? 'key' : 'keys'}
		</p>

		<button
			type="button"
			class="inline-flex min-h-9 items-center gap-1.5 rounded-lg px-3.5 text-xs font-semibold transition hover:brightness-110"
			style="background: var(--c-accent); color: var(--c-bg)"
			onclick={openCreateModal}
		>
			<Plus class="h-3.5 w-3.5" />
			Mint Virtual Key
		</button>
	</div>

	<!-- Flat divide-y virtual key list -->
	<section class="cockpit-card overflow-hidden">
		{#if loading && keys.length === 0}
			<div class="px-4 py-10 text-center text-xs" style="color: var(--c-muted)">
				Loading virtual keys…
			</div>
		{:else if keys.length === 0}
			<div class="flex flex-col items-center justify-center gap-2 px-4 py-10 text-center">
				<KeyRound class="h-5 w-5" style="color: var(--c-muted)" />
				<p class="text-sm font-medium" style="color: var(--c-text)">No virtual keys yet</p>
				<p class="max-w-md text-xs" style="color: var(--c-muted)">
					Mint a per-client <code class="font-mono">sk-chaldea-vk_…</code> key to authenticate
					OpenAI, Anthropic, and <code class="font-mono">flare code</code> clients through port
					<code class="font-mono">3001</code>.
				</p>
			</div>
		{:else}
			<ul
				class="divide-y"
				style="--tw-divide-color: color-mix(in srgb, var(--c-border) 30%, transparent)"
			>
				{#each keyRows as { key, meta, revoked } (key.id)}
					<li class="flex flex-col justify-between gap-2.5 px-4 py-3.5 sm:flex-row sm:items-center">
						<div class="min-w-0 flex-1 space-y-1">
							<div class="flex flex-wrap items-center gap-x-2.5 gap-y-1">
								<span class="truncate text-sm font-semibold" style="color: var(--c-text)">
									{key.name}
								</span>
								<!-- Single status signal per row -->
								<span
									class="inline-flex items-center gap-1.5 text-xs font-medium"
									style="color: {meta.color}"
								>
									<span class="h-1.5 w-1.5 rounded-full" style="background: {meta.color}"></span>
									{meta.label}
								</span>
							</div>

							<div
								class="tabular flex flex-wrap items-center gap-x-1.5 gap-y-0.5 text-xs"
								style="color: var(--c-muted)"
							>
								<code class="font-mono text-[11px]" style="color: var(--c-subtext)">
									{key.key_prefix}
								</code>
								<span aria-hidden="true">·</span>
								<span>
									Last used: {key.last_used_at_ms ? fmtDateTime(key.last_used_at_ms) : 'Never'}
								</span>
								<span aria-hidden="true">·</span>
								<span>Created {fmtDateTime(key.created_at_ms)}</span>
								{#if key.rotated_at_ms}
									<span aria-hidden="true">·</span>
									<span>Rotated {fmtDateTime(key.rotated_at_ms)}</span>
								{/if}
							</div>

							{#if key.notes}
								<p class="text-xs break-words" style="color: var(--c-subtext)">
									{key.notes}
								</p>
							{/if}
						</div>

						<!-- Flat ghost actions; hidden completely once revoked -->
						<div class="flex shrink-0 flex-wrap items-center gap-x-3 gap-y-1 text-xs">
							{#if revoked}
								<span class="tabular font-mono text-[11px]" style="color: var(--c-muted)">
									Revoked {fmtDateTime(key.revoked_at_ms)}
								</span>
							{:else}
								<button
									type="button"
									class="min-h-8 font-medium transition hover:underline disabled:opacity-45"
									style="color: var(--c-subtext)"
									disabled={busyKeyId === key.id}
									onclick={() => openEditModal(key)}
								>
									Edit
								</button>
								<button
									type="button"
									class="min-h-8 font-medium transition hover:underline disabled:opacity-45"
									style="color: var(--c-cyan)"
									disabled={busyKeyId === key.id}
									onclick={() => {
										confirmError = null;
										confirmAction = { kind: 'rotate', key };
									}}
								>
									Rotate
								</button>
								<button
									type="button"
									class="min-h-8 font-medium transition hover:underline disabled:opacity-45"
									style="color: {key.enabled ? 'var(--c-amber)' : 'var(--c-ok)'}"
									disabled={busyKeyId === key.id}
									onclick={() => toggleEnabled(key)}
								>
									{key.enabled ? 'Disable' : 'Enable'}
								</button>
								<button
									type="button"
									class="min-h-8 font-semibold transition hover:underline disabled:opacity-45"
									style="color: var(--c-crimson)"
									disabled={busyKeyId === key.id}
									onclick={() => {
										confirmError = null;
										confirmAction = { kind: 'revoke', key };
									}}
								>
									Revoke
								</button>
							{/if}
						</div>
					</li>
				{/each}
			</ul>
		{/if}
	</section>
</div>

<!-- Create / Edit Virtual Key Modal -->
{#if formMode}
	<ModalShell
		open={true}
		busy={formBusy}
		onclose={closeFormModal}
		ariaLabel={formMode === 'create' ? 'Mint virtual key' : 'Edit virtual key'}
		panelClass="p-5 sm:max-w-md"
	>
		<div class="flex items-start justify-between gap-3">
			<div>
				<h2 class="text-base font-semibold" style="color: var(--c-text)">
					{formMode === 'create' ? 'Mint Virtual Key' : 'Edit Virtual Key'}
				</h2>
				<p class="mt-0.5 text-xs" style="color: var(--c-muted)">
					{formMode === 'create'
						? 'Create a scoped inference client credential for port 3001.'
						: `Update metadata for ${editingKey?.key_prefix ?? ''}.`}
				</p>
			</div>
			<button
				type="button"
				class="rounded-lg p-1 transition"
				style="color: var(--c-muted)"
				disabled={formBusy}
				onclick={closeFormModal}
				aria-label="Close"
			>
				<X class="h-4 w-4" />
			</button>
		</div>

		<form class="mt-4 space-y-3.5" onsubmit={submitForm}>
			{#if formError}
				<AlertBanner tone="error" message={formError} autoHideMs={0} dismissible={false} />
			{/if}

			<label class="block space-y-1">
				<span class="text-xs font-medium" style="color: var(--c-subtext)">
					Name <span style="color: var(--c-crimson)">*</span>
				</span>
				<input
					type="text"
					required
					maxlength={MAX_KEY_NAME}
					placeholder="e.g. open-webui, workstation-flare-code"
					class="min-h-10 w-full rounded-lg border px-3 text-sm"
					style="background: var(--c-bg); border-color: var(--c-border); color: var(--c-text)"
					bind:value={formName}
					disabled={formBusy}
				/>
				<span class="block text-[11px]" style="color: var(--c-muted)">
					1–{MAX_KEY_NAME} characters. Recorded as a snapshot on request logs.
				</span>
			</label>

			<label class="block space-y-1">
				<span class="text-xs font-medium" style="color: var(--c-subtext)">Notes</span>
				<textarea
					rows={3}
					maxlength={MAX_KEY_NOTES}
					placeholder="Optional owner, workstation, or client notes"
					class="w-full rounded-lg border px-3 py-2 text-sm"
					style="background: var(--c-bg); border-color: var(--c-border); color: var(--c-text)"
					bind:value={formNotes}
					disabled={formBusy}></textarea>
			</label>

			<div class="pb-safe flex flex-col-reverse gap-2 pt-2 sm:flex-row sm:justify-end">
				<button
					type="button"
					class="min-h-10 rounded-lg border px-4 text-xs font-medium transition sm:min-h-9"
					style="border-color: var(--c-border); color: var(--c-subtext)"
					disabled={formBusy}
					onclick={closeFormModal}
				>
					Cancel
				</button>
				<button
					type="submit"
					class="min-h-10 rounded-lg px-4 text-xs font-semibold transition hover:brightness-110 disabled:opacity-45 sm:min-h-9"
					style="background: var(--c-accent); color: var(--c-bg)"
					disabled={formBusy || formName.trim().length === 0}
				>
					{formBusy
						? formMode === 'create'
							? 'Minting…'
							: 'Saving…'
						: formMode === 'create'
							? 'Mint Key'
							: 'Save Changes'}
				</button>
			</div>
		</form>
	</ModalShell>
{/if}

<!-- Rotate / Revoke Confirmation Modal -->
{#if confirmAction}
	<ModalShell
		open={true}
		busy={confirmBusy}
		onclose={closeConfirmModal}
		ariaLabel={confirmIsRevoke
			? `Revoke ${confirmAction.key.name}`
			: `Rotate ${confirmAction.key.name}`}
		panelClass="p-5 sm:max-w-md"
	>
		<div class="flex items-start justify-between gap-3">
			<div class="space-y-1">
				<h2 class="text-base font-semibold" style="color: var(--c-text)">
					{confirmIsRevoke ? 'Revoke Virtual Key?' : 'Rotate Virtual Key?'}
				</h2>
				<p class="font-mono text-xs" style="color: var(--c-muted)">
					{confirmAction.key.name} · {confirmAction.key.key_prefix}
				</p>
			</div>
			<button
				type="button"
				class="rounded-lg p-1 transition"
				style="color: var(--c-muted)"
				disabled={confirmBusy}
				onclick={closeConfirmModal}
				aria-label="Close"
			>
				<X class="h-4 w-4" />
			</button>
		</div>

		<div class="mt-3 space-y-3 text-xs leading-relaxed" style="color: var(--c-subtext)">
			{#if confirmError}
				<AlertBanner tone="error" message={confirmError} autoHideMs={0} dismissible={false} />
			{/if}

			{#if confirmIsRevoke}
				<p>
					Revoking permanently disables <strong style="color: var(--c-text)">
						{confirmAction.key.name}
					</strong>. Clients presenting this key will immediately receive
					<code class="font-mono">401</code>
					/
					<code class="font-mono">UNAUTHENTICATED</code>, and revoked keys cannot be re-enabled or
					rotated. Historical usage logs remain preserved.
				</p>
			{:else}
				<p>
					Rotating generates a new secret for <strong style="color: var(--c-text)">
						{confirmAction.key.name}
					</strong>
					while preserving its key ID and usage history. The previous secret stops working immediately
					once rotated.
				</p>
			{/if}
		</div>

		<div class="pb-safe mt-5 flex flex-col-reverse gap-2 sm:flex-row sm:justify-end">
			<button
				type="button"
				class="min-h-10 rounded-lg border px-4 text-xs font-medium transition sm:min-h-9"
				style="border-color: var(--c-border); color: var(--c-subtext)"
				disabled={confirmBusy}
				onclick={closeConfirmModal}
			>
				Cancel
			</button>
			<button
				type="button"
				class="min-h-10 rounded-lg px-4 text-xs font-semibold transition hover:brightness-110 disabled:opacity-45 sm:min-h-9"
				style="background: {confirmIsRevoke
					? 'var(--c-crimson)'
					: 'var(--c-accent)'}; color: var(--c-bg)"
				disabled={confirmBusy}
				onclick={executeConfirmAction}
			>
				{confirmBusy
					? confirmIsRevoke
						? 'Revoking…'
						: 'Rotating…'
					: confirmIsRevoke
						? 'Revoke Permanently'
						: 'Rotate Secret'}
			</button>
		</div>
	</ModalShell>
{/if}

<!-- One-Time Secret Reveal Modal -->
{#if revealedSecret}
	<ModalShell
		open={true}
		onclose={closeSecretModal}
		ariaLabel="Virtual key secret"
		panelClass="p-5 sm:max-w-lg"
	>
		<div class="flex items-start justify-between gap-3">
			<div>
				<h2 class="text-base font-semibold" style="color: var(--c-text)">
					{revealedAction === 'created' ? 'Virtual Key Minted' : 'Virtual Key Rotated'}
				</h2>
				<p class="mt-0.5 text-xs" style="color: var(--c-muted)">
					{revealedKeyName}
				</p>
			</div>
			<button
				type="button"
				class="rounded-lg p-1 transition"
				style="color: var(--c-muted)"
				onclick={closeSecretModal}
				aria-label="Close"
			>
				<X class="h-4 w-4" />
			</button>
		</div>

		<div class="mt-4 space-y-3.5">
			<div class="flex items-start gap-2 text-xs" style="color: var(--c-amber)">
				<AlertTriangle class="mt-0.5 h-4 w-4 shrink-0" />
				<p>
					Copy this secret now. For security, only its SHA-256 digest is stored on disk — this
					secret is shown once and cannot be retrieved after closing this dialog.
				</p>
			</div>

			<div
				class="rounded-lg px-3.5 py-3 font-mono text-xs break-all select-all"
				style="background: var(--c-bg); color: var(--c-text)"
			>
				{revealedSecret}
			</div>

			<div class="pb-safe flex flex-col gap-2 pt-1 sm:flex-row sm:items-center sm:justify-between">
				<button
					type="button"
					class="inline-flex min-h-11 items-center justify-center gap-2 rounded-lg px-4 text-sm font-semibold transition hover:brightness-110"
					style="background: var(--c-accent); color: var(--c-bg)"
					onclick={copyRevealedSecret}
				>
					{#if copiedSecret}
						<Check class="h-4 w-4" />
						Copied Secret
					{:else}
						<Copy class="h-4 w-4" />
						Copy Secret
					{/if}
				</button>

				<button
					type="button"
					class="min-h-11 rounded-lg border px-4 text-xs font-medium transition sm:min-h-9"
					style="border-color: var(--c-border); color: var(--c-subtext)"
					onclick={closeSecretModal}
				>
					I have saved this key
				</button>
			</div>
		</div>
	</ModalShell>
{/if}
