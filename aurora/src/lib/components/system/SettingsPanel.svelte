<script lang="ts">
	import { onDestroy, untrack } from 'svelte';
	import { Lock, RefreshCw, RotateCw, Save } from '@lucide/svelte';
	import { apiGet, apiPost } from '$lib/api';
	import AlertBanner from '$lib/components/AlertBanner.svelte';
	import { cluster } from '$lib/stores/cluster.svelte';
	import type {
		HealthResponse,
		NotifyTestResponse,
		SettingsFieldView,
		SettingsUpdateResponse,
		SettingsView,
		SystemRestartBusyInfo,
		SystemRestartResponse
	} from '$lib/types';
	import {
		buildSettingsChanges,
		fieldDraft,
		gatewayHooksFromValue,
		newGatewayHookRow,
		newTableRow,
		tableRowsFromValue,
		type DraftValue,
		type GatewayHookDraft,
		type GatewayHooksDraft,
		type TableDraft
	} from '$lib/settingsForm';

	let { active = true }: { active?: boolean } = $props();

	let view = $state<SettingsView | null>(null);
	let draft = $state<Record<string, DraftValue>>({});
	let tableDraft = $state<TableDraft>({});
	let gatewayHooksDraft = $state<GatewayHooksDraft>({});
	let loading = $state(false);
	let saving = $state(false);
	let notice = $state<string | null>(null);
	let error = $state<string | null>(null);
	let clearSecrets = $state<Record<string, boolean>>({});
	let testingNotify = $state(false);

	let pendingRestart = $state(false);
	let savedKeysSinceRestart = $state<string[]>([]);
	let restarting = $state(false);
	let restartStatus = $state<string | null>(null);
	let restartBusy = $state<{ message: string; busy: SystemRestartBusyInfo } | null>(null);
	let postRestartNotice = $state<{ message: string; offerNotifyTest: boolean } | null>(null);

	let pollTimer: ReturnType<typeof setTimeout> | null = null;
	let destroyed = false;

	function clearPollTimer() {
		if (pollTimer !== null) {
			clearTimeout(pollTimer);
			pollTimer = null;
		}
	}

	onDestroy(() => {
		destroyed = true;
		clearPollTimer();
	});

	function addTableRow(field: SettingsFieldView) {
		const rows = tableDraft[field.key] ?? [];
		if (rows.length >= (field.max_items ?? 64)) return;
		tableDraft[field.key] = [...rows, newTableRow(field)];
	}

	function removeTableRow(key: string, index: number) {
		tableDraft[key] = (tableDraft[key] ?? []).filter((_, rowIndex) => rowIndex !== index);
	}

	function updateTableRowField(key: string, index: number, column: string, value: string) {
		tableDraft[key] = (tableDraft[key] ?? []).map((row, rowIndex) =>
			rowIndex === index ? { ...row, [column]: value } : row
		);
	}

	function editableWebhookCount(key: string): number {
		return (gatewayHooksDraft[key] ?? []).filter((row) => !row.readonly && row.kind !== 'command')
			.length;
	}

	function addGatewayHook(field: SettingsFieldView) {
		if (editableWebhookCount(field.key) >= (field.max_items ?? 32)) return;
		gatewayHooksDraft[field.key] = [...(gatewayHooksDraft[field.key] ?? []), newGatewayHookRow()];
	}

	function removeGatewayHook(key: string, index: number) {
		gatewayHooksDraft[key] = (gatewayHooksDraft[key] ?? []).filter(
			(row, rowIndex) => rowIndex !== index || row.readonly || row.kind === 'command'
		);
	}

	function updateGatewayHook(key: string, index: number, patch: Partial<GatewayHookDraft>) {
		gatewayHooksDraft[key] = (gatewayHooksDraft[key] ?? []).map((row, rowIndex) =>
			rowIndex === index ? { ...row, ...patch } : row
		);
	}

	function hydrate(next: SettingsView) {
		view = next;
		const nextDraft: Record<string, DraftValue> = {};
		const nextTableDraft: TableDraft = {};
		const nextHooksDraft: GatewayHooksDraft = {};
		for (const group of next.groups) {
			for (const field of group.fields) {
				if (field.kind === 'table_list') {
					nextTableDraft[field.key] = tableRowsFromValue(field);
					nextDraft[field.key] = '';
				} else if (field.kind === 'gateway_hooks') {
					nextHooksDraft[field.key] = gatewayHooksFromValue(field);
					nextDraft[field.key] = '';
				} else {
					nextDraft[field.key] = fieldDraft(field);
				}
			}
		}
		draft = nextDraft;
		tableDraft = nextTableDraft;
		gatewayHooksDraft = nextHooksDraft;
		clearSecrets = {};
	}

	async function loadSettings() {
		loading = true;
		error = null;
		try {
			const res = await apiGet<SettingsView>('/api/settings', {
				fallbackError: 'Loading settings failed'
			});
			if (res.ok) hydrate(res.data);
			else error = res.error;
		} finally {
			loading = false;
		}
	}

	let form = $derived(
		view
			? buildSettingsChanges(view, draft, tableDraft, clearSecrets, gatewayHooksDraft)
			: { changes: {}, errors: {}, changedCount: 0 }
	);
	let changes = $derived(form.changes);
	let changedCount = $derived(form.changedCount);
	let hasErrors = $derived(Object.keys(form.errors).length > 0);
	let notifyDraftDirty = $derived(
		Boolean(clearSecrets['notify.ntfy_url']) ||
			Boolean(clearSecrets['notify.token']) ||
			String(draft['notify.ntfy_url'] ?? '').trim().length > 0 ||
			String(draft['notify.token'] ?? '').trim().length > 0
	);

	async function saveOnly(): Promise<string[] | null> {
		if (!view || changedCount === 0 || hasErrors || saving || restarting) return null;
		saving = true;
		error = null;
		notice = null;
		postRestartNotice = null;
		restartBusy = null;
		try {
			const res = await apiPost<SettingsUpdateResponse>(
				'/api/settings',
				{ changes },
				{ fallbackError: 'Saving settings failed' }
			);
			if (!res.ok) {
				error = res.error;
				return null;
			}
			if (!res.data.settings) {
				error = 'Settings response did not include the updated view';
				return null;
			}
			hydrate(res.data.settings);
			const savedKeys = res.data.changed_keys ?? [];
			if (savedKeys.length > 0) {
				savedKeysSinceRestart = [...new Set([...savedKeysSinceRestart, ...savedKeys])];
				pendingRestart = true;
			}
			return savedKeys;
		} finally {
			saving = false;
		}
	}

	async function saveSettings() {
		const savedKeys = await saveOnly();
		if (savedKeys === null) return;
		const count = savedKeys.length;
		notice = `Saved ${count} setting${count === 1 ? '' : 's'}. Restart Uplink to apply the new uplink.toml values.`;
	}

	async function saveAndRestart() {
		const savedKeys = await saveOnly();
		if (savedKeys === null) return;
		await requestRestart(false);
	}

	function describeBusyWorkloads(busy: SystemRestartBusyInfo): string {
		const parts: string[] = [];
		if (busy.lease) {
			parts.push(`fleet lease held by ${busy.lease.owner} (${busy.lease.reason})`);
		}
		if (busy.active_streams > 0) {
			parts.push(
				`${busy.active_streams} active OpenAI stream${busy.active_streams === 1 ? '' : 's'}`
			);
		}
		if (busy.active_video_jobs > 0) {
			parts.push(
				`${busy.active_video_jobs} active video job${busy.active_video_jobs === 1 ? '' : 's'}`
			);
		}
		if (busy.hotswap_active) {
			parts.push('an active model hotswap');
		}
		return parts.length > 0 ? parts.join('; ') : 'active cluster work is in progress';
	}

	function startReconnectPoll(previousInstanceId: string) {
		clearPollTimer();
		const deadline = Date.now() + 45_000;

		const poll = async () => {
			if (destroyed) return;
			const res = await apiGet<HealthResponse>('/api/health', { cache: 'no-store' });
			if (destroyed) return;
			if (
				res.ok &&
				res.data.healthy &&
				res.data.instance_id &&
				res.data.instance_id !== previousInstanceId
			) {
				clearPollTimer();
				restarting = false;
				restartStatus = null;
				const offerNotifyTest = savedKeysSinceRestart.some((key) => key.startsWith('notify.'));
				pendingRestart = false;
				savedKeysSinceRestart = [];
				void cluster.refreshAll();
				await loadSettings();
				if (destroyed) return;
				postRestartNotice = {
					message: 'Uplink restarted and new settings are live.',
					offerNotifyTest
				};
				return;
			}
			if (Date.now() >= deadline) {
				clearPollTimer();
				restarting = false;
				restartStatus = null;
				error =
					'Uplink did not reconnect within 45 seconds. Check `chaldea logs` or `systemctl --user status chaldea-uplink.service`.';
				return;
			}
			pollTimer = setTimeout(() => void poll(), 1000);
		};

		pollTimer = setTimeout(() => void poll(), 1000);
	}

	async function requestRestart(force = false) {
		if (restarting || saving) return;
		error = null;
		restartBusy = null;
		postRestartNotice = null;
		const res = await apiPost<SystemRestartResponse>(
			'/api/system/restart',
			{ force },
			{ fallbackError: 'Restarting Uplink failed' }
		);
		if (!res.ok) {
			if (res.status === 409 && res.data?.busy) {
				restartBusy = {
					message: res.error,
					busy: res.data.busy
				};
				return;
			}
			error = res.error;
			return;
		}
		notice = null;
		restarting = true;
		restartStatus = 'Restarting Uplink… waiting for reconnection';
		startReconnectPoll(res.data.previous_instance_id);
	}

	function formatNotifySource(source: string): string {
		if (source === 'draft') return 'unsaved form draft';
		if (source === 'saved') return 'saved uplink.toml';
		if (source === 'runtime') return 'active runtime config';
		return source;
	}

	function secretPlaceholder(field: SettingsFieldView): string {
		if (field.configured) {
			if (field.format === 'ntfy_topic_url') {
				return 'write-only; leave blank to keep (https://ntfy.example/chaldea)';
			}
			if (field.format === 'bearer_token') {
				return 'write-only; leave blank to keep (raw token, no Bearer prefix)';
			}
			return 'write-only; leave blank to keep';
		}
		if (field.format === 'ntfy_topic_url') return 'https://ntfy.example/chaldea';
		if (field.format === 'bearer_token') return 'raw token without Bearer prefix';
		return 'not configured';
	}

	async function testNotification(explicitSource?: 'runtime') {
		testingNotify = true;
		error = null;
		if (!pendingRestart) notice = null;
		try {
			const payload: Record<string, unknown> = {};
			if (explicitSource === 'runtime') {
				payload.source = 'runtime';
			} else if (notifyDraftDirty) {
				payload.source = 'draft';
				if (clearSecrets['notify.ntfy_url']) {
					payload.ntfy_url = '';
				} else {
					const rawUrl = String(draft['notify.ntfy_url'] ?? '').trim();
					if (rawUrl) payload.ntfy_url = rawUrl;
				}
				if (clearSecrets['notify.token']) {
					payload.clear_token = true;
				} else {
					const rawToken = String(draft['notify.token'] ?? '').trim();
					if (rawToken) payload.token = rawToken;
				}
			} else {
				payload.source = 'saved';
			}
			const res = await apiPost<NotifyTestResponse>('/api/settings/notify/test', payload, {
				fallbackError: 'Test notification failed'
			});
			if (!res.ok) {
				error = res.error;
			} else {
				const sourceLabel = formatNotifySource(res.data.source);
				const msg = `Test notification sent via ${sourceLabel} (${res.data.latency_ms} ms) to ${res.data.ntfy_url}.`;
				if (explicitSource === 'runtime' && postRestartNotice) {
					postRestartNotice = { message: msg, offerNotifyTest: false };
				} else {
					notice = msg;
				}
			}
		} finally {
			testingNotify = false;
		}
	}

	$effect(() => {
		if (!active) return;
		untrack(() => {
			if (!view && !loading) void loadSettings();
		});
	});
</script>

<div class="space-y-4">
	<section class="cockpit-card space-y-3 p-4">
		<div class="flex flex-wrap items-start justify-between gap-3">
			<div class="min-w-0">
				<div class="text-xs font-bold uppercase" style="color: var(--c-accent)">
					Validated Uplink Settings
				</div>
				<p class="mt-1 text-xs" style="color: var(--c-muted)">
					Whitelisted <code class="font-mono">uplink.toml</code> fields. Changes are validated,
					written atomically with mode 0600 (with a <code class="font-mono">.bak</code> backup), audited
					by changed key name only, and take effect after an Uplink restart. Secret values are write-only
					and never returned. Dedicated live controls (Quiet Hours, idle auto-unload, Flare update) remain
					available and show their effective source separately. Executable paths and env-var selectors
					stay config-file-only. Recipe/core source tables replace the whole array on save, so coordinate
					concurrent edits.
				</p>
				{#if view}
					<p class="mt-1 font-mono text-[11px]" style="color: var(--c-subtext)">
						{view.settings_path}
					</p>
				{/if}
			</div>
			<button
				type="button"
				class="inline-flex min-h-8 items-center gap-1 rounded-lg border px-2.5 text-xs transition hover:bg-white/5"
				style="border-color: var(--c-border); color: var(--c-subtext)"
				disabled={loading || saving || restarting}
				onclick={() => {
					if (
						(changedCount > 0 || hasErrors) &&
						!window.confirm('Discard unsaved settings changes and reload from Uplink?')
					) {
						return;
					}
					void loadSettings();
				}}
			>
				<RefreshCw class="h-3 w-3 {loading ? 'animate-spin' : ''}" />
				Reload
			</button>
		</div>

		{#if view?.warnings && view.warnings.length > 0}
			<div
				class="rounded-lg border p-2.5 text-xs"
				style="border-color: var(--c-amber); color: var(--c-amber)"
			>
				{#each view.warnings as warning}
					<p>{warning}</p>
				{/each}
			</div>
		{/if}
		{#if error}
			<AlertBanner tone="error" message={error} ondismiss={() => (error = null)} />
		{/if}
		{#if restartStatus}
			<AlertBanner tone="info" message={restartStatus} dismissible={false} autoHideMs={0} />
		{/if}
		{#if restartBusy}
			<AlertBanner
				tone="warn"
				title="Uplink is busy — confirm restart"
				message={`Active workload(s): ${describeBusyWorkloads(restartBusy.busy)}.`}
				autoHideMs={0}
				ondismiss={() => (restartBusy = null)}
			>
				{#snippet actions()}
					<button
						type="button"
						class="rounded-lg border px-2.5 py-1 text-[11px] font-medium transition hover:bg-white/5"
						style="border-color: var(--c-border); color: var(--c-subtext)"
						onclick={() => (restartBusy = null)}
					>
						Cancel
					</button>
					<button
						type="button"
						class="rounded-lg px-2.5 py-1 text-[11px] font-semibold transition"
						style="background: var(--c-crimson); color: var(--c-bg)"
						disabled={restarting}
						onclick={() => requestRestart(true)}
					>
						Force Restart
					</button>
				{/snippet}
			</AlertBanner>
		{/if}
		{#if postRestartNotice}
			<AlertBanner
				tone="ok"
				message={postRestartNotice.message}
				autoHideMs={postRestartNotice.offerNotifyTest ? 0 : undefined}
				ondismiss={() => (postRestartNotice = null)}
			>
				{#snippet actions()}
					{#if postRestartNotice?.offerNotifyTest}
						<button
							type="button"
							class="rounded-lg border px-2.5 py-1 text-[11px] font-semibold transition hover:bg-white/5 disabled:opacity-50"
							style="border-color: var(--c-ok); color: var(--c-ok)"
							disabled={testingNotify}
							onclick={() => testNotification('runtime')}
						>
							{testingNotify ? 'Sending…' : 'Send Test Notification'}
						</button>
					{/if}
				{/snippet}
			</AlertBanner>
		{/if}
		{#if notice}
			<AlertBanner
				tone="ok"
				message={notice}
				autoHideMs={pendingRestart ? 0 : undefined}
				ondismiss={() => (notice = null)}
			>
				{#snippet actions()}
					{#if pendingRestart && !restarting}
						<button
							type="button"
							class="inline-flex items-center gap-1 rounded-lg px-2.5 py-1 text-[11px] font-semibold transition"
							style="background: var(--c-accent); color: var(--c-bg)"
							disabled={saving || restarting}
							onclick={() => requestRestart(false)}
						>
							<RotateCw class="h-3 w-3" />
							Restart Uplink Now
						</button>
					{/if}
				{/snippet}
			</AlertBanner>
		{:else if pendingRestart && !restarting}
			<AlertBanner
				tone="warn"
				message="Saved uplink.toml changes are waiting for an Uplink restart to take effect."
				dismissible={false}
				autoHideMs={0}
			>
				{#snippet actions()}
					<button
						type="button"
						class="inline-flex items-center gap-1 rounded-lg px-2.5 py-1 text-[11px] font-semibold transition"
						style="background: var(--c-accent); color: var(--c-bg)"
						disabled={saving || restarting}
						onclick={() => requestRestart(false)}
					>
						<RotateCw class="h-3 w-3" />
						Restart Uplink Now
					</button>
				{/snippet}
			</AlertBanner>
		{/if}
		<div class="flex flex-wrap items-center justify-between gap-2">
			<span class="text-xs" style="color: var(--c-muted)">
				{hasErrors
					? `${Object.keys(form.errors).length} field error${Object.keys(form.errors).length === 1 ? '' : 's'}`
					: changedCount > 0
						? `${changedCount} unsaved change${changedCount === 1 ? '' : 's'}`
						: 'No unsaved changes'}
			</span>
			<div class="flex flex-wrap items-center gap-2">
				<button
					type="button"
					class="inline-flex min-h-8 items-center gap-1.5 rounded-lg border px-3 text-xs font-semibold transition hover:bg-white/5 disabled:opacity-45"
					style="border-color: var(--c-accent); color: var(--c-accent)"
					disabled={saving || loading || restarting || changedCount === 0 || hasErrors}
					onclick={() => saveSettings()}
				>
					<Save class="h-3.5 w-3.5" />
					{saving ? 'Saving…' : 'Save Settings'}
				</button>
				<button
					type="button"
					class="inline-flex min-h-8 items-center gap-1.5 rounded-lg px-3 text-xs font-semibold transition disabled:opacity-45"
					style="background: var(--c-accent); color: var(--c-bg)"
					disabled={saving || loading || restarting || changedCount === 0 || hasErrors}
					onclick={() => saveAndRestart()}
				>
					<RotateCw class="h-3.5 w-3.5 {restarting ? 'animate-spin' : ''}" />
					{restarting ? 'Restarting…' : 'Save & Restart Uplink'}
				</button>
			</div>
		</div>
	</section>

	{#if view}
		<div class="grid grid-cols-1 gap-4 xl:grid-cols-2">
			{#each view.groups as group (group.name)}
				<section class="cockpit-card space-y-3 p-4">
					<div class="flex flex-wrap items-center justify-between gap-2">
						<h2 class="text-xs font-bold uppercase" style="color: var(--c-accent)">{group.name}</h2>
						{#if group.name === 'Notifications'}
							<button
								type="button"
								class="rounded-lg border px-2 py-0.5 text-[10px] font-medium transition hover:bg-white/5 disabled:opacity-50"
								style="border-color: var(--c-border); color: var(--c-subtext)"
								disabled={testingNotify || restarting}
								title={notifyDraftDirty
									? 'Send a test alert using your unsaved form draft'
									: 'Send a test alert using the saved uplink.toml notification settings'}
								onclick={() => testNotification()}
							>
								{testingNotify ? 'Sending…' : notifyDraftDirty ? 'Send Test (Draft)' : 'Send Test'}
							</button>
						{/if}
					</div>
					<div class="space-y-2.5">
						{#each group.fields as field (field.key)}
							<div class="rounded-xl p-2.5" style="background: var(--c-bg)">
								<div class="flex flex-wrap items-center justify-between gap-2">
									<label
										class="text-xs font-semibold"
										style="color: var(--c-text)"
										for={field.kind === 'table_list' || field.kind === 'gateway_hooks'
											? undefined
											: `setting-${field.key}`}
									>
										{field.label}
									</label>
									<span class="font-mono text-[10px]" style="color: var(--c-muted)">
										{field.configured ? 'in file' : 'default'} · {field.key}
									</span>
								</div>
								{#if field.kind === 'bool'}
									<label
										class="mt-2 inline-flex cursor-pointer items-center gap-2 text-xs"
										style="color: var(--c-subtext)"
									>
										<input
											id={`setting-${field.key}`}
											type="checkbox"
											checked={Boolean(draft[field.key])}
											class="accent-[var(--c-accent)]"
											onchange={(event) => (draft[field.key] = event.currentTarget.checked)}
										/>
										<span>{draft[field.key] ? 'Enabled' : 'Disabled'}</span>
									</label>
								{:else if field.kind === 'string_map'}
									<textarea
										id={`setting-${field.key}`}
										rows="3"
										value={String(draft[field.key] ?? '')}
										placeholder="requested-model = saved-group"
										class="mt-2 w-full rounded-lg border px-2.5 py-1.5 font-mono text-xs outline-none"
										style="background: var(--c-surface); border-color: var(--c-border); color: var(--c-text)"
										oninput={(event) => (draft[field.key] = event.currentTarget.value)}></textarea>
								{:else if field.kind === 'secret'}
									<div class="mt-2 flex flex-wrap items-center gap-2">
										<input
											id={`setting-${field.key}`}
											type="password"
											autocomplete="off"
											value={String(draft[field.key] ?? '')}
											placeholder={secretPlaceholder(field)}
											class="min-h-9 min-w-0 flex-1 rounded-lg border px-2.5 font-mono text-xs outline-none"
											style="background: var(--c-surface); border-color: var(--c-border); color: var(--c-text)"
											oninput={(event) => {
												draft[field.key] = event.currentTarget.value;
												if (event.currentTarget.value) clearSecrets[field.key] = false;
											}}
										/>
										{#if field.configured}
											<label
												class="inline-flex cursor-pointer items-center gap-1.5 text-xs"
												style="color: var(--c-subtext)"
											>
												<input
													type="checkbox"
													checked={Boolean(clearSecrets[field.key])}
													class="accent-[var(--c-crimson)]"
													onchange={(event) =>
														(clearSecrets[field.key] = event.currentTarget.checked)}
												/>
												Clear
											</label>
										{/if}
									</div>
								{:else if field.kind === 'enum'}
									<select
										id={`setting-${field.key}`}
										value={String(draft[field.key] ?? '')}
										class="mt-2 min-h-9 w-full rounded-lg border px-2 text-xs outline-none"
										style="background: var(--c-surface); border-color: var(--c-border); color: var(--c-text)"
										onchange={(event) => (draft[field.key] = event.currentTarget.value)}
									>
										{#each field.options ?? [] as option}
											<option value={option}>{option}</option>
										{/each}
									</select>
								{:else if field.kind === 'int'}
									<input
										id={`setting-${field.key}`}
										type="number"
										min={field.min}
										max={field.max}
										step="1"
										value={String(draft[field.key] ?? '')}
										class="mt-2 min-h-9 w-full rounded-lg border px-2.5 font-mono text-xs outline-none"
										style="background: var(--c-surface); border-color: var(--c-border); color: var(--c-text)"
										oninput={(event) => (draft[field.key] = event.currentTarget.value)}
									/>
								{:else if field.kind === 'string_list'}
									<textarea
										id={`setting-${field.key}`}
										rows="2"
										value={String(draft[field.key] ?? '')}
										placeholder="comma-separated values"
										class="mt-2 w-full rounded-lg border px-2.5 py-1.5 font-mono text-xs outline-none"
										style="background: var(--c-surface); border-color: var(--c-border); color: var(--c-text)"
										oninput={(event) => (draft[field.key] = event.currentTarget.value)}></textarea>
								{:else if field.kind === 'table_list'}
									<div id={`setting-${field.key}-table`} class="mt-2 space-y-2">
										{#each tableDraft[field.key] ?? [] as row, index (index)}
											<div
												class="rounded-lg border p-2.5"
												style="background: var(--c-surface); border-color: var(--c-border)"
											>
												<div class="flex items-center justify-between gap-2">
													<span class="font-mono text-[10px]" style="color: var(--c-muted)">
														#{index + 1}
													</span>
													<button
														type="button"
														class="rounded border px-1.5 py-0.5 text-[10px] transition hover:bg-white/5"
														style="border-color: var(--c-border); color: var(--c-muted)"
														onclick={() => removeTableRow(field.key, index)}
													>
														Remove
													</button>
												</div>
												<div class="mt-2 grid grid-cols-1 gap-2 sm:grid-cols-2">
													{#each field.columns ?? [] as column (column.key)}
														<label class="block text-[11px]" style="color: var(--c-subtext)">
															<span class="font-semibold" style="color: var(--c-text)">
																{column.label}{#if column.required}
																	*{/if}
															</span>
															{#if column.kind === 'tri_state_bool'}
																<select
																	value={row[column.key] ?? 'auto'}
																	class="mt-1 min-h-8 w-full rounded-lg border px-2 text-xs outline-none"
																	style="background: var(--c-bg); border-color: var(--c-border); color: var(--c-text)"
																	onchange={(event) =>
																		updateTableRowField(
																			field.key,
																			index,
																			column.key,
																			event.currentTarget.value
																		)}
																>
																	<option value="auto">auto</option>
																	<option value="true">true</option>
																	<option value="false">false</option>
																</select>
															{:else}
																<input
																	type="text"
																	value={row[column.key] ?? ''}
																	placeholder={column.kind === 'optional_text'
																		? 'empty = unset'
																		: (column.default ?? '')}
																	class="mt-1 min-h-8 w-full rounded-lg border px-2.5 font-mono text-xs outline-none"
																	style="background: var(--c-bg); border-color: var(--c-border); color: var(--c-text)"
																	oninput={(event) =>
																		updateTableRowField(
																			field.key,
																			index,
																			column.key,
																			event.currentTarget.value
																		)}
																/>
															{/if}
															<span class="mt-1 block text-[10px]" style="color: var(--c-muted)">
																{column.help}
															</span>
														</label>
													{/each}
												</div>
											</div>
										{/each}
										<button
											type="button"
											class="rounded-lg border px-2 py-1 text-[11px] font-medium transition hover:bg-white/5 disabled:opacity-45"
											style="border-color: var(--c-border); color: var(--c-subtext)"
											disabled={(tableDraft[field.key]?.length ?? 0) >= (field.max_items ?? 64)}
											onclick={() => addTableRow(field)}
										>
											+ Add {field.label.toLowerCase()}
										</button>
									</div>
								{:else if field.kind === 'gateway_hooks'}
									<div id={`setting-${field.key}-hooks`} class="mt-2 space-y-2.5">
										{#each gatewayHooksDraft[field.key] ?? [] as hook, index (index)}
											{#if hook.readonly || hook.kind === 'command'}
												<div
													class="rounded-lg border p-2.5 opacity-85"
													style="background: var(--c-surface); border-color: var(--c-border)"
												>
													<div class="flex flex-wrap items-center justify-between gap-2">
														<div
															class="flex items-center gap-1.5 text-xs font-semibold"
															style="color: var(--c-text)"
														>
															<Lock class="h-3.5 w-3.5" style="color: var(--c-amber)" />
															<span>{hook.name || `hook-${index + 1}`}</span>
															<span
																class="rounded-full border px-2 py-0.5 font-mono text-[10px]"
																style="border-color: var(--c-border); color: var(--c-muted)"
															>
																{hook.enabled ? 'enabled' : 'disabled'}
															</span>
														</div>
														<span
															class="rounded-full border px-2 py-0.5 text-[10px] font-medium"
															style="border-color: var(--c-amber); color: var(--c-amber)"
														>
															Command hook — edit in uplink.toml
														</span>
													</div>
													{#if hook.command_summary}
														<p class="mt-1.5 font-mono text-[11px]" style="color: var(--c-subtext)">
															{hook.command_summary}
														</p>
													{/if}
												</div>
											{:else}
												<div
													class="rounded-lg border p-2.5"
													style="background: var(--c-surface); border-color: var(--c-border)"
												>
													<div class="flex flex-wrap items-center justify-between gap-2">
														<div class="flex items-center gap-2">
															<span class="font-mono text-[10px]" style="color: var(--c-muted)">
																#{index + 1} · webhook
															</span>
															<label
																class="inline-flex cursor-pointer items-center gap-1.5 text-[11px]"
																style="color: var(--c-subtext)"
															>
																<input
																	type="checkbox"
																	checked={hook.enabled}
																	class="accent-[var(--c-accent)]"
																	onchange={(event) =>
																		updateGatewayHook(field.key, index, {
																			enabled: event.currentTarget.checked
																		})}
																/>
																<span>{hook.enabled ? 'Enabled' : 'Disabled'}</span>
															</label>
														</div>
														<button
															type="button"
															class="rounded border px-1.5 py-0.5 text-[10px] transition hover:bg-white/5"
															style="border-color: var(--c-border); color: var(--c-muted)"
															onclick={() => removeGatewayHook(field.key, index)}
														>
															Remove
														</button>
													</div>
													<div class="mt-2 grid grid-cols-1 gap-2 sm:grid-cols-2">
														<label class="block text-[11px]" style="color: var(--c-subtext)">
															<span class="font-semibold" style="color: var(--c-text)">Name*</span>
															<input
																type="text"
																value={hook.name}
																placeholder="bifrost-refresh"
																class="mt-1 min-h-8 w-full rounded-lg border px-2.5 font-mono text-xs outline-none"
																style="background: var(--c-bg); border-color: var(--c-border); color: var(--c-text)"
																oninput={(event) =>
																	updateGatewayHook(field.key, index, {
																		name: event.currentTarget.value
																	})}
															/>
														</label>
														<label class="block text-[11px]" style="color: var(--c-subtext)">
															<span class="font-semibold" style="color: var(--c-text)">
																Timeout (s)*
															</span>
															<input
																type="number"
																min="1"
																max="60"
																step="1"
																value={hook.timeout_seconds}
																class="mt-1 min-h-8 w-full rounded-lg border px-2.5 font-mono text-xs outline-none"
																style="background: var(--c-bg); border-color: var(--c-border); color: var(--c-text)"
																oninput={(event) =>
																	updateGatewayHook(field.key, index, {
																		timeout_seconds: event.currentTarget.value
																	})}
															/>
														</label>
														<label
															class="block text-[11px] sm:col-span-2"
															style="color: var(--c-subtext)"
														>
															<span class="font-semibold" style="color: var(--c-text)">URL*</span>
															<input
																type="text"
																value={hook.url}
																placeholder="http://192.0.2.20:8080/refresh"
																class="mt-1 min-h-8 w-full rounded-lg border px-2.5 font-mono text-xs outline-none"
																style="background: var(--c-bg); border-color: var(--c-border); color: var(--c-text)"
																oninput={(event) =>
																	updateGatewayHook(field.key, index, {
																		url: event.currentTarget.value
																	})}
															/>
														</label>
														<label class="block text-[11px]" style="color: var(--c-subtext)">
															<span class="font-semibold" style="color: var(--c-text)">Method</span>
															<select
																value={hook.method}
																class="mt-1 min-h-8 w-full rounded-lg border px-2 text-xs outline-none"
																style="background: var(--c-bg); border-color: var(--c-border); color: var(--c-text)"
																onchange={(event) =>
																	updateGatewayHook(field.key, index, {
																		method: event.currentTarget.value === 'PUT' ? 'PUT' : 'POST'
																	})}
															>
																<option value="POST">POST</option>
																<option value="PUT">PUT</option>
															</select>
														</label>
														<label class="block text-[11px]" style="color: var(--c-subtext)">
															<span class="font-semibold" style="color: var(--c-text)">
																Payload
															</span>
															<select
																value={hook.payload}
																class="mt-1 min-h-8 w-full rounded-lg border px-2 text-xs outline-none"
																style="background: var(--c-bg); border-color: var(--c-border); color: var(--c-text)"
																onchange={(event) =>
																	updateGatewayHook(field.key, index, {
																		payload:
																			event.currentTarget.value === 'empty' ? 'empty' : 'chaldea'
																	})}
															>
																<option value="chaldea">chaldea</option>
																<option value="empty">empty</option>
															</select>
														</label>
														<div class="sm:col-span-2">
															<span
																class="block text-[11px] font-semibold"
																style="color: var(--c-text)"
															>
																Bearer Token (write-only)
															</span>
															<div class="mt-1 flex flex-wrap items-center gap-2">
																<input
																	type="password"
																	autocomplete="off"
																	value={hook.token}
																	placeholder={hook.has_token
																		? 'write-only; leave blank to keep'
																		: 'optional bearer token'}
																	class="min-h-8 min-w-0 flex-1 rounded-lg border px-2.5 font-mono text-xs outline-none"
																	style="background: var(--c-bg); border-color: var(--c-border); color: var(--c-text)"
																	oninput={(event) =>
																		updateGatewayHook(field.key, index, {
																			token: event.currentTarget.value,
																			clear_token: event.currentTarget.value
																				? false
																				: hook.clear_token
																		})}
																/>
																{#if hook.has_token}
																	<label
																		class="inline-flex cursor-pointer items-center gap-1.5 text-xs"
																		style="color: var(--c-subtext)"
																	>
																		<input
																			type="checkbox"
																			checked={hook.clear_token}
																			class="accent-[var(--c-crimson)]"
																			onchange={(event) =>
																				updateGatewayHook(field.key, index, {
																					clear_token: event.currentTarget.checked,
																					token: event.currentTarget.checked ? '' : hook.token
																				})}
																		/>
																		Clear
																	</label>
																{/if}
															</div>
														</div>
													</div>
													{#if hook.token_env || hook.header_envs.length > 0 || hook.inline_headers.length > 0}
														<div class="mt-2 flex flex-wrap items-center gap-1.5">
															{#if hook.token_env}
																<span
																	class="cockpit-pill px-2 py-0.5 font-mono text-[10px]"
																	style="color: var(--c-cyan)"
																	title="Preserved from uplink.toml on save"
																>
																	token_env: {hook.token_env}
																</span>
															{/if}
															{#if hook.header_envs.length > 0}
																<span
																	class="cockpit-pill px-2 py-0.5 font-mono text-[10px]"
																	style="color: var(--c-cyan)"
																	title="Env-backed headers preserved from uplink.toml on save"
																>
																	header_envs: {hook.header_envs.join(', ')}
																</span>
															{/if}
															{#if hook.inline_headers.length > 0}
																<span
																	class="cockpit-pill px-2 py-0.5 font-mono text-[10px]"
																	style="color: var(--c-subtext)"
																	title="Inline headers preserved from uplink.toml on save"
																>
																	headers: {hook.inline_headers.join(', ')}
																</span>
															{/if}
														</div>
													{/if}
												</div>
											{/if}
										{/each}
										<button
											type="button"
											class="rounded-lg border px-2 py-1 text-[11px] font-medium transition hover:bg-white/5 disabled:opacity-45"
											style="border-color: var(--c-border); color: var(--c-subtext)"
											disabled={editableWebhookCount(field.key) >= (field.max_items ?? 32)}
											onclick={() => addGatewayHook(field)}
										>
											+ Add Webhook Hook
										</button>
									</div>
								{:else}
									<input
										id={`setting-${field.key}`}
										type="text"
										value={String(draft[field.key] ?? '')}
										placeholder={field.kind === 'optional_string'
											? 'empty = unset'
											: field.format === 'hhmm'
												? '02:00'
												: ''}
										class="mt-2 min-h-9 w-full rounded-lg border px-2.5 font-mono text-xs outline-none"
										style="background: var(--c-surface); border-color: var(--c-border); color: var(--c-text)"
										oninput={(event) => (draft[field.key] = event.currentTarget.value)}
									/>
								{/if}
								<p class="mt-1.5 text-[11px]" style="color: var(--c-muted)">{field.help}</p>
								{#if form.errors[field.key]}
									<p class="mt-1 text-[11px]" style="color: var(--c-crimson)">
										{form.errors[field.key]}
									</p>
								{/if}
							</div>
						{/each}
					</div>
				</section>
			{/each}
		</div>
	{/if}
</div>
