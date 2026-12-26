<script lang="ts">
	import { onDestroy, tick, untrack } from 'svelte';
	import { ChevronRight, Lock, RefreshCw, RotateCw, Save, Search, X } from '@lucide/svelte';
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
	import {
		READONLY_SECTION_ID,
		buildSettingsNavState,
		collapseAllGroups,
		createDefaultExpandedGroups,
		expandAllGroups,
		expandGroup,
		readonlySectionMatchesQuery,
		settingsGroupId,
		toggleGroup
	} from '$lib/settingsNav';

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

	let filterQuery = $state('');
	let expandedGroups = $state<Set<string>>(createDefaultExpandedGroups());
	let activeSectionId = $state<string | null>(null);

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
	let errorCount = $derived(Object.keys(form.errors).length);
	let hasErrors = $derived(errorCount > 0);
	let notifyDraftDirty = $derived(
		Boolean(clearSecrets['notify.ntfy_url']) ||
			Boolean(clearSecrets['notify.token']) ||
			String(draft['notify.ntfy_url'] ?? '').trim().length > 0 ||
			String(draft['notify.token'] ?? '').trim().length > 0
	);

	let readonlyCommandHooks = $derived(
		(gatewayHooksDraft['gateway_hooks'] ?? []).filter(
			(hook) => hook.readonly || hook.kind === 'command'
		)
	);

	let nav = $derived(
		buildSettingsNavState({
			groups: view?.groups ?? [],
			expandedGroups,
			query: filterQuery,
			changes,
			errors: form.errors,
			draft,
			clearSecrets,
			gatewayHooksDraft,
			tableDraft,
			extraGroupIds: view ? [READONLY_SECTION_ID] : []
		})
	);

	let readonlyMatchesFilter = $derived(
		readonlySectionMatchesQuery(filterQuery, [
			view?.settings_path ?? '',
			...readonlyCommandHooks.map((hook) => `${hook.name} ${hook.command_summary ?? ''}`)
		])
	);
	let readonlyExpanded = $derived(
		(nav.isFiltered && readonlyMatchesFilter) || expandedGroups.has(READONLY_SECTION_ID)
	);
	let allGroupIds = $derived(
		view ? [...view.groups.map((group) => settingsGroupId(group.name)), READONLY_SECTION_ID] : []
	);

	async function jumpToSection(sectionId: string) {
		if (!sectionId) return;
		expandedGroups = expandGroup(expandedGroups, sectionId);
		activeSectionId = sectionId;
		await tick();
		const target = document.getElementById(sectionId);
		if (target) {
			const reducedMotion =
				typeof window !== 'undefined' &&
				window.matchMedia('(prefers-reduced-motion: reduce)').matches;
			target.scrollIntoView({ behavior: reducedMotion ? 'auto' : 'smooth', block: 'nearest' });
		}
	}

	function handleDrawerToggle(sectionId: string, lockedOpen = false) {
		activeSectionId = sectionId;
		if (lockedOpen) return;
		expandedGroups = toggleGroup(expandedGroups, sectionId);
	}

	function handleExpandAll() {
		expandedGroups = expandAllGroups(allGroupIds);
	}

	function handleCollapseAll() {
		expandedGroups = collapseAllGroups();
	}

	function isWideField(field: SettingsFieldView): boolean {
		return (
			field.kind === 'string_map' ||
			field.kind === 'string_list' ||
			field.kind === 'table_list' ||
			field.kind === 'gateway_hooks'
		);
	}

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

<div class="settings-shell">
	<!-- Flat header directly on canvas -->
	<header class="settings-header pb-3">
		<div class="flex flex-wrap items-baseline justify-between gap-x-4 gap-y-1">
			<div class="min-w-0">
				<h2 class="text-sm font-bold tracking-tight" style="color: var(--c-text)">
					Validated Uplink Settings
				</h2>
				<p class="mt-0.5 max-w-[68ch] text-xs" style="color: var(--c-muted)">
					Whitelisted <code class="font-mono">uplink.toml</code> fields validated before atomic mode 0600
					write and applied on Uplink restart.
				</p>
			</div>
			{#if view}
				<p
					class="max-w-full truncate font-mono text-[11px]"
					style="color: var(--c-muted)"
					title={view.settings_path}
				>
					{view.settings_path}
				</p>
			{/if}
		</div>
	</header>

	<!-- Mobile compact search + jump bar (< md) -->
	{#if view}
		<div class="settings-mobile-bar flex flex-col gap-2 py-3 md:hidden">
			<div class="relative flex items-center">
				<Search
					class="pointer-events-none absolute left-2.5 h-3.5 w-3.5"
					style="color: var(--c-muted)"
				/>
				<input
					type="search"
					aria-label="Filter settings"
					placeholder="Filter settings…"
					value={filterQuery}
					class="settings-input settings-search-input w-full"
					oninput={(event) => (filterQuery = event.currentTarget.value)}
				/>
				{#if filterQuery}
					<button
						type="button"
						aria-label="Clear filter"
						class="settings-icon-btn absolute right-1.5"
						onclick={() => (filterQuery = '')}
					>
						<X class="h-3.5 w-3.5" />
					</button>
				{/if}
			</div>
			<div class="flex items-center gap-2">
				<select
					aria-label="Jump to settings section"
					class="settings-input min-w-0 flex-1"
					value={activeSectionId ?? ''}
					onchange={(event) => {
						const targetId = event.currentTarget.value;
						if (targetId) void jumpToSection(targetId);
					}}
				>
					<option value="">Jump to section…</option>
					{#each nav.visibleGroups as group (group.id)}
						<option value={group.id}>
							{group.name} ({nav.isFiltered
								? group.matchedCount
								: group.totalCount}){group.errorCount > 0
								? ` · ${group.errorCount} err`
								: group.changedCount > 0
									? ` · ${group.changedCount} edited`
									: ''}
						</option>
					{/each}
					{#if readonlyMatchesFilter}
						<option value={READONLY_SECTION_ID}>Read-only / Config-file-only</option>
					{/if}
				</select>
				<button
					type="button"
					class="settings-link-btn shrink-0"
					disabled={nav.isFiltered || (!nav.canExpandAll && !nav.canCollapseAll)}
					onclick={() => (nav.canExpandAll ? handleExpandAll() : handleCollapseAll())}
				>
					{nav.canExpandAll ? 'Expand all' : 'Collapse all'}
				</button>
			</div>
		</div>
	{/if}

	<!-- Two-column desktop layout: sticky TOC sidebar + right drawers pane -->
	<div class="mt-3 grid grid-cols-1 gap-6 md:grid-cols-[220px_minmax(0,1fr)]">
		<!-- Left sticky TOC (desktop) -->
		<aside class="hidden md:block">
			<nav
				aria-label="Settings sections"
				class="sticky top-[4.5rem] max-h-[calc(100dvh-5.5rem)] space-y-3 overflow-y-auto"
			>
				<div class="relative flex items-center">
					<Search
						class="pointer-events-none absolute left-2.5 h-3.5 w-3.5"
						style="color: var(--c-muted)"
					/>
					<input
						type="search"
						aria-label="Filter settings"
						placeholder="Filter settings…"
						value={filterQuery}
						class="settings-input settings-search-input w-full"
						oninput={(event) => (filterQuery = event.currentTarget.value)}
					/>
					{#if filterQuery}
						<button
							type="button"
							aria-label="Clear filter"
							class="settings-icon-btn absolute right-1.5"
							onclick={() => (filterQuery = '')}
						>
							<X class="h-3.5 w-3.5" />
						</button>
					{/if}
				</div>

				{#if view}
					<ul class="space-y-0.5">
						{#each nav.visibleGroups as group (group.id)}
							{@const isActive = activeSectionId === group.id}
							<li>
								<button
									type="button"
									class="settings-toc-item"
									class:is-active={isActive}
									aria-current={isActive ? 'true' : undefined}
									onclick={() => void jumpToSection(group.id)}
								>
									<span class="min-w-0 truncate">{group.name}</span>
									<span class="tabular flex shrink-0 items-center gap-1.5 text-[11px]">
										{#if group.errorCount > 0}
											<span class="font-semibold" style="color: var(--c-crimson)">
												{group.errorCount} err
											</span>
										{:else if group.changedCount > 0}
											<span
												class="inline-flex items-center gap-1 font-semibold"
												style="color: var(--c-accent)"
											>
												<span class="settings-dot" style="background: var(--c-accent)"></span>
												{group.changedCount}
											</span>
										{:else}
											<span style="color: var(--c-muted)">
												{nav.isFiltered ? group.matchedCount : group.totalCount}
											</span>
										{/if}
									</span>
								</button>
							</li>
						{/each}
					</ul>

					{#if readonlyMatchesFilter}
						<div class="settings-divider-top pt-2">
							<button
								type="button"
								class="settings-toc-item"
								class:is-active={activeSectionId === READONLY_SECTION_ID}
								aria-current={activeSectionId === READONLY_SECTION_ID ? 'true' : undefined}
								onclick={() => void jumpToSection(READONLY_SECTION_ID)}
							>
								<span class="min-w-0 truncate">Read-only / Config-file-only</span>
								{#if readonlyCommandHooks.length > 0}
									<span class="tabular shrink-0 text-[11px]" style="color: var(--c-muted)">
										{readonlyCommandHooks.length}
									</span>
								{/if}
							</button>
						</div>
					{/if}

					<div class="settings-divider-top flex items-center gap-3 pt-2.5 text-[11px]">
						<button
							type="button"
							class="settings-link-btn"
							disabled={!nav.canExpandAll}
							onclick={handleExpandAll}
						>
							Expand all
						</button>
						<span aria-hidden="true" style="color: var(--c-border)">·</span>
						<button
							type="button"
							class="settings-link-btn"
							disabled={!nav.canCollapseAll}
							onclick={handleCollapseAll}
						>
							Collapse all
						</button>
					</div>
				{/if}
			</nav>
		</aside>

		<!-- Right pane: sticky action strip + banners + collapsible drawers -->
		<div class="min-w-0">
			<!-- Sticky compact action strip directly on canvas (sticky on mobile only with unsaved changes/errors) -->
			<div
				class="settings-action-bar z-10 flex flex-wrap items-center justify-between gap-2 py-2.5 {changedCount >
					0 || hasErrors
					? 'sticky top-14'
					: 'md:sticky md:top-14'}"
			>
				<div class="tabular flex min-w-0 flex-wrap items-center gap-x-2 gap-y-0.5 text-xs">
					{#if hasErrors}
						<span class="font-semibold" style="color: var(--c-crimson)">
							{errorCount} field error{errorCount === 1 ? '' : 's'}
						</span>
					{:else if changedCount > 0}
						<span class="font-semibold" style="color: var(--c-accent)">
							{changedCount} unsaved change{changedCount === 1 ? '' : 's'}
						</span>
					{:else}
						<span style="color: var(--c-muted)">No unsaved changes</span>
					{/if}
					{#if nav.isFiltered}
						<span aria-hidden="true" style="color: var(--c-border)">·</span>
						<span style="color: var(--c-muted)">
							{nav.totalMatchedFields} match{nav.totalMatchedFields === 1 ? '' : 'es'}
						</span>
					{/if}
				</div>

				<div class="flex flex-wrap items-center gap-2">
					<button
						type="button"
						class="settings-ghost-btn"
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
						<RefreshCw class="h-3.5 w-3.5 {loading ? 'animate-spin' : ''}" />
						Reload
					</button>
					<button
						type="button"
						class="settings-secondary-btn"
						disabled={saving || loading || restarting || changedCount === 0 || hasErrors}
						onclick={() => saveSettings()}
					>
						<Save class="h-3.5 w-3.5" />
						{saving ? 'Saving…' : 'Save Settings'}
					</button>
					<button
						type="button"
						class="settings-primary-btn"
						disabled={saving || loading || restarting || changedCount === 0 || hasErrors}
						onclick={() => saveAndRestart()}
					>
						<RotateCw class="h-3.5 w-3.5 {restarting ? 'animate-spin' : ''}" />
						{restarting ? 'Restarting…' : 'Save & Restart Uplink'}
					</button>
				</div>
			</div>

			<!-- Status banners & warnings -->
			{#if (view?.warnings && view.warnings.length > 0) || error || restartStatus || restartBusy || postRestartNotice || notice || (pendingRestart && !restarting)}
				<div class="space-y-2 pt-3">
					{#if view?.warnings && view.warnings.length > 0}
						<div
							class="border-l-2 py-1.5 pl-3 text-xs"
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
									class="settings-ghost-btn"
									onclick={() => (restartBusy = null)}
								>
									Cancel
								</button>
								<button
									type="button"
									class="settings-danger-btn"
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
										class="settings-secondary-btn"
										style="color: var(--c-ok)"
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
										class="settings-primary-btn"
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
									class="settings-primary-btn"
									disabled={saving || restarting}
									onclick={() => requestRestart(false)}
								>
									<RotateCw class="h-3 w-3" />
									Restart Uplink Now
								</button>
							{/snippet}
						</AlertBanner>
					{/if}
				</div>
			{/if}

			{#if loading && !view}
				<p class="py-8 text-xs" style="color: var(--c-muted)">Loading Uplink settings…</p>
			{:else if view}
				{#if nav.isFiltered && nav.visibleGroups.length === 0 && !readonlyMatchesFilter}
					<div class="settings-drawer py-8 text-xs">
						<p style="color: var(--c-subtext)">
							No settings match <span class="font-mono">"{nav.query}"</span>.
						</p>
						<button type="button" class="settings-link-btn mt-2" onclick={() => (filterQuery = '')}>
							Clear filter
						</button>
					</div>
				{:else}
					<div class="mt-1">
						{#each nav.visibleGroups as group (group.id)}
							{@const lockedOpen = group.autoExpandedByError || group.autoExpandedByFilter}
							<section id={group.id} class="settings-drawer scroll-mt-28">
								<div class="flex items-center justify-between gap-2">
									<button
										type="button"
										class="settings-drawer-trigger flex min-w-0 flex-1 items-center gap-2.5 py-3 text-left"
										aria-expanded={group.isExpanded}
										aria-controls={`${group.id}-panel`}
										title={group.autoExpandedByError
											? 'Expanded because this section has validation errors'
											: group.autoExpandedByFilter
												? 'Expanded while filter is active'
												: undefined}
										onclick={() => handleDrawerToggle(group.id, lockedOpen)}
									>
										<ChevronRight
											class="h-3.5 w-3.5 shrink-0 transition-transform duration-150 {group.isExpanded
												? 'rotate-90'
												: ''}"
											style="color: var(--c-muted)"
										/>
										<span class="settings-drawer-title truncate text-sm font-semibold">
											{group.name}
										</span>
										<span
											class="tabular hidden truncate text-xs sm:inline"
											style="color: var(--c-muted)"
										>
											{group.summary}
										</span>
										{#if nav.isFiltered}
											<span class="tabular shrink-0 text-[11px]" style="color: var(--c-subtext)">
												({group.matchedCount}/{group.totalCount})
											</span>
										{/if}
									</button>

									<div class="tabular flex shrink-0 items-center gap-3 text-xs">
										{#if group.name === 'Notifications'}
											<button
												type="button"
												class="settings-ghost-btn"
												disabled={testingNotify || restarting}
												title={notifyDraftDirty
													? 'Send a test alert using your unsaved form draft'
													: 'Send a test alert using the saved uplink.toml notification settings'}
												onclick={() => testNotification()}
											>
												{testingNotify
													? 'Sending…'
													: notifyDraftDirty
														? 'Send Test (Draft)'
														: 'Send Test'}
											</button>
										{/if}

										{#if group.errorCount > 0}
											<span class="font-semibold" style="color: var(--c-crimson)">
												{group.errorCount} error{group.errorCount === 1 ? '' : 's'}
											</span>
										{:else if group.changedCount > 0}
											<span
												class="inline-flex items-center gap-1.5 font-semibold"
												style="color: var(--c-accent)"
											>
												<span class="settings-dot" style="background: var(--c-accent)"></span>
												{group.changedCount} unsaved
											</span>
										{/if}
									</div>
								</div>

								{#if group.isExpanded}
									<div id={`${group.id}-panel`} class="settings-field-list pb-2 sm:pl-6">
										{#each group.matchedFields as field (field.key)}
											{@const wide = isWideField(field)}
											{@const fieldErr = form.errors[field.key]}
											<div
												class="settings-field-row py-3 {wide
													? 'space-y-2'
													: 'grid grid-cols-1 gap-2.5 sm:grid-cols-[minmax(0,1fr)_minmax(210px,280px)] sm:items-start sm:gap-6'}"
											>
												<div class="min-w-0">
													<div class="flex flex-wrap items-baseline gap-x-2 gap-y-0.5">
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
													<p
														class="mt-1 max-w-[62ch] text-[11px] leading-relaxed"
														style="color: var(--c-muted)"
													>
														{field.help}
													</p>
													{#if fieldErr}
														<p
															id={`setting-err-${field.key}`}
															class="mt-1 text-[11px] font-medium"
															style="color: var(--c-crimson)"
														>
															{fieldErr}
														</p>
													{/if}
												</div>

												<div class="min-w-0">
													{#if field.kind === 'bool'}
														<label
															class="inline-flex min-h-8 cursor-pointer items-center gap-2 text-xs"
															style="color: var(--c-subtext)"
														>
															<input
																id={`setting-${field.key}`}
																type="checkbox"
																checked={Boolean(draft[field.key])}
																aria-invalid={Boolean(fieldErr)}
																aria-describedby={fieldErr ? `setting-err-${field.key}` : undefined}
																class="accent-[var(--c-accent)]"
																onchange={(event) =>
																	(draft[field.key] = event.currentTarget.checked)}
															/>
															<span>{draft[field.key] ? 'Enabled' : 'Disabled'}</span>
														</label>
													{:else if field.kind === 'string_map'}
														<textarea
															id={`setting-${field.key}`}
															rows="3"
															value={String(draft[field.key] ?? '')}
															placeholder="requested-model = saved-group"
															aria-invalid={Boolean(fieldErr)}
															aria-describedby={fieldErr ? `setting-err-${field.key}` : undefined}
															class="settings-input w-full py-1.5 font-mono"
															oninput={(event) => (draft[field.key] = event.currentTarget.value)}
														></textarea>
													{:else if field.kind === 'secret'}
														<div class="flex flex-wrap items-center gap-2">
															<input
																id={`setting-${field.key}`}
																type="password"
																autocomplete="off"
																value={String(draft[field.key] ?? '')}
																placeholder={secretPlaceholder(field)}
																aria-invalid={Boolean(fieldErr)}
																aria-describedby={fieldErr ? `setting-err-${field.key}` : undefined}
																class="settings-input min-w-0 flex-1 font-mono"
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
																		onchange={(event) => {
																			const checked = event.currentTarget.checked;
																			clearSecrets[field.key] = checked;
																			if (checked) draft[field.key] = '';
																		}}
																	/>
																	Clear
																</label>
															{/if}
														</div>
													{:else if field.kind === 'enum'}
														<select
															id={`setting-${field.key}`}
															value={String(draft[field.key] ?? '')}
															aria-invalid={Boolean(fieldErr)}
															aria-describedby={fieldErr ? `setting-err-${field.key}` : undefined}
															class="settings-input w-full"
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
															aria-invalid={Boolean(fieldErr)}
															aria-describedby={fieldErr ? `setting-err-${field.key}` : undefined}
															class="settings-input tabular w-full font-mono"
															oninput={(event) => (draft[field.key] = event.currentTarget.value)}
														/>
													{:else if field.kind === 'string_list'}
														<textarea
															id={`setting-${field.key}`}
															rows="2"
															value={String(draft[field.key] ?? '')}
															placeholder="comma-separated values"
															aria-invalid={Boolean(fieldErr)}
															aria-describedby={fieldErr ? `setting-err-${field.key}` : undefined}
															class="settings-input w-full py-1.5 font-mono"
															oninput={(event) => (draft[field.key] = event.currentTarget.value)}
														></textarea>
													{:else if field.kind === 'table_list'}
														<div id={`setting-${field.key}-table`} class="space-y-3">
															<div class="settings-sub-list">
																{#each tableDraft[field.key] ?? [] as row, index (index)}
																	<div class="settings-sub-row py-3">
																		<div class="flex items-center justify-between gap-2">
																			<span
																				class="tabular font-mono text-[11px] font-medium"
																				style="color: var(--c-muted)"
																			>
																				#{index + 1}
																			</span>
																			<button
																				type="button"
																				class="settings-link-btn"
																				onclick={() => removeTableRow(field.key, index)}
																			>
																				Remove
																			</button>
																		</div>
																		<div class="mt-2 grid grid-cols-1 gap-3 sm:grid-cols-2">
																			{#each field.columns ?? [] as column (column.key)}
																				<label
																					class="block text-[11px]"
																					style="color: var(--c-subtext)"
																				>
																					<span class="font-semibold" style="color: var(--c-text)">
																						{column.label}{#if column.required}*{/if}
																					</span>
																					{#if column.kind === 'tri_state_bool'}
																						<select
																							value={row[column.key] ?? 'auto'}
																							class="settings-input mt-1 w-full"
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
																							class="settings-input mt-1 w-full font-mono"
																							oninput={(event) =>
																								updateTableRowField(
																									field.key,
																									index,
																									column.key,
																									event.currentTarget.value
																								)}
																						/>
																					{/if}
																					<span
																						class="mt-1 block text-[10px]"
																						style="color: var(--c-muted)"
																					>
																						{column.help}
																					</span>
																				</label>
																			{/each}
																		</div>
																	</div>
																{/each}
															</div>
															<button
																type="button"
																class="settings-ghost-btn"
																disabled={(tableDraft[field.key]?.length ?? 0) >=
																	(field.max_items ?? 64)}
																onclick={() => addTableRow(field)}
															>
																+ Add {field.label.toLowerCase()}
															</button>
														</div>
													{:else if field.kind === 'gateway_hooks'}
														<div id={`setting-${field.key}-hooks`} class="space-y-3">
															<div class="settings-sub-list">
																{#each gatewayHooksDraft[field.key] ?? [] as hook, index (index)}
																	{#if hook.readonly || hook.kind === 'command'}
																		<div
																			class="settings-sub-row border-l-2 py-3 pl-3"
																			style="border-left-color: var(--c-amber)"
																		>
																			<div
																				class="flex flex-wrap items-center justify-between gap-2"
																			>
																				<div
																					class="flex min-w-0 flex-wrap items-center gap-x-2 gap-y-0.5 text-xs"
																				>
																					<Lock
																						class="h-3.5 w-3.5 shrink-0"
																						style="color: var(--c-amber)"
																					/>
																					<span class="font-semibold" style="color: var(--c-text)">
																						{hook.name || `hook-${index + 1}`}
																					</span>
																					<span
																						class="font-mono text-[11px]"
																						style="color: var(--c-muted)"
																					>
																						{hook.enabled ? 'enabled' : 'disabled'} · command
																					</span>
																				</div>
																				<span
																					class="text-[11px] font-medium"
																					style="color: var(--c-amber)"
																				>
																					Command hook — edit in uplink.toml
																				</span>
																			</div>
																			{#if hook.command_summary}
																				<p
																					class="mt-1.5 break-all font-mono text-[11px]"
																					style="color: var(--c-subtext)"
																				>
																					{hook.command_summary}
																				</p>
																			{/if}
																		</div>
																	{:else}
																		<div class="settings-sub-row py-3">
																			<div
																				class="flex flex-wrap items-center justify-between gap-2"
																			>
																				<div class="flex items-center gap-3">
																					<span
																						class="tabular font-mono text-[11px]"
																						style="color: var(--c-muted)"
																					>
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
																					class="settings-link-btn"
																					onclick={() => removeGatewayHook(field.key, index)}
																				>
																					Remove
																				</button>
																			</div>

																			<div class="mt-2.5 grid grid-cols-1 gap-3 sm:grid-cols-2">
																				<label
																					class="block text-[11px]"
																					style="color: var(--c-subtext)"
																				>
																					<span class="font-semibold" style="color: var(--c-text)">
																						Name*
																					</span>
																					<input
																						type="text"
																						value={hook.name}
																						placeholder="bifrost-refresh"
																						class="settings-input mt-1 w-full font-mono"
																						oninput={(event) =>
																							updateGatewayHook(field.key, index, {
																								name: event.currentTarget.value
																							})}
																					/>
																				</label>
																				<label
																					class="block text-[11px]"
																					style="color: var(--c-subtext)"
																				>
																					<span class="font-semibold" style="color: var(--c-text)">
																						Timeout (s)*
																					</span>
																					<input
																						type="number"
																						min="1"
																						max="60"
																						step="1"
																						value={hook.timeout_seconds}
																						class="settings-input tabular mt-1 w-full font-mono"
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
																					<span class="font-semibold" style="color: var(--c-text)">
																						URL*
																					</span>
																					<input
																						type="text"
																						value={hook.url}
																						placeholder="http://192.0.2.20:8080/refresh"
																						class="settings-input mt-1 w-full font-mono"
																						oninput={(event) =>
																							updateGatewayHook(field.key, index, {
																								url: event.currentTarget.value
																							})}
																					/>
																				</label>
																				<label
																					class="block text-[11px]"
																					style="color: var(--c-subtext)"
																				>
																					<span class="font-semibold" style="color: var(--c-text)">
																						Method
																					</span>
																					<select
																						value={hook.method}
																						class="settings-input mt-1 w-full"
																						onchange={(event) =>
																							updateGatewayHook(field.key, index, {
																								method:
																									event.currentTarget.value === 'PUT'
																										? 'PUT'
																										: 'POST'
																							})}
																					>
																						<option value="POST">POST</option>
																						<option value="PUT">PUT</option>
																					</select>
																				</label>
																				<label
																					class="block text-[11px]"
																					style="color: var(--c-subtext)"
																				>
																					<span class="font-semibold" style="color: var(--c-text)">
																						Payload
																					</span>
																					<select
																						value={hook.payload}
																						class="settings-input mt-1 w-full"
																						onchange={(event) =>
																							updateGatewayHook(field.key, index, {
																								payload:
																									event.currentTarget.value === 'empty'
																										? 'empty'
																										: 'chaldea'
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
																							class="settings-input min-w-0 flex-1 font-mono"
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
																											token: event.currentTarget.checked
																												? ''
																												: hook.token
																										})}
																								/>
																								Clear
																							</label>
																						{/if}
																					</div>
																				</div>
																			</div>

																			{#if hook.token_env || hook.header_envs.length > 0 || hook.inline_headers.length > 0}
																				<p
																					class="mt-2 break-words font-mono text-[11px]"
																					style="color: var(--c-muted)"
																					title="Preserved from uplink.toml on save"
																				>
																					Preserved from uplink.toml:{#if hook.token_env}{' '}token_env={hook.token_env}{/if}{#if hook.header_envs.length > 0}{hook.token_env
																							? ' · '
																							: ' '}header_envs={hook.header_envs.join(
																							', '
																						)}{/if}{#if hook.inline_headers.length > 0}{hook.token_env ||
																						hook.header_envs.length > 0
																							? ' · '
																							: ' '}headers={hook.inline_headers.join(', ')}{/if}
																				</p>
																			{/if}
																		</div>
																	{/if}
																{/each}
															</div>
															<button
																type="button"
																class="settings-ghost-btn"
																disabled={editableWebhookCount(field.key) >=
																	(field.max_items ?? 32)}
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
															aria-invalid={Boolean(fieldErr)}
															aria-describedby={fieldErr ? `setting-err-${field.key}` : undefined}
															class="settings-input w-full font-mono"
															oninput={(event) => (draft[field.key] = event.currentTarget.value)}
														/>
													{/if}
												</div>
											</div>
										{/each}
									</div>
								{/if}
							</section>
						{/each}

						<!-- Read-only / Config-file-only collapsible section -->
						{#if readonlyMatchesFilter}
							<section id={READONLY_SECTION_ID} class="settings-drawer scroll-mt-28">
								<div class="flex items-center justify-between gap-2">
									<button
										type="button"
										class="settings-drawer-trigger flex min-w-0 flex-1 items-center gap-2.5 py-3 text-left"
										aria-expanded={readonlyExpanded}
										aria-controls={`${READONLY_SECTION_ID}-panel`}
										title={nav.isFiltered && readonlyMatchesFilter
											? 'Expanded while filter is active'
											: undefined}
										onclick={() =>
											handleDrawerToggle(
												READONLY_SECTION_ID,
												nav.isFiltered && readonlyMatchesFilter
											)}
									>
										<ChevronRight
											class="h-3.5 w-3.5 shrink-0 transition-transform duration-150 {readonlyExpanded
												? 'rotate-90'
												: ''}"
											style="color: var(--c-muted)"
										/>
										<span class="settings-drawer-title truncate text-sm font-semibold">
											Read-only / Config-file-only
										</span>
										<span
											class="tabular hidden truncate text-xs sm:inline"
											style="color: var(--c-muted)"
										>
											{readonlyCommandHooks.length > 0
												? `uplink.toml · ${readonlyCommandHooks.length} command hook${readonlyCommandHooks.length === 1 ? '' : 's'}`
												: 'uplink.toml boundaries'}
										</span>
									</button>
								</div>

								{#if readonlyExpanded}
									<dl id={`${READONLY_SECTION_ID}-panel`} class="settings-field-list pb-2 sm:pl-6">
										<div
											class="settings-field-row grid grid-cols-1 gap-1.5 py-3 sm:grid-cols-[180px_minmax(0,1fr)] sm:gap-6"
										>
											<dt class="text-xs font-semibold" style="color: var(--c-text)">
												Config file path
											</dt>
											<dd class="break-all font-mono text-xs" style="color: var(--c-subtext)">
												{view.settings_path}
											</dd>
										</div>
										<div
											class="settings-field-row grid grid-cols-1 gap-1.5 py-3 sm:grid-cols-[180px_minmax(0,1fr)] sm:gap-6"
										>
											<dt class="text-xs font-semibold" style="color: var(--c-text)">
												Config-file-only fields
											</dt>
											<dd
												class="max-w-[62ch] text-xs leading-relaxed"
												style="color: var(--c-muted)"
											>
												Executable paths, env-var selectors, and command gateway hooks stay
												config-file-only in <code class="font-mono">uplink.toml</code>.
											</dd>
										</div>
										<div
											class="settings-field-row grid grid-cols-1 gap-1.5 py-3 sm:grid-cols-[180px_minmax(0,1fr)] sm:gap-6"
										>
											<dt class="text-xs font-semibold" style="color: var(--c-text)">
												Write &amp; audit policy
											</dt>
											<dd
												class="max-w-[62ch] text-xs leading-relaxed"
												style="color: var(--c-muted)"
											>
												Changes are validated, written atomically with mode 0600 (with a
												<code class="font-mono">.bak</code> backup), audited by changed key name only,
												and take effect after an Uplink restart. Secret values are write-only and never
												returned.
											</dd>
										</div>
										<div
											class="settings-field-row grid grid-cols-1 gap-1.5 py-3 sm:grid-cols-[180px_minmax(0,1fr)] sm:gap-6"
										>
											<dt class="text-xs font-semibold" style="color: var(--c-text)">
												Live controls &amp; arrays
											</dt>
											<dd
												class="max-w-[62ch] text-xs leading-relaxed"
												style="color: var(--c-muted)"
											>
												Dedicated live controls (Quiet Hours, idle auto-unload, Flare update) remain
												available and show their effective source separately. Recipe/core source
												tables replace the whole array on save, so coordinate concurrent edits.
											</dd>
										</div>
										{#if readonlyCommandHooks.length > 0}
											<div
												class="settings-field-row grid grid-cols-1 gap-1.5 py-3 sm:grid-cols-[180px_minmax(0,1fr)] sm:gap-6"
											>
												<dt class="text-xs font-semibold" style="color: var(--c-text)">
													Command gateway hooks
												</dt>
												<dd class="space-y-1.5 text-xs">
													{#each readonlyCommandHooks as hook, index (`${index}:${hook.name}`)}
														<div class="flex flex-wrap items-baseline gap-x-2 gap-y-0.5">
															<span class="font-semibold" style="color: var(--c-text)">
																{hook.name || `command-${index + 1}`}
															</span>
															<span class="font-mono text-[11px]" style="color: var(--c-muted)">
																{hook.enabled ? 'enabled' : 'disabled'}
															</span>
															{#if hook.command_summary}
																<span
																	class="break-all font-mono text-[11px]"
																	style="color: var(--c-subtext)"
																>
																	· {hook.command_summary}
																</span>
															{/if}
														</div>
													{/each}
												</dd>
											</div>
										{/if}
									</dl>
								{/if}
							</section>
						{/if}
					</div>
				{/if}
			{/if}
		</div>
	</div>
</div>

<style>
	.settings-header,
	.settings-mobile-bar,
	.settings-action-bar,
	.settings-drawer {
		border-bottom: 1px solid color-mix(in srgb, var(--c-border) 45%, transparent);
	}

	.settings-divider-top {
		border-top: 1px solid color-mix(in srgb, var(--c-border) 40%, transparent);
	}

	.settings-action-bar {
		background: color-mix(in srgb, var(--c-bg) 94%, transparent);
		backdrop-filter: blur(8px);
	}

	.settings-toc-item {
		display: flex;
		width: 100%;
		align-items: center;
		justify-content: space-between;
		gap: 0.5rem;
		padding: 0.4rem 0.5rem 0.4rem 0.625rem;
		border-left: 2px solid transparent;
		font-size: 0.75rem;
		color: var(--c-subtext);
		text-align: left;
		transition:
			background-color 120ms ease,
			color 120ms ease,
			border-color 120ms ease;
	}

	.settings-toc-item:hover {
		background: color-mix(in srgb, var(--c-text) 6%, transparent);
		color: var(--c-text);
	}

	.settings-toc-item.is-active {
		border-left-color: var(--c-accent);
		background: color-mix(in srgb, var(--c-accent) 9%, transparent);
		color: var(--c-text);
		font-weight: 600;
	}

	.settings-toc-item:focus-visible,
	.settings-drawer-trigger:focus-visible,
	.settings-link-btn:focus-visible,
	.settings-ghost-btn:focus-visible,
	.settings-secondary-btn:focus-visible,
	.settings-primary-btn:focus-visible,
	.settings-danger-btn:focus-visible,
	.settings-icon-btn:focus-visible {
		outline: 2px solid var(--c-accent);
		outline-offset: 2px;
	}

	.settings-drawer-title {
		color: var(--c-text);
		transition: color 120ms ease;
	}

	.settings-drawer-trigger:hover .settings-drawer-title {
		color: var(--c-accent);
	}

	.settings-field-list > .settings-field-row + .settings-field-row,
	.settings-sub-list > .settings-sub-row + .settings-sub-row {
		border-top: 1px solid color-mix(in srgb, var(--c-border) 32%, transparent);
	}

	.settings-input {
		min-height: 2.125rem;
		padding: 0.375rem 0.625rem;
		border: 1px solid color-mix(in srgb, var(--c-border) 75%, transparent);
		border-radius: 0.375rem;
		background: var(--c-surface);
		color: var(--c-text);
		font-size: 0.75rem;
		transition: border-color 120ms ease;
	}

	.settings-search-input {
		padding-left: 2rem;
		padding-right: 1.75rem;
	}

	.settings-input::placeholder {
		color: var(--c-muted);
	}

	.settings-input:hover {
		border-color: var(--c-border);
	}

	.settings-input:focus {
		border-color: var(--c-accent);
	}

	.settings-input[aria-invalid='true'] {
		border-color: var(--c-crimson);
	}

	.settings-search-input::-webkit-search-cancel-button {
		-webkit-appearance: none;
		appearance: none;
	}

	.settings-dot {
		display: inline-block;
		width: 0.375rem;
		height: 0.375rem;
		border-radius: 9999px;
	}

	.settings-icon-btn {
		display: inline-flex;
		align-items: center;
		justify-content: center;
		padding: 0.2rem;
		color: var(--c-muted);
		transition: color 120ms ease;
	}

	.settings-icon-btn:hover {
		color: var(--c-text);
	}

	.settings-link-btn {
		font-size: 0.75rem;
		font-weight: 500;
		color: var(--c-subtext);
		transition: color 120ms ease;
	}

	.settings-link-btn:hover:not(:disabled) {
		color: var(--c-text);
	}

	.settings-link-btn:disabled {
		opacity: 0.4;
		cursor: not-allowed;
	}

	.settings-ghost-btn {
		display: inline-flex;
		min-height: 2rem;
		align-items: center;
		gap: 0.375rem;
		padding: 0 0.55rem;
		border-radius: 0.375rem;
		font-size: 0.75rem;
		font-weight: 500;
		color: var(--c-subtext);
		transition:
			background-color 120ms ease,
			color 120ms ease;
	}

	.settings-ghost-btn:hover:not(:disabled) {
		background: color-mix(in srgb, var(--c-text) 7%, transparent);
		color: var(--c-text);
	}

	.settings-ghost-btn:disabled {
		opacity: 0.45;
		cursor: not-allowed;
	}

	.settings-secondary-btn {
		display: inline-flex;
		min-height: 2rem;
		align-items: center;
		gap: 0.375rem;
		padding: 0 0.65rem;
		border: 1px solid color-mix(in srgb, var(--c-accent) 60%, transparent);
		border-radius: 0.375rem;
		font-size: 0.75rem;
		font-weight: 600;
		color: var(--c-accent);
		transition:
			background-color 120ms ease,
			border-color 120ms ease;
	}

	.settings-secondary-btn:hover:not(:disabled) {
		background: color-mix(in srgb, var(--c-accent) 10%, transparent);
		border-color: var(--c-accent);
	}

	.settings-secondary-btn:disabled {
		opacity: 0.45;
		cursor: not-allowed;
	}

	.settings-primary-btn {
		display: inline-flex;
		min-height: 2rem;
		align-items: center;
		gap: 0.375rem;
		padding: 0 0.75rem;
		border-radius: 0.375rem;
		background: var(--c-accent);
		color: var(--c-bg);
		font-size: 0.75rem;
		font-weight: 600;
		transition: filter 120ms ease;
	}

	.settings-primary-btn:hover:not(:disabled) {
		filter: brightness(1.06);
	}

	.settings-primary-btn:disabled {
		opacity: 0.45;
		cursor: not-allowed;
	}

	.settings-danger-btn {
		display: inline-flex;
		min-height: 1.75rem;
		align-items: center;
		gap: 0.375rem;
		padding: 0 0.65rem;
		border-radius: 0.375rem;
		background: var(--c-crimson);
		color: var(--c-bg);
		font-size: 0.6875rem;
		font-weight: 600;
		transition: filter 120ms ease;
	}

	.settings-danger-btn:hover:not(:disabled) {
		filter: brightness(1.06);
	}

	.settings-danger-btn:disabled {
		opacity: 0.45;
		cursor: not-allowed;
	}
</style>
