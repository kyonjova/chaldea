<script lang="ts">
	import { untrack } from 'svelte';
	import { RefreshCw, Save } from '@lucide/svelte';
	import { apiGet, apiPost } from '$lib/api';
	import AlertBanner from '$lib/components/AlertBanner.svelte';
	import type { SettingsFieldView, SettingsUpdateResponse, SettingsView } from '$lib/types';
	import {
		buildSettingsChanges,
		fieldDraft,
		newTableRow,
		tableRowsFromValue,
		type DraftValue,
		type TableDraft
	} from '$lib/settingsForm';

	let { active = true }: { active?: boolean } = $props();

	let view = $state<SettingsView | null>(null);
	let draft = $state<Record<string, DraftValue>>({});
	let tableDraft = $state<TableDraft>({});
	let loading = $state(false);
	let saving = $state(false);
	let notice = $state<string | null>(null);
	let error = $state<string | null>(null);
	let clearSecrets = $state<Record<string, boolean>>({});
	let testingNotify = $state(false);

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

	function hydrate(next: SettingsView) {
		view = next;
		const nextDraft: Record<string, DraftValue> = {};
		const nextTableDraft: TableDraft = {};
		for (const group of next.groups) {
			for (const field of group.fields) {
				if (field.kind === 'table_list') {
					nextTableDraft[field.key] = tableRowsFromValue(field);
					nextDraft[field.key] = '';
				} else {
					nextDraft[field.key] = fieldDraft(field);
				}
			}
		}
		draft = nextDraft;
		tableDraft = nextTableDraft;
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
			? buildSettingsChanges(view, draft, tableDraft, clearSecrets)
			: { changes: {}, errors: {}, changedCount: 0 }
	);
	let changes = $derived(form.changes);
	let changedCount = $derived(form.changedCount);
	let hasErrors = $derived(Object.keys(form.errors).length > 0);

	async function saveSettings() {
		if (!view || changedCount === 0 || hasErrors || saving) return;
		saving = true;
		error = null;
		notice = null;
		try {
			const res = await apiPost<SettingsUpdateResponse>(
				'/api/settings',
				{ changes },
				{ fallbackError: 'Saving settings failed' }
			);
			if (!res.ok) {
				error = res.error;
				return;
			}
			if (!res.data.settings) {
				error = 'Settings response did not include the updated view';
				return;
			}
			hydrate(res.data.settings);
			const count = res.data.changed_keys?.length ?? 0;
			notice = `Saved ${count} setting${count === 1 ? '' : 's'}. Restart Uplink to apply the new uplink.toml values.`;
		} finally {
			saving = false;
		}
	}

	async function testNotification() {
		testingNotify = true;
		error = null;
		notice = null;
		try {
			const res = await apiPost<{ ok?: boolean; error?: string }>(
				'/api/notify/test',
				{},
				{
					fallbackError: 'Test notification failed'
				}
			);
			if (!res.ok) {
				error = res.error;
			} else {
				notice =
					'Test notification sent using the active runtime configuration (restart after saving new settings).';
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
				disabled={loading || saving}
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
		{#if notice}
			<AlertBanner
				tone="ok"
				message={notice}
				autoHideMs={/restart/i.test(notice) ? 0 : undefined}
				ondismiss={() => (notice = null)}
			/>
		{/if}
		<div class="flex flex-wrap items-center justify-between gap-2">
			<span class="text-xs" style="color: var(--c-muted)">
				{hasErrors
					? `${Object.keys(form.errors).length} field error${Object.keys(form.errors).length === 1 ? '' : 's'}`
					: changedCount > 0
						? `${changedCount} unsaved change${changedCount === 1 ? '' : 's'}`
						: 'No unsaved changes'}
			</span>
			<button
				type="button"
				class="inline-flex min-h-8 items-center gap-1.5 rounded-lg px-3 text-xs font-semibold transition disabled:opacity-45"
				style="background: var(--c-accent); color: var(--c-bg)"
				disabled={saving || loading || changedCount === 0 || hasErrors}
				onclick={() => saveSettings()}
			>
				<Save class="h-3.5 w-3.5" />
				{saving ? 'Saving…' : 'Save Settings'}
			</button>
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
								disabled={testingNotify}
								title="Send a test alert with the active runtime notification configuration"
								onclick={() => testNotification()}
							>
								{testingNotify ? 'Sending…' : 'Send Test'}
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
										for={field.kind === 'table_list' ? undefined : `setting-${field.key}`}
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
											placeholder={field.configured
												? 'write-only; leave blank to keep'
												: 'not configured'}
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
