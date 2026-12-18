<script lang="ts">
	import { onMount, untrack } from 'svelte';
	import { RefreshCw, Save } from '@lucide/svelte';
	import { apiPost, fetchJsonOrNull } from '$lib/api';

	type Kind =
		| 'bool'
		| 'int'
		| 'string'
		| 'optional_string'
		| 'string_list'
		| 'string_map'
		| 'enum'
		| 'secret'
		| 'table_list';

	interface SettingsTableColumn {
		key: string;
		label: string;
		help: string;
		kind: 'text' | 'optional_text' | 'tri_state_bool';
		required: boolean;
		default?: string | null;
	}

	interface SettingsFieldView {
		key: string;
		label: string;
		help: string;
		kind: Kind;
		value: unknown;
		configured: boolean;
		min?: number;
		max?: number;
		options?: string[];
		format?: string;
		columns?: SettingsTableColumn[];
		max_items?: number;
	}

	interface SettingsGroup {
		name: string;
		fields: SettingsFieldView[];
	}

	interface SettingsView {
		settings_path: string;
		groups: SettingsGroup[];
		warnings?: string[];
		restart_required: boolean;
	}

	let { active = true }: { active?: boolean } = $props();

	let view = $state<SettingsView | null>(null);
	let draft = $state<Record<string, string | boolean>>({});
	let tableDraft = $state<Record<string, Record<string, string>[]>>({});
	let loading = $state(false);
	let saving = $state(false);
	let notice = $state<string | null>(null);
	let error = $state<string | null>(null);
	let clearSecrets = $state<Record<string, boolean>>({});
	let testingNotify = $state(false);

	function fieldDraft(field: SettingsFieldView): string | boolean {
		const value = field.value;
		if (field.kind === 'bool') return Boolean(value);
		if (field.kind === 'string_list') {
			return Array.isArray(value) ? value.map(String).join(', ') : '';
		}
		if (field.kind === 'string_map') {
			return value && typeof value === 'object' && !Array.isArray(value)
				? Object.entries(value as Record<string, unknown>)
						.map(([key, item]) => `${key} = ${String(item)}`)
						.join('\n')
				: '';
		}
		if (field.kind === 'secret') return '';
		if (field.kind === 'optional_string') return value == null ? '' : String(value);
		return value == null ? '' : String(value);
	}

	function tableRowsFromValue(field: SettingsFieldView): Record<string, string>[] {
		const columns = field.columns ?? [];
		const rows = Array.isArray(field.value) ? (field.value as Record<string, unknown>[]) : [];
		return rows.map((row) => {
			const out: Record<string, string> = {};
			for (const column of columns) {
				const value = row?.[column.key];
				if (column.kind === 'tri_state_bool') {
					out[column.key] = value === true ? 'true' : value === false ? 'false' : 'auto';
				} else {
					out[column.key] = value == null ? '' : String(value);
				}
			}
			return out;
		});
	}

	function newTableRow(field: SettingsFieldView): Record<string, string> {
		const out: Record<string, string> = {};
		for (const column of field.columns ?? []) {
			out[column.key] =
				column.kind === 'tri_state_bool' ? 'auto' : (column.default ?? '');
		}
		return out;
	}

	function parsedTableValue(field: SettingsFieldView): Record<string, unknown>[] {
		const columns = field.columns ?? [];
		return (tableDraft[field.key] ?? []).map((row) => {
			const out: Record<string, unknown> = {};
			for (const column of columns) {
				if (column.kind === 'tri_state_bool') {
					out[column.key] =
						row[column.key] === 'true' ? true : row[column.key] === 'false' ? false : null;
				} else {
					const trimmed = String(row[column.key] ?? '').trim();
					out[column.key] =
						column.kind === 'optional_text' ? (trimmed ? trimmed : null) : trimmed;
				}
			}
			return out;
		});
	}

	function stableJson(value: unknown): string {
		if (Array.isArray(value)) return `[${value.map(stableJson).join(',')}]`;
		if (value && typeof value === 'object') {
			const object = value as Record<string, unknown>;
			return `{${Object.keys(object)
				.sort()
				.map((key) => `${JSON.stringify(key)}:${stableJson(object[key])}`)
				.join(',')}}`;
		}
		return JSON.stringify(value) ?? 'null';
	}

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
		const nextDraft: Record<string, string | boolean> = {};
		const nextTableDraft: Record<string, Record<string, string>[]> = {};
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
			const data = await fetchJsonOrNull<SettingsView>('/api/settings');
			if (data) hydrate(data);
		} finally {
			loading = false;
		}
	}

	function parsedValue(field: SettingsFieldView): unknown {
		const raw = draft[field.key];
		switch (field.kind) {
			case 'bool':
				return Boolean(raw);
			case 'int':
				return Number(raw);
			case 'string':
				return String(raw ?? '').trim();
			case 'optional_string': {
				const trimmed = String(raw ?? '').trim();
				return trimmed ? trimmed : null;
			}
			case 'string_list': {
				const seen = new Set<string>();
				const out: string[] = [];
				for (const part of String(raw ?? '').split(/[,\n]/)) {
					const item = part.trim();
					if (item && !seen.has(item)) {
						seen.add(item);
						out.push(item);
					}
				}
				return out;
			}
			case 'string_map': {
				const out: Record<string, string> = {};
				for (const line of String(raw ?? '').split(/\n/)) {
					const index = line.indexOf('=');
					if (index <= 0) continue;
					const key = line.slice(0, index).trim();
					const item = line.slice(index + 1).trim();
					if (key && item) out[key] = item;
				}
				return out;
			}
			case 'secret':
				return String(raw ?? '').trim();
			case 'enum':
				return String(raw ?? '');
			case 'table_list':
				return parsedTableValue(field);
		}
	}

	function changedChanges(): Record<string, unknown> {
		const changes: Record<string, unknown> = {};
		for (const group of view?.groups ?? []) {
			for (const field of group.fields) {
				if (field.kind === 'secret') {
					if (clearSecrets[field.key]) {
						changes[field.key] = null;
					} else if (String(draft[field.key] ?? '').trim()) {
						changes[field.key] = String(draft[field.key]).trim();
					}
					continue;
				}
				if (field.kind === 'table_list') {
					const next = parsedTableValue(field);
					const original = Array.isArray(field.value) ? field.value : [];
					if (stableJson(next) !== stableJson(original)) changes[field.key] = next;
					continue;
				}
				const next = parsedValue(field);
				const original = field.value ?? null;
				const same =
					field.kind === 'string_list'
						? JSON.stringify(next) === JSON.stringify(original ?? [])
						: field.kind === 'string_map'
							? JSON.stringify(next) === JSON.stringify(original ?? {})
							: field.kind === 'optional_string'
								? (next ?? null) === (original ?? null)
								: field.kind === 'bool'
									? next === Boolean(original)
									: field.kind === 'int'
										? Number(next) === Number(original)
										: String(next) === String(original ?? '');
				if (!same) changes[field.key] = next;
			}
		}
		return changes;
	}

	let changes = $derived(view ? changedChanges() : {});
	let changedCount = $derived(Object.keys(changes).length);

	async function saveSettings() {
		if (!view || changedCount === 0 || saving) return;
		saving = true;
		error = null;
		notice = null;
		try {
			const res = await apiPost<{
				changed_keys?: string[];
				settings?: SettingsView;
				error?: string;
			}>('/api/settings', { changes }, { fallbackError: 'Saving settings failed' });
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
			const res = await apiPost<{ ok?: boolean; error?: string }>('/api/notify/test', {}, {
				fallbackError: 'Test notification failed'
			});
			if (!res.ok) {
				error = res.error;
			} else {
				notice = 'Test notification sent using the active runtime configuration (restart after saving new settings).';
			}
		} finally {
			testingNotify = false;
		}
	}

	onMount(() => {
		void loadSettings();
	});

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
				<div class="text-xs font-bold uppercase" style="color: var(--c-accent)">Validated Uplink Settings</div>
				<p class="mt-1 text-xs" style="color: var(--c-muted)">
					Whitelisted <code class="font-mono">uplink.toml</code> fields. Changes are validated, written atomically with mode 0600 (with a <code class="font-mono">.bak</code> backup), audited by changed key name only, and take effect after an Uplink restart. Secret values are write-only and never returned. Dedicated live controls (Quiet Hours, idle auto-unload, Flare update) remain available and show their effective source separately.
				</p>
				{#if view}
					<p class="mt-1 font-mono text-[11px]" style="color: var(--c-subtext)">{view.settings_path}</p>
				{/if}
			</div>
			<button
				type="button"
				class="inline-flex min-h-8 items-center gap-1 rounded-lg border px-2.5 text-xs transition hover:bg-white/5"
				style="border-color: var(--c-border); color: var(--c-subtext)"
				disabled={loading || saving}
				onclick={() => loadSettings()}
			>
				<RefreshCw class="h-3 w-3 {loading ? 'animate-spin' : ''}" />
				Reload
			</button>
		</div>

		{#if view?.warnings && view.warnings.length > 0}
			<div class="rounded-lg border p-2.5 text-xs" style="border-color: var(--c-amber); color: var(--c-amber)">
				{#each view.warnings as warning}
					<p>{warning}</p>
				{/each}
			</div>
		{/if}
		{#if error}
			<div class="rounded-lg border p-2.5 text-xs" style="border-color: var(--c-crimson); color: var(--c-crimson)">{error}</div>
		{/if}
		{#if notice}
			<div class="rounded-lg border p-2.5 text-xs" style="border-color: var(--c-ok); color: var(--c-ok)">{notice}</div>
		{/if}
		<div class="flex flex-wrap items-center justify-between gap-2">
			<span class="text-xs" style="color: var(--c-muted)">
				{changedCount > 0 ? `${changedCount} unsaved change${changedCount === 1 ? '' : 's'}` : 'No unsaved changes'}
			</span>
			<button
				type="button"
				class="inline-flex min-h-8 items-center gap-1.5 rounded-lg px-3 text-xs font-semibold transition disabled:opacity-45"
				style="background: var(--c-accent); color: var(--c-bg)"
				disabled={saving || loading || changedCount === 0}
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
										for={field.kind === 'table_list'
											? `setting-${field.key}-table`
											: `setting-${field.key}`}
									>
										{field.label}
									</label>
									<span class="font-mono text-[10px]" style="color: var(--c-muted)">
										{field.configured ? 'in file' : 'default'} · {field.key}
									</span>
								</div>
								{#if field.kind === 'bool'}
									<label class="mt-2 inline-flex cursor-pointer items-center gap-2 text-xs" style="color: var(--c-subtext)">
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
										oninput={(event) => (draft[field.key] = event.currentTarget.value)}
									></textarea>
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
											<label class="inline-flex cursor-pointer items-center gap-1.5 text-xs" style="color: var(--c-subtext)">
												<input
													type="checkbox"
													checked={Boolean(clearSecrets[field.key])}
													class="accent-[var(--c-crimson)]"
													onchange={(event) => (clearSecrets[field.key] = event.currentTarget.checked)}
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
										oninput={(event) => (draft[field.key] = event.currentTarget.value)}
									></textarea>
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
																{column.label}{#if column.required} *{/if}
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
											: field.format === 'socket_addr'
												? '127.0.0.1:7575'
												: field.format === 'hhmm'
													? '02:00'
													: ''}
										class="mt-2 min-h-9 w-full rounded-lg border px-2.5 font-mono text-xs outline-none"
										style="background: var(--c-surface); border-color: var(--c-border); color: var(--c-text)"
										oninput={(event) => (draft[field.key] = event.currentTarget.value)}
									/>
								{/if}
								<p class="mt-1.5 text-[11px]" style="color: var(--c-muted)">{field.help}</p>
							</div>
						{/each}
					</div>
				</section>
			{/each}
		</div>
	{/if}
</div>
