import assert from 'node:assert/strict';
import test from 'node:test';
import type { SettingsFieldView, SettingsView } from './types.ts';
import {
	buildSettingsChanges,
	fieldDraft,
	gatewayHooksFromValue,
	newGatewayHookRow,
	normalizeSettingValue,
	parseFieldValue,
	tableRowsFromValue,
	type GatewayHookDraft
} from './settingsForm.ts';

function field(
	partial: Partial<SettingsFieldView> & Pick<SettingsFieldView, 'key' | 'kind'>
): SettingsFieldView {
	return {
		label: partial.key,
		help: '',
		value: null,
		configured: false,
		...partial
	};
}

const recipeColumns = [
	{ key: 'name', label: 'Name', help: '', kind: 'text' as const, required: true, default: null },
	{
		key: 'repo',
		label: 'GitHub repo',
		help: '',
		kind: 'optional_text' as const,
		required: false,
		default: null
	},
	{
		key: 'branch',
		label: 'Branch',
		help: '',
		kind: 'text' as const,
		required: true,
		default: 'main'
	},
	{
		key: 'baseline',
		label: 'Baseline',
		help: '',
		kind: 'tri_state_bool' as const,
		required: false,
		default: null
	}
];

test('int parsing rejects blank, fractional, exponent, and out-of-range values', () => {
	const spec = field({ key: 'openai.max_body_bytes', kind: 'int', min: 10, max: 1000 });
	for (const raw of ['', '   ', 'abc', '1.5', '1e3', '9999', '-5']) {
		const result = parseFieldValue(spec, raw);
		assert.ok(result.error, `expected error for ${JSON.stringify(raw)}`);
	}
	assert.equal(parseFieldValue(spec, '42').value, 42);
	assert.equal(parseFieldValue(spec, '42').error, null);
});

test('string_map parsing reports malformed lines instead of dropping entries', () => {
	const spec = field({ key: 'ssh.nodes', kind: 'string_map' });
	const bad = parseFieldValue(
		spec,
		'spark-1 = op@spark-1\nspark-2 op@spark-2\nspark-3 =\n= orphan'
	);
	assert.ok(bad.error);
	assert.equal(bad.value, undefined);
	assert.ok(bad.error.includes('Line 2'));
	assert.deepEqual(parseFieldValue(spec, 'spark-1 = op@spark-1\nspark-2 = op@spark-2').value, {
		'spark-1': 'op@spark-1',
		'spark-2': 'op@spark-2'
	});
	assert.deepEqual(parseFieldValue(spec, 'a = one\nb = two = three').value, {
		a: 'one',
		b: 'two = three'
	});
	const duplicate = parseFieldValue(spec, 'a = one\na = two');
	assert.ok(duplicate.error?.includes('duplicate key'));
});

test('string_list parsing preserves dedupe behavior and optional strings normalize blanks', () => {
	assert.deepEqual(
		parseFieldValue(
			field({ key: 'openai.hotswap.allowed_groups', kind: 'string_list' }),
			' a, b\n a '
		).value,
		['a', 'b']
	);
	assert.equal(
		parseFieldValue(field({ key: 'cluster', kind: 'optional_string' }), '   ').value,
		null
	);
	assert.ok(parseFieldValue(field({ key: 'cluster', kind: 'string' }), '   ').error);
});

test('table rows validate required fields, duplicates, and source rules', () => {
	const recipes = field({
		key: 'catalog.recipes',
		kind: 'table_list',
		value: [],
		columns: recipeColumns,
		max_items: 64
	});
	const missingName = parseFieldValue(recipes, undefined, [
		{ name: '', repo: 'org/repo', branch: 'main', baseline: 'auto' }
	]);
	assert.ok(missingName.error?.includes('Name is required'));

	const missingSource = parseFieldValue(recipes, undefined, [
		{ name: 'fork', repo: '', branch: 'main', baseline: 'auto' }
	]);
	assert.ok(missingSource.error?.includes('GitHub repo or local path'));

	const duplicate = parseFieldValue(recipes, undefined, [
		{ name: 'main', repo: 'a/b', branch: 'main', baseline: 'auto' },
		{ name: 'main', repo: 'c/d', branch: 'main', baseline: 'auto' }
	]);
	assert.ok(duplicate.error?.includes('duplicate name'));

	const missingLocalPath = parseFieldValue(recipes, undefined, [
		{ name: 'main', repo: 'a/b', branch: 'main', baseline: 'true' },
		{ name: 'fork', repo: '', branch: 'dev', baseline: 'auto' }
	]);
	// fork has no repo/local_path, so it must fail.
	assert.ok(missingLocalPath.error);
	const blankLocalPath = parseFieldValue(recipes, undefined, [
		{ name: 'main', repo: 'a/b', branch: 'main', baseline: 'true' },
		{ name: 'fork', repo: '', branch: 'dev', baseline: 'auto', local_path: '' }
	]);
	assert.ok(blankLocalPath.error);
	const goodWithLocal = parseFieldValue(
		field({
			key: 'catalog.recipes',
			kind: 'table_list',
			value: [],
			columns: [
				...recipeColumns,
				{
					key: 'local_path',
					label: 'Local path',
					help: '',
					kind: 'optional_text',
					required: false,
					default: null
				}
			]
		}),
		undefined,
		[
			{ name: 'main', repo: 'a/b', branch: 'main', baseline: 'true', local_path: '' },
			{ name: 'fork', repo: '', branch: 'dev', baseline: 'auto', local_path: '/tmp/fork' }
		]
	);
	assert.equal(goodWithLocal.error, null);
	assert.deepEqual(goodWithLocal.value, [
		{ name: 'main', repo: 'a/b', branch: 'main', baseline: true, local_path: null },
		{ name: 'fork', repo: null, branch: 'dev', baseline: null, local_path: '/tmp/fork' }
	]);

	const cores = field({
		key: 'catalog.cores',
		kind: 'table_list',
		value: [],
		columns: [
			{ key: 'name', label: 'Name', help: '', kind: 'text', required: true, default: null },
			{ key: 'org', label: 'Org', help: '', kind: 'optional_text', required: false, default: null },
			{
				key: 'repo',
				label: 'Repo',
				help: '',
				kind: 'optional_text',
				required: false,
				default: null
			}
		]
	});
	assert.ok(
		parseFieldValue(cores, undefined, [{ name: 'empty', org: '', repo: '' }]).error?.includes(
			'org or explicit repo'
		)
	);
	assert.equal(
		parseFieldValue(cores, undefined, [{ name: 'lab', org: 'lab', repo: '' }]).error,
		null
	);
});

test('unchanged drafts produce no changes for every field kind', () => {
	const view: SettingsView = {
		settings_path: '/tmp/uplink.toml',
		restart_required: true,
		groups: [
			{
				name: 'Test',
				fields: [
					field({ key: 'flag', kind: 'bool', value: true }),
					field({ key: 'port', kind: 'int', value: 3493, min: 1, max: 65535 }),
					field({ key: 'mode', kind: 'enum', value: 'auto', options: ['auto', '1', '2'] }),
					field({ key: 'note', kind: 'optional_string', value: null }),
					field({ key: 'list', kind: 'string_list', value: ['a', 'b'] }),
					field({ key: 'map', kind: 'string_map', value: { 'spark-1': 'op@spark-1' } }),
					field({ key: 'secret', kind: 'secret', value: null, configured: true }),
					field({
						key: 'catalog.recipes',
						kind: 'table_list',
						value: [
							{ name: 'main', repo: 'a/b', branch: 'main', local_path: null, baseline: true }
						],
						columns: [
							...recipeColumns,
							{
								key: 'local_path',
								label: 'Local path',
								help: '',
								kind: 'optional_text',
								required: false,
								default: null
							}
						]
					})
				]
			}
		]
	};
	const draft: Record<string, string | boolean> = {};
	const tableDraft: Record<string, Record<string, string>[]> = {};
	for (const spec of view.groups[0].fields) {
		if (spec.kind === 'table_list') {
			tableDraft[spec.key] = tableRowsFromValue(spec);
			draft[spec.key] = '';
		} else {
			draft[spec.key] = fieldDraft(spec);
		}
	}
	const unchanged = buildSettingsChanges(view, draft, tableDraft, {});
	assert.deepEqual(unchanged.changes, {});
	assert.deepEqual(unchanged.errors, {});
	assert.equal(unchanged.changedCount, 0);

	const invalid = buildSettingsChanges(view, { ...draft, port: '' }, tableDraft, {});
	assert.ok(invalid.errors.port);
	assert.equal(invalid.changedCount, 0);

	const changed = buildSettingsChanges(
		view,
		{ ...draft, port: '3494', secret: 'new-secret' },
		tableDraft,
		{}
	);
	assert.deepEqual(changed.changes, { port: 3494, secret: 'new-secret' });
	assert.equal(changed.changedCount, 2);

	const cleared = buildSettingsChanges(view, draft, tableDraft, { secret: true });
	assert.deepEqual(cleared.changes, { secret: null });

	const badMap = buildSettingsChanges(
		view,
		{ ...draft, map: 'spark-1 = ok\nbroken line' },
		tableDraft,
		{}
	);
	assert.ok(badMap.errors.map);
	assert.equal(badMap.changes.map, undefined);
});

test('normalizeSettingValue matches server-side JSON validation rules', () => {
	assert.equal(normalizeSettingValue(field({ key: 'x', kind: 'bool' }), true).error, null);
	assert.ok(normalizeSettingValue(field({ key: 'x', kind: 'bool' }), 'true').error);
	assert.equal(
		normalizeSettingValue(field({ key: 'x', kind: 'int', min: 1, max: 10 }), 5).value,
		5
	);
	assert.ok(normalizeSettingValue(field({ key: 'x', kind: 'int', min: 1, max: 10 }), 11).error);
	assert.ok(normalizeSettingValue(field({ key: 'x', kind: 'int', min: 1, max: 10 }), 1.5).error);

	const time = field({ key: 'quiet_hours.start_time', kind: 'string', format: 'hhmm' });
	assert.equal(normalizeSettingValue(time, '02:00').value, '02:00');
	assert.ok(normalizeSettingValue(time, '25:00').error);
	assert.ok(normalizeSettingValue(time, '  ').error);

	const path = field({
		key: 'catalog.cores_dir',
		kind: 'optional_string',
		format: 'absolute_path'
	});
	assert.equal(normalizeSettingValue(path, null).value, null);
	assert.equal(normalizeSettingValue(path, '  ').value, null);
	assert.equal(normalizeSettingValue(path, '/mnt/cores').value, '/mnt/cores');
	assert.ok(normalizeSettingValue(path, 'relative/cores').error);
	assert.ok(normalizeSettingValue(path, '/mnt/../cores').error);

	const url = field({
		key: 'notify.ntfy_url',
		kind: 'secret',
		format: 'ntfy_topic_url'
	});
	assert.equal(normalizeSettingValue(url, 'https://ntfy.sh/topic').value, 'https://ntfy.sh/topic');
	assert.equal(
		normalizeSettingValue(url, 'https://proxy.example.com/ntfy/chaldea_alerts-1').value,
		'https://proxy.example.com/ntfy/chaldea_alerts-1'
	);
	assert.equal(normalizeSettingValue(url, null).value, null);
	for (const badUrl of [
		'ftp://ntfy.sh/topic',
		'https://ntfy.example.com',
		'https://ntfy.example.com/',
		'https://ntfy.example.com/chaldea/',
		'https://ntfy.example.com//chaldea',
		'https://ntfy.example.com/ntfy/./chaldea',
		'https://ntfy.example.com/ntfy/../chaldea',
		'https:///ntfy.example.com/chaldea',
		'https://ntfy.example.com/a\\..\\chaldea',
		'https://ntfy.example.com/a/%2e%2e/chaldea',
		'https://ntfy.example.com/bad.topic!',
		`https://ntfy.example.com/${'a'.repeat(65)}`
	]) {
		const res = normalizeSettingValue(url, badUrl);
		assert.ok(res.error?.includes('topic path'), `${badUrl}: ${res.error}`);
	}

	const bearer = field({
		key: 'notify.token',
		kind: 'secret',
		format: 'bearer_token'
	});
	assert.equal(normalizeSettingValue(bearer, 'tk_raw_123').value, 'tk_raw_123');
	assert.equal(normalizeSettingValue(bearer, 'bearer_underscore').value, 'bearer_underscore');
	assert.equal(normalizeSettingValue(bearer, null).value, null);
	for (const badToken of ['Bearer tk_123', 'bearer tk_123', '  BEARER   tk_123']) {
		const res = normalizeSettingValue(bearer, badToken);
		assert.ok(
			res.error?.includes("without a leading 'Bearer ' prefix"),
			`${badToken}: ${res.error}`
		);
	}

	const list = field({ key: 'openai.hotswap.allowed_groups', kind: 'string_list' });
	assert.deepEqual(normalizeSettingValue(list, ['a', 'a', ' b ']).value, ['a', 'b']);
	assert.ok(normalizeSettingValue(list, ['']).error);
	assert.ok(normalizeSettingValue(list, 'a').error);

	const map = field({ key: 'ssh.nodes', kind: 'string_map' });
	assert.deepEqual(normalizeSettingValue(map, { 'spark-1': 'op@spark-1' }).value, {
		'spark-1': 'op@spark-1'
	});
	assert.ok(normalizeSettingValue(map, { 'spark-1': '' }).error);
	assert.ok(normalizeSettingValue(map, []).error);

	const enumField = field({
		key: 'openai.hotswap.idle_unload_action',
		kind: 'enum',
		options: ['stop', 'sleep']
	});
	assert.equal(normalizeSettingValue(enumField, 'sleep').value, 'sleep');
	assert.ok(normalizeSettingValue(enumField, 'pause').error);

	const recipes = field({
		key: 'catalog.recipes',
		kind: 'table_list',
		value: [],
		columns: recipeColumns,
		max_items: 64
	});
	assert.ok(
		normalizeSettingValue(recipes, [{ name: 'main', repo: 'a/b', branch: 'main', extra: true }])
			.error
	);
	assert.ok(normalizeSettingValue(recipes, [{ name: 'main', repo: 'a/b', branch: 'main' }]).value);
	assert.ok(
		normalizeSettingValue(recipes, [{ name: 'main', branch: 'main' }]).error?.includes(
			'GitHub repo or local path'
		)
	);
});

test('form parsing delegates string formats and row whitespace checks to the shared validator', () => {
	assert.ok(
		parseFieldValue(
			field({ key: 'quiet_hours.start_time', kind: 'string', format: 'hhmm' }),
			'25:99'
		).error
	);
	assert.ok(
		parseFieldValue(
			field({ key: 'catalog.models_dir', kind: 'string', format: 'absolute_path' }),
			'relative'
		).error
	);
	assert.ok(
		parseFieldValue(
			field({ key: 'catalog.cores_dir', kind: 'optional_string', format: 'absolute_path' }),
			'rel/path'
		).error
	);
	assert.ok(
		parseFieldValue(field({ key: 'ups.ups_name', kind: 'string', format: 'ups_name' }), 'bad name!')
			.error
	);
	assert.ok(parseFieldValue(field({ key: 'cluster', kind: 'optional_string' }), 'a\x07b').error);
	const recipes = field({
		key: 'catalog.recipes',
		kind: 'table_list',
		value: [],
		columns: recipeColumns,
		max_items: 64
	});
	assert.ok(
		parseFieldValue(recipes, undefined, [
			{ name: 'main', repo: 'a/b', branch: 'ma in', baseline: 'auto' }
		]).error?.includes('whitespace')
	);
});

test('form applies column defaults and matches Uplink byte and control-character limits', () => {
	const recipes = field({
		key: 'catalog.recipes',
		kind: 'table_list',
		value: [],
		columns: recipeColumns,
		max_items: 64
	});
	const withDefaultBranch = parseFieldValue(recipes, undefined, [
		{ name: 'main', repo: 'a/b', branch: '', baseline: 'auto' }
	]);
	assert.equal(withDefaultBranch.error, null);
	assert.equal((withDefaultBranch.value as Record<string, unknown>[])[0].branch, 'main');

	const secret = field({ key: 'notify.token', kind: 'secret', value: null });
	assert.ok(parseFieldValue(secret, 'x'.repeat(600)).error);
	assert.equal(parseFieldValue(secret, '').value, null);
	const view: SettingsView = {
		settings_path: '/tmp/uplink.toml',
		restart_required: true,
		groups: [{ name: 'Notifications', fields: [secret] }]
	};
	const invalid = buildSettingsChanges(view, { 'notify.token': 'x'.repeat(600) }, {}, {});
	assert.ok(invalid.errors['notify.token']);

	// Uplink counts bytes and uses Unicode `is_control`; C1 and long non-ASCII values must fail.
	const optional = field({ key: 'cluster', kind: 'optional_string' });
	assert.ok(parseFieldValue(optional, 'a\u0085b').error);
	assert.ok(parseFieldValue(optional, 'é'.repeat(300)).error);
});

test('gateway_hooks hydration, dirty diffing, readonly command omission, and token handling', () => {
	const hookField = field({
		key: 'gateway_hooks',
		kind: 'gateway_hooks',
		label: 'Webhook gateway hooks',
		max_items: 32,
		value: [
			{
				name: 'bifrost-refresh',
				enabled: true,
				kind: 'webhook',
				readonly: false,
				url: 'http://192.0.2.23:8080/refresh',
				method: 'POST',
				payload: 'empty',
				timeout_seconds: 10,
				has_token: true,
				token_env: null,
				header_envs: ['Authorization'],
				inline_headers: ['X-Custom'],
				command_summary: null
			},
			{
				name: 'local-cmd',
				enabled: true,
				kind: 'command',
				readonly: true,
				url: null,
				method: null,
				payload: null,
				timeout_seconds: 15,
				has_token: false,
				token_env: null,
				header_envs: [],
				inline_headers: [],
				command_summary: '/usr/local/bin/sync (1 args)'
			}
		]
	});

	const rows = gatewayHooksFromValue(hookField);
	assert.equal(rows.length, 2);
	assert.equal(rows[0].original_name, 'bifrost-refresh');
	assert.equal(rows[0].readonly, false);
	assert.deepEqual(rows[0].header_envs, ['Authorization']);
	assert.equal(rows[1].readonly, true);
	assert.equal(rows[1].kind, 'command');
	assert.equal(rows[1].command_summary, '/usr/local/bin/sync (1 args)');

	const view: SettingsView = {
		settings_path: '/tmp/uplink.toml',
		restart_required: true,
		groups: [{ name: 'Gateway Hooks', fields: [hookField] }]
	};

	// Unchanged draft yields zero changes even with readonly command hook present.
	const unchanged = buildSettingsChanges(view, {}, {}, {}, { gateway_hooks: rows });
	assert.deepEqual(unchanged.changes, {});
	assert.deepEqual(unchanged.errors, {});
	assert.equal(unchanged.changedCount, 0);

	// Renaming webhook preserves original_name and omits readonly command hook from write payload.
	const renamedRows: GatewayHookDraft[] = [
		{ ...rows[0], name: 'bifrost-v2', method: 'PUT', timeout_seconds: '20' },
		rows[1]
	];
	const renamed = buildSettingsChanges(view, {}, {}, {}, { gateway_hooks: renamedRows });
	assert.equal(renamed.changedCount, 1);
	assert.deepEqual(renamed.changes.gateway_hooks, [
		{
			original_name: 'bifrost-refresh',
			name: 'bifrost-v2',
			enabled: true,
			url: 'http://192.0.2.23:8080/refresh',
			method: 'PUT',
			payload: 'empty',
			timeout_seconds: 20
		}
	]);

	// Setting a new token marks dirty and emits token; clear_token marks dirty and emits clear_token: true.
	const withToken = buildSettingsChanges(
		view,
		{},
		{},
		{},
		{ gateway_hooks: [{ ...rows[0], token: 'new-secret-token' }, rows[1]] }
	);
	assert.equal(withToken.changedCount, 1);
	assert.equal(
		(withToken.changes.gateway_hooks as Record<string, unknown>[])[0].token,
		'new-secret-token'
	);

	const clearedToken = buildSettingsChanges(
		view,
		{},
		{},
		{},
		{ gateway_hooks: [{ ...rows[0], clear_token: true }, rows[1]] }
	);
	assert.equal(clearedToken.changedCount, 1);
	assert.equal(
		(clearedToken.changes.gateway_hooks as Record<string, unknown>[])[0].clear_token,
		true
	);
	assert.equal(
		(clearedToken.changes.gateway_hooks as Record<string, unknown>[])[0].token,
		undefined
	);

	// Adding a brand new webhook omits original_name.
	const added = newGatewayHookRow();
	added.name = 'new-hook';
	added.url = 'https://198.51.100.10/hook';
	const withAdded = buildSettingsChanges(view, {}, {}, {}, { gateway_hooks: [...rows, added] });
	assert.equal(withAdded.changedCount, 1);
	const writtenAdded = (withAdded.changes.gateway_hooks as Record<string, unknown>[])[1];
	assert.equal(writtenAdded.name, 'new-hook');
	assert.equal('original_name' in writtenAdded, false);
});

test('gateway_hooks validation rejects conflicts, bad URLs/methods/payloads/timeouts, and forbidden fields', () => {
	const hookField = field({
		key: 'gateway_hooks',
		kind: 'gateway_hooks',
		label: 'Webhook gateway hooks',
		max_items: 2,
		value: [
			{
				name: 'cmd-hook',
				enabled: true,
				kind: 'command',
				readonly: true,
				timeout_seconds: 10,
				has_token: false,
				header_envs: [],
				inline_headers: [],
				command_summary: '/bin/true (0 args)'
			}
		]
	});

	// Name colliding with readonly command hook fails both form and JSON validation.
	const cmdConflict = normalizeSettingValue(hookField, [
		{ name: 'cmd-hook', url: 'http://192.0.2.10:8080/hook' }
	]);
	assert.ok(cmdConflict.error?.includes('duplicated or conflicts'));

	// Duplicate webhook names fail.
	const dup = normalizeSettingValue(hookField, [
		{ name: 'h1', url: 'http://192.0.2.10:8080/a' },
		{ name: 'h1', url: 'http://192.0.2.10:8080/b' }
	]);
	assert.ok(dup.error?.includes('duplicated'));

	// Max items cap enforced.
	const tooMany = normalizeSettingValue(hookField, [
		{ name: 'h1', url: 'http://192.0.2.10:8080/a' },
		{ name: 'h2', url: 'http://192.0.2.10:8080/b' },
		{ name: 'h3', url: 'http://192.0.2.10:8080/c' }
	]);
	assert.ok(tooMany.error?.includes('at most 2'));

	// Unknown / config-file-only fields rejected.
	for (const forbidden of [
		{ name: 'h1', url: 'http://192.0.2.10:8080/a', kind: 'command' },
		{ name: 'h1', url: 'http://192.0.2.10:8080/a', command: ['/bin/sh'] },
		{ name: 'h1', url: 'http://192.0.2.10:8080/a', token_env: 'SECRET' },
		{ name: 'h1', url: 'http://192.0.2.10:8080/a', header_envs: { Authorization: 'X' } },
		{ name: 'h1', url: 'http://192.0.2.10:8080/a', headers: { Authorization: 'Bearer x' } }
	]) {
		const res = normalizeSettingValue(hookField, [forbidden]);
		assert.ok(res.error?.includes('unknown field'), JSON.stringify(forbidden));
	}

	// Bad URL, method, payload, timeout rejected.
	assert.ok(
		normalizeSettingValue(hookField, [{ name: 'h1', url: 'ftp://192.0.2.10/a' }]).error?.includes(
			'URL'
		)
	);
	assert.ok(
		normalizeSettingValue(hookField, [
			{ name: 'h1', url: 'http://192.0.2.10:8080/a', method: 'DELETE' }
		]).error?.includes('POST or PUT')
	);
	assert.ok(
		normalizeSettingValue(hookField, [
			{ name: 'h1', url: 'http://192.0.2.10:8080/a', payload: 'custom' }
		]).error?.includes('chaldea')
	);
	assert.ok(
		normalizeSettingValue(hookField, [
			{ name: 'h1', url: 'http://192.0.2.10:8080/a', timeout_seconds: 0 }
		]).error?.includes('between 1 and 60')
	);
	assert.ok(
		normalizeSettingValue(hookField, [
			{ name: 'h1', url: 'http://192.0.2.10:8080/a', timeout_seconds: 61 }
		]).error?.includes('between 1 and 60')
	);

	// Draft non-integer timeout rejected cleanly.
	const badDraftRow = newGatewayHookRow();
	badDraftRow.name = 'h1';
	badDraftRow.url = 'http://192.0.2.10:8080/a';
	badDraftRow.timeout_seconds = 'abc';
	assert.ok(parseFieldValue(hookField, '', undefined, [badDraftRow]).error?.includes('Timeout'));

	// '#' is rejected in new hook names (reserved for duplicate disambiguation).
	const hashName = normalizeSettingValue(hookField, [
		{ name: 'hook#2', url: 'http://192.0.2.10:8080/a' }
	]);
	assert.ok(
		hashName.error?.includes(
			"Gateway hook name must not contain '#' (reserved for duplicate disambiguation)"
		)
	);
	const hashDraftRow = newGatewayHookRow();
	hashDraftRow.name = 'hook#2';
	hashDraftRow.url = 'http://192.0.2.10:8080/a';
	assert.ok(
		parseFieldValue(hookField, '', undefined, [hashDraftRow]).error?.includes(
			"Gateway hook name must not contain '#'"
		)
	);

	// original_name allows '#' and up to 72 bytes so pre-existing disambiguated hooks can be renamed.
	const longDisambiguated = `${'a'.repeat(64)}#2`;
	assert.equal(longDisambiguated.length, 66);
	const renameDisambiguated = normalizeSettingValue(hookField, [
		{
			original_name: longDisambiguated,
			name: 'renamed-hook',
			url: 'http://192.0.2.10:8080/a'
		}
	]);
	assert.equal(renameDisambiguated.error, null);
	assert.equal(
		(renameDisambiguated.value as Record<string, unknown>[])[0].original_name,
		longDisambiguated
	);

	// original_name at exactly 72 bytes succeeds; 73 bytes is rejected.
	const maxOrig = `${'a'.repeat(70)}#2`;
	assert.equal(maxOrig.length, 72);
	assert.equal(
		normalizeSettingValue(hookField, [
			{ original_name: maxOrig, name: 'renamed-hook', url: 'http://192.0.2.10:8080/a' }
		]).error,
		null
	);
	assert.ok(
		normalizeSettingValue(hookField, [
			{
				original_name: `${'a'.repeat(71)}#2`,
				name: 'renamed-hook',
				url: 'http://192.0.2.10:8080/a'
			}
		]).error?.includes('original_name is invalid')
	);
});

test('astrolabe.output_dir and astrolabe.timeout_seconds validate cleanly', () => {
	const outputDir = field({
		key: 'astrolabe.output_dir',
		kind: 'optional_string',
		format: 'absolute_path',
		label: 'Artifact output directory'
	});
	assert.equal(parseFieldValue(outputDir, '').value, null);
	assert.equal(
		parseFieldValue(outputDir, '/var/lib/chaldea/artifacts').value,
		'/var/lib/chaldea/artifacts'
	);
	assert.ok(parseFieldValue(outputDir, 'relative/artifacts').error);
	assert.ok(parseFieldValue(outputDir, '/var/lib/../etc').error);

	const timeout = field({
		key: 'astrolabe.timeout_seconds',
		kind: 'int',
		min: 10,
		max: 86400,
		label: 'Benchmark timeout (s)'
	});
	assert.equal(parseFieldValue(timeout, '10').value, 10);
	assert.equal(parseFieldValue(timeout, '86400').value, 86400);
	assert.ok(parseFieldValue(timeout, '9').error);
	assert.ok(parseFieldValue(timeout, '86401').error);
});
