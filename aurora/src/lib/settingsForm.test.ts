import assert from 'node:assert/strict';
import test from 'node:test';
import type { SettingsFieldView, SettingsView } from './types.ts';
import {
	buildSettingsChanges,
	fieldDraft,
	normalizeSettingValue,
	parseFieldValue,
	tableRowsFromValue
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
		format: 'url'
	});
	assert.equal(normalizeSettingValue(url, 'https://ntfy.sh/topic').value, 'https://ntfy.sh/topic');
	assert.ok(normalizeSettingValue(url, 'ftp://ntfy.sh/topic').error);
	assert.equal(normalizeSettingValue(url, null).value, null);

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
	const invalid = buildSettingsChanges(
		view,
		{ 'notify.token': 'x'.repeat(600) },
		{},
		{}
	);
	assert.ok(invalid.errors['notify.token']);

	// Uplink counts bytes and uses Unicode `is_control`; C1 and long non-ASCII values must fail.
	const optional = field({ key: 'cluster', kind: 'optional_string' });
	assert.ok(parseFieldValue(optional, 'a\u0085b').error);
	assert.ok(parseFieldValue(optional, 'é'.repeat(300)).error);
});
