import assert from 'node:assert/strict';
import test from 'node:test';
import type { SettingsFieldView, SettingsGroup } from './types.ts';
import {
	READONLY_SECTION_ID,
	buildSettingsNavState,
	collapseAllGroups,
	createDefaultExpandedGroups,
	expandAllGroups,
	expandGroup,
	fieldMatchesQuery,
	groupMatchesQuery,
	readonlySectionMatchesQuery,
	settingsGroupId,
	summarizeSettingsGroup,
	toggleGroup
} from './settingsNav.ts';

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

function sampleGroups(): SettingsGroup[] {
	return [
		{
			name: 'General',
			fields: [
				field({
					key: 'cluster',
					kind: 'optional_string',
					label: 'Orbit cluster',
					help: 'Optional cluster name passed to flare orbit.',
					configured: true,
					value: 'spark'
				}),
				field({
					key: 'start_timeout_seconds',
					kind: 'int',
					label: 'Start timeout (s)',
					help: 'Maximum time for a group start operation.',
					value: 1800
				})
			]
		},
		{
			name: 'OpenAI Router',
			fields: [
				field({
					key: 'openai.enabled',
					kind: 'bool',
					label: 'Enable OpenAI router',
					help: 'Serve OpenAI-compatible inference endpoints on port 7979.',
					value: true,
					configured: true
				}),
				field({
					key: 'openai.require_auth',
					kind: 'bool',
					label: 'Require API key auth',
					help: 'Require Bearer token authentication.',
					value: true
				}),
				field({
					key: 'openai.max_body_bytes',
					kind: 'int',
					label: 'Max body bytes',
					help: 'Maximum HTTP request body size for inference requests.',
					value: 33554432
				})
			]
		},
		{
			name: 'Notifications',
			fields: [
				field({
					key: 'notify.ntfy_url',
					kind: 'secret',
					label: 'ntfy topic URL',
					help: 'Write-only ntfy topic URL including the topic path.',
					configured: true,
					secret: true,
					write_only: true
				}),
				field({
					key: 'notify.on_start_failure',
					kind: 'bool',
					label: 'On start failure',
					help: 'Alert when a start or switch operation fails.',
					value: true
				})
			]
		},
		{
			name: 'Hotswap & Idle',
			fields: [
				field({
					key: 'openai.hotswap.enabled',
					kind: 'bool',
					label: 'Enable hotswap',
					help: 'Automatically switch saved model groups on demand.',
					value: true
				}),
				field({
					key: 'openai.hotswap.idle_unload_minutes',
					kind: 'int',
					label: 'Idle unload (minutes)',
					help: 'Minutes of inactivity before unloading idle models.',
					value: 15
				})
			]
		},
		{
			name: 'Gateway Hooks',
			fields: [
				field({
					key: 'gateway_hooks',
					kind: 'gateway_hooks',
					label: 'Gateway hooks',
					help: 'Webhook and command hooks notified on model changes.',
					configured: true,
					value: [
						{ name: 'dsh-push', enabled: true, kind: 'webhook', readonly: false },
						{ name: 'local-sync', enabled: true, kind: 'command', readonly: true }
					]
				})
			]
		}
	];
}

test('default expanded state starts with all drawers collapsed', () => {
	const groups = sampleGroups();
	const expanded = createDefaultExpandedGroups();
	assert.equal(expanded.size, 0);

	const state = buildSettingsNavState({
		groups,
		expandedGroups: expanded,
		query: '',
		changes: {},
		errors: {}
	});

	assert.equal(state.isFiltered, false);
	assert.equal(state.anyExpanded, false);
	assert.equal(state.allExpanded, false);
	assert.equal(state.visibleGroups.length, groups.length);
	for (const group of state.groups) {
		assert.equal(group.isExpanded, false, `expected ${group.name} to start collapsed`);
		assert.equal(group.autoExpandedByError, false);
		assert.equal(group.autoExpandedByFilter, false);
	}
});

test('TOC click expands a collapsed group idempotently and drawer header toggles it', () => {
	const openaiId = settingsGroupId('OpenAI Router');
	assert.equal(openaiId, 'settings-group-openai-router');
	assert.equal(settingsGroupId('Hotswap & Idle'), 'settings-group-hotswap-idle');

	const collapsed = createDefaultExpandedGroups();
	const opened = expandGroup(collapsed, openaiId);
	assert.equal(collapsed.size, 0, 'must not mutate input set');
	assert.equal(opened.has(openaiId), true);

	// Clicking the TOC item again keeps the group expanded.
	const stillOpened = expandGroup(opened, openaiId);
	assert.equal(stillOpened.has(openaiId), true);
	assert.equal(stillOpened.size, 1);

	// Clicking the drawer header toggles it closed, then open again.
	const closedAgain = toggleGroup(stillOpened, openaiId);
	assert.equal(closedAgain.has(openaiId), false);
	const reopened = toggleGroup(closedAgain, openaiId);
	assert.equal(reopened.has(openaiId), true);
});

test('expandAllGroups and collapseAllGroups manage all section ids', () => {
	const groups = sampleGroups();
	const ids = groups.map((group) => settingsGroupId(group.name));

	const all = expandAllGroups(ids);
	assert.equal(all.size, ids.length);

	const expandedState = buildSettingsNavState({
		groups,
		expandedGroups: all,
		query: '',
		changes: {},
		errors: {}
	});
	assert.equal(expandedState.allExpanded, true);
	assert.equal(expandedState.anyExpanded, true);

	const none = collapseAllGroups();
	assert.equal(none.size, 0);
	const collapsedState = buildSettingsNavState({
		groups,
		expandedGroups: none,
		query: '',
		changes: {},
		errors: {}
	});
	assert.equal(collapsedState.allExpanded, false);
	assert.equal(collapsedState.anyExpanded, false);
});

test('filter matches across group name/id, field label, field key, and help text case-insensitively', () => {
	const groups = sampleGroups();
	const openai = groups[1];
	const openaiId = settingsGroupId(openai.name);
	const notify = groups[2];
	const notifyId = settingsGroupId(notify.name);

	// Match by group name returns every field in that group.
	assert.equal(groupMatchesQuery(openai, openaiId, 'OPENAI ROUTER').length, openai.fields.length);
	// Match by group slug/id returns every field in that group.
	assert.equal(groupMatchesQuery(openai, openaiId, 'openai-router').length, openai.fields.length);
	// Match by field key returns only that field.
	const byKey = groupMatchesQuery(openai, openaiId, 'MAX_BODY_BYTES');
	assert.deepEqual(
		byKey.map((item) => item.key),
		['openai.max_body_bytes']
	);
	// Match by field label.
	assert.equal(fieldMatchesQuery(openai.name, openaiId, openai.fields[1], 'api key auth'), true);
	// Match by help text.
	const byHelp = groupMatchesQuery(notify, notifyId, 'WRITE-ONLY');
	assert.deepEqual(
		byHelp.map((item) => item.key),
		['notify.ntfy_url']
	);
	// Non-matching query returns empty list.
	assert.deepEqual(groupMatchesQuery(notify, notifyId, 'nonexistent-setting'), []);
});

test('active filter auto-expands matching groups and hides non-matching groups', () => {
	const groups = sampleGroups();
	const state = buildSettingsNavState({
		groups,
		expandedGroups: createDefaultExpandedGroups(),
		query: 'max_body_bytes',
		changes: {},
		errors: {}
	});

	assert.equal(state.isFiltered, true);
	assert.equal(state.visibleGroups.length, 1);
	assert.equal(state.visibleGroups[0].name, 'OpenAI Router');
	assert.equal(state.visibleGroups[0].isExpanded, true);
	assert.equal(state.visibleGroups[0].autoExpandedByFilter, true);
	assert.deepEqual(
		state.visibleGroups[0].matchedFields.map((item) => item.key),
		['openai.max_body_bytes']
	);
	assert.equal(state.totalMatchedFields, 1);
});

test('validation errors auto-expand the containing group even when collapsed', () => {
	const groups = sampleGroups();
	const state = buildSettingsNavState({
		groups,
		expandedGroups: createDefaultExpandedGroups(),
		query: '',
		changes: { cluster: 'new-cluster' },
		errors: { 'openai.max_body_bytes': 'Max body bytes must be at least 1024' }
	});

	const general = state.groups.find((g) => g.name === 'General');
	const openai = state.groups.find((g) => g.name === 'OpenAI Router');
	assert.ok(general);
	assert.ok(openai);

	assert.equal(general.changedCount, 1);
	assert.equal(general.errorCount, 0);
	assert.equal(general.isExpanded, false);

	assert.equal(openai.changedCount, 0);
	assert.equal(openai.errorCount, 1);
	assert.equal(openai.autoExpandedByError, true);
	assert.equal(openai.isExpanded, true);
});

test('per-group counts and concise collapsed summary metadata reflect current values', () => {
	const groups = sampleGroups();
	const [general, openai, notify, hotswap, hooks] = groups;

	assert.equal(summarizeSettingsGroup(general), '1 configured');
	assert.equal(summarizeSettingsGroup(openai), 'enabled · auth');
	assert.equal(summarizeSettingsGroup(notify), 'configured · 1 alert');
	assert.equal(summarizeSettingsGroup(hotswap), 'enabled · 15m idle');
	assert.equal(summarizeSettingsGroup(hooks), '2 hooks · 1 command');

	// Draft overrides reflect live edits before save.
	assert.equal(
		summarizeSettingsGroup(openai, {
			'openai.enabled': false,
			'openai.require_auth': false
		}),
		'disabled'
	);
	assert.equal(
		summarizeSettingsGroup(hotswap, {
			'openai.hotswap.enabled': true,
			'openai.hotswap.idle_unload_minutes': '30'
		}),
		'enabled · 30m idle'
	);
	assert.equal(
		summarizeSettingsGroup(notify, {}, undefined, undefined, { 'notify.ntfy_url': true }),
		'not configured'
	);
});

test('multi-token queries narrow to matching fields and readonly section matcher works', () => {
	const groups = sampleGroups();
	const openai = groups[1];
	const openaiId = settingsGroupId(openai.name);
	const matched = groupMatchesQuery(openai, openaiId, 'openai body');
	assert.deepEqual(
		matched.map((item) => item.key),
		['openai.max_body_bytes']
	);

	assert.equal(readonlySectionMatchesQuery(''), true);
	assert.equal(readonlySectionMatchesQuery('config-file-only'), true);
	assert.equal(readonlySectionMatchesQuery('executable'), true);
	assert.equal(readonlySectionMatchesQuery('local-sync', ['local-sync']), true);
	assert.equal(readonlySectionMatchesQuery('nonexistent-xyz', ['local-sync']), false);

	const state = buildSettingsNavState({
		groups,
		expandedGroups: expandAllGroups([
			...groups.map((g) => settingsGroupId(g.name)),
			READONLY_SECTION_ID
		]),
		query: '',
		changes: {},
		errors: {},
		extraGroupIds: [READONLY_SECTION_ID]
	});
	assert.equal(state.allExpanded, true);
	assert.equal(state.canExpandAll, false);
	assert.equal(state.canCollapseAll, true);
});

test('canExpandAll and canCollapseAll reflect filter and error-locked drawer states', () => {
	const groups = sampleGroups();
	const generalId = settingsGroupId('General');

	// While filtered, matching groups are auto-expanded and locked open: neither bulk action applies.
	const filtered = buildSettingsNavState({
		groups,
		expandedGroups: createDefaultExpandedGroups(),
		query: 'max_body_bytes',
		changes: {},
		errors: {},
		extraGroupIds: [READONLY_SECTION_ID]
	});
	assert.equal(filtered.allExpanded, true);
	assert.equal(filtered.canExpandAll, false);
	assert.equal(filtered.canCollapseAll, false);

	// When only an error-locked group is open, Collapse all has no collapsible manual drawers.
	const errorOnly = buildSettingsNavState({
		groups,
		expandedGroups: createDefaultExpandedGroups(),
		query: '',
		changes: {},
		errors: { 'openai.max_body_bytes': 'Too small' },
		extraGroupIds: [READONLY_SECTION_ID]
	});
	assert.equal(errorOnly.anyExpanded, true);
	assert.equal(errorOnly.canExpandAll, true);
	assert.equal(errorOnly.canCollapseAll, false);

	// Opening an unlocked group enables Collapse all again.
	const errorPlusManual = buildSettingsNavState({
		groups,
		expandedGroups: expandGroup(createDefaultExpandedGroups(), generalId),
		query: '',
		changes: {},
		errors: { 'openai.max_body_bytes': 'Too small' },
		extraGroupIds: [READONLY_SECTION_ID]
	});
	assert.equal(errorPlusManual.canExpandAll, true);
	assert.equal(errorPlusManual.canCollapseAll, true);
});
