import type { GatewayHookSettingRow, SettingsFieldView, SettingsGroup } from './types.ts';
import type { ClearSecrets, DraftValue, GatewayHooksDraft, TableDraft } from './settingsForm.ts';

export const READONLY_SECTION_ID = 'settings-group-read-only';

export interface SettingsNavGroupState {
	id: string;
	name: string;
	totalCount: number;
	configuredCount: number;
	changedCount: number;
	errorCount: number;
	matchedFields: SettingsFieldView[];
	matchedCount: number;
	isExpanded: boolean;
	autoExpandedByError: boolean;
	autoExpandedByFilter: boolean;
	summary: string;
}

export interface SettingsNavState {
	query: string;
	isFiltered: boolean;
	groups: SettingsNavGroupState[];
	visibleGroups: SettingsNavGroupState[];
	totalMatchedFields: number;
	allExpanded: boolean;
	anyExpanded: boolean;
	canExpandAll: boolean;
	canCollapseAll: boolean;
}

export interface BuildSettingsNavOptions {
	groups: SettingsGroup[];
	expandedGroups: ReadonlySet<string>;
	query: string;
	changes: Record<string, unknown>;
	errors: Record<string, string>;
	draft?: Record<string, DraftValue>;
	clearSecrets?: ClearSecrets;
	gatewayHooksDraft?: GatewayHooksDraft;
	tableDraft?: TableDraft;
	extraGroupIds?: readonly string[];
}

export function settingsGroupId(name: string): string {
	const slug = name
		.trim()
		.toLowerCase()
		.replace(/[^a-z0-9]+/g, '-')
		.replace(/^-+|-+$/g, '');
	return `settings-group-${slug || 'section'}`;
}

export function createDefaultExpandedGroups(): Set<string> {
	return new Set();
}

export function expandGroup(expanded: ReadonlySet<string>, groupId: string): Set<string> {
	const next = new Set(expanded);
	next.add(groupId);
	return next;
}

export function toggleGroup(expanded: ReadonlySet<string>, groupId: string): Set<string> {
	const next = new Set(expanded);
	if (next.has(groupId)) next.delete(groupId);
	else next.add(groupId);
	return next;
}

export function expandAllGroups(groupIds: Iterable<string>): Set<string> {
	return new Set(groupIds);
}

export function collapseAllGroups(): Set<string> {
	return new Set();
}

function queryTokens(query: string): string[] {
	return query
		.trim()
		.toLowerCase()
		.split(/\s+/)
		.filter((token) => token.length > 0);
}

export function fieldMatchesQuery(
	groupName: string,
	groupId: string,
	field: SettingsFieldView,
	query: string
): boolean {
	const tokens = queryTokens(query);
	if (tokens.length === 0) return true;
	const haystack =
		`${groupName} ${groupId} ${field.label} ${field.key} ${field.help}`.toLowerCase();
	return tokens.every((token) => haystack.includes(token));
}

export function readonlySectionMatchesQuery(
	query: string,
	extraTerms: readonly string[] = []
): boolean {
	const tokens = queryTokens(query);
	if (tokens.length === 0) return true;
	const haystack = [
		'read-only',
		'config-file-only',
		'uplink.toml',
		'executable paths',
		'env-var selectors',
		'command hooks',
		'secrets',
		'write-only',
		'backup',
		'0600',
		...extraTerms
	]
		.join(' ')
		.toLowerCase();
	return tokens.every((token) => haystack.includes(token));
}

export function groupMatchesQuery(
	group: SettingsGroup,
	groupId: string,
	query: string
): SettingsFieldView[] {
	const tokens = queryTokens(query);
	if (tokens.length === 0) return group.fields;
	const groupHaystack = `${group.name} ${groupId}`.toLowerCase();
	if (tokens.every((token) => groupHaystack.includes(token))) {
		return group.fields;
	}
	return group.fields.filter((field) => fieldMatchesQuery(group.name, groupId, field, query));
}

function effectiveBool(
	field: SettingsFieldView | undefined,
	draft?: Record<string, DraftValue>
): boolean | null {
	if (!field) return null;
	if (draft && Object.hasOwn(draft, field.key)) return Boolean(draft[field.key]);
	return Boolean(field.value);
}

function effectiveInt(
	field: SettingsFieldView | undefined,
	draft?: Record<string, DraftValue>
): number | null {
	if (!field) return null;
	const raw = draft && Object.hasOwn(draft, field.key) ? draft[field.key] : field.value;
	if (raw == null || raw === '') return null;
	const parsed = Number(raw);
	return Number.isFinite(parsed) ? parsed : null;
}

function effectiveText(
	field: SettingsFieldView | undefined,
	draft?: Record<string, DraftValue>
): string {
	if (!field) return '';
	const raw = draft && Object.hasOwn(draft, field.key) ? draft[field.key] : field.value;
	return raw == null ? '' : String(raw).trim();
}

function plural(count: number, singular: string, pluralWord = `${singular}s`): string {
	return `${count} ${count === 1 ? singular : pluralWord}`;
}

export function summarizeSettingsGroup(
	group: SettingsGroup,
	draft?: Record<string, DraftValue>,
	gatewayHooksDraft?: GatewayHooksDraft,
	tableDraft?: TableDraft,
	clearSecrets?: ClearSecrets
): string {
	const byKey = new Map(group.fields.map((field) => [field.key, field]));

	const hooksField = group.fields.find((field) => field.kind === 'gateway_hooks');
	if (hooksField) {
		const rows =
			gatewayHooksDraft?.[hooksField.key] ??
			(Array.isArray(hooksField.value)
				? (hooksField.value as Partial<GatewayHookSettingRow>[])
				: []);
		const total = rows.length;
		const cmdCount = rows.filter(
			(row) => row?.readonly === true || String(row?.kind ?? '').toLowerCase() === 'command'
		).length;
		if (total === 0) return '0 hooks';
		if (cmdCount > 0) return `${plural(total, 'hook')} · ${cmdCount} command`;
		const enabledCount = rows.filter((row) => row?.enabled !== false).length;
		return `${plural(total, 'hook')} · ${enabledCount} enabled`;
	}

	if (byKey.has('notify.ntfy_url')) {
		const urlField = byKey.get('notify.ntfy_url')!;
		const cleared = Boolean(clearSecrets?.['notify.ntfy_url']);
		const draftUrl = draft ? String(draft['notify.ntfy_url'] ?? '').trim() : '';
		const active = !cleared && (urlField.configured || draftUrl.length > 0);
		if (!active) return 'not configured';
		const enabledAlerts = group.fields.filter(
			(field) =>
				field.kind === 'bool' &&
				field.key.startsWith('notify.on_') &&
				effectiveBool(field, draft) === true
		).length;
		return enabledAlerts > 0 ? `configured · ${plural(enabledAlerts, 'alert')}` : 'configured';
	}

	if (byKey.has('openai.enabled')) {
		const enabled = effectiveBool(byKey.get('openai.enabled'), draft);
		if (!enabled) return 'disabled';
		const requireAuth = effectiveBool(byKey.get('openai.require_auth'), draft);
		return requireAuth ? 'enabled · auth' : 'enabled · open';
	}

	if (byKey.has('openai.hotswap.enabled')) {
		const enabled = effectiveBool(byKey.get('openai.hotswap.enabled'), draft);
		const idleMins = effectiveInt(byKey.get('openai.hotswap.idle_unload_minutes'), draft);
		const parts = [enabled ? 'enabled' : 'disabled'];
		if (idleMins && idleMins > 0) parts.push(`${idleMins}m idle`);
		return parts.join(' · ');
	}

	if (byKey.has('quiet_hours.enabled')) {
		const enabled = effectiveBool(byKey.get('quiet_hours.enabled'), draft);
		if (!enabled) return 'disabled';
		const start = effectiveText(byKey.get('quiet_hours.start_time'), draft);
		const end = effectiveText(byKey.get('quiet_hours.end_time'), draft);
		return start && end ? `enabled · ${start}–${end}` : 'enabled';
	}

	if (byKey.has('ssh.enabled')) {
		const enabled = effectiveBool(byKey.get('ssh.enabled'), draft);
		if (!enabled) return 'disabled';
		const interval = effectiveInt(byKey.get('ssh.interval_seconds'), draft);
		return interval ? `enabled · ${interval}s` : 'enabled';
	}

	if (byKey.has('ups.enabled')) {
		const enabled = effectiveBool(byKey.get('ups.enabled'), draft);
		if (!enabled) return 'disabled';
		const upsName = effectiveText(byKey.get('ups.ups_name'), draft);
		return upsName ? `enabled · ${upsName}` : 'enabled';
	}

	if (byKey.has('catalog.recipes') || byKey.has('catalog.cores')) {
		const recipesField = byKey.get('catalog.recipes');
		const coresField = byKey.get('catalog.cores');
		const recipeCount = recipesField
			? (tableDraft?.[recipesField.key]?.length ??
				(Array.isArray(recipesField.value) ? recipesField.value.length : 0))
			: 0;
		const coreCount = coresField
			? (tableDraft?.[coresField.key]?.length ??
				(Array.isArray(coresField.value) ? coresField.value.length : 0))
			: 0;
		if (recipeCount > 0 || coreCount > 0) {
			return `${plural(recipeCount, 'recipe source')} · ${plural(coreCount, 'core source')}`;
		}
	}

	const configuredCount = group.fields.filter((field) => field.configured).length;
	if (configuredCount > 0) return `${configuredCount} configured`;
	return plural(group.fields.length, 'default');
}

export function buildSettingsNavState(options: BuildSettingsNavOptions): SettingsNavState {
	const {
		groups,
		expandedGroups,
		query,
		changes,
		errors,
		draft,
		clearSecrets,
		gatewayHooksDraft,
		tableDraft,
		extraGroupIds = []
	} = options;
	const trimmedQuery = query.trim();
	const isFiltered = trimmedQuery.length > 0;

	const groupStates: SettingsNavGroupState[] = groups.map((group) => {
		const id = settingsGroupId(group.name);
		const matchedFields = groupMatchesQuery(group, id, trimmedQuery);
		const matchedCount = matchedFields.length;
		const configuredCount = group.fields.filter((field) => field.configured).length;
		const changedCount = group.fields.filter((field) => Object.hasOwn(changes, field.key)).length;
		const errorCount = group.fields.filter((field) => Object.hasOwn(errors, field.key)).length;
		const autoExpandedByError = errorCount > 0;
		const autoExpandedByFilter = isFiltered && matchedCount > 0;
		const isExpanded = autoExpandedByError || autoExpandedByFilter || expandedGroups.has(id);

		return {
			id,
			name: group.name,
			totalCount: group.fields.length,
			configuredCount,
			changedCount,
			errorCount,
			matchedFields,
			matchedCount,
			isExpanded,
			autoExpandedByError,
			autoExpandedByFilter,
			summary: summarizeSettingsGroup(group, draft, gatewayHooksDraft, tableDraft, clearSecrets)
		};
	});

	const visibleGroups = isFiltered
		? groupStates.filter((group) => group.matchedCount > 0)
		: groupStates;
	const totalMatchedFields = visibleGroups.reduce((sum, group) => sum + group.matchedCount, 0);

	const extraExpandedCount = extraGroupIds.filter((id) => expandedGroups.has(id)).length;
	const totalTrackable = groupStates.length + extraGroupIds.length;
	const totalExpanded = groupStates.filter((group) => group.isExpanded).length + extraExpandedCount;
	const collapsibleManualCount =
		groupStates.filter((group) => !group.autoExpandedByError && expandedGroups.has(group.id))
			.length + extraExpandedCount;

	// While a filter query is active, every matching visible section is already auto-expanded
	// and locked open; expand/collapse-all controls must not silently mutate hidden sections.
	const allExpanded = isFiltered
		? visibleGroups.length > 0
		: totalTrackable > 0 && totalExpanded === totalTrackable;
	const anyExpanded = isFiltered ? visibleGroups.length > 0 : totalExpanded > 0;
	const canExpandAll = !isFiltered && totalTrackable > 0 && totalExpanded < totalTrackable;
	const canCollapseAll = !isFiltered && collapsibleManualCount > 0;

	return {
		query: trimmedQuery,
		isFiltered,
		groups: groupStates,
		visibleGroups,
		totalMatchedFields,
		allExpanded,
		anyExpanded,
		canExpandAll,
		canCollapseAll
	};
}
