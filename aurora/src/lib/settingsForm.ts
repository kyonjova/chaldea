import type { SettingsFieldView, SettingsView } from './types';

export type DraftValue = string | boolean;
export type TableRowDraft = Record<string, string>;
export type TableDraft = Record<string, TableRowDraft[]>;
export type ClearSecrets = Record<string, boolean>;

export interface FieldParseResult {
	value?: unknown;
	error: string | null;
}

export interface SettingsFormState {
	changes: Record<string, unknown>;
	errors: Record<string, string>;
	changedCount: number;
}

export function fieldDraft(field: SettingsFieldView): DraftValue {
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

export function tableRowsFromValue(field: SettingsFieldView): TableRowDraft[] {
	const columns = field.columns ?? [];
	const rows = Array.isArray(field.value) ? (field.value as Record<string, unknown>[]) : [];
	return rows.map((row) => {
		const out: TableRowDraft = {};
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

export function newTableRow(field: SettingsFieldView): TableRowDraft {
	const out: TableRowDraft = {};
	for (const column of field.columns ?? []) {
		out[column.key] = column.kind === 'tri_state_bool' ? 'auto' : (column.default ?? '');
	}
	return out;
}

export function stableJson(value: unknown): string {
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

function parseStringList(raw: DraftValue | undefined): string[] {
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

function parseStringMap(raw: DraftValue | undefined): FieldParseResult {
	const out: Record<string, string> = {};
	const lines = String(raw ?? '').split(/\n/);
	for (let index = 0; index < lines.length; index++) {
		const line = lines[index];
		if (!line.trim()) continue;
		const equals = line.indexOf('=');
		if (equals <= 0) {
			return { error: `Line ${index + 1}: expected "key = value"` };
		}
		const key = line.slice(0, equals).trim();
		const item = line.slice(equals + 1).trim();
		if (!key || !item) {
			return { error: `Line ${index + 1}: both key and value are required` };
		}
		if (Object.hasOwn(out, key)) {
			return { error: `Line ${index + 1}: duplicate key "${key}"` };
		}
		out[key] = item;
	}
	return { value: out, error: null };
}

function tableRowsToJson(field: SettingsFieldView, rows: TableRowDraft[]): FieldParseResult {
	const columns = field.columns ?? [];
	const value = rows.map((row) => {
		const item: Record<string, unknown> = {};
		for (const column of columns) {
			const raw = String(row[column.key] ?? '');
			if (column.kind === 'tri_state_bool') {
				if (raw === 'true') item[column.key] = true;
				else if (raw === 'false') item[column.key] = false;
				else if (raw === 'auto' || raw === '') item[column.key] = null;
				else item[column.key] = raw;
			} else {
				const trimmed = raw.trim();
				item[column.key] = trimmed ? trimmed : null;
			}
		}
		return item;
	});
	return normalizeSettingValue(field, value);
}

function parseIntegerText(field: SettingsFieldView, raw: DraftValue | undefined): FieldParseResult {
	const text = String(raw ?? '').trim();
	if (!/^-?\d+$/.test(text)) {
		return { error: `${field.label} must be an integer` };
	}
	const value = Number(text);
	if (!Number.isSafeInteger(value)) {
		return { error: `${field.label} is out of range` };
	}
	return { value, error: null };
}

export function parseFieldValue(
	field: SettingsFieldView,
	raw: DraftValue | undefined,
	tableRows?: TableRowDraft[]
): FieldParseResult {
	switch (field.kind) {
		case 'bool':
			return normalizeSettingValue(field, Boolean(raw));
		case 'int': {
			const parsed = parseIntegerText(field, raw);
			return parsed.error ? parsed : normalizeSettingValue(field, parsed.value);
		}
		case 'string':
			return normalizeSettingValue(field, String(raw ?? ''));
		case 'optional_string': {
			const trimmed = String(raw ?? '').trim();
			return normalizeSettingValue(field, trimmed ? trimmed : null);
		}
		case 'string_list':
			return normalizeSettingValue(field, parseStringList(raw));
		case 'string_map': {
			const parsed = parseStringMap(raw);
			return parsed.error ? parsed : normalizeSettingValue(field, parsed.value);
		}
		case 'enum':
			return normalizeSettingValue(field, String(raw ?? ''));
		case 'table_list':
			return tableRowsToJson(field, tableRows ?? []);
		case 'secret': {
			const trimmed = String(raw ?? '').trim();
			return normalizeSettingValue(field, trimmed ? trimmed : null);
		}
	}
}

function canonicalOriginal(field: SettingsFieldView): unknown {
	const value = field.value ?? null;
	switch (field.kind) {
		case 'bool':
			return Boolean(value);
		case 'int':
			return value == null ? null : Number(value);
		case 'string_list':
			return Array.isArray(value) ? value : [];
		case 'string_map':
			return value && typeof value === 'object' && !Array.isArray(value) ? value : {};
		case 'optional_string':
			return value == null ? null : String(value);
		case 'table_list':
			return Array.isArray(value) ? value : [];
		case 'enum':
		case 'string':
			return String(value ?? '');
		case 'secret':
			return null;
	}
}

export function buildSettingsChanges(
	view: SettingsView,
	draft: Record<string, DraftValue>,
	tableDraft: TableDraft,
	clearSecrets: ClearSecrets
): SettingsFormState {
	const changes: Record<string, unknown> = {};
	const errors: Record<string, string> = {};
	for (const group of view.groups) {
		for (const field of group.fields) {
			if (field.kind === 'secret' && clearSecrets[field.key]) {
				changes[field.key] = null;
				continue;
			}
			const result = parseFieldValue(field, draft[field.key], tableDraft[field.key]);
			if (result.error) {
				errors[field.key] = result.error;
				continue;
			}
			if (stableJson(result.value) !== stableJson(canonicalOriginal(field))) {
				changes[field.key] = result.value;
			}
		}
	}
	return { changes, errors, changedCount: Object.keys(changes).length };
}

function validateStringFormat(field: SettingsFieldView, value: string): string | null {
	if (isInvalidSettingText(value)) {
		return `${field.label} must be at most 512 characters without control characters`;
	}
	switch (field.format) {
		case 'hhmm':
			return /^([01]\d|2[0-3]):[0-5]\d$/.test(value)
				? null
				: `${field.label} must be HH:MM in 24-hour local time`;
		case 'ups_name':
			return /^[A-Za-z0-9_.-]+$/.test(value)
				? null
				: `${field.label} may only contain letters, digits, '-', '_', and '.'`;
		case 'url':
			return /^https?:\/\/\S+$/.test(value)
				? null
				: `${field.label} must be an http:// or https:// URL without whitespace`;
		case 'absolute_path':
			return value.startsWith('/') && !value.split('/').includes('..') && !value.includes('\0')
				? null
				: `${field.label} must be an absolute path without '..'`;
		default:
			return null;
	}
}

function isInvalidSettingText(value: string): boolean {
	return (
		new TextEncoder().encode(value).length > 512 ||
		[...value].some((char) => /\p{Cc}/u.test(char))
	);
}

function normalizeTableValue(field: SettingsFieldView, value: unknown): FieldParseResult {
	if (!Array.isArray(value)) {
		return { error: `${field.label} must be an array of objects` };
	}
	const columns = field.columns ?? [];
	const maxItems = field.max_items ?? 64;
	if (value.length > maxItems) {
		return { error: `${field.label} may contain at most ${maxItems} entries` };
	}
	const out: Record<string, unknown>[] = [];
	const names = new Set<string>();
	const errors: string[] = [];
	for (let index = 0; index < value.length; index++) {
		const rawItem = value[index];
		if (!rawItem || typeof rawItem !== 'object' || Array.isArray(rawItem)) {
			errors.push(`Item ${index + 1}: must be an object`);
			continue;
		}
		const item = rawItem as Record<string, unknown>;
		for (const key of Object.keys(item)) {
			if (!columns.some((column) => column.key === key)) {
				errors.push(`Item ${index + 1}: unknown field "${key}"`);
			}
		}
		const normalized: Record<string, unknown> = {};
		for (const column of columns) {
			const raw = item[column.key];
			if (column.kind === 'tri_state_bool') {
				if (raw === undefined || raw === null) normalized[column.key] = null;
				else if (typeof raw === 'boolean') normalized[column.key] = raw;
				else errors.push(`Item ${index + 1}: ${column.label} must be true, false, or null`);
				continue;
			}
			if (raw === undefined || raw === null) {
				if (column.default !== null && column.default !== undefined) {
					normalized[column.key] = column.default;
				} else if (column.required) {
					errors.push(`Item ${index + 1}: ${column.label} is required`);
				} else {
					normalized[column.key] = null;
				}
				continue;
			}
			if (typeof raw !== 'string') {
				errors.push(`Item ${index + 1}: ${column.label} must be a string`);
				continue;
			}
			const trimmed = raw.trim();
			if (!trimmed) {
				if (column.required) errors.push(`Item ${index + 1}: ${column.label} is required`);
				else normalized[column.key] = null;
				continue;
			}
			if (isInvalidSettingText(trimmed)) {
				errors.push(
					`Item ${index + 1}: ${column.label} must be at most 512 characters without control characters`
				);
				continue;
			}
			if (['name', 'repo', 'branch', 'org'].includes(column.key) && /\s/.test(trimmed)) {
				errors.push(`Item ${index + 1}: ${column.label} must not contain whitespace`);
				continue;
			}
			normalized[column.key] = trimmed;
		}
		const name = typeof normalized.name === 'string' ? normalized.name : '';
		if (name) {
			if (names.has(name)) errors.push(`Item ${index + 1}: duplicate name "${name}"`);
			names.add(name);
		}
		if (field.key === 'catalog.recipes') {
			const hasRepo = typeof normalized.repo === 'string' && normalized.repo.length > 0;
			const hasLocal =
				typeof normalized.local_path === 'string' && normalized.local_path.length > 0;
			if (!hasRepo && !hasLocal) {
				errors.push(`Item ${index + 1}: set a GitHub repo or local path`);
			}
		} else if (field.key === 'catalog.cores') {
			const hasOrg = typeof normalized.org === 'string' && normalized.org.length > 0;
			const hasRepo = typeof normalized.repo === 'string' && normalized.repo.length > 0;
			if (!hasOrg && !hasRepo) {
				errors.push(`Item ${index + 1}: set a Hugging Face org or explicit repo`);
			}
		}
		out.push(normalized);
	}
	if (errors.length > 0) return { error: errors.join('; ') };
	return { value: out, error: null };
}

/** Validate a JSON-shaped settings value in the same shape Uplink's POST /api/settings expects. */
export function normalizeSettingValue(field: SettingsFieldView, value: unknown): FieldParseResult {
	switch (field.kind) {
		case 'bool':
			return typeof value === 'boolean'
				? { value, error: null }
				: { error: `${field.label} must be a boolean` };
		case 'int': {
			if (typeof value !== 'number' || !Number.isInteger(value)) {
				return { error: `${field.label} must be an integer` };
			}
			if (field.min !== undefined && value < field.min) {
				return { error: `${field.label} must be at least ${field.min}` };
			}
			if (field.max !== undefined && value > field.max) {
				return { error: `${field.label} must be at most ${field.max}` };
			}
			return { value, error: null };
		}
		case 'string': {
			if (typeof value !== 'string') {
				return { error: `${field.label} must be a string` };
			}
			const trimmed = value.trim();
			if (!trimmed) return { error: `${field.label} must not be empty` };
			const formatError = validateStringFormat(field, trimmed);
			if (formatError) return { error: formatError };
			return { value: trimmed, error: null };
		}
		case 'optional_string': {
			if (value === null || value === undefined) return { value: null, error: null };
			if (typeof value !== 'string') {
				return { error: `${field.label} must be a string or null` };
			}
			const trimmed = value.trim();
			if (!trimmed) return { value: null, error: null };
			const formatError = validateStringFormat(field, trimmed);
			if (formatError) return { error: formatError };
			return { value: trimmed, error: null };
		}
		case 'string_list': {
			if (!Array.isArray(value)) {
				return { error: `${field.label} must be an array of strings` };
			}
			const out: string[] = [];
			for (const item of value) {
				if (typeof item !== 'string') {
					return { error: `${field.label} must contain only strings` };
				}
				const trimmed = item.trim();
				if (!trimmed || isInvalidSettingText(trimmed)) {
					return {
						error: `${field.label} entries must be 1–512 characters without control characters`
					};
				}
				if (!out.includes(trimmed)) out.push(trimmed);
			}
			return { value: out, error: null };
		}
		case 'string_map': {
			if (!value || typeof value !== 'object' || Array.isArray(value)) {
				return { error: `${field.label} must be an object of strings` };
			}
			const entries = Object.entries(value as Record<string, unknown>);
			if (entries.length > 512) return { error: `${field.label} may contain at most 512 entries` };
			const out: Record<string, string> = {};
			for (const [key, item] of entries) {
				if (typeof item !== 'string') {
					return { error: `${field.label} values must be strings` };
				}
				const cleanKey = key.trim();
				const cleanValue = item.trim();
				if (
					!cleanKey ||
					!cleanValue ||
					isInvalidSettingText(cleanKey) ||
					isInvalidSettingText(cleanValue)
				) {
					return { error: `${field.label} entries must have non-empty keys and values` };
				}
				out[cleanKey] = cleanValue;
			}
			return { value: out, error: null };
		}
		case 'enum': {
			if (typeof value !== 'string' || (field.options && !field.options.includes(value))) {
				return {
					error: `${field.label} must be one of: ${(field.options ?? []).join(', ')}`
				};
			}
			return { value, error: null };
		}
		case 'secret': {
			if (value === null || value === undefined) return { value: null, error: null };
			if (typeof value !== 'string') {
				return { error: `${field.label} must be a string or null` };
			}
			const trimmed = value.trim();
			if (!trimmed) return { value: null, error: null };
			const formatError = validateStringFormat(field, trimmed);
			if (formatError) return { error: formatError };
			return { value: trimmed, error: null };
		}
		case 'table_list':
			return normalizeTableValue(field, value);
	}
}
