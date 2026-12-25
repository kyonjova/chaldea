import type { GatewayHookSettingRow, SettingsFieldView, SettingsView } from './types';

export type DraftValue = string | boolean;
export type TableRowDraft = Record<string, string>;
export type TableDraft = Record<string, TableRowDraft[]>;
export type ClearSecrets = Record<string, boolean>;

export interface GatewayHookDraft {
	original_name: string | null;
	name: string;
	enabled: boolean;
	kind: 'webhook' | 'command';
	readonly: boolean;
	url: string;
	method: 'POST' | 'PUT';
	payload: 'chaldea' | 'empty';
	timeout_seconds: string;
	token: string;
	clear_token: boolean;
	has_token: boolean;
	token_env: string | null;
	header_envs: string[];
	inline_headers: string[];
	command_summary: string | null;
}

export type GatewayHooksDraft = Record<string, GatewayHookDraft[]>;

export interface GatewayHookWriteRow {
	original_name?: string;
	name: string;
	enabled: boolean;
	url: string;
	method: 'POST' | 'PUT';
	payload: 'chaldea' | 'empty';
	timeout_seconds: number;
	token?: string;
	clear_token?: boolean;
}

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

export function gatewayHooksFromValue(field: SettingsFieldView): GatewayHookDraft[] {
	const rows = Array.isArray(field.value) ? (field.value as Partial<GatewayHookSettingRow>[]) : [];
	return rows.map((row) => {
		const isCommand =
			row?.readonly === true ||
			String(row?.kind ?? '')
				.trim()
				.toLowerCase() === 'command';
		const name = String(row?.name ?? '').trim();
		const method =
			String(row?.method ?? 'POST')
				.trim()
				.toUpperCase() === 'PUT'
				? 'PUT'
				: 'POST';
		const payload =
			String(row?.payload ?? 'chaldea')
				.trim()
				.toLowerCase() === 'empty'
				? 'empty'
				: 'chaldea';
		return {
			original_name: isCommand ? null : name || null,
			name,
			enabled: row?.enabled !== false,
			kind: isCommand ? 'command' : 'webhook',
			readonly: isCommand,
			url: row?.url == null ? '' : String(row.url),
			method,
			payload,
			timeout_seconds: row?.timeout_seconds == null ? '10' : String(row.timeout_seconds),
			token: '',
			clear_token: false,
			has_token: Boolean(row?.has_token),
			token_env: row?.token_env == null ? null : String(row.token_env),
			header_envs: Array.isArray(row?.header_envs) ? row.header_envs.map(String) : [],
			inline_headers: Array.isArray(row?.inline_headers) ? row.inline_headers.map(String) : [],
			command_summary: row?.command_summary == null ? null : String(row.command_summary)
		};
	});
}

export function newGatewayHookRow(): GatewayHookDraft {
	return {
		original_name: null,
		name: '',
		enabled: true,
		kind: 'webhook',
		readonly: false,
		url: '',
		method: 'POST',
		payload: 'chaldea',
		timeout_seconds: '10',
		token: '',
		clear_token: false,
		has_token: false,
		token_env: null,
		header_envs: [],
		inline_headers: [],
		command_summary: null
	};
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

function gatewayHooksToJson(field: SettingsFieldView, rows: GatewayHookDraft[]): FieldParseResult {
	const readonlyNames = new Set<string>();
	const editable: GatewayHookDraft[] = [];
	for (const row of rows) {
		if (row.readonly || row.kind === 'command') {
			const trimmed = row.name.trim();
			if (trimmed) readonlyNames.add(trimmed);
		} else {
			editable.push(row);
		}
	}
	const errors: string[] = [];
	const payloadItems: Record<string, unknown>[] = [];
	for (let index = 0; index < editable.length; index++) {
		const row = editable[index];
		const timeoutText = String(row.timeout_seconds ?? '').trim();
		let timeout: unknown = timeoutText;
		if (!/^-?\d+$/.test(timeoutText)) {
			errors.push(`Hook ${index + 1}: Timeout must be an integer between 1 and 60`);
			timeout = 10;
		} else {
			timeout = Number(timeoutText);
		}
		const item: Record<string, unknown> = {
			name: row.name,
			enabled: Boolean(row.enabled),
			url: row.url,
			method: row.method,
			payload: row.payload,
			timeout_seconds: timeout
		};
		if (row.original_name && row.original_name.trim()) {
			item.original_name = row.original_name.trim();
		}
		if (row.clear_token) {
			item.clear_token = true;
		} else if (row.token.trim()) {
			item.token = row.token;
		}
		payloadItems.push(item);
	}
	const normalized = normalizeGatewayHooksValue(field, payloadItems, readonlyNames);
	if (errors.length > 0) {
		return {
			error: normalized.error ? `${errors.join('; ')}; ${normalized.error}` : errors.join('; ')
		};
	}
	return normalized;
}

export function parseFieldValue(
	field: SettingsFieldView,
	raw: DraftValue | undefined,
	tableRows?: TableRowDraft[],
	hookRows?: GatewayHookDraft[]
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
		case 'gateway_hooks':
			return gatewayHooksToJson(field, hookRows ?? gatewayHooksFromValue(field));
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
		case 'gateway_hooks': {
			const rows = Array.isArray(value) ? (value as Partial<GatewayHookSettingRow>[]) : [];
			return rows
				.filter(
					(row) =>
						!(
							row?.readonly === true ||
							String(row?.kind ?? '')
								.trim()
								.toLowerCase() === 'command'
						)
				)
				.map((row) => {
					const name = String(row?.name ?? '').trim();
					const out: GatewayHookWriteRow = {
						name,
						enabled: row?.enabled !== false,
						url: String(row?.url ?? '').trim(),
						method:
							String(row?.method ?? 'POST')
								.trim()
								.toUpperCase() === 'PUT'
								? 'PUT'
								: 'POST',
						payload:
							String(row?.payload ?? 'chaldea')
								.trim()
								.toLowerCase() === 'empty'
								? 'empty'
								: 'chaldea',
						timeout_seconds: row?.timeout_seconds == null ? 10 : Number(row.timeout_seconds)
					};
					if (name) out.original_name = name;
					return out;
				});
		}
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
	clearSecrets: ClearSecrets,
	gatewayHooksDraft?: GatewayHooksDraft
): SettingsFormState {
	const changes: Record<string, unknown> = {};
	const errors: Record<string, string> = {};
	for (const group of view.groups) {
		for (const field of group.fields) {
			if (field.kind === 'secret' && clearSecrets[field.key]) {
				changes[field.key] = null;
				continue;
			}
			const result = parseFieldValue(
				field,
				draft[field.key],
				tableDraft[field.key],
				gatewayHooksDraft?.[field.key]
			);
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

export const NTFY_TOPIC_URL_ERROR =
	'ntfy topic URL must include a topic path (for example https://ntfy.example/chaldea) with no trailing slash';
export const BEARER_PREFIX_ERROR =
	"ntfy bearer token must be the raw token without a leading 'Bearer ' prefix";

export function hasBearerPrefix(raw: string): boolean {
	return /^bearer\s/i.test(raw.trimStart());
}

export function validateNtfyTopicUrl(raw: string): string | null {
	if ([...raw].some((char) => /\p{Cc}/u.test(char))) return NTFY_TOPIC_URL_ERROR;
	const trimmed = raw.trim();
	if (
		!trimmed ||
		new TextEncoder().encode(trimmed).length > 512 ||
		/\s/.test(trimmed) ||
		(!trimmed.startsWith('http://') && !trimmed.startsWith('https://'))
	) {
		return NTFY_TOPIC_URL_ERROR;
	}
	let parsed: URL;
	try {
		parsed = new URL(trimmed);
	} catch {
		return NTFY_TOPIC_URL_ERROR;
	}
	if ((parsed.protocol !== 'http:' && parsed.protocol !== 'https:') || !parsed.hostname) {
		return NTFY_TOPIC_URL_ERROR;
	}
	// Check raw path segments before WHATWG URL normalization so `/./` and `/../` are rejected.
	const schemeIdx = trimmed.indexOf('://');
	const afterScheme = schemeIdx >= 0 ? trimmed.slice(schemeIdx + 3) : '';
	const rawBeforeQuery = afterScheme.split(/[?#]/, 1)[0] ?? '';
	const slashIdx = rawBeforeQuery.indexOf('/');
	if (slashIdx < 0) return NTFY_TOPIC_URL_ERROR;
	const rawTail = rawBeforeQuery.slice(slashIdx + 1);
	if (!rawTail || rawTail.endsWith('/')) return NTFY_TOPIC_URL_ERROR;
	for (const segment of rawTail.split('/')) {
		if (!segment || segment === '.' || segment === '..') return NTFY_TOPIC_URL_ERROR;
	}
	if (!parsed.pathname.startsWith('/')) return NTFY_TOPIC_URL_ERROR;
	const parsedTail = parsed.pathname.slice(1);
	if (!parsedTail || parsedTail.endsWith('/')) return NTFY_TOPIC_URL_ERROR;
	const segments = parsedTail.split('/');
	for (const segment of segments) {
		if (!segment || segment === '.' || segment === '..') return NTFY_TOPIC_URL_ERROR;
	}
	const topic = segments[segments.length - 1] ?? '';
	if (!/^[A-Za-z0-9_-]{1,64}$/.test(topic)) return NTFY_TOPIC_URL_ERROR;
	return null;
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
		case 'ntfy_topic_url':
			return validateNtfyTopicUrl(value);
		case 'bearer_token':
			return hasBearerPrefix(value) ? BEARER_PREFIX_ERROR : null;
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
		new TextEncoder().encode(value).length > 512 || [...value].some((char) => /\p{Cc}/u.test(char))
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

const ALLOWED_GATEWAY_HOOK_KEYS = new Set([
	'original_name',
	'name',
	'enabled',
	'url',
	'method',
	'payload',
	'timeout_seconds',
	'token',
	'clear_token'
]);

function isValidHttpUrl(value: string): boolean {
	if (isInvalidSettingText(value) || /\s/.test(value)) return false;
	if (!value.startsWith('http://') && !value.startsWith('https://')) return false;
	try {
		const parsed = new URL(value);
		return Boolean(parsed.hostname);
	} catch {
		return false;
	}
}

function normalizeGatewayHooksValue(
	field: SettingsFieldView,
	value: unknown,
	extraReadonlyNames?: ReadonlySet<string>
): FieldParseResult {
	if (!Array.isArray(value)) {
		return { error: `${field.label} must be an array of webhook hook objects` };
	}
	const maxItems = field.max_items ?? 32;
	if (value.length > maxItems) {
		return { error: `${field.label} may contain at most ${maxItems} entries` };
	}
	const usedNames = new Set<string>(extraReadonlyNames ?? []);
	if (Array.isArray(field.value)) {
		for (const existing of field.value as Partial<GatewayHookSettingRow>[]) {
			const isCommand =
				existing?.readonly === true ||
				String(existing?.kind ?? '')
					.trim()
					.toLowerCase() === 'command';
			if (isCommand) {
				const existingName = String(existing?.name ?? '').trim();
				if (existingName) usedNames.add(existingName);
			}
		}
	}

	const out: GatewayHookWriteRow[] = [];
	const errors: string[] = [];
	for (let index = 0; index < value.length; index++) {
		const rawItem = value[index];
		const prefix = `Hook ${index + 1}`;
		if (!rawItem || typeof rawItem !== 'object' || Array.isArray(rawItem)) {
			errors.push(`${prefix}: must be an object`);
			continue;
		}
		const item = rawItem as Record<string, unknown>;
		for (const key of Object.keys(item)) {
			if (!ALLOWED_GATEWAY_HOOK_KEYS.has(key)) {
				errors.push(`${prefix}: unknown field "${key}"`);
			}
		}

		let name = '';
		if (typeof item.name !== 'string') {
			errors.push(`${prefix}: Name must be a string`);
		} else {
			name = item.name.trim();
			if (
				!name ||
				new TextEncoder().encode(name).length > 64 ||
				[...name].some((ch) => /\p{Cc}/u.test(ch))
			) {
				errors.push(`${prefix}: Name must be 1–64 characters without control characters`);
			} else if (name.includes('#')) {
				errors.push(
					`${prefix}: Gateway hook name must not contain '#' (reserved for duplicate disambiguation)`
				);
			} else if (usedNames.has(name)) {
				errors.push(`${prefix}: name "${name}" is duplicated or conflicts with a command hook`);
			} else {
				usedNames.add(name);
			}
		}

		let enabled = true;
		if (item.enabled !== undefined) {
			if (typeof item.enabled !== 'boolean') {
				errors.push(`${prefix}: Enabled must be a boolean`);
			} else {
				enabled = item.enabled;
			}
		}

		let url = '';
		if (typeof item.url !== 'string') {
			errors.push(`${prefix}: URL must be a string`);
		} else {
			url = item.url.trim();
			if (!url || !isValidHttpUrl(url)) {
				errors.push(`${prefix}: URL must be a valid http:// or https:// URL without whitespace`);
			}
		}

		let method: 'POST' | 'PUT' = 'POST';
		if (item.method !== undefined) {
			if (typeof item.method !== 'string') {
				errors.push(`${prefix}: Method must be POST or PUT`);
			} else {
				const upper = item.method.trim().toUpperCase();
				if (upper !== 'POST' && upper !== 'PUT') {
					errors.push(`${prefix}: Method must be POST or PUT`);
				} else {
					method = upper;
				}
			}
		}

		let payload: 'chaldea' | 'empty' = 'chaldea';
		if (item.payload !== undefined) {
			if (typeof item.payload !== 'string') {
				errors.push(`${prefix}: Payload must be 'chaldea' or 'empty'`);
			} else {
				const lower = item.payload.trim().toLowerCase();
				if (lower !== 'chaldea' && lower !== 'empty') {
					errors.push(`${prefix}: Payload must be 'chaldea' or 'empty'`);
				} else {
					payload = lower;
				}
			}
		}

		let timeoutSeconds = 10;
		if (item.timeout_seconds !== undefined) {
			if (
				typeof item.timeout_seconds !== 'number' ||
				!Number.isInteger(item.timeout_seconds) ||
				item.timeout_seconds < 1 ||
				item.timeout_seconds > 60
			) {
				errors.push(`${prefix}: Timeout must be an integer between 1 and 60`);
			} else {
				timeoutSeconds = item.timeout_seconds;
			}
		}

		let originalName: string | undefined;
		if (item.original_name !== undefined && item.original_name !== null) {
			if (typeof item.original_name !== 'string') {
				errors.push(`${prefix}: original_name must be a string`);
			} else {
				const trimmedOrig = item.original_name.trim();
				if (trimmedOrig) {
					if (
						new TextEncoder().encode(trimmedOrig).length > 72 ||
						[...trimmedOrig].some((ch) => /\p{Cc}/u.test(ch))
					) {
						errors.push(`${prefix}: original_name is invalid`);
					} else {
						originalName = trimmedOrig;
					}
				}
			}
		}

		let clearToken = false;
		if (item.clear_token !== undefined) {
			if (typeof item.clear_token !== 'boolean') {
				errors.push(`${prefix}: clear_token must be a boolean`);
			} else {
				clearToken = item.clear_token;
			}
		}

		let token: string | undefined;
		if (item.token !== undefined && item.token !== null) {
			if (typeof item.token !== 'string') {
				errors.push(`${prefix}: Token must be a string`);
			} else {
				const trimmedToken = item.token.trim();
				if (trimmedToken) {
					if (isInvalidSettingText(trimmedToken)) {
						errors.push(
							`${prefix}: Token must be at most 512 characters without control characters`
						);
					} else if (!clearToken) {
						token = trimmedToken;
					}
				}
			}
		}

		const row: GatewayHookWriteRow = {
			name,
			enabled,
			url,
			method,
			payload,
			timeout_seconds: timeoutSeconds
		};
		if (originalName) row.original_name = originalName;
		if (token !== undefined) row.token = token;
		if (clearToken) row.clear_token = true;
		out.push(row);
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
		case 'gateway_hooks':
			return normalizeGatewayHooksValue(field, value);
	}
}
