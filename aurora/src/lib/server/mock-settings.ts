import type { GatewayHookSettingRow, SettingsFieldView, SettingsView } from '$lib/types';
import type { GatewayHookWriteRow } from '../settingsForm.ts';
import settingsFixture from './mock-settings-fixture.json' with { type: 'json' };

const fixture = settingsFixture as SettingsView;

function cloneValue<T>(value: T): T {
	return JSON.parse(JSON.stringify(value)) as T;
}

const fixtureValues: Record<string, unknown> = {};
for (const group of fixture.groups) {
	for (const field of group.fields) {
		fixtureValues[field.key] = field.value;
	}
}

export function getSettingsField(key: string): SettingsFieldView | undefined {
	for (const group of fixture.groups) {
		const field = group.fields.find((item) => item.key === key);
		if (field) return field;
	}
	return undefined;
}

const DEMO_GATEWAY_HOOKS: GatewayHookSettingRow[] = [
	{
		name: 'dsh-push',
		enabled: true,
		kind: 'webhook',
		readonly: false,
		url: 'http://198.51.100.20:7117/sync',
		method: 'POST',
		payload: 'chaldea',
		timeout_seconds: 10,
		has_token: false,
		token_env: 'DSH_SYNC_TOKEN',
		header_envs: [],
		inline_headers: [],
		command_summary: null
	},
	{
		name: 'bifrost-refresh',
		enabled: true,
		kind: 'webhook',
		readonly: false,
		url: 'http://192.0.2.23:8080/api/llm-providers/refresh-models',
		method: 'POST',
		payload: 'empty',
		timeout_seconds: 10,
		has_token: false,
		token_env: null,
		header_envs: ['Authorization'],
		inline_headers: [],
		command_summary: null
	},
	{
		name: 'local-sync',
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
		command_summary: '/usr/local/bin/sync-models (1 args)'
	}
];

const DEMO_SETTINGS: Record<string, unknown> = {
	'notify.ntfy_url': 'http://192.0.2.10:8080/chaldea',
	'notify.token': 'mock-notify-token',
	'openai.active_model_alias': 'active',
	'openai.hotswap.allowed_groups': ['ds41f', 'glm53f'],
	'openai.hotswap.model_map': { active: 'ds41f' },
	gateway_hooks: DEMO_GATEWAY_HOOKS,
	'astrolabe.output_dir': null,
	'astrolabe.timeout_seconds': 1800,
	'ssh.nodes': { 'spark-1': 'spark-1-fabric' }
};

export function createInitialSettingsValues(): Record<string, unknown> {
	return cloneValue({ ...fixtureValues, ...DEMO_SETTINGS });
}

export function initialConfiguredSettingKeys(): Set<string> {
	return new Set(
		Object.keys(DEMO_SETTINGS).filter(
			(key) => key !== 'astrolabe.output_dir' && key !== 'astrolabe.timeout_seconds'
		)
	);
}

export function applyGatewayHooksUpdate(
	existingRows: GatewayHookSettingRow[],
	writeRows: GatewayHookWriteRow[]
): { rows: GatewayHookSettingRow[]; secretChanged: boolean } {
	const existingWebhooks = existingRows.filter(
		(row) => !(row.readonly || String(row.kind).toLowerCase() === 'command')
	);
	const existingCommands = existingRows.filter(
		(row) => row.readonly || String(row.kind).toLowerCase() === 'command'
	);
	const matched = new Array<boolean>(existingWebhooks.length).fill(false);
	let secretChanged = false;

	const nextWebhooks: GatewayHookSettingRow[] = writeRows.map((input) => {
		const lookup = input.original_name?.trim() || input.name;
		const matchIdx = existingWebhooks.findIndex((row, idx) => !matched[idx] && row.name === lookup);
		const prev = matchIdx >= 0 ? existingWebhooks[matchIdx] : undefined;
		if (matchIdx >= 0) matched[matchIdx] = true;

		let hasToken = prev?.has_token ?? false;
		if (input.clear_token) {
			if (hasToken) secretChanged = true;
			hasToken = false;
		} else if (input.token && input.token.trim()) {
			secretChanged = true;
			hasToken = true;
		}

		return {
			name: input.name,
			enabled: input.enabled,
			kind: 'webhook',
			readonly: false,
			url: input.url,
			method: input.method,
			payload: input.payload,
			timeout_seconds: input.timeout_seconds,
			has_token: hasToken,
			token_env: prev?.token_env ?? null,
			header_envs: prev ? [...prev.header_envs] : [],
			inline_headers: prev ? [...prev.inline_headers] : [],
			command_summary: null
		};
	});

	return {
		rows: [...nextWebhooks, ...cloneValue(existingCommands)],
		secretChanged
	};
}

export function redactSecretUrl(raw: string): string {
	try {
		const parsed = new URL(raw);
		const hostPort = parsed.port ? `${parsed.hostname}:${parsed.port}` : parsed.hostname;
		return `${parsed.protocol}//${hostPort}/<redacted>`;
	} catch {
		return '<redacted>';
	}
}

export function buildSettingsView(
	settingsValues: Record<string, unknown>,
	configuredKeys: ReadonlySet<string>
): SettingsView {
	return {
		settings_path: fixture.settings_path,
		warnings: [],
		restart_required: fixture.restart_required,
		groups: fixture.groups.map((group) => ({
			name: group.name,
			fields: group.fields.map((field) => ({
				...field,
				value: field.kind === 'secret' ? null : settingsValues[field.key],
				configured: configuredKeys.has(field.key)
			}))
		}))
	};
}
