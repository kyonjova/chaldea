import type { SettingsFieldView, SettingsView } from '$lib/types';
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

const DEMO_SETTINGS: Record<string, unknown> = {
	'notify.ntfy_url': 'http://192.0.2.10:8080/chaldea',
	'notify.token': 'mock-notify-token',
	'openai.active_model_alias': 'active',
	'openai.hotswap.allowed_groups': ['ds41f', 'glm53f'],
	'openai.hotswap.model_map': { active: 'ds41f' },
	'ssh.nodes': { 'spark-1': 'spark-1-fabric' }
};

export function createInitialSettingsValues(): Record<string, unknown> {
	return cloneValue({ ...fixtureValues, ...DEMO_SETTINGS });
}

export function initialConfiguredSettingKeys(): Set<string> {
	return new Set(Object.keys(DEMO_SETTINGS));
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
