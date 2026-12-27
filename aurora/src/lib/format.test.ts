import assert from 'node:assert/strict';
import test from 'node:test';
import { formatAgentTooltip, formatCliVersion } from './format.ts';

test('formatCliVersion trims and normalizes leading v prefix', () => {
	assert.equal(formatCliVersion(null), null);
	assert.equal(formatCliVersion(undefined), null);
	assert.equal(formatCliVersion('   '), null);
	assert.equal(formatCliVersion('0.7.11'), 'v0.7.11');
	assert.equal(formatCliVersion('v0.7.11'), 'v0.7.11');
	assert.equal(formatCliVersion(' V0.7.11 '), 'V0.7.11');
});

test('formatAgentTooltip renders structured Orbit agent metadata', () => {
	assert.equal(formatAgentTooltip(null), '');
	assert.equal(formatAgentTooltip(undefined), '');

	const full = formatAgentTooltip({
		cli_version: '0.7.11',
		os: 'linux',
		arch: 'aarch64',
		roce_transport: true,
		self_update: true,
		instance_id: 'inst-abc'
	});
	assert.equal(
		full,
		[
			'Orbit CLI: 0.7.11',
			'Platform: linux/aarch64',
			'RoCE transport: enabled',
			'Self-update: supported',
			'Instance ID: inst-abc'
		].join('\n')
	);

	const minimal = formatAgentTooltip({
		roce_transport: false,
		self_update: false
	});
	assert.equal(
		minimal,
		['RoCE transport: disabled', 'Self-update: unsupported (pre-v0.7.11)'].join('\n')
	);
});
