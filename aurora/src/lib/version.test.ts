import assert from 'node:assert/strict';
import test from 'node:test';
import { formatVersion, normalizeVersion, versionMismatch, versionTooltip } from './version.ts';

test('formatVersion normalizes leading v prefixes and blank input', () => {
	assert.equal(formatVersion('1.1.1'), 'v1.1.1');
	assert.equal(formatVersion('v1.1.1'), 'v1.1.1');
	assert.equal(formatVersion(' V1.1.1 '), 'v1.1.1');
	assert.equal(formatVersion(''), '');
	assert.equal(formatVersion(null), '');
});

test('versionMismatch only flags two known differing versions', () => {
	assert.equal(versionMismatch('1.1.1', '1.1.1'), false);
	assert.equal(versionMismatch('v1.1.1', '1.1.1'), false);
	assert.equal(versionMismatch('1.1.1', '0.1.0-mock'), true);
	assert.equal(versionMismatch('1.1.1', null), false);
	assert.equal(versionMismatch('', '1.1.1'), false);
	assert.equal(normalizeVersion(' v2.0.0-rc1 '), '2.0.0-rc1');
});

test('versionTooltip names both sides even when one is missing', () => {
	assert.equal(versionTooltip('1.1.1', '1.1.1'), 'Aurora v1.1.1 · Uplink v1.1.1');
	assert.equal(
		versionTooltip('1.1.1', '0.1.0-mock'),
		'Aurora v1.1.1 · Uplink v0.1.0-mock'
	);
	assert.equal(versionTooltip('1.1.1', null), 'Aurora v1.1.1 · Uplink unavailable');
});
