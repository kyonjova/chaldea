import assert from 'node:assert/strict';
import test from 'node:test';
import { IDLE_UNLOAD_PRESETS, idleUnloadLabel, idleUnloadOptions } from './idleUnload.ts';

test('idleUnloadLabel formats off, minutes, and missing values', () => {
	assert.equal(idleUnloadLabel(0), 'Off');
	assert.equal(idleUnloadLabel(30), '30m');
	assert.equal(idleUnloadLabel(null), '—');
	assert.equal(idleUnloadLabel(undefined), '—');
});

test('idleUnloadOptions keeps presets and adds a custom current value in order', () => {
	assert.deepEqual(idleUnloadOptions(30), [...IDLE_UNLOAD_PRESETS]);
	assert.deepEqual(idleUnloadOptions(45), [0, 5, 15, 30, 45, 60, 120, 240]);
	assert.deepEqual(idleUnloadOptions(10080), [0, 5, 15, 30, 60, 120, 240, 10080]);
});
