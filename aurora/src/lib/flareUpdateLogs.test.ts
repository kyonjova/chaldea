import assert from 'node:assert/strict';
import test from 'node:test';
import { finishedLogsAutoHideRemaining } from './flareUpdateLogs.ts';

test('finishedLogsAutoHideRemaining uses server finished_at and collapses expired logs', () => {
	assert.equal(finishedLogsAutoHideRemaining(null), null);
	assert.equal(finishedLogsAutoHideRemaining(0), null);
	assert.equal(finishedLogsAutoHideRemaining(1000, 1000), 300_000);
	assert.equal(finishedLogsAutoHideRemaining(1000, 300_999), 1);
	assert.equal(finishedLogsAutoHideRemaining(1000, 301_000), 0);
});

test('finishedLogsAutoHideRemaining clamps clock skew to the five-minute window', () => {
	// Browser clock far behind the controller clock must not extend the visible window.
	assert.equal(finishedLogsAutoHideRemaining(10_000_000, 0), 300_000);
	// Browser clock ahead of the controller clock collapses immediately.
	assert.equal(finishedLogsAutoHideRemaining(1000, 10_000_000), 0);
});
