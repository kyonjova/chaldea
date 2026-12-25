import assert from 'node:assert/strict';
import test from 'node:test';
import {
	MIN_NODE_MAJOR,
	assertGatewayRuntime,
	inspectGatewayRuntime,
	parseNodeMajor
} from './runtime.ts';

test('parseNodeMajor extracts major versions and rejects malformed strings', () => {
	assert.equal(parseNodeMajor('24.0.0'), 24);
	assert.equal(parseNodeMajor('v24.11.2'), 24);
	assert.equal(parseNodeMajor('26.15.1'), 26);
	assert.throws(() => parseNodeMajor(''), /invalid Node\.js version/i);
	assert.throws(() => parseNodeMajor('not-a-version'), /invalid Node\.js version/i);
});

test('inspectGatewayRuntime verifies Node 24+ and built-in node:sqlite DatabaseSync and backup', () => {
	const info = inspectGatewayRuntime();
	assert.ok(info.nodeMajor >= MIN_NODE_MAJOR, `expected Node >= 24, got ${info.nodeVersion}`);
	assert.equal(info.sqlite, true);
	assert.equal(info.sqliteBackup, true);
});

test('assertGatewayRuntime passes on Node 24+ and rejects older Node versions', () => {
	const info = assertGatewayRuntime();
	assert.ok(info.nodeMajor >= 24);
	assert.throws(() => assertGatewayRuntime('22.14.0'), /Node\.js 24\+/);
});
