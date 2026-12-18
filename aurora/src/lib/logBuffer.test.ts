import assert from 'node:assert/strict';
import test from 'node:test';
import { stripClearedLogPrefix } from './logBuffer.ts';

test('stripClearedLogPrefix hides cleared history and keeps later lines', () => {
	assert.deepEqual(stripClearedLogPrefix(['a', 'b', 'c'], []), ['a', 'b', 'c']);
	assert.deepEqual(stripClearedLogPrefix(['a', 'b', 'c'], ['a', 'b', 'c']), []);
	assert.deepEqual(stripClearedLogPrefix(['a', 'b', 'c', 'd'], ['a', 'b', 'c']), ['d']);
	assert.deepEqual(stripClearedLogPrefix(['d'], ['a', 'b', 'c']), ['d']);
	assert.deepEqual(stripClearedLogPrefix([], ['a']), []);
});

test('stripClearedLogPrefix handles rotated and repeated log lines', () => {
	// One cleared line rotated out of the server's 400-line window.
	assert.deepEqual(stripClearedLogPrefix(['b', 'c', 'd'], ['a', 'b', 'c']), ['d']);
	// A new line identical to cleared history must remain visible.
	assert.deepEqual(stripClearedLogPrefix(['a', 'a'], ['a']), ['a']);
	// A later snapshot with no overlap is shown in full.
	assert.deepEqual(stripClearedLogPrefix(['x', 'y'], ['a', 'b']), ['x', 'y']);
});
