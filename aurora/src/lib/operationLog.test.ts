import assert from 'node:assert/strict';
import test from 'node:test';
import { visibleOperationLog } from './operationLog.ts';

test('visibleOperationLog hides lines at or before the cleared sequence', () => {
	const operation = { id: 3, log: ['a', 'b', 'c'], log_seq: 3 };
	assert.deepEqual(visibleOperationLog(operation, null), ['a', 'b', 'c']);
	assert.deepEqual(visibleOperationLog(operation, { id: 3, seq: 3 }), []);
	assert.deepEqual(visibleOperationLog(operation, { id: 3, seq: 2 }), ['c']);
	// A different operation id resets the clear mark.
	assert.deepEqual(visibleOperationLog(operation, { id: 2, seq: 3 }), ['a', 'b', 'c']);
});

test('visibleOperationLog keeps new lines across ring truncation and repeated content', () => {
	const operation = { id: 4, log: ['a', 'a', 'b', 'c'], log_seq: 6 };
	assert.deepEqual(visibleOperationLog(operation, { id: 4, seq: 4 }), ['b', 'c']);
	// More than 400 new lines have arrived: the whole bounded log is visible.
	const capped = { id: 4, log: Array.from({ length: 400 }, () => 'a'), log_seq: 1000 };
	assert.equal(visibleOperationLog(capped, { id: 4, seq: 100 }).length, 400);
});
