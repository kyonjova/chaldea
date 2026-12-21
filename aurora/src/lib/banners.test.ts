import assert from 'node:assert/strict';
import test from 'node:test';
import { defaultAutoHideMs, errorSignature, isSignatureDismissed } from './banners.ts';

test('defaultAutoHideMs returns 6s for ok/info and 15s for error/warn', () => {
	assert.equal(defaultAutoHideMs('ok'), 6000);
	assert.equal(defaultAutoHideMs('info'), 6000);
	assert.equal(defaultAutoHideMs('error'), 15000);
	assert.equal(defaultAutoHideMs('warn'), 15000);
});

test('errorSignature produces deterministic, collision-free keys and empty string for absent values', () => {
	assert.equal(errorSignature(), '');
	assert.equal(errorSignature(null, undefined, ''), '');

	const sigA = errorSignature(42, 'build failed');
	const sigB = errorSignature(42, 'build failed');
	const sigC = errorSignature(43, 'build failed');
	const sigD = errorSignature(42, 'network error');

	assert.equal(sigA, sigB);
	assert.notEqual(sigA, '');
	assert.notEqual(sigA, sigC);
	assert.notEqual(sigA, sigD);

	// Delimiter collision safety: ('a:b', 'c') must differ from ('a', 'b:c')
	assert.notEqual(errorSignature('a:b', 'c'), errorSignature('a', 'b:c'));
	// Numeric 0 is a meaningful value, not empty
	assert.notEqual(errorSignature(0), '');
});

test('isSignatureDismissed matches exact non-empty signatures and reveals new errors', () => {
	const sig1 = errorSignature('bifrost-refresh', 1700000000, 'connection refused');
	const sig2 = errorSignature('bifrost-refresh', 1700000060, 'connection refused');
	const sig3 = errorSignature('bifrost-refresh', 1700000000, 'HTTP 502');

	assert.equal(isSignatureDismissed(null, sig1), false);
	assert.equal(isSignatureDismissed(sig1, null), false);
	assert.equal(isSignatureDismissed('', ''), false);
	assert.equal(isSignatureDismissed(sig1, ''), false);
	assert.equal(isSignatureDismissed(sig1, sig1), true);
	assert.equal(isSignatureDismissed(sig1, sig2), false);
	assert.equal(isSignatureDismissed(sig1, sig3), false);
});
