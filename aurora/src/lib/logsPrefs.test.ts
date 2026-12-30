import assert from 'node:assert/strict';
import test from 'node:test';
import { LOGS_WORD_WRAP_STORAGE_KEY, parseStoredWordWrap, serializeWordWrap } from './logsPrefs.ts';

test('parseStoredWordWrap defaults to true and parses persisted booleans', () => {
	assert.equal(LOGS_WORD_WRAP_STORAGE_KEY, 'chaldea-logs-word-wrap');
	assert.equal(parseStoredWordWrap(null), true);
	assert.equal(parseStoredWordWrap(undefined), true);
	assert.equal(parseStoredWordWrap(''), true);
	assert.equal(parseStoredWordWrap('1'), true);
	assert.equal(parseStoredWordWrap('true'), true);
	assert.equal(parseStoredWordWrap('unexpected'), true);

	assert.equal(parseStoredWordWrap('0'), false);
	assert.equal(parseStoredWordWrap('false'), false);
	assert.equal(parseStoredWordWrap(' FALSE '), false);
});

test('serializeWordWrap round-trips with parseStoredWordWrap', () => {
	assert.equal(serializeWordWrap(true), '1');
	assert.equal(serializeWordWrap(false), '0');
	assert.equal(parseStoredWordWrap(serializeWordWrap(true)), true);
	assert.equal(parseStoredWordWrap(serializeWordWrap(false)), false);
});
