import assert from 'node:assert/strict';
import test from 'node:test';
import {
	consumeReplayLine,
	finishReplay,
	GROUP_LOG_REPLAY_MAX_BUFFER,
	GROUP_LOG_REPLAY_MAX_QUIET_MS,
	GROUP_LOG_REPLAY_QUIET_MS,
	RECONNECT_MARKER,
	replayAnchor,
	replayQuietDelay
} from './groupLogReplay.ts';

function replay(cleared: string[], lines: string[], maxBuffer = GROUP_LOG_REPLAY_MAX_BUFFER) {
	const anchor = replayAnchor(cleared);
	let buffer: string[] = [];
	for (const line of lines) {
		buffer = consumeReplayLine(buffer, line, maxBuffer);
	}
	return finishReplay(anchor, buffer);
}

test('replayAnchor keeps the last server lines and drops reconnect markers', () => {
	assert.equal(RECONNECT_MARKER, '--- stream reconnected ---');
	assert.deepEqual(replayAnchor([RECONNECT_MARKER, 'a', RECONNECT_MARKER, 'b']), ['a', 'b']);
	const long = Array.from({ length: 30 }, (_, index) => `line-${index}`);
	assert.deepEqual(replayAnchor(long), long.slice(-20));
});

test('reconnect replay hides cleared lines and shows later output, including repeated content', () => {
	const cleared = ['old-a', 'old-b', 'old-c'];
	assert.deepEqual(replay(cleared, ['old-a', 'old-b', 'old-c', 'new-1', 'new-2']), {
		visible: ['new-1', 'new-2'],
		matched: true
	});

	// The tail anchor matches at its last occurrence, so a repeated old pattern is not
	// mistaken for the end of replay.
	const repeated = ['same', 'same', 'b'];
	assert.deepEqual(replay(repeated, ['same', 'same', 'b', 'same', 'same', 'b', 'after']), {
		visible: ['after'],
		matched: true
	});
});

test('reconnect replay drops the 200-line replay window before the cleared anchor', () => {
	const clearedLog = Array.from({ length: 300 }, (_, index) => `cleared-${index}`);
	const cleared = [...clearedLog, RECONNECT_MARKER];
	const retained = clearedLog.slice(-200);
	assert.deepEqual(replay(cleared, [...retained, 'live-after']), {
		visible: ['live-after'],
		matched: true
	});
});

test('reconnect replay keeps only a bounded rolling buffer while waiting for the quiet period', () => {
	let buffer: string[] = [];
	const total = GROUP_LOG_REPLAY_MAX_BUFFER + 100;
	for (let index = 0; index < total; index += 1) {
		buffer = consumeReplayLine(buffer, `old-${index}`);
		assert.ok(buffer.length <= GROUP_LOG_REPLAY_MAX_BUFFER);
	}
	assert.deepEqual(
		buffer,
		Array.from(
			{ length: GROUP_LOG_REPLAY_MAX_BUFFER },
			(_, index) => `old-${total - GROUP_LOG_REPLAY_MAX_BUFFER + index}`
		)
	);
});

test('reconnect replay shows the replay when the cleared tail is no longer present', () => {
	assert.deepEqual(replay(['cleared-a', 'cleared-b'], ['retained-a', 'retained-b']), {
		visible: ['retained-a', 'retained-b'],
		matched: false
	});
});

test('reconnect replay keeps a matched anchor for a second reconnect', () => {
	const anchor = replayAnchor(['a', 'b', 'c']);
	assert.deepEqual(finishReplay(anchor, ['x', 'a', 'b', 'c', 'fresh']), {
		visible: ['fresh'],
		matched: true
	});
	assert.deepEqual(finishReplay(anchor, ['a', 'b', 'c', 'more']), {
		visible: ['more'],
		matched: true
	});
});

test('reconnect replay quiet period arms on first line, re-arms, and has a hard cap', () => {
	// A delayed first replayed line still gets the full quiet window measured from that line.
	assert.equal(replayQuietDelay(700, 700), GROUP_LOG_REPLAY_QUIET_MS);
	assert.equal(replayQuietDelay(1000, 1000), GROUP_LOG_REPLAY_QUIET_MS);
	assert.equal(replayQuietDelay(1000, 1400), GROUP_LOG_REPLAY_QUIET_MS);
	assert.equal(replayQuietDelay(1000, 1000 + GROUP_LOG_REPLAY_MAX_QUIET_MS - 100), 100);
	assert.equal(replayQuietDelay(1000, 5000), 0);
});
