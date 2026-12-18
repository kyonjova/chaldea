export const RECONNECT_MARKER = '--- stream reconnected ---';
export const GROUP_LOG_MAX_LINES = 500;
export const GROUP_LOG_REPLAY_MAX_BUFFER = GROUP_LOG_MAX_LINES;
export const GROUP_LOG_CLEAR_ANCHOR_LINES = 20;
export const GROUP_LOG_REPLAY_QUIET_MS = 500;
export const GROUP_LOG_REPLAY_MAX_QUIET_MS = 3000;

/** Last server lines of a cleared buffer, excluding client-only reconnect markers. */
export function replayAnchor(cleared: readonly string[]): string[] {
	return cleared.filter((line) => line !== RECONNECT_MARKER).slice(-GROUP_LOG_CLEAR_ANCHOR_LINES);
}

/**
 * Add one replayed line to the bounded reconnect buffer.
 *
 * Uplink's `flare orbit attach` and service followers replay retained output on every
 * connection. The producer has no cross-connection cursor, so this is a bounded best-effort
 * filter over the replay burst.
 */
export function consumeReplayLine(
	buffer: readonly string[],
	line: string,
	maxBuffer = GROUP_LOG_REPLAY_MAX_BUFFER
): string[] {
	const next = [...buffer, line];
	return next.length > maxBuffer ? next.slice(next.length - maxBuffer) : next;
}

/**
 * Milliseconds until the next replay-quiet check. The quiet timer starts on the first replayed
 * line, is re-armed on every later line, and has a hard cap from that first line so continuous
 * output cannot stay hidden.
 */
export function replayQuietDelay(firstLineAt: number, now: number): number {
	const capRemaining = Math.max(0, firstLineAt + GROUP_LOG_REPLAY_MAX_QUIET_MS - now);
	return Math.min(GROUP_LOG_REPLAY_QUIET_MS, capRemaining);
}

export interface ReplayFinish {
	visible: string[];
	matched: boolean;
}

/**
 * Finish replay filtering after the quiet period. When the cleared tail matches, drop everything
 * through its last occurrence and report `matched` so the caller can keep the anchor for a later
 * reconnect. When it no longer appears, the replayed lines are newer than the Clear; show them
 * and report `matched: false` so the stale anchor is discarded.
 */
export function finishReplay(anchor: readonly string[], buffer: readonly string[]): ReplayFinish {
	if (anchor.length === 0) return { visible: [...buffer], matched: true };
	let matchIndex = -1;
	for (let index = 0; index + anchor.length <= buffer.length; index += 1) {
		if (anchor.every((expected, offset) => buffer[index + offset] === expected)) {
			matchIndex = index;
		}
	}
	if (matchIndex >= 0) {
		return { visible: buffer.slice(matchIndex + anchor.length), matched: true };
	}
	return { visible: [...buffer], matched: false };
}
