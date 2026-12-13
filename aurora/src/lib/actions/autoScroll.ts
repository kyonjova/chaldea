import type { Action } from 'svelte/action';

export interface AutoScrollParams {
	/** Reactive token (e.g. line count) that triggers scrolling to bottom when updated. */
	watch: number;
	/** Set to `false` to pause following while preserving user scroll position. */
	enabled?: boolean;
}

/** Pins a scrollable log container to its bottom whenever `watch` changes while `enabled` is true. */
export const autoScroll: Action<HTMLElement, AutoScrollParams> = (node, initial) => {
	const sync = (params: AutoScrollParams) => {
		if (params.enabled !== false && params.watch > 0) {
			node.scrollTop = node.scrollHeight;
		}
	};
	sync(initial);
	return {
		update(next) {
			sync(next);
		}
	};
};
