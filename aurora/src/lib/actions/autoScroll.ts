import type { Action } from 'svelte/action';

export interface AutoScrollParams {
	/** Reactive token (e.g. line count or composite layout key) that triggers scrolling to bottom. */
	watch: number | string;
	/** Set to `false` to pause following while preserving user scroll position. */
	enabled?: boolean;
	/** Optional explicit content flag when `watch` is a string key. */
	hasContent?: boolean;
}

/** Pins a scrollable log container to its bottom whenever `watch` changes while `enabled` is true. */
export const autoScroll: Action<HTMLElement, AutoScrollParams> = (node, initial) => {
	const sync = (params: AutoScrollParams) => {
		const hasContent =
			params.hasContent ??
			(typeof params.watch === 'number' ? params.watch > 0 : params.watch.length > 0);
		if (params.enabled !== false && hasContent) {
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
