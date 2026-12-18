/** Quick timeout choices shown in the Models gateway bar (minutes; `0` disables). */
export const IDLE_UNLOAD_PRESETS: readonly number[] = [0, 5, 15, 30, 60, 120, 240];

export function idleUnloadLabel(minutes: number | null | undefined): string {
	if (minutes == null || !Number.isFinite(minutes)) return '—';
	return minutes === 0 ? 'Off' : `${minutes}m`;
}

/** Preset options plus the current value when it is a custom configured/overridden timeout. */
export function idleUnloadOptions(current: number): number[] {
	const options = [...IDLE_UNLOAD_PRESETS];
	if (Number.isFinite(current) && !options.includes(current)) {
		options.push(current);
		options.sort((a, b) => a - b);
	}
	return options;
}
