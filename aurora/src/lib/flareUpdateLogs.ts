/**
 * Milliseconds until finished Flare-update logs auto-collapse, or null while the job is still
 * running/missing a server `finished_at`. Client clock skew is clamped to the five-minute window
 * and expired windows collapse immediately instead of re-arming on every snapshot.
 */
export function finishedLogsAutoHideRemaining(
	finishedAt: number | null | undefined,
	now = Date.now(),
	windowMs = 5 * 60_000
): number | null {
	if (!finishedAt) return null;
	const remaining = finishedAt + windowMs - now;
	if (remaining <= 0) return 0;
	return Math.min(windowMs, remaining);
}
