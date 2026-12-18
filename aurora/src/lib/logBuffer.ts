/**
 * Remove lines that were visible before the operator cleared the operation log from a later
 * server snapshot. Handles server-side log rotation by matching the longest suffix of the cleared
 * lines against the start of the incoming log.
 */
export function stripClearedLogPrefix(
	log: readonly string[],
	cleared: readonly string[]
): string[] {
	if (cleared.length === 0 || log.length === 0) return [...log];
	const max = Math.min(cleared.length, log.length);
	for (let k = max; k > 0; k--) {
		let matches = true;
		const start = cleared.length - k;
		for (let i = 0; i < k; i++) {
			if (cleared[start + i] !== log[i]) {
				matches = false;
				break;
			}
		}
		if (matches) return log.slice(k);
	}
	return [...log];
}
