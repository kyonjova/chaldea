export const LOGS_WORD_WRAP_STORAGE_KEY = 'chaldea-logs-word-wrap';

/** Parse persisted log word-wrap preference; defaults to `true` (on) when absent or unrecognized. */
export function parseStoredWordWrap(raw: string | null | undefined): boolean {
	if (raw == null) return true;
	const normalized = raw.trim().toLowerCase();
	if (normalized === '0' || normalized === 'false') return false;
	return true;
}

/** Serialize log word-wrap preference for `localStorage`. */
export function serializeWordWrap(enabled: boolean): string {
	return enabled ? '1' : '0';
}
