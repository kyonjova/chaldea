export type BannerTone = 'error' | 'warn' | 'ok' | 'info';

/** Default auto-hide duration in milliseconds for transient banners (6s ok/info, 15s error/warn). */
export function defaultAutoHideMs(tone: BannerTone): number {
	return tone === 'ok' || tone === 'info' ? 6000 : 15000;
}

/** Build a deterministic, collision-free signature for backend-state error dismissal. */
export function errorSignature(...parts: Array<string | number | null | undefined>): string {
	const normalized = parts.map((part) => (part === undefined ? null : part));
	if (normalized.every((part) => part === null || part === '')) return '';
	return JSON.stringify(normalized);
}

/** Whether the current error signature matches the last locally dismissed signature. */
export function isSignatureDismissed(
	dismissedSig: string | null,
	currentSig: string | null
): boolean {
	return Boolean(dismissedSig && currentSig && dismissedSig === currentSig);
}
