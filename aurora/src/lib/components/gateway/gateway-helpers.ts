import type { GatewayRequestLog, GatewayUsageSummary, GatewayUsageTotals } from '$lib/types';

export const HOUR_MS = 3_600_000;
export const DAY_MS = 24 * HOUR_MS;

export type UsageWindowKey = '24h' | '7d' | '30d';

export interface GatewayRequestFilters {
	keyId: string;
	model: string;
	protocol: string;
	status: string;
	errorsOnly: boolean;
}

export function parseStatusFilter(raw: string): { value: number | null; error: string | null } {
	const trimmed = raw.trim();
	if (!trimmed) return { value: null, error: null };
	if (!/^\d{3}$/.test(trimmed)) {
		return { value: null, error: 'HTTP status must be a 3-digit code (100–599)' };
	}
	const code = Number.parseInt(trimmed, 10);
	if (code < 100 || code > 599) {
		return { value: null, error: 'HTTP status must be between 100 and 599' };
	}
	return { value: code, error: null };
}

export function buildRequestsQueryParams(
	filters: GatewayRequestFilters,
	cursor: string | null = null
): string {
	const params = new URLSearchParams();
	params.set('limit', '50');
	if (filters.keyId) params.set('key_id', filters.keyId);
	if (filters.model) params.set('model', filters.model);
	if (filters.protocol) params.set('protocol', filters.protocol);
	const parsedStatus = parseStatusFilter(filters.status);
	if (parsedStatus.value !== null) params.set('status', String(parsedStatus.value));
	if (filters.errorsOnly) params.set('errors_only', 'true');
	if (cursor) params.set('cursor', cursor);
	return params.toString();
}

export function serializeRequestFilters(filters: GatewayRequestFilters): string {
	return buildRequestsQueryParams(filters, null);
}

export interface DenseHourlySeries {
	timestamps: number[];
	requests: number[];
	errors: number[];
	totalTokens: number[];
	cachedTokens: number[];
}

export const USAGE_WINDOW_OPTIONS: Array<{ key: UsageWindowKey; label: string; ms: number }> = [
	{ key: '24h', label: '24h', ms: DAY_MS },
	{ key: '7d', label: '7d', ms: 7 * DAY_MS },
	{ key: '30d', label: '30d', ms: 30 * DAY_MS }
];

export function windowMsFor(key: UsageWindowKey): number {
	return USAGE_WINDOW_OPTIONS.find((w) => w.key === key)?.ms ?? DAY_MS;
}

export function isRequestError(row: Pick<GatewayRequestLog, 'status' | 'error_code'>): boolean {
	return row.status >= 400 || row.error_code !== null;
}

export function formatKvPrefixReusePct(totals: GatewayUsageTotals | null | undefined): string {
	if (!totals || totals.prompt_tokens <= 0) return '—';
	return `${((totals.cached_tokens / totals.prompt_tokens) * 100).toFixed(1)}%`;
}

export function formatErrorRatePct(totals: GatewayUsageTotals | null | undefined): string {
	if (!totals) return '—';
	if (totals.requests <= 0) return '0%';
	return `${((totals.errors / totals.requests) * 100).toFixed(1)}%`;
}

export function formatAvgTtftMs(totals: GatewayUsageTotals | null | undefined): string {
	if (!totals || totals.ttft_count <= 0) return '—';
	return `${Math.round(totals.ttft_sum_ms / totals.ttft_count)} ms`;
}

export function formatAvgLatencyMs(totals: GatewayUsageTotals | null | undefined): string {
	if (!totals || totals.requests <= 0) return '—';
	return `${Math.round(totals.duration_sum_ms / totals.requests)} ms`;
}

export function formatCount(n: number | null | undefined): string {
	if (n == null || !Number.isFinite(n)) return '—';
	return Math.round(n).toLocaleString();
}

export function formatDurationMs(ms: number | null | undefined): string {
	if (ms == null || !Number.isFinite(ms)) return '—';
	if (ms >= 10_000) return `${(ms / 1000).toFixed(1)}s`;
	if (ms >= 1_000) return `${(ms / 1000).toFixed(2)}s`;
	return `${Math.round(ms)} ms`;
}

/**
 * Zero-fill every hourly bucket across the hour-aligned window (`effective_from_ms`..`effective_to_ms`
 * half-open when present, otherwise `floor(from_ms / 1h) * 1h`..`floor(to_ms / 1h) * 1h`)
 * so sparse or single-hour traffic renders crisp hourly steps instead of diagonal interpolation
 * across idle hours. Returns empty arrays when `totals.requests === 0` so UPlotChart displays
 * its empty state cleanly.
 */
export function buildDenseHourlySeries(usage: GatewayUsageSummary | null): DenseHourlySeries {
	if (!usage || usage.totals.requests <= 0) {
		return {
			timestamps: [],
			requests: [],
			errors: [],
			totalTokens: [],
			cachedTokens: []
		};
	}

	const bucketByTs = new Map(usage.buckets.map((b) => [b.hour_bucket_ms, b]));
	const hasEffectiveWindow =
		typeof usage.effective_from_ms === 'number' &&
		typeof usage.effective_to_ms === 'number' &&
		Number.isFinite(usage.effective_from_ms) &&
		Number.isFinite(usage.effective_to_ms) &&
		usage.effective_to_ms > usage.effective_from_ms;

	let startBucket: number;
	let endBucket: number;
	if (hasEffectiveWindow) {
		startBucket = Math.floor(usage.effective_from_ms! / HOUR_MS) * HOUR_MS;
		endBucket = Math.max(startBucket, Math.floor((usage.effective_to_ms! - 1) / HOUR_MS) * HOUR_MS);
	} else {
		startBucket = Math.floor(usage.from_ms / HOUR_MS) * HOUR_MS;
		endBucket = Math.floor(usage.to_ms / HOUR_MS) * HOUR_MS;
	}

	for (const b of usage.buckets) {
		if (b.hour_bucket_ms < startBucket) startBucket = b.hour_bucket_ms;
		if (b.hour_bucket_ms > endBucket) endBucket = b.hour_bucket_ms;
	}

	// Guarantee at least 2 timestamps so uPlot always draws a valid X axis.
	if (endBucket <= startBucket) {
		startBucket = endBucket - HOUR_MS;
	}

	// Guard against pathological query ranges (> 1 year of hourly points).
	const maxPoints = 8760;
	const spanHours = Math.min(maxPoints, Math.floor((endBucket - startBucket) / HOUR_MS) + 1);
	const clampedStart = endBucket - (spanHours - 1) * HOUR_MS;

	const timestamps: number[] = [];
	const requests: number[] = [];
	const errors: number[] = [];
	const totalTokens: number[] = [];
	const cachedTokens: number[] = [];

	for (let ts = clampedStart; ts <= endBucket; ts += HOUR_MS) {
		const b = bucketByTs.get(ts);
		timestamps.push(ts);
		requests.push(b ? b.requests : 0);
		errors.push(b ? b.errors : 0);
		totalTokens.push(b ? b.total_tokens : 0);
		cachedTokens.push(b ? b.cached_tokens : 0);
	}

	return { timestamps, requests, errors, totalTokens, cachedTokens };
}
