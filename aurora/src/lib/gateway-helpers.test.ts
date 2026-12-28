import assert from 'node:assert/strict';
import test from 'node:test';
import {
	buildDenseHourlySeries,
	buildRequestsQueryParams,
	DAY_MS,
	formatAvgLatencyMs,
	formatAvgTtftMs,
	formatCount,
	formatDurationMs,
	formatErrorRatePct,
	formatKvPrefixReusePct,
	HOUR_MS,
	isRequestError,
	parseStatusFilter,
	serializeRequestFilters,
	windowMsFor
} from './components/gateway/gateway-helpers.ts';
import type { GatewayUsageSummary, GatewayUsageTotals } from './types.ts';

function makeTotals(overrides: Partial<GatewayUsageTotals> = {}): GatewayUsageTotals {
	return {
		requests: 100,
		errors: 5,
		prompt_tokens: 10_000,
		completion_tokens: 2_500,
		cached_tokens: 4_000,
		reasoning_tokens: 500,
		total_tokens: 12_500,
		bytes_in: 1024,
		bytes_out: 4096,
		ttft_sum_ms: 12_340,
		ttft_count: 80,
		duration_sum_ms: 45_670,
		...overrides
	};
}

test('windowMsFor maps 24h, 7d, and 30d accurately', () => {
	assert.equal(windowMsFor('24h'), DAY_MS);
	assert.equal(windowMsFor('7d'), 7 * DAY_MS);
	assert.equal(windowMsFor('30d'), 30 * DAY_MS);
});

test('isRequestError treats HTTP >= 400 and HTTP 200 with non-null error_code as errors', () => {
	assert.equal(isRequestError({ status: 200, error_code: null }), false);
	assert.equal(isRequestError({ status: 206, error_code: null }), false);
	assert.equal(isRequestError({ status: 200, error_code: 'grpc_unavailable' }), true);
	assert.equal(isRequestError({ status: 400, error_code: null }), true);
	assert.equal(isRequestError({ status: 503, error_code: 'hotswap_busy' }), true);
});

test('usage formatting helpers render dashes for null/undefined totals without fabricating zeros', () => {
	assert.equal(formatErrorRatePct(null), '—');
	assert.equal(formatErrorRatePct(undefined), '—');
	assert.equal(formatKvPrefixReusePct(null), '—');
	assert.equal(formatKvPrefixReusePct(undefined), '—');
	assert.equal(formatAvgTtftMs(null), '—');
	assert.equal(formatAvgTtftMs(undefined), '—');
	assert.equal(formatAvgLatencyMs(null), '—');
	assert.equal(formatAvgLatencyMs(undefined), '—');
	assert.equal(formatCount(null), '—');
	assert.equal(formatCount(undefined), '—');
	assert.equal(formatCount(Number.NaN), '—');
	assert.equal(formatDurationMs(null), '—');
	assert.equal(formatDurationMs(undefined), '—');
	assert.equal(formatDurationMs(Number.POSITIVE_INFINITY), '—');
});

test('usage formatting helpers compute percentages, TTFT, latency, and duration accurately', () => {
	const totals = makeTotals();
	assert.equal(formatKvPrefixReusePct(totals), '40.0%');
	assert.equal(formatErrorRatePct(totals), '5.0%');
	assert.equal(formatAvgTtftMs(totals), '154 ms');
	assert.equal(formatAvgLatencyMs(totals), '457 ms');

	const zeroTotals = makeTotals({
		requests: 0,
		errors: 0,
		prompt_tokens: 0,
		cached_tokens: 0,
		ttft_count: 0,
		ttft_sum_ms: 0,
		duration_sum_ms: 0
	});
	assert.equal(formatKvPrefixReusePct(zeroTotals), '—');
	assert.equal(formatErrorRatePct(zeroTotals), '0%');
	assert.equal(formatAvgTtftMs(zeroTotals), '—');
	assert.equal(formatAvgLatencyMs(zeroTotals), '—');

	assert.equal(formatDurationMs(42.4), '42 ms');
	assert.equal(formatDurationMs(1_250), '1.25s');
	assert.equal(formatDurationMs(12_340), '12.3s');
});

test('buildDenseHourlySeries returns empty arrays when usage is null or has zero requests', () => {
	assert.deepEqual(buildDenseHourlySeries(null), {
		timestamps: [],
		requests: [],
		errors: [],
		totalTokens: [],
		cachedTokens: []
	});

	const emptyUsage: GatewayUsageSummary = {
		from_ms: 10 * HOUR_MS,
		to_ms: 14 * HOUR_MS,
		totals: makeTotals({ requests: 0 }),
		buckets: [],
		top_models: [],
		top_keys: []
	};
	assert.deepEqual(buildDenseHourlySeries(emptyUsage).timestamps, []);
});

test('buildDenseHourlySeries zero-fills idle hours and guarantees at least two points for single-hour ranges', () => {
	const start = 100 * HOUR_MS;
	const usage: GatewayUsageSummary = {
		from_ms: start + 15 * 60_000,
		to_ms: start + 3 * HOUR_MS + 10 * 60_000,
		totals: makeTotals({ requests: 12 }),
		buckets: [
			{
				hour_bucket_ms: start,
				requests: 5,
				errors: 1,
				prompt_tokens: 100,
				completion_tokens: 50,
				cached_tokens: 40,
				reasoning_tokens: 0,
				total_tokens: 150,
				bytes_in: 10,
				bytes_out: 20,
				ttft_sum_ms: 500,
				ttft_count: 5,
				duration_sum_ms: 1000
			},
			{
				hour_bucket_ms: start + 3 * HOUR_MS,
				requests: 7,
				errors: 0,
				prompt_tokens: 200,
				completion_tokens: 100,
				cached_tokens: 80,
				reasoning_tokens: 0,
				total_tokens: 300,
				bytes_in: 20,
				bytes_out: 40,
				ttft_sum_ms: 700,
				ttft_count: 7,
				duration_sum_ms: 1400
			}
		],
		top_models: [],
		top_keys: []
	};

	const dense = buildDenseHourlySeries(usage);
	assert.deepEqual(dense.timestamps, [
		start,
		start + HOUR_MS,
		start + 2 * HOUR_MS,
		start + 3 * HOUR_MS
	]);
	assert.deepEqual(dense.requests, [5, 0, 0, 7]);
	assert.deepEqual(dense.errors, [1, 0, 0, 0]);
	assert.deepEqual(dense.totalTokens, [150, 0, 0, 300]);
	assert.deepEqual(dense.cachedTokens, [40, 0, 0, 80]);

	// Single-hour window prepends one preceding empty hour so uPlot has >= 2 X points.
	const singleHour: GatewayUsageSummary = {
		...usage,
		from_ms: start + 10_000,
		to_ms: start + 20_000,
		buckets: [usage.buckets[0]]
	};
	const singleDense = buildDenseHourlySeries(singleHour);
	assert.deepEqual(singleDense.timestamps, [start - HOUR_MS, start]);
	assert.deepEqual(singleDense.requests, [0, 5]);
});

test('buildDenseHourlySeries honors half-open effective_from_ms/effective_to_ms without phantom trailing buckets', () => {
	const h0 = 200 * HOUR_MS;
	const bucket0 = {
		hour_bucket_ms: h0,
		requests: 4,
		errors: 0,
		prompt_tokens: 100,
		completion_tokens: 50,
		cached_tokens: 20,
		reasoning_tokens: 0,
		total_tokens: 150,
		bytes_in: 10,
		bytes_out: 20,
		ttft_sum_ms: 400,
		ttft_count: 4,
		duration_sum_ms: 800
	};

	// Exact multi-hour [h0, h0 + 3h]: effective_to_ms is exclusive, so last plotted bucket is h0 + 2h.
	const multiHourExact: GatewayUsageSummary = {
		from_ms: h0,
		to_ms: h0 + 3 * HOUR_MS,
		effective_from_ms: h0,
		effective_to_ms: h0 + 3 * HOUR_MS,
		totals: makeTotals({ requests: 4 }),
		buckets: [bucket0],
		top_models: [],
		top_keys: []
	};
	const multiDense = buildDenseHourlySeries(multiHourExact);
	assert.deepEqual(multiDense.timestamps, [h0, h0 + HOUR_MS, h0 + 2 * HOUR_MS]);
	assert.deepEqual(multiDense.requests, [4, 0, 0]);

	// Exact single-hour [h1, h2]: plots bucket h1 (with uPlot 2-point leading pad) and never appends h2.
	const h1 = 210 * HOUR_MS;
	const h2 = h1 + HOUR_MS;
	const exactOneHour: GatewayUsageSummary = {
		from_ms: h1,
		to_ms: h2,
		effective_from_ms: h1,
		effective_to_ms: h2,
		totals: makeTotals({ requests: 4 }),
		buckets: [{ ...bucket0, hour_bucket_ms: h1 }],
		top_models: [],
		top_keys: []
	};
	const exactOneDense = buildDenseHourlySeries(exactOneHour);
	assert.deepEqual(exactOneDense.timestamps, [h1 - HOUR_MS, h1]);
	assert.deepEqual(exactOneDense.requests, [0, 4]);

	// Same-hour window [h1 + 10s, h1 + 20s] with effective [h1, h2]: identical single bucket h1.
	const sameHour: GatewayUsageSummary = {
		from_ms: h1 + 10_000,
		to_ms: h1 + 20_000,
		effective_from_ms: h1,
		effective_to_ms: h2,
		totals: makeTotals({ requests: 4 }),
		buckets: [{ ...bucket0, hour_bucket_ms: h1 }],
		top_models: [],
		top_keys: []
	};
	const sameHourDense = buildDenseHourlySeries(sameHour);
	assert.deepEqual(sameHourDense.timestamps, [h1 - HOUR_MS, h1]);
	assert.deepEqual(sameHourDense.requests, [0, 4]);
});

test('parseStatusFilter validates HTTP 100..=599 codes and buildRequestsQueryParams wires status cleanly', () => {
	assert.deepEqual(parseStatusFilter(''), { value: null, error: null });
	assert.deepEqual(parseStatusFilter('  200 '), { value: 200, error: null });
	assert.deepEqual(parseStatusFilter('100'), { value: 100, error: null });
	assert.deepEqual(parseStatusFilter('599'), { value: 599, error: null });
	assert.equal(parseStatusFilter('99').value, null);
	assert.ok(parseStatusFilter('99').error);
	assert.equal(parseStatusFilter('600').value, null);
	assert.ok(parseStatusFilter('600').error);
	assert.equal(parseStatusFilter('200ok').value, null);
	assert.ok(parseStatusFilter('200ok').error);

	const qs = buildRequestsQueryParams(
		{
			keyId: 'vk_123',
			model: 'qwen3',
			protocol: 'openai',
			status: '503',
			errorsOnly: true
		},
		'1700000000:42'
	);
	assert.equal(
		qs,
		'limit=50&key_id=vk_123&model=qwen3&protocol=openai&status=503&errors_only=true&cursor=1700000000%3A42'
	);

	// Invalid status is omitted from query serialization rather than sending garbage.
	const sanitized = serializeRequestFilters({
		keyId: '',
		model: '',
		protocol: '',
		status: '999',
		errorsOnly: false
	});
	assert.equal(sanitized, 'limit=50');
});
