import assert from 'node:assert/strict';
import test from 'node:test';
import type { RequestEvent } from '@sveltejs/kit';
import type {
	BenchmarkResponse,
	BenchmarkRun,
	BuiltOrbitRun,
	CoreCatalogResponse,
	CoreDescribeResponse,
	DoctorReport,
	FlareParityReport,
	FlareUpdateSnapshot,
	GatewayHookSettingRow,
	GatewayRequestsPage,
	GatewayStatus,
	GatewayStatusResponse,
	GatewayUsageSummary,
	GroupPlanResponse,
	GroupsResponse,
	HealthResponse,
	HistogramSummary,
	IgnitionStatusResponse,
	MaintenanceJob,
	MetricsHistoryResponse,
	OpenAiHotswapStatus,
	QuietHoursStatus,
	RecipeCatalogResponse,
	RequestMetricsDetail,
	ServicesResponse,
	SettingsView,
	StorageInventoryResponse,
	ToolStatus,
	UplinkUpsStatus,
	VirtualKeyRecord,
	VirtualKeySecretResponse
} from '../types.ts';
import settingsFixture from './mock-settings-fixture.json' with { type: 'json' };
import { handleMockApi, resetMockForTests, setMockCrashForTests } from './mock.ts';
import { handleMockGatewayApi } from './mock-gateway.ts';

test.beforeEach(() => resetMockForTests());

function fakeEvent(method: string, subpath: string, body?: unknown): RequestEvent {
	const url = new URL(`http://127.0.0.1:3000/api/${subpath}`);
	const req = new Request(url, {
		method,
		headers: body !== undefined ? { 'Content-Type': 'application/json' } : {},
		body: body !== undefined ? JSON.stringify(body) : undefined
	});
	return {
		request: req,
		url
	} as unknown as RequestEvent;
}

async function getJson<T>(subpath: string): Promise<T> {
	const route = subpath.split('?')[0];
	const res = await handleMockApi(fakeEvent('GET', subpath), route);
	assert.equal(res.status, 200, `GET /api/${subpath} returned ${res.status}`);
	return (await res.json()) as T;
}

async function postJson<T>(subpath: string, body?: unknown, expectedStatus = 200): Promise<T> {
	const route = subpath.split('?')[0];
	const res = await handleMockApi(fakeEvent('POST', subpath, body), route);
	assert.equal(res.status, expectedStatus, `POST /api/${subpath} returned ${res.status}`);
	return (await res.json()) as T;
}

function assertHistogram(value: HistogramSummary | null | undefined, label: string) {
	assert.ok(value && typeof value === 'object', `${label} histogram must be present`);
	assert.equal(typeof value.count, 'number', `${label}.count`);
	assert.equal(typeof value.sum, 'number', `${label}.sum`);
	assert.equal(typeof value.mean, 'number', `${label}.mean`);
	assert.equal(typeof value.p50, 'number', `${label}.p50`);
	assert.equal(typeof value.p95, 'number', `${label}.p95`);
	assert.equal(typeof value.p99, 'number', `${label}.p99`);
}

test('contract: GET /api/health and GET /api/ready match Uplink health document', async () => {
	for (const route of ['health', 'ready'] as const) {
		const doc = await getJson<HealthResponse & Record<string, unknown>>(route);
		assert.equal(doc.status, 'ok');
		assert.equal(doc.healthy, true);
		assert.ok(Array.isArray(doc.degraded_reasons));
		assert.equal(typeof doc.version, 'string');
		assert.ok(doc.version.length > 0);
		assert.equal(typeof doc.instance_id, 'string');
		assert.ok((doc.instance_id ?? '').length > 0);
		assert.equal(typeof doc.tls, 'boolean');

		assert.deepEqual(Object.keys(doc.flare).sort(), [
			'orbit_backend',
			'orbit_wire_available',
			'version'
		]);
		assert.equal(typeof doc.flare.orbit_backend, 'string');
		assert.equal(typeof doc.flare.orbit_wire_available, 'boolean');
		assert.ok(doc.flare.version === null || typeof doc.flare.version === 'string');

		// Uplink strips `last_error` from `metrics_stream` in build_health_document.
		assert.deepEqual(Object.keys(doc.metrics_stream).sort(), [
			'alive',
			'last_sample_at',
			'restarts',
			'samples'
		]);
		assert.equal(typeof doc.metrics_stream.alive, 'boolean');
		assert.equal(typeof doc.metrics_stream.samples, 'number');
		assert.equal(typeof doc.metrics_stream.restarts, 'number');
		assert.ok(
			doc.metrics_stream.last_sample_at === null ||
				typeof doc.metrics_stream.last_sample_at === 'number'
		);
	}
});

test('contract: GET /api/metrics matches Uplink history, request_metrics, series, ups, and services', async () => {
	const data = await getJson<MetricsHistoryResponse>('metrics?window=120');
	assert.equal(typeof data.cluster, 'string');
	assert.equal(typeof data.at, 'number');
	assert.equal(data.window_seconds, 120);

	// Nodes + per-node series
	const nodeNames = Object.keys(data.nodes);
	assert.deepEqual(nodeNames, ['spark-0', 'spark-1', 'spark-2', 'spark-3']);
	for (const name of nodeNames) {
		const node = data.nodes[name];
		assert.equal(typeof node.reachable, 'boolean');
		assert.equal(typeof node.memory_kind, 'string');
		assert.equal(typeof node.memory_total, 'number');
		assert.equal(typeof node.memory_free, 'number');
		assert.ok(Array.isArray(node.gpus) && node.gpus.length > 0);
		assert.ok(node.host && typeof node.host.cpu_pct === 'number');
		assert.ok(Array.isArray(node.host.rdma_links) && node.host.rdma_links.length > 0);
		assert.ok(node.series);
		const len = node.series.at.length;
		assert.ok(len > 0);
		assert.equal(node.series.memory_free.length, len);
		assert.equal(node.series.utilization.length, len);
		assert.equal(node.series.temperature.length, len);
	}

	// Groups + FlareDetail + RequestMetricsDetail + GroupSeries
	const ds41f = data.groups.ds41f;
	assert.ok(ds41f, 'default serving group ds41f must be present');
	assert.equal(typeof ds41f.launch, 'string');
	assert.equal(typeof ds41f.model, 'string');
	assert.equal(ds41f.running, true);
	assert.equal(ds41f.serving, true);
	assert.equal(typeof ds41f.sleeping, 'boolean');
	assert.ok(ds41f.sleep_level === null || typeof ds41f.sleep_level === 'number');
	assert.equal(typeof ds41f.uptime_seconds, 'number');
	assert.ok(Array.isArray(ds41f.ranks) && ds41f.ranks.length === 4);
	assert.ok(ds41f.latest && typeof ds41f.latest.generation_tps === 'number');

	assert.ok(ds41f.detail, 'serving group must expose FlareDetail');
	assert.equal(typeof ds41f.detail.url, 'string');
	assert.equal(typeof ds41f.detail.model.id, 'string');
	assert.equal(typeof ds41f.detail.cancelled, 'number');
	assert.equal(typeof ds41f.detail.tps_1m, 'number');
	assert.equal(typeof ds41f.detail.checkpoints, 'number');
	assert.equal(typeof ds41f.detail.host_cache_mem_bytes, 'number');
	assert.equal(typeof ds41f.detail.host_cache_disk_bytes, 'number');
	const { mtp_accept_rate, mean_toks_per_step, draft_rounds } = ds41f.detail;
	assert.equal(typeof mtp_accept_rate, 'number');
	assert.ok(
		typeof mtp_accept_rate === 'number' && mtp_accept_rate >= 0 && mtp_accept_rate <= 1,
		`detail.mtp_accept_rate must be in [0, 1], got ${mtp_accept_rate}`
	);
	assert.equal(typeof mean_toks_per_step, 'number');
	assert.ok(
		typeof mean_toks_per_step === 'number' && mean_toks_per_step >= 1,
		`detail.mean_toks_per_step must be >= 1, got ${mean_toks_per_step}`
	);
	assert.equal(typeof draft_rounds, 'number');
	assert.ok(
		typeof draft_rounds === 'number' && draft_rounds >= 0,
		`detail.draft_rounds must be non-negative, got ${draft_rounds}`
	);

	const rm: RequestMetricsDetail | null | undefined = ds41f.detail.request_metrics;
	assert.ok(rm, 'serving group detail.request_metrics must be populated');
	for (const key of [
		'queue_seconds',
		'prefill_seconds',
		'decode_seconds',
		'inference_seconds',
		'e2e_seconds',
		'ttft_seconds',
		'tpot_seconds',
		'itl_seconds',
		'prompt_tokens',
		'prefill_computed_tokens',
		'generated_tokens',
		'max_tokens',
		'preemptions',
		'choices',
		'max_choice_generated_tokens'
	] as const) {
		assertHistogram(rm[key], `request_metrics.${key}`);
	}
	assert.equal(typeof rm.output_limited_total, 'number');
	assert.equal(typeof rm.cache_lookup_tokens_total, 'number');
	assert.equal(typeof rm.cache_reused_tokens_total, 'number');
	assert.equal(typeof rm.prefix_cache_token_hit_rate, 'number');
	assert.equal(typeof rm.host_cache_lookup_tokens_total, 'number');
	assert.equal(typeof rm.host_cache_reused_tokens_total, 'number');
	assert.equal(typeof rm.host_cache_token_hit_rate, 'number');
	assert.ok(
		typeof rm.host_cache_token_hit_rate === 'number' &&
			rm.host_cache_token_hit_rate >= 0 &&
			rm.host_cache_token_hit_rate <= 1,
		`host_cache_token_hit_rate must be in [0, 1], got ${rm.host_cache_token_hit_rate}`
	);
	assert.ok(
		rm.host_cache_live_token_hit_rate === null ||
			(typeof rm.host_cache_live_token_hit_rate === 'number' &&
				rm.host_cache_live_token_hit_rate >= 0 &&
				rm.host_cache_live_token_hit_rate <= 1),
		`host_cache_live_token_hit_rate must be null or in [0, 1], got ${rm.host_cache_live_token_hit_rate}`
	);
	assert.equal(typeof rm.parked_requests, 'number');
	assert.equal(typeof rm.admission_rejections_total, 'number');
	assert.ok(rm.admission_rejections && typeof rm.admission_rejections === 'object');

	assert.ok(ds41f.series);
	const gLen = ds41f.series.at.length;
	assert.ok(gLen > 0);
	for (const col of [
		'prefill_tps',
		'generation_tps',
		'verify_per_second',
		'reused_tps',
		'acceptance',
		'mean_toks_per_step',
		'accept_rate',
		'depth',
		'active',
		'pending',
		'kv_free_tokens',
		'kv_cached_tokens',
		'first_response_median_seconds'
	] as const) {
		assert.equal(ds41f.series[col]?.length, gLen, `group series.${col} length mismatch`);
	}
	if (ds41f.latest?.accept_rate != null) {
		assert.ok(
			ds41f.latest.accept_rate >= 0 && ds41f.latest.accept_rate <= 1,
			`accept_rate must be in [0, 1], got ${ds41f.latest.accept_rate}`
		);
	}
	if (ds41f.latest?.mean_toks_per_step != null) {
		assert.ok(
			ds41f.latest.mean_toks_per_step >= 1,
			`mean_toks_per_step must be >= 1, got ${ds41f.latest.mean_toks_per_step}`
		);
	}

	// UPS live + series
	assert.ok(data.ups?.live);
	assert.equal(data.ups.live.connection_state, 'ok');
	assert.equal(typeof data.ups.live.status_label, 'string');
	assert.ok(data.ups.series);
	const uLen = data.ups.series.at.length;
	assert.ok(uLen > 0);
	assert.equal(data.ups.series.load_w.length, uLen);
	assert.equal(data.ups.series.load_pct.length, uLen);
	assert.equal(data.ups.series.battery_charge.length, uLen);
	assert.equal(data.ups.series.on_battery.length, uLen);

	// Services list present in /api/metrics (mirrors Uplink Store::history)
	assert.ok(Array.isArray(data.services) && data.services.length > 0);

	// Group filter parameter
	const filtered = await getJson<MetricsHistoryResponse>('metrics?window=60&group=ds41f');
	assert.deepEqual(Object.keys(filtered.groups), ['ds41f']);
	assert.equal(filtered.window_seconds, 60);
});

test('contract: GET /api/groups matches Uplink groups, launch, retained, unreachable, operation, last_crash', async () => {
	const data = await getJson<GroupsResponse>('groups');
	assert.equal(typeof data.cluster, 'string');
	assert.ok(Array.isArray(data.groups) && data.groups.length >= 3);
	assert.ok(Array.isArray(data.retained));
	assert.ok(Array.isArray(data.unreachable));
	assert.equal(data.operation, null);
	assert.equal(data.last_crash, null);

	const running = data.groups.find((g) => g.name === 'ds41f');
	assert.ok(running);
	assert.equal(running.state, 'running');
	assert.equal(running.saved, true);
	assert.ok(Array.isArray(running.nodes) && running.nodes.length === 4);
	assert.ok(running.launch, 'running group must have non-null launch');
	assert.equal(typeof running.launch.id, 'string');
	assert.equal(running.launch.serving, true);
	assert.equal(typeof running.launch.sleeping, 'boolean');
	assert.ok(running.launch.sleep_level === null || typeof running.launch.sleep_level === 'number');
	assert.ok(Array.isArray(running.launch.ranks) && running.launch.ranks.length === 4);
	for (const rank of running.launch.ranks) {
		assert.equal(typeof rank.rank, 'number');
		assert.equal(typeof rank.node, 'string');
	}

	const stopped = data.groups.find((g) => g.state === 'stopped');
	assert.ok(stopped);
	assert.equal(stopped.launch, null);

	// Seeded last_crash matches GroupCrash wire shape
	setMockCrashForTests({
		group: 'glm53f-tp2',
		launch: 'glm53f-tp2-20261221T010000Z-aaaa',
		model: 'GLM-5.3-Flash',
		exit: 137,
		likely_oom: true,
		reason: 'exit 137 (SIGKILL / likely OOM)',
		at: Date.now()
	});
	const withCrash = await getJson<GroupsResponse>('groups');
	assert.ok(withCrash.last_crash);
	assert.equal(withCrash.last_crash.group, 'glm53f-tp2');
	assert.equal(withCrash.last_crash.likely_oom, true);
	assert.equal(withCrash.last_crash.exit, 137);
});

test('contract: GET /api/gateway matches Uplink gateway hooks and non-optional openai.hotswap', async () => {
	const gw = await getJson<GatewayStatusResponse>('gateway');
	assert.ok(Array.isArray(gw.active_models) && gw.active_models.length > 0);
	assert.ok(Array.isArray(gw.active_endpoints) && gw.active_endpoints.length > 0);
	for (const ep of gw.active_endpoints) {
		assert.equal(typeof ep.group, 'string');
		assert.equal(typeof ep.launch, 'string');
		assert.equal(typeof ep.model, 'string');
		assert.equal(typeof ep.active_requests, 'number');
		assert.equal(typeof ep.pending_requests, 'number');
	}

	assert.ok(Array.isArray(gw.hooks) && gw.hooks.length > 0);
	for (const hook of gw.hooks) {
		assert.equal(typeof hook.name, 'string');
		assert.equal(typeof hook.enabled, 'boolean');
		assert.equal(typeof hook.kind, 'string');
		assert.equal(typeof hook.method, 'string');
		assert.equal(typeof hook.payload, 'string');
		assert.equal(typeof hook.has_token, 'boolean');
		assert.ok(hook.header_envs && typeof hook.header_envs === 'object');
		assert.equal(typeof hook.timeout_seconds, 'number');
		assert.equal(typeof hook.deliveries, 'number');
		assert.equal(typeof hook.failures, 'number');
	}

	assert.ok(gw.openai, 'openai router status must be present');
	assert.equal(typeof gw.openai.enabled, 'boolean');
	assert.equal(typeof gw.openai.listen, 'string');
	assert.equal(typeof gw.openai.require_auth, 'boolean');
	assert.equal(typeof gw.openai.configured_keys, 'number');
	assert.equal(typeof gw.openai.include_http_services, 'boolean');
	assert.equal(typeof gw.openai.active_streams, 'number');
	assert.equal(typeof gw.openai.active_video_jobs, 'number');
	assert.equal(typeof gw.openai.requests_total, 'number');
	assert.equal(typeof gw.openai.errors_total, 'number');
	assert.ok(Array.isArray(gw.openai.routes));

	// Type-level + runtime check: `hotswap` is non-optional on OpenAiRouterStatus.
	const hotswap: OpenAiHotswapStatus = gw.openai.hotswap;
	assert.ok(hotswap && typeof hotswap === 'object');
	assert.equal(typeof hotswap.enabled, 'boolean');
	assert.ok(Array.isArray(hotswap.allowed_groups));
	assert.equal(typeof hotswap.include_saved_groups, 'boolean');
	assert.ok(Array.isArray(hotswap.exclude_groups));
	assert.ok(Array.isArray(hotswap.effective_allowed_groups));
	assert.ok(hotswap.model_map && typeof hotswap.model_map === 'object');
	assert.equal(typeof hotswap.min_dwell_seconds, 'number');
	assert.equal(typeof hotswap.drain_timeout_seconds, 'number');
	assert.equal(typeof hotswap.swap_timeout_seconds, 'number');
	assert.equal(typeof hotswap.max_waiters, 'number');
	assert.equal(typeof hotswap.idle_return_seconds, 'number');
	assert.equal(typeof hotswap.idle_unload_minutes, 'number');
	assert.equal(typeof hotswap.idle_unload_minutes_config, 'number');
	assert.ok(
		hotswap.idle_unload_minutes_override === null ||
			typeof hotswap.idle_unload_minutes_override === 'number'
	);
	assert.equal(typeof hotswap.idle_unload_action, 'string');
	assert.equal(typeof hotswap.idle_unload_sleep_level, 'string');
	assert.equal(typeof hotswap.wake_sleeping_groups, 'boolean');
	assert.equal(typeof hotswap.max_loaded_groups, 'number');
	assert.ok(hotswap.group_idle_seconds && typeof hotswap.group_idle_seconds === 'object');
	assert.equal(typeof hotswap.persisted_models_count, 'number');

	for (const counter of [
		'succeeded',
		'failed',
		'rejected',
		'coalesced',
		'timed_out',
		'late_succeeded',
		'idle_returns',
		'idle_unloads',
		'lru_evictions',
		'wakes_succeeded',
		'wakes_failed',
		'wakes_coalesced'
	] as const) {
		assert.equal(typeof hotswap.counters[counter], 'number', `hotswap.counters.${counter}`);
	}
});

test('contract: GET /api/settings matches fixture schema, gateway_hooks, astrolabe.*, and secret redaction', async () => {
	const fixture = settingsFixture as SettingsView;
	const view = await getJson<SettingsView>('settings');
	assert.equal(view.settings_path, fixture.settings_path);
	assert.equal(typeof view.restart_required, 'boolean');
	assert.ok(Array.isArray(view.warnings));

	assert.deepEqual(
		view.groups.map((g) => g.name),
		fixture.groups.map((g) => g.name)
	);

	const fieldsByKey = new Map<string, (typeof view.groups)[number]['fields'][number]>();
	for (let gi = 0; gi < fixture.groups.length; gi += 1) {
		const expectedGroup = fixture.groups[gi];
		const actualGroup = view.groups[gi];
		assert.deepEqual(
			actualGroup.fields.map((f) => ({ key: f.key, kind: f.kind, label: f.label })),
			expectedGroup.fields.map((f) => ({ key: f.key, kind: f.kind, label: f.label }))
		);
		for (const field of actualGroup.fields) {
			assert.equal(typeof field.configured, 'boolean');
			fieldsByKey.set(field.key, field);
		}
	}

	// gateway_hooks structured rows (webhook + readonly command)
	const hooksField = fieldsByKey.get('gateway_hooks');
	assert.ok(hooksField);
	assert.equal(hooksField.kind, 'gateway_hooks');
	const hookRows = hooksField.value as GatewayHookSettingRow[];
	assert.ok(Array.isArray(hookRows) && hookRows.length >= 2);
	assert.ok(hookRows.some((r) => r.kind === 'webhook' && !r.readonly));
	assert.ok(hookRows.some((r) => r.kind === 'command' && r.readonly));
	for (const row of hookRows) {
		assert.equal(typeof row.name, 'string');
		assert.equal(typeof row.enabled, 'boolean');
		assert.equal(typeof row.readonly, 'boolean');
		assert.equal(typeof row.timeout_seconds, 'number');
		assert.equal(typeof row.has_token, 'boolean');
		assert.ok(Array.isArray(row.header_envs));
		assert.ok(Array.isArray(row.inline_headers));
	}

	// astrolabe.* fields
	const astrolabeOut = fieldsByKey.get('astrolabe.output_dir');
	assert.ok(astrolabeOut);
	assert.equal(astrolabeOut.kind, 'optional_string');
	const astrolabeTimeout = fieldsByKey.get('astrolabe.timeout_seconds');
	assert.ok(astrolabeTimeout);
	assert.equal(astrolabeTimeout.kind, 'int');
	assert.equal(typeof astrolabeTimeout.value, 'number');

	// Secret redaction: every secret field must return value === null and never expose raw tokens.
	const secretFields = [...fieldsByKey.values()].filter((f) => f.kind === 'secret');
	assert.ok(secretFields.length > 0);
	for (const sf of secretFields) {
		assert.equal(sf.value, null, `secret field ${sf.key} must not echo its secret value`);
		assert.equal(sf.secret, true);
		assert.equal(sf.write_only, true);
	}
	assert.equal(fieldsByKey.get('notify.token')?.configured, true);
	assert.ok(!JSON.stringify(view).includes('mock-notify-token'));
});

test('contract: GET /api/benchmark matches Uplink catalog, history, and completed current run with artifacts & timings', async () => {
	const initial = await getJson<BenchmarkResponse>('benchmark');
	assert.equal(initial.available, true);
	assert.equal(typeof initial.version, 'string');
	assert.equal(typeof initial.program, 'string');
	assert.ok(Array.isArray(initial.catalog.profiles) && initial.catalog.profiles.length > 0);
	assert.ok(
		Array.isArray(initial.catalog.thinking_modes) && initial.catalog.thinking_modes.length > 0
	);
	assert.ok(Array.isArray(initial.catalog.agg_modes) && initial.catalog.agg_modes.length > 0);
	assert.ok(Array.isArray(initial.catalog.suites) && initial.catalog.suites.length > 0);
	for (const suite of initial.catalog.suites) {
		assert.equal(typeof suite.id, 'string');
		assert.equal(typeof suite.category, 'string');
		assert.equal(typeof suite.description, 'string');
		assert.ok(Array.isArray(suite.aliases));
	}

	assert.equal(initial.current, null);
	assert.ok(Array.isArray(initial.history) && initial.history.length > 0);
	const hist = initial.history[0];
	assert.ok(Array.isArray(hist.artifacts) && hist.artifacts.length > 0);
	assert.equal(typeof hist.artifacts[0].name, 'string');
	assert.equal(typeof hist.artifacts[0].kind, 'string');
	assert.equal(typeof hist.artifacts[0].bytes, 'number');
	assert.ok(hist.parsed?.timings);
	assert.equal(typeof hist.parsed.timings.samples, 'number');
	assert.equal(typeof hist.parsed.timings.prompt_ms_p50, 'number');
	assert.equal(typeof hist.parsed.timings.predicted_ms_p50, 'number');

	// Trigger a short `tetris` run and verify `current` finishes with artifacts & parsed.timings.
	const started = await postJson<{ benchmark: BenchmarkRun }>(
		'benchmark',
		{ suites: ['tetris'], profile: 'quick' },
		202
	);
	assert.equal(started.benchmark.state, 'running');

	let latest = await getJson<BenchmarkResponse>('benchmark');
	for (let attempt = 0; attempt < 80 && latest.current?.state === 'running'; attempt += 1) {
		await new Promise((resolve) => setTimeout(resolve, 40));
		latest = await getJson<BenchmarkResponse>('benchmark');
	}
	assert.ok(latest.current, 'current benchmark run must be populated');
	assert.equal(latest.current.state, 'succeeded');
	assert.ok(Array.isArray(latest.current.artifacts) && latest.current.artifacts.length === 1);
	assert.equal(latest.current.artifacts[0].kind, 'html');
	assert.ok(latest.current.artifacts[0].bytes > 0);
	assert.ok(latest.current.parsed?.timings);
	assert.ok(latest.current.parsed.timings.samples > 0);
	assert.equal(typeof latest.current.parsed.timings.prompt_per_second_mean, 'number');
	assert.equal(typeof latest.current.parsed.timings.predicted_per_second_mean, 'number');
});

test('contract: GET /api/services, /api/quiet-hours, /api/ups, /api/doctor, /api/tools', async () => {
	// Services
	const servicesDoc = await getJson<ServicesResponse>('services');
	assert.ok(Array.isArray(servicesDoc.services) && servicesDoc.services.length > 0);
	for (const svc of servicesDoc.services) {
		assert.equal(typeof svc.id, 'string');
		assert.equal(typeof svc.name, 'string');
		assert.equal(typeof svc.kind, 'string');
		assert.equal(typeof svc.driver, 'string');
		assert.equal(typeof svc.node, 'string');
		assert.equal(typeof svc.url, 'string');
		assert.equal(typeof svc.source, 'string');
		assert.equal(typeof svc.warn_on_flare_overlap, 'boolean');
		assert.equal(typeof svc.stop_on_quiet_hours, 'boolean');
		assert.equal(typeof svc.state, 'string');
		assert.equal(typeof svc.busy, 'boolean');
		assert.equal(typeof svc.running, 'number');
		assert.equal(typeof svc.pending, 'number');
	}

	// Quiet Hours
	const qh = await getJson<QuietHoursStatus>('quiet-hours');
	assert.equal(typeof qh.config.enabled, 'boolean');
	assert.ok(Array.isArray(qh.config.days));
	assert.equal(typeof qh.config.start_time, 'string');
	assert.equal(typeof qh.config.end_time, 'string');
	assert.equal(typeof qh.config.stop_services, 'boolean');
	assert.equal(typeof qh.config.purge_caches, 'boolean');
	assert.equal(typeof qh.config.drain_timeout_seconds, 'number');
	assert.equal(typeof qh.config.force_after_drain, 'boolean');
	assert.equal(typeof qh.config.resume_mode, 'string');
	assert.ok(Array.isArray(qh.config.resume_groups));
	assert.equal(typeof qh.config.resume_services, 'boolean');
	assert.equal(typeof qh.timezone, 'string');
	assert.equal(typeof qh.local_time, 'string');
	assert.equal(typeof qh.in_window, 'boolean');
	assert.equal(typeof qh.snoozed, 'boolean');
	assert.equal(typeof qh.running, 'boolean');
	assert.ok(Array.isArray(qh.last_unloaded_groups));
	assert.ok(Array.isArray(qh.last_unloaded_services));

	// UPS
	const ups = await getJson<UplinkUpsStatus>('ups');
	assert.equal(typeof ups.enabled, 'boolean');
	assert.equal(typeof ups.host, 'string');
	assert.equal(typeof ups.port, 'number');
	assert.equal(typeof ups.ups_name, 'string');
	assert.equal(typeof ups.connection_state, 'string');
	assert.equal(typeof ups.status_label, 'string');
	assert.equal(typeof ups.on_line, 'boolean');
	assert.equal(typeof ups.on_battery, 'boolean');
	assert.equal(typeof ups.low_battery, 'boolean');
	assert.equal(typeof ups.charging, 'boolean');
	assert.equal(typeof ups.discharging, 'boolean');
	assert.equal(typeof ups.unload_in_flight, 'boolean');
	assert.equal(typeof ups.unloaded_for_outage, 'boolean');
	assert.equal(typeof ups.shutdown_triggered, 'boolean');
	assert.ok(Array.isArray(ups.unloaded_groups));
	assert.ok(Array.isArray(ups.unloaded_services));
	assert.ok(ups.policy);
	assert.equal(typeof ups.policy.poll_interval_seconds, 'number');
	assert.equal(typeof ups.policy.debounce_seconds, 'number');
	assert.equal(typeof ups.policy.unload_on_battery, 'boolean');
	assert.equal(typeof ups.policy.shutdown_after_seconds, 'number');
	assert.equal(typeof ups.policy.low_battery_pct, 'number');
	assert.equal(typeof ups.policy.on_restore, 'string');
	assert.equal(typeof ups.policy.restore_settle_seconds, 'number');

	// Doctor
	const doctor = await getJson<DoctorReport>('doctor');
	assert.equal(typeof doctor.ok, 'boolean');
	assert.equal(typeof doctor.host, 'string');
	assert.equal(typeof doctor.config_dir, 'string');
	assert.equal(typeof doctor.state_dir, 'string');
	assert.ok(Array.isArray(doctor.checks) && doctor.checks.length > 0);
	for (const check of doctor.checks) {
		assert.equal(typeof check.name, 'string');
		assert.ok(['pass', 'warn', 'fail', 'info'].includes(check.status));
		assert.equal(typeof check.detail, 'string');
	}

	// Tools (plain and ?check_updates=1)
	const toolsPlain = await getJson<{ check_updates: boolean; tools: ToolStatus[] }>('tools');
	assert.equal(toolsPlain.check_updates, false);
	assert.ok(Array.isArray(toolsPlain.tools) && toolsPlain.tools.length > 0);
	for (const tool of toolsPlain.tools) {
		assert.equal(typeof tool.name, 'string');
		assert.equal(typeof tool.description, 'string');
		assert.equal(typeof tool.program, 'string');
		assert.equal(typeof tool.installed, 'boolean');
		assert.equal(typeof tool.check, 'string');
		assert.equal(typeof tool.upgradeable, 'boolean');
	}
	const toolsChecked = await getJson<{ check_updates: boolean; tools: ToolStatus[] }>(
		'tools?check_updates=1'
	);
	assert.equal(toolsChecked.check_updates, true);
	const astrolabe = toolsChecked.tools.find((t) => t.name === 'astrolabe');
	assert.ok(astrolabe && typeof astrolabe.latest === 'string');
	assert.equal(typeof astrolabe.update_available, 'boolean');
});

test('contract: GET /api/catalog/{recipes,cores,inventory,ignition}', async () => {
	// Recipes
	const recipes = await getJson<RecipeCatalogResponse>('catalog/recipes');
	assert.equal(typeof recipes.models_dir, 'string');
	assert.equal(typeof recipes.fetched_at, 'number');
	assert.ok(Array.isArray(recipes.recipes) && recipes.recipes.length > 0);
	for (const r of recipes.recipes) {
		assert.equal(typeof r.recipe, 'string');
		assert.equal(typeof r.alias, 'string');
		assert.equal(typeof r.served_model_name, 'string');
		assert.equal(typeof r.repository, 'string');
		assert.equal(typeof r.revision, 'string');
		assert.ok(Array.isArray(r.tp_sizes));
		assert.equal(typeof r.has_engram, 'boolean');
		assert.equal(typeof r.source_kind, 'string');
		assert.equal(typeof r.source_name, 'string');
		assert.equal(typeof r.dir_name, 'string');
		assert.equal(typeof r.hf_command, 'string');
		assert.equal(typeof r.local_status, 'string');
	}

	// Cores
	const cores = await getJson<CoreCatalogResponse>('catalog/cores');
	assert.equal(typeof cores.cluster_gpus, 'number');
	assert.equal(typeof cores.cores_dir, 'string');
	assert.equal(typeof cores.flare_core_cache, 'string');
	assert.equal(typeof cores.fetched_at, 'number');
	assert.ok(Array.isArray(cores.repos) && cores.repos.length > 0);
	for (const repo of cores.repos) {
		assert.equal(typeof repo.repository, 'string');
		assert.equal(typeof repo.source_name, 'string');
		assert.equal(typeof repo.likes, 'number');
		assert.equal(typeof repo.gated, 'boolean');
		assert.ok(Array.isArray(repo.platforms));
		assert.ok(Array.isArray(repo.variants) && repo.variants.length > 0);
		for (const v of repo.variants) {
			assert.equal(typeof v.revision, 'string');
			assert.equal(typeof v.platform, 'string');
			assert.equal(typeof v.matches_cluster, 'boolean');
			assert.equal(typeof v.dir_name, 'string');
			assert.equal(typeof v.flare_command, 'string');
			assert.equal(typeof v.hf_command, 'string');
			assert.equal(typeof v.local_status, 'string');
			assert.equal(typeof v.local_status_verified, 'boolean');
		}
	}

	// Inventory
	const inv = await getJson<
		StorageInventoryResponse & {
			flare_core_cache: string;
			nodes: Array<{ name: string; reachable: boolean }>;
		}
	>('catalog/inventory');
	assert.ok(inv.cold_storage && typeof inv.cold_storage.path === 'string');
	assert.ok(Array.isArray(inv.cold_storage.items));
	assert.ok(inv.local_cores_dir && typeof inv.local_cores_dir.path === 'string');
	assert.ok(Array.isArray(inv.local_cores_dir.items));
	assert.equal(typeof inv.flare_core_cache, 'string');
	assert.ok(Array.isArray(inv.nodes) && inv.nodes.length === 4);
	assert.ok(Array.isArray(inv.by_core) && inv.by_core.length > 0);
	assert.ok(inv.diagnostics);
	assert.ok(Array.isArray(inv.diagnostics.cross_node_mismatches));
	assert.ok(Array.isArray(inv.diagnostics.duplicates));
	assert.ok(Array.isArray(inv.diagnostics.incomplete));
	assert.equal(typeof inv.diagnostics.reclaimable_bytes, 'number');
	assert.equal(
		inv.diagnostics.summary.cross_node_mismatches,
		inv.diagnostics.cross_node_mismatches.length
	);

	// Ignition
	const ign = await getJson<IgnitionStatusResponse>('catalog/ignition');
	assert.ok(Array.isArray(ign.active));
	assert.equal(ign.current, null);
	assert.ok(Array.isArray(ign.history));
	assert.ok(Array.isArray(ign.nodes) && ign.nodes.length === 4);
	assert.ok(Array.isArray(ign.placements));
	assert.equal(typeof ign.free_idle_nodes, 'number');
	for (const node of ign.nodes) {
		assert.equal(typeof node.name, 'string');
		assert.equal(typeof node.is_controller, 'boolean');
		assert.equal(typeof node.reachable, 'boolean');
		assert.equal(typeof node.idle, 'boolean');
		assert.equal(typeof node.ignition_busy, 'boolean');
		assert.equal(typeof node.recommended, 'boolean');
	}
});

test('contract: GET /api/maintenance, GET /api/flare-update, and POST /api/groups/build-command', async () => {
	// Maintenance (idle + active job shape, then cancelled cleanly)
	const maintIdle = await getJson<{ job: MaintenanceJob | null }>('maintenance');
	assert.equal(maintIdle.job, null);

	const maintStarted = await postJson<{ job: MaintenanceJob }>(
		'maintenance/update',
		{ force: true },
		202
	);
	assert.equal(typeof maintStarted.job.id, 'number');
	assert.equal(maintStarted.job.kind, 'upgrade');
	assert.equal(maintStarted.job.state, 'upgrading_peers');
	assert.equal(typeof maintStarted.job.requested_by, 'string');
	assert.equal(typeof maintStarted.job.started_at, 'number');
	assert.equal(typeof maintStarted.job.any_needs_reboot, 'boolean');
	assert.equal(typeof maintStarted.job.any_failed, 'boolean');
	assert.deepEqual(maintStarted.job.order, ['spark-3', 'spark-2', 'spark-1', 'spark-0']);
	for (const node of maintStarted.job.order) {
		const ns = maintStarted.job.nodes[node];
		assert.ok(ns);
		assert.equal(ns.name, node);
		assert.equal(ns.role, node === 'spark-0' ? 'controller' : 'peer');
		assert.equal(typeof ns.needs_reboot, 'boolean');
		assert.ok(Array.isArray(ns.log));
	}
	await postJson<{ job: MaintenanceJob }>('maintenance/cancel', {}, 202);

	// Flare update snapshot + parity verify
	const fu = await getJson<FlareUpdateSnapshot>('flare-update');
	assert.equal(typeof fu.helper_installed, 'boolean');
	assert.equal(fu.job, null);
	assert.equal(fu.parity, null);
	assert.equal(typeof fu.config.enabled, 'boolean');
	assert.equal(typeof fu.config.core_dir, 'string');
	assert.equal(typeof fu.config.core_repo_url, 'string');
	assert.equal(typeof fu.config.core_branch, 'string');
	assert.equal(typeof fu.config.build_selene, 'boolean');
	assert.equal(typeof fu.config.install_agent, 'boolean');
	assert.equal(typeof fu.config.update_recipes, 'boolean');
	assert.ok(fu.config.recipes_nodes === 'all' || fu.config.recipes_nodes === 'controller');
	assert.equal(typeof fu.config.build_timeout_seconds, 'number');

	const verified = await postJson<{ parity: FlareParityReport }>('flare-update/verify', {
		check_remote: true
	});
	assert.equal(typeof verified.parity.checked_at, 'number');
	assert.equal(verified.parity.parity_ok, true);
	assert.ok(Array.isArray(verified.parity.mismatches));
	assert.deepEqual(verified.parity.order, ['spark-3', 'spark-2', 'spark-1', 'spark-0']);
	assert.ok(verified.parity.remote && typeof verified.parity.remote.core_repo_url === 'string');

	// POST /api/groups/build-command including core_parameters
	const built = await postJson<BuiltOrbitRun>('groups/build-command', {
		core: '/home/operator/hyperflare/flare-cores/DeepSeek-V4.1-Flash-1017-FLARE',
		nodes: ['spark-0', 'spark-1', 'spark-2', 'spark-3'],
		name: 'ds41f-tuned',
		persistent: true,
		dry_run: true,
		read_in_place: false,
		port: 7777,
		core_parameters: [
			{ name: 'router.temperature', value: 0.75 },
			{ name: 'alpha', value: 1.5 }
		]
	});
	assert.ok(Array.isArray(built.args) && built.args.length > 0);
	assert.equal(built.command, `flare orbit run ${built.args.join(' ')}`);
	assert.equal(built.persistent, true);
	assert.equal(built.dry_run, true);
	assert.deepEqual(built.nodes, ['spark-0', 'spark-1', 'spark-2', 'spark-3']);
	assert.equal(built.roce_flag, '--roce-ring');
	assert.equal(built.transport, 'roce-ring');
	assert.ok(Array.isArray(built.warnings));

	const paramPairs: string[] = [];
	for (let i = 0; i < built.args.length - 1; i += 1) {
		if (built.args[i] === '--core-parameter') {
			paramPairs.push(built.args[i + 1]);
		}
	}
	assert.deepEqual(paramPairs, ['alpha=1.5', 'router.temperature=0.75']);
});

test('contract: POST /api/groups/plan, POST /api/catalog/cores/describe, allow_origins, and video input_modalities', async () => {
	// 1. allow_origins in POST /api/groups/build-command
	const builtWithOrigins = await postJson<BuiltOrbitRun>('groups/build-command', {
		core: '/home/operator/hyperflare/flare-cores/Qwen3.8-235B-FLARE',
		nodes: ['spark-0'],
		name: 'qwen-origins',
		persistent: true,
		dry_run: true,
		read_in_place: false,
		allow_origins: ['https://webui.example.com:8443']
	});
	const originIdx = builtWithOrigins.args.indexOf('--allow-origin');
	assert.ok(originIdx >= 0);
	assert.equal(builtWithOrigins.args[originIdx + 1], 'https://webui.example.com:8443');

	// 2. POST /api/groups/plan contract shape
	const plan = await postJson<GroupPlanResponse>('groups/plan', {
		core: '/home/operator/hyperflare/flare-cores/Qwen3.8-235B-FLARE',
		nodes: ['spark-0'],
		memory_limit: '64G'
	});
	assert.equal(typeof plan.node, 'string');
	assert.equal(typeof plan.command, 'string');
	assert.ok(plan.command.includes('--offline'), 'local plan must pass --offline');
	assert.equal(typeof plan.deployment, 'string');
	assert.ok(Array.isArray(plan.candidates) && plan.candidates.length >= 2);
	for (const cand of plan.candidates) {
		assert.equal(typeof cand.id, 'string');
		assert.equal(typeof cand.selected, 'boolean');
		assert.ok(cand.reason === null || typeof cand.reason === 'string');
	}
	assert.ok(plan.estimates && typeof plan.estimates === 'object');
	for (const k of ['pool_bytes', 'concurrency', 'device_kv_tokens', 'host_kv_tokens'] as const) {
		assert.ok(
			plan.estimates[k] === null || typeof plan.estimates[k] === 'number',
			`estimates.${k}`
		);
	}
	assert.ok(plan.raw && typeof plan.raw === 'object');

	// 2b. POST /api/groups/plan allow_remote opt-in semantics
	const remoteDefaultPlan = await postJson<GroupPlanResponse>('groups/plan', {
		core: 'local-inference-lab/Qwen3.8-235B-FLARE@gb10',
		nodes: ['spark-0']
	});
	assert.ok(
		remoteDefaultPlan.command.includes('--offline'),
		'HF repo plan without allow_remote must stay offline'
	);

	const remoteOptInPlan = await postJson<GroupPlanResponse>('groups/plan', {
		core: 'local-inference-lab/Qwen3.8-235B-FLARE@gb10',
		nodes: ['spark-0'],
		allow_remote: true
	});
	assert.equal(
		remoteOptInPlan.command.includes('--offline'),
		false,
		'HF repo plan with allow_remote=true must omit --offline'
	);
	assert.equal(typeof remoteOptInPlan.download_bytes, 'number');
	assert.equal(typeof remoteOptInPlan.download_files, 'number');
	const rawSource = remoteOptInPlan.raw.source as Record<string, unknown> | undefined;
	assert.ok(rawSource && typeof rawSource === 'object');
	assert.equal(rawSource.remote, true);
	assert.equal(rawSource.download_bytes, remoteOptInPlan.download_bytes);
	assert.equal(rawSource.download_files, remoteOptInPlan.download_files);

	const localWithRemoteFlagPlan = await postJson<GroupPlanResponse>('groups/plan', {
		core: '/home/operator/hyperflare/flare-cores/Qwen3.8-235B-FLARE',
		nodes: ['spark-0'],
		allow_remote: true
	});
	assert.ok(
		localWithRemoteFlagPlan.command.includes('--offline'),
		'local path plan must always pass --offline even when allow_remote=true'
	);
	assert.equal(localWithRemoteFlagPlan.download_bytes, undefined);
	assert.equal(localWithRemoteFlagPlan.download_files, undefined);

	const nodePrefixedPlan = await postJson<GroupPlanResponse>('groups/plan', {
		core: 'spark-0:/mnt/models/core',
		nodes: ['spark-0'],
		allow_remote: true
	});
	assert.ok(
		nodePrefixedPlan.command.includes('--offline'),
		'node-prefixed local path must stay --offline even when allow_remote=true'
	);
	assert.ok(nodePrefixedPlan.command.includes('plan /mnt/models/core --offline'));

	for (const badCore of [
		'./my-core',
		'../foo',
		'org/..',
		'org/.hidden',
		'-org/repo',
		'org/repo@a..b',
		'https://huggingface.co/org/repo',
		'file:///mnt/models/core'
	]) {
		const rejected = await postJson<{ error: string }>(
			'groups/plan',
			{
				core: badCore,
				nodes: ['spark-0'],
				allow_remote: true
			},
			400
		);
		assert.equal(typeof rejected.error, 'string', `bad core ${badCore} must return error string`);
	}

	// 3. POST /api/catalog/cores/describe contract shape
	const described = await postJson<CoreDescribeResponse>('catalog/cores/describe', {
		core: 'local-inference-lab/DeepSeek-V4.1-Flash-1017-FLARE@gb10'
	});
	assert.equal(typeof described.core, 'string');
	assert.equal(typeof described.node, 'string');
	assert.ok(described.deployment === null || typeof described.deployment === 'string');
	assert.ok(Array.isArray(described.deployments) && described.deployments.length >= 1);
	assert.ok(described.reasoning_effort !== null);
	assert.ok(Array.isArray(described.reasoning_effort.values));
	assert.ok(described.reasoning_effort.values.length > 0);
	assert.ok(
		described.reasoning_effort.default_value === null ||
			typeof described.reasoning_effort.default_value === 'string'
	);
	assert.ok(
		Array.isArray(described.captured_draft_depths) && described.captured_draft_depths.length > 0,
		'describe must expose captured_draft_depths for speculative cores'
	);
	for (const depth of described.captured_draft_depths) {
		assert.equal(typeof depth.draft_tokens, 'number');
		assert.ok(depth.draft_tokens > 0);
		assert.ok(Array.isArray(depth.batch_capacities) && depth.batch_capacities.length > 0);
	}
	assert.ok(described.raw && typeof described.raw === 'object');

	// 4. Multimodal video input capability (text+image+video->text) exposed on serving group detail
	const switchVl = await postJson<{ operation?: { id: number } }>(
		'switch',
		{ to: 'qwen38-tp4', force: true },
		202
	);
	assert.ok(switchVl.operation?.id);
	for (let attempt = 0; attempt < 240; attempt += 1) {
		const opRes = await getJson<{ operation?: { state?: string } | null }>('operation');
		if (opRes.operation && opRes.operation.state !== 'running') break;
		await new Promise((resolve) => setTimeout(resolve, 40));
	}
	const metrics = await getJson<MetricsHistoryResponse>('metrics?window=60&group=qwen38-tp4');
	const vl = metrics.groups['qwen38-tp4'];
	assert.ok(vl?.detail?.model, 'serving qwen38-tp4 group must expose FlareDetail.model');
	assert.ok(Array.isArray(vl.detail.model.input_modalities));
	assert.ok(vl.detail.model.input_modalities.includes('video'));
	assert.ok(vl.detail.model.input_modalities.includes('image'));
	assert.ok(vl.detail.model.output_modalities?.includes('text'));
	assert.ok(!vl.detail.model.output_modalities?.includes('video'));
});

test('contract: mock parses request bodies once without cloning and cleans up unified log streams on disconnect', async () => {
	// 1. Single-pass request body parsing (no Request.clone(), single .text() read)
	let cloneCalls = 0;
	let textCalls = 0;
	const url = new URL('http://127.0.0.1:3000/api/groups/build-command');
	const rawReq = new Request(url, {
		method: 'POST',
		headers: { 'Content-Type': 'application/json' },
		body: JSON.stringify({
			core: '/home/operator/hyperflare/flare-cores/Qwen3-TTS-FLARE',
			nodes: ['spark-0'],
			persistent: false,
			dry_run: true,
			read_in_place: false
		})
	});
	const origText = rawReq.text.bind(rawReq);
	rawReq.clone = () => {
		cloneCalls += 1;
		throw new Error('mock must not clone request');
	};
	rawReq.text = () => {
		textCalls += 1;
		return origText();
	};
	const singlePassRes = await handleMockApi(
		{ request: rawReq, url } as unknown as RequestEvent,
		'groups/build-command'
	);
	assert.equal(singlePassRes.status, 200);
	assert.equal(cloneCalls, 0);
	assert.equal(textCalls, 1);

	// Non-object JSON body is rejected cleanly with 400
	const badBodyRes = await handleMockApi(
		{
			request: new Request('http://127.0.0.1:3000/api/settings', {
				method: 'POST',
				headers: { 'Content-Type': 'application/json' },
				body: '["not","an","object"]'
			}),
			url: new URL('http://127.0.0.1:3000/api/settings')
		} as unknown as RequestEvent,
		'settings'
	);
	assert.equal(badBodyRes.status, 400);

	// 2. Unified log subscriber/closer map: append reaches live stream, disconnect removes entry cleanly
	const logRes = await handleMockApi(fakeEvent('GET', 'groups/ds41f/logs'), 'groups/ds41f/logs');
	assert.equal(logRes.status, 200);
	const reader = logRes.body?.getReader();
	assert.ok(reader);
	const decoder = new TextDecoder();

	const firstChunk = await reader.read();
	assert.equal(firstChunk.done, false);
	assert.ok(decoder.decode(firstChunk.value).includes('event: line'));

	const marker = '[contract-test] live-log-line';
	const appended = await postJson<{ ok: boolean }>('mock/logs/append', {
		group: 'ds41f',
		line: marker
	});
	assert.equal(appended.ok, true);

	let sawMarker = false;
	for (let i = 0; i < 20; i += 1) {
		const chunk = await reader.read();
		if (chunk.done) break;
		if (decoder.decode(chunk.value).includes(marker)) {
			sawMarker = true;
			break;
		}
	}
	assert.equal(sawMarker, true);

	const disc1 = await postJson<{ disconnected: number }>('mock/logs/disconnect', {
		group: 'ds41f'
	});
	assert.equal(disc1.disconnected, 1);
	const afterClose = await reader.read();
	assert.equal(afterClose.done, true);

	// Second disconnect sees zero lingering subscribers (proves unified map removed both push & close).
	const disc2 = await postJson<{ disconnected: number }>('mock/logs/disconnect', {
		group: 'ds41f'
	});
	assert.equal(disc2.disconnected, 0);
});

test('contract: /api/inference/{status,keys,requests,usage} matches chaldea-gateway Rust wire types and invariants', async () => {
	const origPrefix = process.env.CHALDEA_GATEWAY_MODEL_PREFIX;
	const origLegacyPrefix = process.env.AURORA_GATEWAY_MODEL_PREFIX;
	const origRetention = process.env.CHALDEA_GATEWAY_REQUEST_RETENTION_DAYS;
	const origLegacyRetention = process.env.AURORA_GATEWAY_REQUEST_RETENTION_DAYS;

	try {
		delete process.env.CHALDEA_GATEWAY_MODEL_PREFIX;
		process.env.AURORA_GATEWAY_MODEL_PREFIX = 'spark/';
		delete process.env.CHALDEA_GATEWAY_REQUEST_RETENTION_DAYS;
		process.env.AURORA_GATEWAY_REQUEST_RETENTION_DAYS = '0';

		// 1. GET /api/inference/status (including AURORA_GATEWAY_* fallbacks and 0 retention)
		const statusRes = await handleMockGatewayApi(fakeEvent('GET', 'inference/status'), 'status');
		assert.equal(statusRes.status, 200);
		const status = (await statusRes.json()) as GatewayStatus;
		assert.equal(status.state, 'running');
		assert.equal(typeof status.listen_addr, 'string');
		assert.equal(status.model_prefix, 'spark/');
		assert.equal(status.retention_days, 0);
		assert.equal(typeof status.active_streams, 'number');
		assert.equal(typeof status.active_keys, 'number');
		assert.equal(typeof status.total_keys, 'number');
		assert.equal(typeof status.log_dropped_total, 'number');
		assert.equal(typeof status.store_errors_total, 'number');
		assert.equal(typeof status.parse_fallbacks_total, 'number');
		assert.equal(typeof status.uptime_secs, 'number');

		// 2. GET & POST /api/inference/keys: full `sk-chaldea-vk_${id}` prefix with 12-char ID (no `...`)
		const keysRes = await handleMockGatewayApi(fakeEvent('GET', 'inference/keys'), 'keys');
		assert.equal(keysRes.status, 200);
		const keysDoc = (await keysRes.json()) as { keys: VirtualKeyRecord[] };
		assert.ok(Array.isArray(keysDoc.keys) && keysDoc.keys.length >= 3);
		for (const k of keysDoc.keys) {
			assert.equal(k.id.length, 12, `key id '${k.id}' must be 12 base64url chars`);
			assert.equal(k.key_prefix, `sk-chaldea-vk_${k.id}`);
			assert.equal(k.key_prefix.includes('...'), false);
			assert.equal(typeof k.name, 'string');
			assert.equal(typeof k.enabled, 'boolean');
			assert.equal(typeof k.notes, 'string');
			assert.equal(typeof k.created_at_ms, 'number');
			assert.equal(typeof k.updated_at_ms, 'number');
		}

		const createdRes = await handleMockGatewayApi(
			fakeEvent('POST', 'inference/keys', { name: 'contract-key', notes: 'contract' }),
			'keys'
		);
		assert.equal(createdRes.status, 201);
		const created = (await createdRes.json()) as VirtualKeySecretResponse;
		assert.equal(created.key.id.length, 12);
		assert.equal(created.key.key_prefix, `sk-chaldea-vk_${created.key.id}`);
		assert.ok(created.secret.startsWith(`${created.key.key_prefix}_`));

		// 3. GET /api/inference/requests: shape, `_unknown` model filter, and HTTP-200 gRPC error visibility
		const reqsRes = await handleMockGatewayApi(fakeEvent('GET', 'inference/requests'), 'requests');
		assert.equal(reqsRes.status, 200);
		const reqsPage = (await reqsRes.json()) as GatewayRequestsPage;
		assert.ok(Array.isArray(reqsPage.requests) && reqsPage.requests.length > 0);
		for (const r of reqsPage.requests) {
			assert.equal(typeof r.id, 'number');
			assert.equal(typeof r.request_id, 'string');
			assert.equal(typeof r.cluster_id, 'string');
			assert.equal(typeof r.started_at_ms, 'number');
			assert.equal(typeof r.ended_at_ms, 'number');
			assert.equal(typeof r.duration_ms, 'number');
			assert.equal(typeof r.key_id, 'string');
			assert.equal(typeof r.endpoint, 'string');
			assert.equal(typeof r.protocol, 'string');
			assert.equal(typeof r.streaming, 'boolean');
			assert.equal(typeof r.status, 'number');
			assert.equal(typeof r.bytes_in, 'number');
			assert.equal(typeof r.bytes_out, 'number');
		}

		const unknownModelReqsRes = await handleMockGatewayApi(
			fakeEvent('GET', 'inference/requests?model=_unknown'),
			'requests'
		);
		assert.equal(unknownModelReqsRes.status, 200);
		const unknownModelReqs = (await unknownModelReqsRes.json()) as GatewayRequestsPage;
		assert.ok(unknownModelReqs.requests.length >= 1, '?model=_unknown must match null-model rows');
		for (const r of unknownModelReqs.requests) {
			assert.equal(r.served_model, null);
			assert.equal(r.requested_model, null);
		}

		const errorsOnlyRes = await handleMockGatewayApi(
			fakeEvent('GET', 'inference/requests?errors_only=true'),
			'requests'
		);
		assert.equal(errorsOnlyRes.status, 200);
		const errorsOnly = (await errorsOnlyRes.json()) as GatewayRequestsPage;
		assert.ok(
			errorsOnly.requests.some((r) => r.status === 200 && r.error_code !== null),
			'errors_only must include HTTP-200 gRPC error rows with non-null error_code'
		);

		// 4. GET /api/inference/usage: `_unknown` sentinel, sort order (requests DESC, total_tokens DESC, id ASC),
		//    and from_ms hour-bucket flooring.
		const usageRes = await handleMockGatewayApi(fakeEvent('GET', 'inference/usage'), 'usage');
		assert.equal(usageRes.status, 200);
		const usage = (await usageRes.json()) as GatewayUsageSummary;
		assert.equal(typeof usage.from_ms, 'number');
		assert.equal(typeof usage.to_ms, 'number');
		assert.ok(usage.totals.requests > 0);
		assert.ok(usage.buckets.length > 0);
		assert.ok(
			usage.top_models.some((m) => m.model === '_unknown'),
			'usage.top_models must use _unknown sentinel for null-model rows'
		);
		assert.equal(
			usage.top_models.some((m) => m.model === 'unknown'),
			false,
			'usage.top_models must not emit unprefixed unknown sentinel'
		);

		for (let i = 1; i < usage.top_models.length; i += 1) {
			const prev = usage.top_models[i - 1];
			const cur = usage.top_models[i];
			assert.ok(
				prev.requests > cur.requests ||
					(prev.requests === cur.requests && prev.total_tokens > cur.total_tokens) ||
					(prev.requests === cur.requests &&
						prev.total_tokens === cur.total_tokens &&
						prev.model <= cur.model),
				`top_models sort order violated between ${prev.model} and ${cur.model}`
			);
		}

		for (let i = 1; i < usage.top_keys.length; i += 1) {
			const prev = usage.top_keys[i - 1];
			const cur = usage.top_keys[i];
			assert.ok(
				prev.requests > cur.requests ||
					(prev.requests === cur.requests && prev.total_tokens > cur.total_tokens) ||
					(prev.requests === cur.requests &&
						prev.total_tokens === cur.total_tokens &&
						prev.key_id <= cur.key_id),
				`top_keys sort order violated between ${prev.key_id} and ${cur.key_id}`
			);
			assert.equal(cur.key_prefix, `sk-chaldea-vk_${cur.key_id}`);
		}

		// Hour-bucket floor check: querying from_ms slightly after the latest row's started_at_ms
		// within the same hour still includes that hour bucket (matching Rust usage_hourly semantics).
		const latestRow = reqsPage.requests[0];
		const latestBucket = Math.floor(latestRow.started_at_ms / 3_600_000) * 3_600_000;
		const floorFromMs = latestRow.started_at_ms + 1_000;
		const floorToMs = Math.max(floorFromMs + 1_000, Date.now());
		const flooredRes = await handleMockGatewayApi(
			fakeEvent('GET', `inference/usage?from_ms=${floorFromMs}&to_ms=${floorToMs}`),
			'usage'
		);
		assert.equal(flooredRes.status, 200);
		const flooredUsage = (await flooredRes.json()) as GatewayUsageSummary;
		assert.ok(
			flooredUsage.buckets.some((b) => b.hour_bucket_ms === latestBucket),
			'usage query must floor from_ms to hour_bucket_ms matching Rust store/logs.rs'
		);

		const unknownUsageRes = await handleMockGatewayApi(
			fakeEvent('GET', 'inference/usage?model=_unknown'),
			'usage'
		);
		assert.equal(unknownUsageRes.status, 200);
		const unknownUsage = (await unknownUsageRes.json()) as GatewayUsageSummary;
		assert.ok(unknownUsage.totals.requests >= 1);
		assert.deepEqual(
			unknownUsage.top_models.map((m) => m.model),
			['_unknown']
		);
	} finally {
		if (origPrefix === undefined) delete process.env.CHALDEA_GATEWAY_MODEL_PREFIX;
		else process.env.CHALDEA_GATEWAY_MODEL_PREFIX = origPrefix;
		if (origLegacyPrefix === undefined) delete process.env.AURORA_GATEWAY_MODEL_PREFIX;
		else process.env.AURORA_GATEWAY_MODEL_PREFIX = origLegacyPrefix;
		if (origRetention === undefined) delete process.env.CHALDEA_GATEWAY_REQUEST_RETENTION_DAYS;
		else process.env.CHALDEA_GATEWAY_REQUEST_RETENTION_DAYS = origRetention;
		if (origLegacyRetention === undefined) delete process.env.AURORA_GATEWAY_REQUEST_RETENTION_DAYS;
		else process.env.AURORA_GATEWAY_REQUEST_RETENTION_DAYS = origLegacyRetention;
	}
});
