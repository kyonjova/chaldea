import assert from 'node:assert/strict';
import test from 'node:test';
import type { RequestEvent } from '@sveltejs/kit';
import { dispatchInferenceRoute } from './gateway.ts';
import { handleMockApi, resetMockForTests, setMockCrashForTests } from './mock.ts';
import { applyGatewayHooksUpdate } from './mock-settings.ts';
import auroraPackage from '../../../package.json' with { type: 'json' };

test.beforeEach(() => resetMockForTests());

async function waitForTerminalOperation() {
	for (let attempt = 0; attempt < 120; attempt += 1) {
		const res = await handleMockApi(fakeEvent('GET', 'operation'), 'operation');
		const body = (await res.json()) as { operation?: { state?: string } | null };
		if (body.operation && body.operation.state !== 'running') return body.operation;
		await new Promise((resolve) => setTimeout(resolve, 25));
	}
	throw new Error('mock operation did not reach a terminal state');
}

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

test('mock ephemeral group launch renders in snapshots without crashing and dry_run delete returns preview', async () => {
	// Launch an ephemeral (persistent: false) custom group that is NOT in customGroups/GROUP_DEFS.
	const launchRes = await handleMockApi(
		fakeEvent('POST', 'groups/launch', {
			name: 'custom-ephemeral',
			core: '/mnt/models/custom-core',
			nodes: ['spark-3'],
			port: 7781,
			persistent: false
		}),
		'groups/launch'
	);
	assert.equal(launchRes.status, 202);

	// Poll /api/cluster, /api/groups, /api/gateway — must not crash even with an ephemeral group.
	const clusterRes = await handleMockApi(fakeEvent('GET', 'cluster'), 'cluster');
	assert.equal(clusterRes.status, 200);
	const groupsRes = await handleMockApi(fakeEvent('GET', 'groups'), 'groups');
	assert.equal(groupsRes.status, 200);
	const gwRes = await handleMockApi(fakeEvent('GET', 'gateway'), 'gateway');
	assert.equal(gwRes.status, 200);

	// Cancel any in-flight mock operation so no background timers linger.
	await handleMockApi(fakeEvent('POST', 'operation/cancel', {}), 'operation/cancel');

	// dry_run delete must return a preview without requiring confirm or deleting anything.
	const dryRes = await handleMockApi(
		fakeEvent('POST', 'models/delete', {
			dir_name: 'DeepSeek-V4.1-Flash',
			target: 'models',
			dry_run: true
		}),
		'models/delete'
	);
	assert.equal(dryRes.status, 200);
	const dryBody = (await dryRes.json()) as {
		dry_run: boolean;
		action: string;
		dir_name: string;
		would_free_bytes: number;
		file_count: number;
		weight_files: number;
		sample_files: string[];
		warnings: string[];
	};
	assert.equal(dryBody.dry_run, true);
	assert.equal(dryBody.action, 'models_delete');
	assert.equal(dryBody.dir_name, 'DeepSeek-V4.1-Flash');
	assert.ok(dryBody.would_free_bytes > 0);
	assert.ok(dryBody.file_count > 0);
	assert.ok(Array.isArray(dryBody.sample_files) && dryBody.sample_files.length > 0);
	assert.ok(Array.isArray(dryBody.warnings));

	// Newly added mock endpoints return 200 with Uplink-aligned shapes.
	const readyRes = await handleMockApi(fakeEvent('GET', 'ready'), 'ready');
	assert.equal(readyRes.status, 200);
	const readyBody = (await readyRes.json()) as { status: string };
	assert.equal(readyBody.status, 'ok');
	const leaseRes = await handleMockApi(fakeEvent('GET', 'fleet/lease'), 'fleet/lease');
	assert.equal(leaseRes.status, 200);
	const leaseBody = (await leaseRes.json()) as { lease: unknown };
	assert.equal(leaseBody.lease, null);
	const promRes = await handleMockApi(fakeEvent('GET', 'metrics/prometheus'), 'metrics/prometheus');
	assert.equal(promRes.status, 200);
	const selfMetricsRes = await handleMockApi(
		fakeEvent('GET', 'self-metrics?format=json'),
		'self-metrics'
	);
	assert.equal(selfMetricsRes.status, 200);
	const selfJson = (await selfMetricsRes.json()) as { uptime_seconds: number };
	assert.ok(selfJson.uptime_seconds >= 1);
});

test('mock command builder passes --audio-voices-dir through', async () => {
	const res = await handleMockApi(
		fakeEvent('POST', 'groups/build-command', {
			core: '/home/operator/hyperflare/flare-cores/Qwen3-TTS-FLARE',
			nodes: ['spark-0'],
			name: 'qwen-tts',
			persistent: true,
			dry_run: true,
			audio_voices_dir: '/home/operator/flare-voices',
			sleep_on_idle: '30m',
			sleep_on_idle_level: 'auto',
			wake_on_request: true
		}),
		'groups/build-command'
	);
	assert.equal(res.status, 200);
	const body = (await res.json()) as { args: string[] };
	const idx = body.args.indexOf('--audio-voices-dir');
	assert.ok(idx >= 0, JSON.stringify(body.args));
	assert.equal(body.args[idx + 1], '/home/operator/flare-voices');
	const sleepIdx = body.args.indexOf('--sleep-on-idle');
	assert.ok(sleepIdx >= 0, JSON.stringify(body.args));
	assert.equal(body.args[sleepIdx + 1], '30m');
	assert.equal(body.args[body.args.indexOf('--sleep-on-idle-level') + 1], 'auto');
	assert.ok(body.args.includes('--wake-on-request'));
});

test('mock companion tool upgrade endpoints match documented Uplink rejection and success shapes', async () => {
	const toolsRes = await handleMockApi(fakeEvent('GET', 'tools?check_updates=1'), 'tools');
	assert.equal(toolsRes.status, 200);
	const body = (await toolsRes.json()) as {
		tools: {
			name: string;
			update_available: boolean | null;
			upgradeable: boolean;
			upgrade_hint?: string | null;
		}[];
	};
	const hf = body.tools.find((t) => t.name === 'hf');
	assert.ok(hf);
	assert.equal(hf.upgradeable, true);
	assert.equal(hf.update_available, true);
	const astrolabe = body.tools.find((t) => t.name === 'astrolabe');
	assert.ok(astrolabe);
	assert.equal(astrolabe.update_available, true);
	assert.equal(astrolabe.upgradeable, true);
	assert.equal(astrolabe.upgrade_hint, undefined, 'native updater needs no manual hint');
	// Without check_updates, unknown update fields are omitted like Uplink.
	const plainRes = await handleMockApi(fakeEvent('GET', 'tools'), 'tools');
	const plain = (await plainRes.json()) as { tools: { name: string }[] };
	for (const name of ['hf', 'astrolabe']) {
		const entry = plain.tools.find((t) => t.name === name) as Record<string, unknown>;
		assert.ok(entry, `missing ${name}`);
		for (const field of ['latest', 'update_available', 'upgrade_hint']) {
			assert.equal(field in entry, false, `${name} must omit ${field} without check_updates`);
		}
	}
	const flarePlain = plain.tools.find((t) => t.name === 'flare') as Record<string, unknown>;
	assert.equal('latest' in flarePlain, false);

	const hfUpgrade = await handleMockApi(fakeEvent('POST', 'tools/hf/upgrade'), 'tools/hf/upgrade');
	assert.equal(hfUpgrade.status, 200);
	const hfResult = (await hfUpgrade.json()) as {
		tool: string;
		previous_version: string;
		new_version: string;
	};
	assert.equal(hfResult.tool, 'hf');
	assert.equal(hfResult.new_version, 'version: 2.6.0');

	const afterRes = await handleMockApi(fakeEvent('GET', 'tools?check_updates=1'), 'tools');
	const after = (await afterRes.json()) as {
		tools: { name: string; update_available: boolean | null }[];
	};
	assert.equal(after.tools.find((t) => t.name === 'hf')?.update_available, false);

	// Astrolabe v0.1.2+ updates natively instead of invoking cargo.
	const astroUpgrade = await handleMockApi(
		fakeEvent('POST', 'tools/astrolabe/upgrade'),
		'tools/astrolabe/upgrade'
	);
	assert.equal(astroUpgrade.status, 200);
	const astroResult = (await astroUpgrade.json()) as {
		tool: string;
		previous_version: string;
		new_version: string;
		output: string;
	};
	assert.equal(astroResult.tool, 'astrolabe');
	assert.equal(astroResult.previous_version, 'astrolabe 0.1.6');
	assert.equal(astroResult.new_version, 'astrolabe 0.1.7');
	assert.match(astroResult.output, /Updated Astrolabe/);

	// Starting an hf download blocks the hf upgrade with 409 until cancelled.
	const started = await handleMockApi(
		fakeEvent('POST', 'downloads', {
			repository: 'org/model',
			revision: 'main',
			mode: 'hf',
			target: 'models'
		}),
		'downloads'
	);
	assert.equal(started.status, 202);
	const busyUpgrade = await handleMockApi(
		fakeEvent('POST', 'tools/hf/upgrade'),
		'tools/hf/upgrade'
	);
	assert.equal(busyUpgrade.status, 409);
	const cancelled = await handleMockApi(fakeEvent('POST', 'downloads/cancel'), 'downloads/cancel');
	assert.equal(cancelled.status, 202);
	for (let attempt = 0; attempt < 120; attempt += 1) {
		const res = await handleMockApi(fakeEvent('GET', 'downloads'), 'downloads');
		const body = (await res.json()) as { current?: { state?: string } | null };
		if (!body.current || body.current.state !== 'running') break;
		await new Promise((resolve) => setTimeout(resolve, 25));
	}

	// POST /api/services rejects HTTP-disallowed lifecycle fields, as Uplink does.
	const badSvc = await handleMockApi(
		fakeEvent('POST', 'services', {
			id: 'bad-svc',
			kind: 'http',
			driver: 'docker',
			url: 'http://192.0.2.20:8010',
			container: 'bad-svc',
			log: '/var/log/bad.log'
		}),
		'services'
	);
	assert.equal(badSvc.status, 400);
});

test('mock flare update clear refuses active jobs, clears finished jobs, and keeps job ids monotonic', async () => {
	const started = await handleMockApi(
		fakeEvent('POST', 'flare-update/start', { force: true }),
		'flare-update/start'
	);
	assert.equal(started.status, 202);
	const startedBody = (await started.json()) as { job: { id: number; state: string } };
	const firstId = startedBody.job.id;

	const activeClear = await handleMockApi(
		fakeEvent('POST', 'flare-update/clear'),
		'flare-update/clear'
	);
	assert.equal(activeClear.status, 409);

	const cancelled = await handleMockApi(
		fakeEvent('POST', 'flare-update/cancel'),
		'flare-update/cancel'
	);
	assert.equal(cancelled.status, 202);
	let finished = false;
	for (let attempt = 0; attempt < 50; attempt++) {
		const res = await handleMockApi(fakeEvent('GET', 'flare-update'), 'flare-update');
		const body = (await res.json()) as { job: { id: number; state: string } | null };
		if (body.job && ['succeeded', 'failed', 'cancelled'].includes(body.job.state)) {
			assert.equal(body.job.id, firstId);
			finished = true;
			break;
		}
		await new Promise((resolve) => setTimeout(resolve, 100));
	}
	assert.ok(finished, 'mock update should reach a terminal state after cancel');

	const cleared = await handleMockApi(
		fakeEvent('POST', 'flare-update/clear'),
		'flare-update/clear'
	);
	assert.equal(cleared.status, 200);
	const clearedBody = (await cleared.json()) as { cleared: boolean; job: null };
	assert.equal(clearedBody.cleared, true);
	assert.equal(clearedBody.job, null);
	const after = await handleMockApi(fakeEvent('GET', 'flare-update'), 'flare-update');
	const afterBody = (await after.json()) as { job: unknown };
	assert.equal(afterBody.job, null);
	const again = await handleMockApi(fakeEvent('POST', 'flare-update/clear'), 'flare-update/clear');
	assert.equal(again.status, 200);
	assert.deepEqual(await again.json(), { cleared: false, job: null });

	const restarted = await handleMockApi(
		fakeEvent('POST', 'flare-update/start', { force: true }),
		'flare-update/start'
	);
	assert.equal(restarted.status, 202);
	const restartedBody = (await restarted.json()) as { job: { id: number } };
	assert.equal(restartedBody.job.id, firstId + 1, 'cleared jobs must not reuse their id');
	await handleMockApi(fakeEvent('POST', 'flare-update/cancel'), 'flare-update/cancel');
});

test('mock gateway idle unload override validates requests and updates snapshot fields', async () => {
	type HotswapIdle = {
		idle_unload_minutes: number;
		idle_unload_minutes_config: number;
		idle_unload_minutes_override: number | null;
	};
	const readHotswap = async () => {
		const res = await handleMockApi(fakeEvent('GET', 'gateway'), 'gateway');
		assert.equal(res.status, 200);
		const body = (await res.json()) as { openai: { hotswap: HotswapIdle } };
		return body.openai.hotswap;
	};

	const before = await readHotswap();
	assert.equal(before.idle_unload_minutes, 30);
	assert.equal(before.idle_unload_minutes_config, 30);
	assert.equal(before.idle_unload_minutes_override, null);

	for (const bad of [
		{},
		{ idle_unload_minutes: 15, reset: true },
		{ idle_unload_minutes: 10081 },
		{ idle_unload_minutes: '15' },
		{ idle_unload_minutes: 15, extra: true },
		{ reset: 'yes' }
	]) {
		const res = await handleMockApi(
			fakeEvent('POST', 'gateway/idle-unload', bad),
			'gateway/idle-unload'
		);
		assert.equal(res.status, 400, JSON.stringify(bad));
	}

	const set45 = await handleMockApi(
		fakeEvent('POST', 'gateway/idle-unload', { idle_unload_minutes: 45 }),
		'gateway/idle-unload'
	);
	assert.equal(set45.status, 200);
	assert.deepEqual(await set45.json(), {
		idle_unload_minutes: 45,
		idle_unload_minutes_config: 30,
		idle_unload_minutes_override: 45
	});
	const afterSet = await readHotswap();
	assert.equal(afterSet.idle_unload_minutes, 45);
	assert.equal(afterSet.idle_unload_minutes_override, 45);

	// A runtime value of 0 disables idle unload without hiding the configured default.
	const set0 = await handleMockApi(
		fakeEvent('POST', 'gateway/idle-unload', { idle_unload_minutes: 0 }),
		'gateway/idle-unload'
	);
	assert.equal(set0.status, 200);
	assert.equal(((await set0.json()) as { idle_unload_minutes: number }).idle_unload_minutes, 0);
	assert.equal((await readHotswap()).idle_unload_minutes, 0);

	const reset = await handleMockApi(
		fakeEvent('POST', 'gateway/idle-unload', { reset: true }),
		'gateway/idle-unload'
	);
	assert.equal(reset.status, 200);
	assert.deepEqual(await reset.json(), {
		idle_unload_minutes: 30,
		idle_unload_minutes_config: 30,
		idle_unload_minutes_override: null
	});
	assert.equal((await readHotswap()).idle_unload_minutes_override, null);
});

test('mock sleep and wake operations toggle group sleep state and telemetry', async () => {
	const l1Res = await handleMockApi(
		fakeEvent('POST', 'groups/ds41f/sleep', { level: 1 }),
		'groups/ds41f/sleep'
	);
	assert.equal(l1Res.status, 400);
	const timeoutRes = await handleMockApi(
		fakeEvent('POST', 'groups/ds41f/sleep', { timeout_seconds: 0 }),
		'groups/ds41f/sleep'
	);
	assert.equal(timeoutRes.status, 400);

	const sleepRes = await handleMockApi(
		fakeEvent('POST', 'groups/ds41f/sleep', { level: 'auto' }),
		'groups/ds41f/sleep'
	);
	assert.equal(sleepRes.status, 202);
	const sleepBody = (await sleepRes.json()) as { operation: { kind: string } };
	assert.equal(sleepBody.operation.kind, 'sleep');
	await waitForTerminalOperation();

	let groupsRes = await handleMockApi(fakeEvent('GET', 'groups'), 'groups');
	let groupsBody = (await groupsRes.json()) as {
		groups: { name: string; launch?: { sleeping?: boolean; sleep_level?: number | null } | null }[];
	};
	let ds41f = groupsBody.groups.find((g) => g.name === 'ds41f');
	assert.equal(ds41f?.launch?.sleeping, true);
	assert.equal(ds41f?.launch?.sleep_level, 2);
	let metricsRes = await handleMockApi(fakeEvent('GET', 'metrics'), 'metrics');
	let metricsBody = (await metricsRes.json()) as {
		groups: Record<string, { sleeping?: boolean; sleep_level?: number | null }>;
	};
	assert.equal(metricsBody.groups.ds41f.sleeping, true);
	assert.equal(metricsBody.groups.ds41f.sleep_level, 2);

	const wakeRes = await handleMockApi(
		fakeEvent('POST', 'groups/ds41f/wake', {}),
		'groups/ds41f/wake'
	);
	assert.equal(wakeRes.status, 202);
	const wakeBody = (await wakeRes.json()) as { operation: { kind: string } };
	assert.equal(wakeBody.operation.kind, 'wake');
	await waitForTerminalOperation();
	groupsRes = await handleMockApi(fakeEvent('GET', 'groups'), 'groups');
	groupsBody = (await groupsRes.json()) as typeof groupsBody;
	ds41f = groupsBody.groups.find((g) => g.name === 'ds41f');
	assert.equal(ds41f?.launch?.sleeping, false);
	assert.equal(ds41f?.launch?.sleep_level, null);
});

test('mock API rejects malformed JSON request bodies with 400', async () => {
	const url = new URL('http://127.0.0.1:3000/api/settings');
	const event = {
		request: new Request(url, {
			method: 'POST',
			headers: { 'Content-Type': 'application/json' },
			body: '{"changes":'
		}),
		url
	} as unknown as RequestEvent;
	const res = await handleMockApi(event, 'settings');
	assert.equal(res.status, 400);
	const body = (await res.json()) as { error: string };
	assert.match(body.error, /invalid JSON/);
});

test('mock health and ready report the Aurora package version', async () => {
	for (const subpath of ['health', 'ready']) {
		const res = await handleMockApi(fakeEvent('GET', subpath), subpath);
		const body = (await res.json()) as { version?: string };
		assert.equal(body.version, auroraPackage.version, `${subpath} version`);
	}
});

test('mock settings endpoint exposes grouped schema and validates updates', async () => {
	const getRes = await handleMockApi(fakeEvent('GET', 'settings'), 'settings');
	assert.equal(getRes.status, 200);
	const view = (await getRes.json()) as {
		settings_path: string;
		restart_required: boolean;
		groups: {
			name: string;
			fields: { key: string; kind: string; value: unknown; configured: boolean }[];
		}[];
	};
	assert.equal(view.restart_required, true);
	assert.ok(view.groups.some((g) => g.name === 'Hotswap & Idle'));
	const hotswap = view.groups.find((g) => g.name === 'Hotswap & Idle');
	const action = hotswap?.fields.find((f) => f.key === 'openai.hotswap.idle_unload_action');
	assert.equal(action?.value, 'stop');
	const catalog = view.groups.find((g) => g.name === 'Catalog');
	const recipes = catalog?.fields.find((f) => f.key === 'catalog.recipes');
	const cores = catalog?.fields.find((f) => f.key === 'catalog.cores');
	assert.equal(recipes?.kind, 'table_list');
	assert.equal(cores?.kind, 'table_list');
	assert.ok(Array.isArray(recipes?.value) && (recipes.value as unknown[]).length === 2);

	const bad = await handleMockApi(
		fakeEvent('POST', 'settings', { changes: { 'notify.unknown': 'secret' } }),
		'settings'
	);
	assert.equal(bad.status, 400);
	const invalidChanges: [string, unknown][] = [
		['openai.max_body_bytes', 'not-a-number'],
		['ups.port', 70000],
		['quiet_hours.start_time', '25:99'],
		['catalog.recipes', [{ name: 'broken', branch: 'main' }]],
		[
			'catalog.cores',
			[
				{ name: 'duplicate', org: 'a' },
				{ name: 'duplicate', org: 'b' }
			]
		],
		['listen', '127.0.0.1:7575'],
		['ssh.nodes', 'not-an-object']
	];
	for (const [key, value] of invalidChanges) {
		const res = await handleMockApi(
			fakeEvent('POST', 'settings', { changes: { [key]: value } }),
			'settings'
		);
		assert.equal(res.status, 400, `${key} should be rejected: ${await res.text()}`);
	}

	const update = await handleMockApi(
		fakeEvent('POST', 'settings', {
			changes: {
				'openai.hotswap.idle_unload_action': 'sleep',
				'openai.hotswap.allowed_groups': ['qwen-a', 'glm-b']
			}
		}),
		'settings'
	);
	assert.equal(update.status, 200);
	const updated = (await update.json()) as { changed_keys: string[] };
	assert.deepEqual(updated.changed_keys, [
		'openai.hotswap.allowed_groups',
		'openai.hotswap.idle_unload_action'
	]);
	const afterRes = await handleMockApi(fakeEvent('GET', 'settings'), 'settings');
	const after = (await afterRes.json()) as typeof view;
	const afterHotswap = after.groups.find((g) => g.name === 'Hotswap & Idle');
	assert.equal(
		afterHotswap?.fields.find((f) => f.key === 'openai.hotswap.idle_unload_action')?.value,
		'sleep'
	);
	assert.equal(
		afterHotswap?.fields.find((f) => f.key === 'openai.hotswap.idle_unload_action')?.configured,
		true
	);
});

test('mock doctor includes read-only fabric checks when fabric mode is requested', async () => {
	const baseRes = await handleMockApi(fakeEvent('GET', 'doctor'), 'doctor');
	const base = (await baseRes.json()) as { checks: { name: string }[] };
	assert.ok(!base.checks.some((check) => check.name.startsWith('fabric-')));

	const fabricRes = await handleMockApi(
		fakeEvent('POST', 'doctor/fabric', { mode: 'ring,proxy' }),
		'doctor/fabric'
	);
	const fabric = (await fabricRes.json()) as { checks: { name: string }[] };
	assert.ok(fabric.checks.some((check) => check.name === 'fabric-discover'));
	assert.ok(fabric.checks.some((check) => check.name === 'fabric-check'));

	const invalidRes = await handleMockApi(
		fakeEvent('POST', 'doctor/fabric', { mode: 'bogus' }),
		'doctor/fabric'
	);
	const invalid = (await invalidRes.json()) as { checks: { name: string; status: string }[] };
	assert.ok(invalid.checks.some((check) => check.name === 'fabric' && check.status === 'warn'));

	const emptyRes = await handleMockApi(
		fakeEvent('POST', 'doctor/fabric', { mode: '' }),
		'doctor/fabric'
	);
	const empty = (await emptyRes.json()) as { checks: { name: string; status: string }[] };
	assert.ok(empty.checks.some((check) => check.name === 'fabric' && check.status === 'warn'));
});

test('mock health and ready expose instance_id and POST /api/system/restart gates busy work and rotates instance_id', async () => {
	const healthBefore = (await (
		await handleMockApi(fakeEvent('GET', 'health'), 'health')
	).json()) as { healthy: boolean; instance_id?: string };
	const readyBefore = (await (await handleMockApi(fakeEvent('GET', 'ready'), 'ready')).json()) as {
		healthy: boolean;
		instance_id?: string;
	};
	assert.equal(healthBefore.healthy, true);
	assert.ok(healthBefore.instance_id);
	assert.equal(readyBefore.instance_id, healthBefore.instance_id);

	// Unknown field rejected with 400.
	const badReq = await handleMockApi(
		fakeEvent('POST', 'system/restart', { bogus: true }),
		'system/restart'
	);
	assert.equal(badReq.status, 400);

	// Busy benchmark blocks non-forced restart with 409 + busy payload.
	const benchStart = await handleMockApi(
		fakeEvent('POST', 'benchmark', { suites: ['smoke'] }),
		'benchmark'
	);
	assert.equal(benchStart.status, 202);
	const busyRestart = await handleMockApi(
		fakeEvent('POST', 'system/restart', { force: false }),
		'system/restart'
	);
	assert.equal(busyRestart.status, 409);
	const busyBody = (await busyRestart.json()) as {
		error: string;
		busy: {
			lease: { owner: string; reason: string } | null;
			active_streams: number;
			active_video_jobs: number;
			hotswap_active: boolean;
		};
	};
	assert.equal(busyBody.busy.lease?.owner, 'benchmark');
	assert.equal(busyBody.busy.active_video_jobs, 0);
	assert.equal(busyBody.busy.hotswap_active, false);

	// Forced restart succeeds with 202 and rotates instance_id.
	const forced = await handleMockApi(
		fakeEvent('POST', 'system/restart', { force: true }),
		'system/restart'
	);
	assert.equal(forced.status, 202);
	const forcedBody = (await forced.json()) as {
		ok: boolean;
		mode: string;
		previous_instance_id: string;
	};
	assert.equal(forcedBody.ok, true);
	assert.equal(forcedBody.previous_instance_id, healthBefore.instance_id);

	const healthAfter = (await (
		await handleMockApi(fakeEvent('GET', 'health'), 'health')
	).json()) as { instance_id?: string };
	assert.ok(healthAfter.instance_id);
	assert.notEqual(healthAfter.instance_id, healthBefore.instance_id);

	// Cancel background mock benchmark so no timer lingers.
	await handleMockApi(fakeEvent('POST', 'benchmark/cancel', {}), 'benchmark/cancel');
});

test('mock POST /api/settings/notify/test supports draft, saved, and runtime sources and validates URLs', async () => {
	// Saved source succeeds using seeded DEMO_SETTINGS URL (redacted).
	const savedRes = await handleMockApi(
		fakeEvent('POST', 'settings/notify/test', { source: 'saved' }),
		'settings/notify/test'
	);
	assert.equal(savedRes.status, 200);
	const savedBody = (await savedRes.json()) as {
		ok: boolean;
		source: string;
		ntfy_url: string;
		latency_ms: number;
	};
	assert.equal(savedBody.ok, true);
	assert.equal(savedBody.source, 'saved');
	assert.equal(savedBody.ntfy_url, 'http://192.0.2.10:8080/<redacted>');
	assert.ok(savedBody.latency_ms > 0);

	// Draft source overrides URL without mutating saved settings.
	const draftRes = await handleMockApi(
		fakeEvent('POST', 'settings/notify/test', {
			source: 'draft',
			ntfy_url: 'https://198.51.100.50/secret-topic',
			token: 'tk_draft'
		}),
		'settings/notify/test'
	);
	assert.equal(draftRes.status, 200);
	const draftBody = (await draftRes.json()) as { source: string; ntfy_url: string };
	assert.equal(draftBody.source, 'draft');
	assert.equal(draftBody.ntfy_url, 'https://198.51.100.50/<redacted>');

	// Invalid draft URL (bad scheme, bare host, trailing slash) and Bearer-prefixed token rejected with 400.
	for (const badPayload of [
		{ source: 'draft', ntfy_url: 'ftp://198.51.100.50/topic' },
		{ source: 'draft', ntfy_url: 'https://198.51.100.50' },
		{ source: 'draft', ntfy_url: 'https://198.51.100.50/topic/' },
		{ source: 'draft', token: 'Bearer tk_prefixed' }
	]) {
		const badRes = await handleMockApi(
			fakeEvent('POST', 'settings/notify/test', badPayload),
			'settings/notify/test'
		);
		assert.equal(badRes.status, 400, JSON.stringify(badPayload));
	}

	// Clearing URL in draft returns 404.
	const clearedDraft = await handleMockApi(
		fakeEvent('POST', 'settings/notify/test', { source: 'draft', ntfy_url: '' }),
		'settings/notify/test'
	);
	assert.equal(clearedDraft.status, 404);

	// Saving a new URL updates 'saved' immediately, while 'runtime' reflects it only after restart.
	const saveNew = await handleMockApi(
		fakeEvent('POST', 'settings', {
			changes: { 'notify.ntfy_url': 'https://203.0.113.5/new-topic' }
		}),
		'settings'
	);
	assert.equal(saveNew.status, 200);
	const runtimeBeforeRestart = (await (
		await handleMockApi(
			fakeEvent('POST', 'settings/notify/test', { source: 'runtime' }),
			'settings/notify/test'
		)
	).json()) as { ntfy_url: string };
	assert.equal(runtimeBeforeRestart.ntfy_url, 'http://192.0.2.10:8080/<redacted>');

	await handleMockApi(fakeEvent('POST', 'system/restart', { force: true }), 'system/restart');
	const runtimeAfterRestart = (await (
		await handleMockApi(
			fakeEvent('POST', 'settings/notify/test', { source: 'runtime' }),
			'settings/notify/test'
		)
	).json()) as { ntfy_url: string };
	assert.equal(runtimeAfterRestart.ntfy_url, 'https://203.0.113.5/<redacted>');
});

test('mock settings gateway_hooks preserves readonly command hooks and env headers, and supports astrolabe fields', async () => {
	const initialRes = await handleMockApi(fakeEvent('GET', 'settings'), 'settings');
	assert.equal(initialRes.status, 200);
	const initial = (await initialRes.json()) as {
		groups: {
			name: string;
			fields: { key: string; kind: string; value: unknown }[];
		}[];
	};
	const hooksGroup = initial.groups.find((g) => g.name === 'Gateway Hooks');
	const hooksField = hooksGroup?.fields.find((f) => f.key === 'gateway_hooks');
	assert.equal(hooksField?.kind, 'gateway_hooks');
	const initialHooks = hooksField?.value as {
		name: string;
		kind: string;
		readonly: boolean;
		header_envs: string[];
		token_env: string | null;
	}[];
	assert.ok(
		initialHooks.some(
			(h) => h.name === 'bifrost-refresh' && h.header_envs.includes('Authorization')
		)
	);
	assert.ok(
		initialHooks.some((h) => h.name === 'local-sync' && h.kind === 'command' && h.readonly)
	);

	// Rejects forbidden command/env fields on HTTP POST /api/settings.
	const badHook = await handleMockApi(
		fakeEvent('POST', 'settings', {
			changes: {
				gateway_hooks: [{ name: 'evil', url: 'http://192.0.2.10:8080/x', command: ['/bin/sh'] }]
			}
		}),
		'settings'
	);
	assert.equal(badHook.status, 400);

	// Rejects name collision with preserved readonly command hook.
	const collideCmd = await handleMockApi(
		fakeEvent('POST', 'settings', {
			changes: {
				gateway_hooks: [{ name: 'local-sync', url: 'http://192.0.2.10:8080/x' }]
			}
		}),
		'settings'
	);
	assert.equal(collideCmd.status, 400);

	// Rejects '#' in gateway hook names (reserved for duplicate disambiguation).
	const hashNameRes = await handleMockApi(
		fakeEvent('POST', 'settings', {
			changes: {
				gateway_hooks: [{ name: 'bifrost#2', url: 'http://192.0.2.10:8080/x' }]
			}
		}),
		'settings'
	);
	assert.equal(hashNameRes.status, 400);
	const hashNameBody = (await hashNameRes.json()) as { error: string };
	assert.ok(hashNameBody.error.includes("Gateway hook name must not contain '#'"));

	// Accepts '#' and up to 72 bytes in original_name, while rejecting >72 bytes.
	const tooLongOrigRes = await handleMockApi(
		fakeEvent('POST', 'settings', {
			changes: {
				gateway_hooks: [
					{
						original_name: `${'a'.repeat(71)}#2`,
						name: 'bifrost-clean',
						url: 'http://192.0.2.10:8080/x'
					}
				]
			}
		}),
		'settings'
	);
	assert.equal(tooLongOrigRes.status, 400);

	const disambiguatedOrig = `${'a'.repeat(64)}#2`;
	const renameDisambiguated = applyGatewayHooksUpdate(
		[
			{
				name: disambiguatedOrig,
				enabled: true,
				kind: 'webhook',
				readonly: false,
				url: 'http://192.0.2.23:8080/old',
				method: 'POST',
				payload: 'empty',
				timeout_seconds: 10,
				has_token: true,
				token_env: null,
				header_envs: ['Authorization'],
				inline_headers: [],
				command_summary: null
			}
		],
		[
			{
				original_name: disambiguatedOrig,
				name: 'bifrost-disambiguated-renamed',
				enabled: true,
				url: 'http://192.0.2.23:8080/new',
				method: 'POST',
				payload: 'empty',
				timeout_seconds: 10
			}
		]
	);
	assert.equal(renameDisambiguated.rows.length, 1);
	assert.equal(renameDisambiguated.rows[0].name, 'bifrost-disambiguated-renamed');
	assert.equal(renameDisambiguated.rows[0].has_token, true);
	assert.deepEqual(renameDisambiguated.rows[0].header_envs, ['Authorization']);

	// Valid webhook update + rename preserves header_envs, sets has_token, and keeps readonly command hook.
	const updateRes = await handleMockApi(
		fakeEvent('POST', 'settings', {
			changes: {
				gateway_hooks: [
					{
						original_name: 'bifrost-refresh',
						name: 'bifrost-v2',
						enabled: true,
						url: 'http://192.0.2.23:8080/v2/refresh',
						method: 'PUT',
						payload: 'empty',
						timeout_seconds: 20,
						token: 'inline-secret'
					}
				],
				'astrolabe.output_dir': '/var/lib/chaldea/artifacts',
				'astrolabe.timeout_seconds': 2400
			}
		}),
		'settings'
	);
	assert.equal(updateRes.status, 200);
	const updated = (await updateRes.json()) as {
		changed_keys: string[];
		settings: {
			groups: { name: string; fields: { key: string; value: unknown }[] }[];
		};
	};
	assert.deepEqual(updated.changed_keys, [
		'astrolabe.output_dir',
		'astrolabe.timeout_seconds',
		'gateway_hooks'
	]);
	const afterHooks = updated.settings.groups
		.find((g) => g.name === 'Gateway Hooks')
		?.fields.find((f) => f.key === 'gateway_hooks')?.value as {
		name: string;
		kind: string;
		readonly: boolean;
		has_token: boolean;
		header_envs: string[];
	}[];
	const bifrost = afterHooks.find((h) => h.name === 'bifrost-v2');
	assert.ok(bifrost);
	assert.equal(bifrost.has_token, true);
	assert.deepEqual(bifrost.header_envs, ['Authorization']);
	assert.ok(afterHooks.some((h) => h.name === 'local-sync' && h.kind === 'command' && h.readonly));

	const astrolabeFields = updated.settings.groups.find(
		(g) => g.name === 'Astrolabe Benchmarks'
	)?.fields;
	assert.equal(
		astrolabeFields?.find((f) => f.key === 'astrolabe.output_dir')?.value,
		'/var/lib/chaldea/artifacts'
	);
	assert.equal(astrolabeFields?.find((f) => f.key === 'astrolabe.timeout_seconds')?.value, 2400);

	// HTTP POST /api/settings accepts '#' and up to 72 bytes in original_name.
	const acceptedOrigRes = await handleMockApi(
		fakeEvent('POST', 'settings', {
			changes: {
				gateway_hooks: [
					{
						original_name: disambiguatedOrig,
						name: 'bifrost-v3',
						enabled: true,
						url: 'http://192.0.2.23:8080/v3/refresh',
						method: 'POST',
						payload: 'empty',
						timeout_seconds: 15
					}
				]
			}
		}),
		'settings'
	);
	assert.equal(acceptedOrigRes.status, 200);
});

test('mock benchmark artifacts download serves sandbox headers, rejects traversal, and history includes timings', async () => {
	const benchRes = await handleMockApi(fakeEvent('GET', 'benchmark'), 'benchmark');
	assert.equal(benchRes.status, 200);
	const bench = (await benchRes.json()) as {
		history: {
			artifacts?: { name: string; kind: string; bytes: number }[];
			parsed?: { timings?: { samples: number; prompt_ms_p50?: number } | null } | null;
		}[];
	};
	assert.ok(bench.history[0].artifacts && bench.history[0].artifacts.length > 0);
	assert.equal(bench.history[0].artifacts[0].name, 'tetris-ds41f.html');
	assert.ok((bench.history[0].parsed?.timings?.samples ?? 0) > 0);

	const artRes = await handleMockApi(
		fakeEvent('GET', 'benchmark/artifacts/tetris-ds41f.html'),
		'benchmark/artifacts/tetris-ds41f.html'
	);
	assert.equal(artRes.status, 200);
	assert.equal(artRes.headers.get('content-type'), 'application/octet-stream');
	assert.equal(
		artRes.headers.get('content-disposition'),
		'attachment; filename="tetris-ds41f.html"'
	);
	assert.equal(artRes.headers.get('x-content-type-options'), 'nosniff');
	assert.equal(artRes.headers.get('content-security-policy'), 'sandbox');
	const html = await artRes.text();
	assert.match(html, /<!doctype html>/i);

	for (const bad of ['../etc/passwd', '..%2Fetc%2Fpasswd', 'sub/file.html', '..']) {
		const res = await handleMockApi(
			fakeEvent('GET', `benchmark/artifacts/${bad}`),
			`benchmark/artifacts/${bad}`
		);
		assert.equal(res.status, 400, `traversal ${bad} should return 400`);
	}
	const missing = await handleMockApi(
		fakeEvent('GET', 'benchmark/artifacts/missing.html'),
		'benchmark/artifacts/missing.html'
	);
	assert.equal(missing.status, 404);
});

test('mock POST /api/groups/crash/dismiss clears last_crash and is idempotent', async () => {
	setMockCrashForTests({
		group: 'ds41f',
		launch: 'ds41f-crash-1',
		model: 'DeepSeek-V4.1-Flash-1017',
		exit: 137,
		likely_oom: true,
		reason: 'killed (SIGKILL / OOM)',
		at: Date.now()
	});

	const before = (await (await handleMockApi(fakeEvent('GET', 'groups'), 'groups')).json()) as {
		last_crash: { group: string } | null;
	};
	assert.equal(before.last_crash?.group, 'ds41f');

	const dismiss1 = await handleMockApi(
		fakeEvent('POST', 'groups/crash/dismiss', {}),
		'groups/crash/dismiss'
	);
	assert.equal(dismiss1.status, 200);
	assert.deepEqual(await dismiss1.json(), { cleared: true });

	const after = (await (await handleMockApi(fakeEvent('GET', 'groups'), 'groups')).json()) as {
		last_crash: unknown;
	};
	assert.equal(after.last_crash, null);

	const dismiss2 = await handleMockApi(
		fakeEvent('POST', 'groups/crash/dismiss', {}),
		'groups/crash/dismiss'
	);
	assert.equal(dismiss2.status, 200);
	assert.deepEqual(await dismiss2.json(), { cleared: false });
});

test('mock command builder validates and emits --core-parameter entries and blocks them in extra_args', async () => {
	const baseSpec = {
		core: '/home/operator/hyperflare/flare-cores/DeepSeek-V4.1-Flash-1017-FLARE',
		nodes: ['spark-0'],
		name: 'param-test',
		persistent: true,
		dry_run: true
	};

	// Valid entries: sorted by name with last-wins deduplication and FP32 formatting.
	const okRes = await handleMockApi(
		fakeEvent('POST', 'groups/build-command', {
			...baseSpec,
			core_parameters: [
				{ name: 'z_scale', value: 1.5 },
				{ name: 'alpha.weight-1', value: 0.25 },
				{ name: 'z_scale', value: 3.5 },
				{ name: '_neg_zero', value: -0.0 }
			]
		}),
		'groups/build-command'
	);
	assert.equal(okRes.status, 200);
	const okBody = (await okRes.json()) as { args: string[]; command: string };
	const emitted: string[] = [];
	for (let i = 0; i < okBody.args.length; i += 1) {
		if (okBody.args[i] === '--core-parameter') {
			emitted.push(okBody.args[i + 1]);
		}
	}
	assert.deepEqual(emitted, ['_neg_zero=0', 'alpha.weight-1=0.25', 'z_scale=3.5']);

	// Invalid names rejected.
	for (const badName of ['', '   ', '-leading-dash', 'bad=name', 'has space', 'a'.repeat(65)]) {
		const res = await handleMockApi(
			fakeEvent('POST', 'groups/build-command', {
				...baseSpec,
				core_parameters: [{ name: badName, value: 1.0 }]
			}),
			'groups/build-command'
		);
		assert.equal(res.status, 400, `expected invalid name '${badName}' to fail`);
	}

	// Non-finite / FP32 overflow / non-number values rejected.
	for (const badVal of [1e40, -1e40, null, '3.5']) {
		const res = await handleMockApi(
			fakeEvent('POST', 'groups/build-command', {
				...baseSpec,
				core_parameters: [{ name: 'guidance_scale', value: badVal }]
			}),
			'groups/build-command'
		);
		assert.equal(res.status, 400, `expected invalid value '${String(badVal)}' to fail`);
	}

	// >64 entries rejected.
	const tooMany = Array.from({ length: 65 }, (_, i) => ({ name: `p${i}`, value: i }));
	const tooManyRes = await handleMockApi(
		fakeEvent('POST', 'groups/build-command', {
			...baseSpec,
			core_parameters: tooMany
		}),
		'groups/build-command'
	);
	assert.equal(tooManyRes.status, 400);

	// --core-parameter blocked in extra_args (both split and inline forms).
	for (const extra of [
		['--core-parameter', 'guidance_scale=3.5'],
		['--core-parameter=guidance_scale=3.5']
	]) {
		const res = await handleMockApi(
			fakeEvent('POST', 'groups/build-command', {
				...baseSpec,
				extra_args: extra
			}),
			'groups/build-command'
		);
		assert.equal(res.status, 400, `expected extra_args ${JSON.stringify(extra)} to fail`);
	}
});

test('mock metrics include v0.7.7 request_metrics on serving groups', async () => {
	const res = await handleMockApi(fakeEvent('GET', 'metrics'), 'metrics');
	assert.equal(res.status, 200);
	const body = (await res.json()) as {
		groups: Record<
			string,
			{
				detail?: {
					request_metrics?: {
						ttft_seconds?: { count: number; p50?: number; p95?: number } | null;
						tpot_seconds?: { p50?: number } | null;
						e2e_seconds?: { p50?: number } | null;
						prefix_cache_token_hit_rate?: number | null;
						cache_lookup_tokens_total: number;
						cache_reused_tokens_total: number;
						parked_requests: number;
						admission_rejections_total: number;
						output_limited_total: number;
					} | null;
				} | null;
			}
		>;
	};
	const rm = body.groups.ds41f?.detail?.request_metrics;
	assert.ok(rm, 'serving mock group ds41f should expose detail.request_metrics');
	assert.ok((rm.ttft_seconds?.count ?? 0) > 0);
	assert.ok((rm.ttft_seconds?.p50 ?? 0) > 0);
	assert.ok((rm.ttft_seconds?.p95 ?? 0) >= (rm.ttft_seconds?.p50 ?? 0));
	assert.ok((rm.tpot_seconds?.p50 ?? 0) > 0);
	assert.ok((rm.e2e_seconds?.p50 ?? 0) > 0);
	assert.ok((rm.prefix_cache_token_hit_rate ?? 0) > 0);
	assert.ok(rm.cache_lookup_tokens_total > 0);
	assert.ok(rm.cache_reused_tokens_total > 0);
	assert.equal(rm.parked_requests, 0);
	assert.equal(rm.admission_rejections_total, 0);
	assert.equal(rm.output_limited_total, 1);
});

test('mock gateway and settings expose wake_sleeping_groups and wake counters', async () => {
	const gwBeforeRes = await handleMockApi(fakeEvent('GET', 'gateway'), 'gateway');
	assert.equal(gwBeforeRes.status, 200);
	const gwBefore = (await gwBeforeRes.json()) as {
		openai: {
			hotswap: {
				wake_sleeping_groups: boolean;
				counters: {
					wakes_succeeded: number;
					wakes_failed: number;
					wakes_coalesced: number;
				};
			};
		};
	};
	assert.equal(gwBefore.openai.hotswap.wake_sleeping_groups, false);
	assert.equal(gwBefore.openai.hotswap.counters.wakes_succeeded, 0);
	assert.equal(gwBefore.openai.hotswap.counters.wakes_failed, 0);
	assert.equal(gwBefore.openai.hotswap.counters.wakes_coalesced, 0);

	const settingsRes = await handleMockApi(fakeEvent('GET', 'settings'), 'settings');
	assert.equal(settingsRes.status, 200);
	const settings = (await settingsRes.json()) as {
		groups: { name: string; fields: { key: string; kind: string; value: unknown }[] }[];
	};
	const hotswapGroup = settings.groups.find((g) => g.name === 'Hotswap & Idle');
	const wakeField = hotswapGroup?.fields.find(
		(f) => f.key === 'openai.hotswap.wake_sleeping_groups'
	);
	assert.equal(wakeField?.kind, 'bool');
	assert.equal(wakeField?.value, false);

	const saveRes = await handleMockApi(
		fakeEvent('POST', 'settings', {
			changes: { 'openai.hotswap.wake_sleeping_groups': true }
		}),
		'settings'
	);
	assert.equal(saveRes.status, 200);

	const restartRes = await handleMockApi(
		fakeEvent('POST', 'system/restart', { force: true }),
		'system/restart'
	);
	assert.equal(restartRes.status, 202);

	const gwAfterRes = await handleMockApi(fakeEvent('GET', 'gateway'), 'gateway');
	assert.equal(gwAfterRes.status, 200);
	const gwAfter = (await gwAfterRes.json()) as typeof gwBefore;
	assert.equal(gwAfter.openai.hotswap.wake_sleeping_groups, true);
});

test('mock command builder and launch validate allow_origins and block --allow-origin in extra_args', async () => {
	const baseSpec = {
		core: '/home/operator/hyperflare/flare-cores/DeepSeek-V4.1-Flash-1017-FLARE',
		nodes: ['spark-0'],
		name: 'origin-test',
		persistent: true,
		dry_run: true
	};

	const okRes = await handleMockApi(
		fakeEvent('POST', 'groups/build-command', {
			...baseSpec,
			allow_origins: [
				'HTTPS://WebUI.Example.COM:8443',
				'http://192.0.2.10:3000',
				'http://[2001:db8::1]:8080'
			]
		}),
		'groups/build-command'
	);
	assert.equal(okRes.status, 200);
	const okBody = (await okRes.json()) as { args: string[]; command: string };
	const emitted: string[] = [];
	for (let i = 0; i < okBody.args.length; i += 1) {
		if (okBody.args[i] === '--allow-origin') emitted.push(okBody.args[i + 1]);
	}
	assert.deepEqual(emitted, [
		'https://webui.example.com:8443',
		'http://192.0.2.10:3000',
		'http://[2001:db8::1]:8080'
	]);

	// Valid dry-run launch emits --allow-origin too.
	const launchOk = await handleMockApi(
		fakeEvent('POST', 'groups/launch', {
			...baseSpec,
			allow_origins: ['https://chat.example.com']
		}),
		'groups/launch'
	);
	assert.equal(launchOk.status, 200);
	const launchBody = (await launchOk.json()) as { args: string[] };
	assert.equal(
		launchBody.args[launchBody.args.indexOf('--allow-origin') + 1],
		'https://chat.example.com'
	);

	// Invalid origins rejected across build-command and launch.
	for (const badOrigin of [
		'',
		'null',
		'NULL',
		'*',
		'https://*.example.com',
		'https://example.com/path',
		'https://example.com?a=1',
		'https://example.com#frag',
		'https://user@example.com',
		'ws://example.com:8080',
		'http://example.com:0',
		'https://example.com:99999',
		'http://bad host'
	]) {
		const res = await handleMockApi(
			fakeEvent('POST', 'groups/build-command', {
				...baseSpec,
				allow_origins: [badOrigin]
			}),
			'groups/build-command'
		);
		assert.equal(res.status, 400, `expected invalid allow_origin '${badOrigin}' to fail`);
	}

	// Duplicate origins rejected (case-insensitively after canonicalization).
	const dupRes = await handleMockApi(
		fakeEvent('POST', 'groups/launch', {
			...baseSpec,
			allow_origins: ['https://example.com', 'HTTPS://EXAMPLE.COM']
		}),
		'groups/launch'
	);
	assert.equal(dupRes.status, 400);

	// More than 16 origins rejected.
	const tooMany = Array.from({ length: 17 }, (_, i) => `https://host-${i}.example.com`);
	const tooManyRes = await handleMockApi(
		fakeEvent('POST', 'groups/build-command', {
			...baseSpec,
			allow_origins: tooMany
		}),
		'groups/build-command'
	);
	assert.equal(tooManyRes.status, 400);

	// Raw --allow-origin blocked in extra_args.
	for (const extra of [
		['--allow-origin', 'https://example.com'],
		['--allow-origin=https://example.com']
	]) {
		const res = await handleMockApi(
			fakeEvent('POST', 'groups/build-command', {
				...baseSpec,
				extra_args: extra
			}),
			'groups/build-command'
		);
		assert.equal(res.status, 400, `expected extra_args ${JSON.stringify(extra)} to fail`);
	}
});

test('mock POST /api/groups/plan previews single-host plans, honors memory_limit, and rejects multi-node', async () => {
	// Rejects multi-node plans with 400.
	const multiRes = await handleMockApi(
		fakeEvent('POST', 'groups/plan', {
			core: 'nvidia/Qwen3.8-Flash-Next-FP4-Local',
			nodes: ['spark-0', 'spark-1']
		}),
		'groups/plan'
	);
	assert.equal(multiRes.status, 400);

	// Default single-host plan selects resident deployment.
	const defaultRes = await handleMockApi(
		fakeEvent('POST', 'groups/plan', {
			core: 'nvidia/Qwen3.8-Flash-Next-FP4-Local',
			nodes: ['spark-0'],
			persistent: true,
			port: 7777,
			allow_origins: ['https://chat.example.com']
		}),
		'groups/plan'
	);
	assert.equal(defaultRes.status, 200);
	const defaultPlan = (await defaultRes.json()) as {
		node: string;
		command: string;
		deployment: string | null;
		candidates: { id: string; selected: boolean; reason: string | null }[];
		estimates: {
			pool_bytes: number | null;
			concurrency: number | null;
			device_kv_tokens: number | null;
			host_kv_tokens: number | null;
		};
		concurrency_reason?: string | null;
		memory_class?: string | null;
		raw: Record<string, unknown>;
	};
	assert.equal(defaultPlan.node, 'spark-0');
	assert.equal(defaultPlan.deployment, 'gb10-tp1-resident');
	assert.match(defaultPlan.command, /^flare plan .* --offline .*--json$/);
	assert.ok(!defaultPlan.command.includes('--persistent'));
	assert.ok(!defaultPlan.command.includes('--port'));
	assert.ok(!defaultPlan.command.includes('--allow-origin'));
	assert.ok(defaultPlan.candidates.some((c) => c.id === 'gb10-tp1-resident' && c.selected));
	assert.ok((defaultPlan.estimates.pool_bytes ?? 0) > 0);
	assert.ok((defaultPlan.estimates.device_kv_tokens ?? 0) > 0);
	assert.equal(defaultPlan.memory_class, 'unified');
	assert.ok(
		typeof defaultPlan.concurrency_reason === 'string' && defaultPlan.concurrency_reason.length > 0
	);
	assert.ok(Array.isArray(defaultPlan.raw.deployment_candidates));
	assert.ok(Array.isArray(defaultPlan.raw.ranks));

	// Supports `greedy` and fractional memory_limit values (e.g. `0.85`).
	const greedyRes = await handleMockApi(
		fakeEvent('POST', 'groups/plan', {
			core: 'nvidia/Qwen3.8-Flash-Next-FP4-Local',
			node: 'spark-0',
			memory_limit: 'greedy'
		}),
		'groups/plan'
	);
	assert.equal(greedyRes.status, 200);
	const greedyPlan = (await greedyRes.json()) as typeof defaultPlan;
	assert.equal(greedyPlan.deployment, 'gb10-tp1-resident');
	assert.ok(greedyPlan.command.includes('--memory-limit=greedy'));

	const fracRes = await handleMockApi(
		fakeEvent('POST', 'groups/plan', {
			core: 'nvidia/Qwen3.8-Flash-Next-FP4-Local',
			node: 'spark-0',
			memory_limit: '0.85'
		}),
		'groups/plan'
	);
	assert.equal(fracRes.status, 200);
	const fracPlan = (await fracRes.json()) as typeof defaultPlan;
	assert.equal(fracPlan.deployment, 'gb10-tp1-resident');
	assert.ok(fracPlan.command.includes('--memory-limit=0.85'));

	// Tight memory_limit switches from resident to pool deployment with rejection reason.
	const limitedRes = await handleMockApi(
		fakeEvent('POST', 'groups/plan', {
			core: 'nvidia/Qwen3.8-Flash-Next-FP4-Local',
			node: 'spark-2',
			memory_limit: '64G',
			lossless_kv_compression: 'gpu'
		}),
		'groups/plan'
	);
	assert.equal(limitedRes.status, 200);
	const limitedPlan = (await limitedRes.json()) as typeof defaultPlan;
	assert.equal(limitedPlan.node, 'spark-2');
	assert.equal(limitedPlan.deployment, 'gb10-tp1-pool');
	assert.ok(limitedPlan.command.includes('--memory-limit=64G'));
	const rejectedResident = limitedPlan.candidates.find((c) => c.id === 'gb10-tp1-resident');
	assert.ok(rejectedResident && rejectedResident.selected === false);
	assert.ok(rejectedResident.reason && rejectedResident.reason.includes('64'));

	// Negative headroom memory_limit (e.g. "-20G") and MTP flags mirror Uplink topology.rs.
	const headroomRes = await handleMockApi(
		fakeEvent('POST', 'groups/plan', {
			core: 'nvidia/Qwen3.8-Flash-Next-FP4-Local',
			node: 'spark-0',
			memory_limit: '-20G',
			mtp_draft_tokens: 4,
			mtp_adaptive_verification: false,
			mtp_adaptive_verification_alpha: 1.5,
			embedding_table_storage: 'disk',
			embedding_table_cache_size: '32G',
			embedding_table_workers: 4,
			sleep_on_idle: '30m',
			sleep_on_idle_level: 'auto'
		}),
		'groups/plan'
	);
	assert.equal(headroomRes.status, 200);
	const headroomPlan = (await headroomRes.json()) as typeof defaultPlan;
	assert.equal(headroomPlan.deployment, 'gb10-tp1-resident');
	assert.ok(headroomPlan.command.includes('--memory-limit=-20G'));
	assert.ok(headroomPlan.command.includes('--mtp-draft-tokens 4'));
	assert.ok(headroomPlan.command.includes('--no-mtp-adaptive-verification'));
	assert.ok(headroomPlan.command.includes('--mtp-adaptive-verification-alpha 1.5'));
	assert.ok(headroomPlan.command.includes('--embedding-table-workers 4'));
	assert.ok(headroomPlan.command.includes('--sleep-on-idle 30m'));

	// Large negative headroom leaves <72 GiB budget and switches to pool deployment.
	const tightHeadroomRes = await handleMockApi(
		fakeEvent('POST', 'groups/plan', {
			core: 'nvidia/Qwen3.8-Flash-Next-FP4-Local',
			node: 'spark-0',
			memory_limit: '-60G',
			mtp_adaptive_verification: true
		}),
		'groups/plan'
	);
	assert.equal(tightHeadroomRes.status, 200);
	const tightHeadroomPlan = (await tightHeadroomRes.json()) as typeof defaultPlan;
	assert.equal(tightHeadroomPlan.deployment, 'gb10-tp1-pool');
	assert.ok(tightHeadroomPlan.command.includes('--mtp-adaptive-verification'));

	// Invalid policy flags rejected with 400 matching Uplink validation.
	for (const badPayload of [
		{ core: 'nvidia/Qwen3.8-Flash-Next-FP4-Local', sleep_on_idle: '0m' },
		{ core: 'nvidia/Qwen3.8-Flash-Next-FP4-Local', sleep_on_idle: 'bogus' },
		{ core: 'nvidia/Qwen3.8-Flash-Next-FP4-Local', sleep_on_idle_level: '3' },
		{ core: 'nvidia/Qwen3.8-Flash-Next-FP4-Local', embedding_table_workers: 3 },
		{ core: 'nvidia/Qwen3.8-Flash-Next-FP4-Local', embedding_table_cache_size: '-16G' },
		{ core: 'nvidia/Qwen3.8-Flash-Next-FP4-Local', mtp_draft_tokens: 17 },
		{ core: 'nvidia/Qwen3.8-Flash-Next-FP4-Local', mtp_adaptive_verification_alpha: 0 },
		{ core: 'nvidia/Qwen3.8-Flash-Next-FP4-Local', mtp_adaptive_verification_alpha: 11 }
	]) {
		const res = await handleMockApi(fakeEvent('POST', 'groups/plan', badPayload), 'groups/plan');
		assert.equal(
			res.status,
			400,
			`expected invalid plan payload ${JSON.stringify(badPayload)} to fail`
		);
	}
});

test('mock POST /api/catalog/cores/describe validates core and returns reasoning_effort metadata', async () => {
	for (const badCore of ['', '-bad', '../escape', '/etc/passwd', 'bad;cmd']) {
		const res = await handleMockApi(
			fakeEvent('POST', 'catalog/cores/describe', { core: badCore }),
			'catalog/cores/describe'
		);
		assert.equal(res.status, 400, `expected invalid core '${badCore}' to fail`);
	}

	// Reasoning core returns declared reasoning_effort vocabulary.
	const reasoningRes = await handleMockApi(
		fakeEvent('POST', 'catalog/cores/describe', {
			core: 'local-inference-lab/DeepSeek-V4.1-Flash-1017-FLARE@gb10'
		}),
		'catalog/cores/describe'
	);
	assert.equal(reasoningRes.status, 200);
	const reasoningBody = (await reasoningRes.json()) as {
		core: string;
		node: string;
		deployment: string | null;
		deployments: string[];
		reasoning: Record<string, unknown> | null;
		reasoning_effort: { values: string[]; default_value: string | null } | null;
		speech: Record<string, unknown> | null;
		raw: Record<string, unknown>;
	};
	assert.equal(reasoningBody.core, 'local-inference-lab/DeepSeek-V4.1-Flash-1017-FLARE@gb10');
	assert.equal(reasoningBody.node, 'spark-0');
	assert.ok(reasoningBody.deployments.length >= 1);
	assert.deepEqual(reasoningBody.reasoning_effort, {
		values: ['low', 'high', 'xhigh', 'max'],
		default_value: 'high'
	});
	assert.ok(reasoningBody.reasoning && typeof reasoningBody.reasoning === 'object');

	// Non-reasoning core returns null reasoning_effort.
	const nonReasoningRes = await handleMockApi(
		fakeEvent('POST', 'catalog/cores/describe', {
			core: '/home/operator/hyperflare/flare-cores/Qwen3-TTS-FLARE',
			node: 'spark-1'
		}),
		'catalog/cores/describe'
	);
	assert.equal(nonReasoningRes.status, 200);
	const nonReasoningBody = (await nonReasoningRes.json()) as typeof reasoningBody;
	assert.equal(nonReasoningBody.node, 'spark-1');
	assert.equal(nonReasoningBody.reasoning_effort, null);
	assert.ok(nonReasoningBody.speech && typeof nonReasoningBody.speech === 'object');
});

test('mock /api/inference/* via dispatchInferenceRoute simulates virtual keys, filtered requests pagination, and usage rollups', async () => {
	const origMock = process.env.AURORA_MOCK;
	try {
		process.env.AURORA_MOCK = '1';

		// handleMockApi itself does not dispatch inference/* routes (proxyToUplink rejects them before mock).
		const unreachableMockRes = await handleMockApi(
			fakeEvent('GET', 'inference/status'),
			'inference/status'
		);
		assert.equal(unreachableMockRes.status, 501);

		const statusRes = await dispatchInferenceRoute(fakeEvent('GET', 'inference/status'), 'status');
		assert.equal(statusRes.status, 200);
		const status = (await statusRes.json()) as {
			state: string;
			active_keys: number;
			total_keys: number;
		};
		assert.equal(status.state, 'running');
		assert.ok(status.total_keys >= 3);

		const createdRes = await dispatchInferenceRoute(
			fakeEvent('POST', 'inference/keys', { name: 'mock-suite-key', notes: 'integration test' }),
			'keys'
		);
		assert.equal(createdRes.status, 201);
		const created = (await createdRes.json()) as {
			key: { id: string; name: string; enabled: boolean; revoked_at_ms: number | null };
			secret: string;
		};
		assert.equal(created.key.name, 'mock-suite-key');
		assert.ok(created.secret.startsWith('sk-chaldea-vk_'));

		const rotatedRes = await dispatchInferenceRoute(
			fakeEvent('POST', `inference/keys/${created.key.id}/rotate`, {}),
			`keys/${created.key.id}/rotate`
		);
		assert.equal(rotatedRes.status, 200);
		const rotated = (await rotatedRes.json()) as { secret: string };
		assert.notEqual(rotated.secret, created.secret);

		const revokedRes = await dispatchInferenceRoute(
			fakeEvent('DELETE', `inference/keys/${created.key.id}`),
			`keys/${created.key.id}`
		);
		assert.equal(revokedRes.status, 200);

		const reqsRes = await dispatchInferenceRoute(
			fakeEvent('GET', 'inference/requests?limit=2&protocol=continuations'),
			'requests'
		);
		assert.equal(reqsRes.status, 200);
		const reqs = (await reqsRes.json()) as {
			requests: Array<{ protocol: string; cached_tokens: number | null }>;
			next_cursor: string | null;
		};
		assert.equal(reqs.requests.length, 2);
		assert.ok(reqs.requests.every((r) => r.protocol === 'continuations'));
		assert.ok(reqs.next_cursor !== null);

		const usageRes = await dispatchInferenceRoute(fakeEvent('GET', 'inference/usage'), 'usage');
		assert.equal(usageRes.status, 200);
		const usage = (await usageRes.json()) as {
			totals: { requests: number; cached_tokens: number };
			top_keys: Array<{ key_id: string; key_name: string | null; key_prefix: string | null }>;
		};
		assert.ok(usage.totals.requests > 0);
		assert.ok(usage.totals.cached_tokens > 0);
		assert.ok(usage.top_keys.every((k) => k.key_name !== null && k.key_prefix !== null));
	} finally {
		if (origMock === undefined) delete process.env.AURORA_MOCK;
		else process.env.AURORA_MOCK = origMock;
	}
});

test('mock /api/cluster and /api/metrics include Orbit NodeAgentInfo on reachable nodes', async () => {
	const clusterRes = await handleMockApi(fakeEvent('GET', 'cluster'), 'cluster');
	assert.equal(clusterRes.status, 200);
	const clusterBody = (await clusterRes.json()) as {
		nodes: Array<{
			name: string;
			agent?: {
				cli_version?: string;
				os?: string;
				arch?: string;
				instance_id?: string;
				self_update: boolean;
				roce_transport: boolean;
			};
		}>;
	};
	assert.ok(clusterBody.nodes.length >= 4);
	for (const node of clusterBody.nodes) {
		assert.ok(node.agent, `${node.name} must expose Orbit agent telemetry`);
		assert.equal(node.agent.cli_version, '0.8.0');
		assert.equal(node.agent.os, 'linux');
		assert.equal(node.agent.arch, 'aarch64');
		assert.equal(node.agent.instance_id, `inst-${node.name}`);
		assert.equal(node.agent.self_update, true);
		assert.equal(node.agent.roce_transport, true);
	}

	const metricsRes = await handleMockApi(fakeEvent('GET', 'metrics'), 'metrics');
	assert.equal(metricsRes.status, 200);
	const metricsBody = (await metricsRes.json()) as {
		nodes: Record<string, { agent?: { cli_version?: string; roce_transport: boolean } }>;
	};
	assert.equal(metricsBody.nodes['spark-0']?.agent?.cli_version, '0.8.0');
	assert.equal(metricsBody.nodes['spark-0']?.agent?.roce_transport, true);
});

test('mock /api/flare-update supports release channel config, start, verify, and rejects partial nodes', async () => {
	// Invalid target_version rejected on config.
	const badVerConfig = await handleMockApi(
		fakeEvent('POST', 'flare-update/config', {
			channel: 'release',
			target_version: 'not-a-semver!'
		}),
		'flare-update/config'
	);
	assert.equal(badVerConfig.status, 400);

	// Persist release channel + pinned target_version.
	const saveCfg = await handleMockApi(
		fakeEvent('POST', 'flare-update/config', {
			channel: 'release',
			target_version: 'v0.7.12'
		}),
		'flare-update/config'
	);
	assert.equal(saveCfg.status, 200);
	const savedBody = (await saveCfg.json()) as {
		config: { channel: string; target_version: string | null };
	};
	assert.equal(savedBody.config.channel, 'release');
	assert.equal(savedBody.config.target_version, 'v0.7.12');

	// Release channel refuses per-node subsets with 400.
	const partialStart = await handleMockApi(
		fakeEvent('POST', 'flare-update/start', {
			channel: 'release',
			nodes: ['spark-0'],
			force: true
		}),
		'flare-update/start'
	);
	assert.equal(partialStart.status, 400);

	// Release channel start completes and updates node versions & release parity cleanly.
	const started = await handleMockApi(
		fakeEvent('POST', 'flare-update/start', {
			channel: 'release',
			target_version: 'v0.7.12',
			force: true
		}),
		'flare-update/start'
	);
	assert.equal(started.status, 202);
	const startedBody = (await started.json()) as {
		job: { id: number; target: { channel: string; target_version: string | null } };
	};
	assert.equal(startedBody.job.target.channel, 'release');
	assert.equal(startedBody.job.target.target_version, 'v0.7.12');

	type ReleaseSnap = {
		job: { state: string } | null;
		parity: {
			channel?: string;
			parity_ok: boolean;
			remote?: unknown;
			nodes: Record<
				string,
				{ core_sha?: string | null; flare_version?: string | null; agent_state?: string | null }
			>;
		} | null;
	};
	let finalSnap: ReleaseSnap | null = null;
	for (let attempt = 0; attempt < 60; attempt += 1) {
		const res = await handleMockApi(fakeEvent('GET', 'flare-update'), 'flare-update');
		const body = (await res.json()) as ReleaseSnap;
		if (body.job && ['succeeded', 'failed', 'cancelled'].includes(body.job.state)) {
			finalSnap = body;
			break;
		}
		await new Promise((resolve) => setTimeout(resolve, 40));
	}
	assert.ok(finalSnap, 'release update should reach a terminal state');
	assert.equal(finalSnap.job?.state, 'succeeded');
	assert.equal(finalSnap.parity?.channel, 'release');
	assert.equal(finalSnap.parity?.parity_ok, true);
	assert.equal(finalSnap.parity?.remote, null);
	assert.equal(finalSnap.parity?.nodes['spark-0']?.core_sha, undefined);
	assert.equal(finalSnap.parity?.nodes['spark-0']?.flare_version, '0.7.12');
	assert.equal(finalSnap.parity?.nodes['spark-0']?.agent_state, 'active');

	// Verify in release mode passes without core_sha and reflects the upgraded version.
	const verifyRes = await handleMockApi(
		fakeEvent('POST', 'flare-update/verify', { channel: 'release' }),
		'flare-update/verify'
	);
	assert.equal(verifyRes.status, 200);
	const verifyBody = (await verifyRes.json()) as {
		parity: {
			channel: string;
			parity_ok: boolean;
			remote: unknown;
			nodes: Record<string, { core_sha?: string | null; flare_version?: string | null }>;
		};
	};
	assert.equal(verifyBody.parity.channel, 'release');
	assert.equal(verifyBody.parity.parity_ok, true);
	assert.equal(verifyBody.parity.remote, null);
	assert.equal(verifyBody.parity.nodes['spark-0']?.core_sha, undefined);
	assert.equal(verifyBody.parity.nodes['spark-0']?.flare_version, '0.7.12');

	// Node agent telemetry reflects the upgraded version too.
	const clusterAfter = (await (
		await handleMockApi(fakeEvent('GET', 'cluster'), 'cluster')
	).json()) as { nodes: Array<{ name: string; agent?: { cli_version?: string } }> };
	assert.equal(clusterAfter.nodes[0]?.agent?.cli_version, '0.7.12');
});

test('mock GET /api/catalog/models/search filters by hardware/query and validates parameters', async () => {
	// Default empty query filters for the mock 4-node GB10 cluster and hides GB300-only entries.
	const defaultRes = await handleMockApi(
		fakeEvent('GET', 'catalog/models/search'),
		'catalog/models/search'
	);
	assert.equal(defaultRes.status, 200);
	const defaultBody = (await defaultRes.json()) as {
		supported: boolean;
		platform: string;
		tensor_parallel: number;
		topology: string;
		filtered: boolean;
		hidden: number;
		models: Array<{ id: string }>;
	};
	assert.equal(defaultBody.supported, true);
	assert.equal(defaultBody.platform, 'gb10');
	assert.equal(defaultBody.tensor_parallel, 4);
	assert.equal(defaultBody.topology, 'multi-host');
	assert.equal(defaultBody.filtered, true);
	assert.ok(defaultBody.hidden >= 1);
	assert.ok(defaultBody.models.some((m) => m.id === 'NVIDIA/Qwen3.8-Next-FLARE'));
	assert.ok(!defaultBody.models.some((m) => m.id === 'NVIDIA/Llama-4-Behemoth-GB300-FLARE'));

	// all=true reveals hardware-incompatible models.
	const allRes = await handleMockApi(
		fakeEvent('GET', 'catalog/models/search?all=true'),
		'catalog/models/search'
	);
	assert.equal(allRes.status, 200);
	const allBody = (await allRes.json()) as typeof defaultBody;
	assert.equal(allBody.filtered, false);
	assert.equal(allBody.hidden, 0);
	assert.ok(allBody.models.some((m) => m.id === 'NVIDIA/Llama-4-Behemoth-GB300-FLARE'));

	// Query filtering matches substring case-insensitively.
	const qRes = await handleMockApi(
		fakeEvent('GET', 'catalog/models/search?q=Nemotron'),
		'catalog/models/search'
	);
	assert.equal(qRes.status, 200);
	const qBody = (await qRes.json()) as typeof defaultBody & { query?: string };
	assert.equal(qBody.query, 'Nemotron');
	assert.equal(qBody.models.length, 1);
	assert.equal(qBody.models[0].id, 'NVIDIA/Nemotron-3.5-Super-FLARE');

	// Explicit tp=1&topology=multi-host must return 400 (mirroring Uplink).
	const badCombo = await handleMockApi(
		fakeEvent('GET', 'catalog/models/search?tp=1&topology=multi-host'),
		'catalog/models/search'
	);
	assert.equal(badCombo.status, 400);

	// Invalid tp, topology, and control characters in q return 400.
	for (const qs of [
		'tp=0',
		'tp=65',
		'topology=ring',
		'all=maybe',
		`q=${encodeURIComponent('bad\nquery')}`
	]) {
		const res = await handleMockApi(
			fakeEvent('GET', `catalog/models/search?${qs}`),
			'catalog/models/search'
		);
		assert.equal(res.status, 400, `expected 400 for query '${qs}'`);
	}
});

test('mock POST /api/flare-update/verify honors one-run target_version and rejects release node subsets', async () => {
	// Save a pinned default that differs from the installed release version (0.8.0).
	const cfgRes = await handleMockApi(
		fakeEvent('POST', 'flare-update/config', {
			channel: 'release',
			target_version: 'v0.7.12'
		}),
		'flare-update/config'
	);
	assert.equal(cfgRes.status, 200);

	// Matching one-run target_version overrides the saved default and passes parity.
	const matchRes = await handleMockApi(
		fakeEvent('POST', 'flare-update/verify', {
			channel: 'release',
			target_version: 'v0.8.0'
		}),
		'flare-update/verify'
	);
	assert.equal(matchRes.status, 200);
	const matchBody = (await matchRes.json()) as {
		parity: { channel: string; parity_ok: boolean; mismatches: string[] };
	};
	assert.equal(matchBody.parity.channel, 'release');
	assert.equal(matchBody.parity.parity_ok, true);
	assert.equal(matchBody.parity.mismatches.length, 0);

	// Mismatching one-run target_version reports per-node drift.
	const mismatchRes = await handleMockApi(
		fakeEvent('POST', 'flare-update/verify', {
			channel: 'release',
			target_version: 'v0.9.0'
		}),
		'flare-update/verify'
	);
	assert.equal(mismatchRes.status, 200);
	const mismatchBody = (await mismatchRes.json()) as {
		parity: { channel: string; parity_ok: boolean; mismatches: string[] };
	};
	assert.equal(mismatchBody.parity.parity_ok, false);
	assert.ok(mismatchBody.parity.mismatches.length >= 4);
	assert.match(mismatchBody.parity.mismatches[0], /0\.9\.0/);

	// Invalid target_version returns 400.
	const badVer = await handleMockApi(
		fakeEvent('POST', 'flare-update/verify', {
			channel: 'release',
			target_version: 'not-semver!'
		}),
		'flare-update/verify'
	);
	assert.equal(badVer.status, 400);

	// Release channel refuses per-node subsets with 400.
	const partialVerify = await handleMockApi(
		fakeEvent('POST', 'flare-update/verify', {
			channel: 'release',
			nodes: ['spark-0']
		}),
		'flare-update/verify'
	);
	assert.equal(partialVerify.status, 400);
});

test('mock parses request bodies once without cloning and cleans up unified log subscribers on disconnect', async () => {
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

	// 2. Unified log subscriber/closer map: append reaches live stream, disconnect removes entry cleanly
	const logRes = await handleMockApi(fakeEvent('GET', 'groups/ds41f/logs'), 'groups/ds41f/logs');
	assert.equal(logRes.status, 200);
	const reader = logRes.body?.getReader();
	assert.ok(reader);
	const decoder = new TextDecoder();

	const firstChunk = await reader.read();
	assert.equal(firstChunk.done, false);
	assert.ok(decoder.decode(firstChunk.value).includes('event: line'));

	const marker = '[mock-unit-test] live-log-line';
	const appendRes = await handleMockApi(
		fakeEvent('POST', 'mock/logs/append', { group: 'ds41f', line: marker }),
		'mock/logs/append'
	);
	assert.equal(appendRes.status, 200);
	const appendBody = (await appendRes.json()) as { ok: boolean };
	assert.equal(appendBody.ok, true);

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

	const disc1Res = await handleMockApi(
		fakeEvent('POST', 'mock/logs/disconnect', { group: 'ds41f' }),
		'mock/logs/disconnect'
	);
	assert.equal(disc1Res.status, 200);
	assert.deepEqual(await disc1Res.json(), { disconnected: 1 });
	const afterClose = await reader.read();
	assert.equal(afterClose.done, true);

	const disc2Res = await handleMockApi(
		fakeEvent('POST', 'mock/logs/disconnect', { group: 'ds41f' }),
		'mock/logs/disconnect'
	);
	assert.equal(disc2Res.status, 200);
	assert.deepEqual(await disc2Res.json(), { disconnected: 0 });
});
