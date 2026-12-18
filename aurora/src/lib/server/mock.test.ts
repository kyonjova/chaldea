import assert from 'node:assert/strict';
import test from 'node:test';
import type { RequestEvent } from '@sveltejs/kit';
import { handleMockApi, resetMockForTests } from './mock.ts';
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
