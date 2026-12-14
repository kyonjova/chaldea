import assert from 'node:assert/strict';
import test from 'node:test';
import type { RequestEvent } from '@sveltejs/kit';
import { handleMockApi } from './mock.ts';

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
	const selfMetricsRes = await handleMockApi(fakeEvent('GET', 'self-metrics?format=json'), 'self-metrics');
	assert.equal(selfMetricsRes.status, 200);
	const selfJson = (await selfMetricsRes.json()) as { uptime_seconds: number };
	assert.ok(selfJson.uptime_seconds >= 1);
});
