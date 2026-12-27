import assert from 'node:assert/strict';
import fs from 'node:fs';
import path from 'node:path';
import test from 'node:test';
import { fileURLToPath } from 'node:url';
import type { RequestEvent } from '@sveltejs/kit';
import type {
	GatewayRequestsPage,
	GatewayStatus,
	GatewayUsageSummary,
	VirtualKeyRecord,
	VirtualKeySecretResponse
} from '../types.ts';
import {
	dispatchInferenceRoute,
	GATEWAY_BRIDGE_SYMBOL,
	isLoopbackAdminUrl,
	proxyGatewayAdmin,
	validateGatewayKeyId,
	type GatewayBridgeState
} from './gateway.ts';
import { resetMockForTests } from './mock.ts';

function fakeEvent(method: string, urlPath: string, body?: unknown): RequestEvent {
	const url = new URL(`http://127.0.0.1:3000${urlPath}`);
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

function setBridge(state: GatewayBridgeState | undefined): void {
	const globalRecord = globalThis as Record<PropertyKey, unknown>;
	if (state === undefined) {
		delete globalRecord[GATEWAY_BRIDGE_SYMBOL];
	} else {
		globalRecord[GATEWAY_BRIDGE_SYMBOL] = {
			getState: () => ({ ...state })
		};
	}
}

test('gateway bridge returns clean standby and degraded responses without leaking tokens', async () => {
	const origMock = process.env.AURORA_MOCK;
	const origUrl = process.env.CHALDEA_GATEWAY_ADMIN_URL;
	const origToken = process.env.CHALDEA_GATEWAY_ADMIN_TOKEN;
	const origPrefix = process.env.CHALDEA_GATEWAY_MODEL_PREFIX;
	const origLegacyPrefix = process.env.AURORA_GATEWAY_MODEL_PREFIX;
	const origRetention = process.env.CHALDEA_GATEWAY_REQUEST_RETENTION_DAYS;
	const origLegacyRetention = process.env.AURORA_GATEWAY_REQUEST_RETENTION_DAYS;
	try {
		delete process.env.AURORA_MOCK;
		delete process.env.CHALDEA_GATEWAY_ADMIN_URL;
		delete process.env.CHALDEA_GATEWAY_ADMIN_TOKEN;
		delete process.env.CHALDEA_GATEWAY_MODEL_PREFIX;
		process.env.AURORA_GATEWAY_MODEL_PREFIX = 'fleet/';
		delete process.env.CHALDEA_GATEWAY_REQUEST_RETENTION_DAYS;
		process.env.AURORA_GATEWAY_REQUEST_RETENTION_DAYS = '0';
		setBridge({
			mode: 'standby',
			adminUrl: null,
			adminToken: null,
			listenAddr: null,
			lastError: null,
			restartCount: 0
		});

		const standbyStatus = await proxyGatewayAdmin(
			fakeEvent('GET', '/api/inference/status'),
			'status',
			{ isStatus: true }
		);
		assert.equal(standbyStatus.status, 200);
		const standbyBody = (await standbyStatus.json()) as GatewayStatus;
		assert.equal(standbyBody.state, 'standby');
		assert.equal(standbyBody.listen_addr, null);
		assert.equal(standbyBody.active_keys, 0);
		assert.equal(standbyBody.model_prefix, 'fleet/');
		assert.equal(standbyBody.retention_days, 0);

		const standbyKeys = await proxyGatewayAdmin(fakeEvent('GET', '/api/inference/keys'), 'keys');
		assert.equal(standbyKeys.status, 503);

		setBridge({
			mode: 'degraded',
			adminUrl: null,
			adminToken: null,
			listenAddr: null,
			lastError: 'chaldea-gateway exited unexpectedly (exit code 1)',
			restartCount: 2
		});

		const degradedStatus = await proxyGatewayAdmin(
			fakeEvent('GET', '/api/inference/status'),
			'status',
			{ isStatus: true }
		);
		assert.equal(degradedStatus.status, 200);
		const degradedBody = (await degradedStatus.json()) as GatewayStatus;
		assert.equal(degradedBody.state, 'degraded');
		assert.equal(degradedBody.restart_count, 2);
		assert.match(degradedBody.last_error ?? '', /exited unexpectedly/);

		const degradedKeys = await proxyGatewayAdmin(fakeEvent('GET', '/api/inference/keys'), 'keys');
		assert.equal(degradedKeys.status, 503);
	} finally {
		setBridge(undefined);
		if (origMock === undefined) delete process.env.AURORA_MOCK;
		else process.env.AURORA_MOCK = origMock;
		if (origUrl === undefined) delete process.env.CHALDEA_GATEWAY_ADMIN_URL;
		else process.env.CHALDEA_GATEWAY_ADMIN_URL = origUrl;
		if (origToken === undefined) delete process.env.CHALDEA_GATEWAY_ADMIN_TOKEN;
		else process.env.CHALDEA_GATEWAY_ADMIN_TOKEN = origToken;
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

test('gateway bridge reads globalThis state per request across respawns and supports external env fallback', async () => {
	const origFetch = globalThis.fetch;
	const origMock = process.env.AURORA_MOCK;
	const origUrl = process.env.CHALDEA_GATEWAY_ADMIN_URL;
	const origToken = process.env.CHALDEA_GATEWAY_ADMIN_TOKEN;
	const seenCalls: Array<{ url: string; token: string | null }> = [];
	try {
		delete process.env.AURORA_MOCK;
		delete process.env.CHALDEA_GATEWAY_ADMIN_URL;
		delete process.env.CHALDEA_GATEWAY_ADMIN_TOKEN;

		globalThis.fetch = (async (input: RequestInfo | URL, init?: RequestInit) => {
			const url = typeof input === 'string' ? input : input.toString();
			const headers = new Headers(init?.headers);
			seenCalls.push({ url, token: headers.get('x-chaldea-admin-token') });
			return new Response(JSON.stringify({ keys: [] }), {
				status: 200,
				headers: { 'Content-Type': 'application/json' }
			});
		}) as unknown as typeof fetch;

		let currentState: GatewayBridgeState = {
			mode: 'running',
			adminUrl: 'http://127.0.0.1:41001',
			adminToken: 'tok-first-secret',
			listenAddr: '0.0.0.0:3001',
			lastError: null,
			restartCount: 0
		};
		(globalThis as Record<PropertyKey, unknown>)[GATEWAY_BRIDGE_SYMBOL] = {
			getState: () => ({ ...currentState })
		};

		const firstRes = await proxyGatewayAdmin(
			fakeEvent('GET', '/api/inference/keys?limit=10'),
			'keys'
		);
		assert.equal(firstRes.status, 200);

		// Simulate post-boot respawn updating ephemeral port and token on the same bridge.
		currentState = {
			mode: 'running',
			adminUrl: 'http://127.0.0.1:41002',
			adminToken: 'tok-second-secret',
			listenAddr: '0.0.0.0:3001',
			lastError: null,
			restartCount: 1
		};

		const secondRes = await proxyGatewayAdmin(fakeEvent('GET', '/api/inference/keys'), 'keys');
		assert.equal(secondRes.status, 200);

		assert.deepEqual(seenCalls, [
			{ url: 'http://127.0.0.1:41001/admin/keys?limit=10', token: 'tok-first-secret' },
			{ url: 'http://127.0.0.1:41002/admin/keys', token: 'tok-second-secret' }
		]);

		// External env fallback when globalThis bridge is absent (e.g. vite dev).
		setBridge(undefined);
		process.env.CHALDEA_GATEWAY_ADMIN_URL = 'http://127.0.0.1:42000';
		process.env.CHALDEA_GATEWAY_ADMIN_TOKEN = 'ext-secret-token';
		const extRes = await proxyGatewayAdmin(fakeEvent('GET', '/api/inference/keys'), 'keys');
		assert.equal(extRes.status, 200);
		assert.deepEqual(seenCalls[2], {
			url: 'http://127.0.0.1:42000/admin/keys',
			token: 'ext-secret-token'
		});

		// Fetch failure never leaks admin token or loopback URL.
		globalThis.fetch = (async () => {
			throw new Error('ECONNREFUSED http://127.0.0.1:42000 token=ext-secret-token');
		}) as unknown as typeof fetch;
		const errRes = await proxyGatewayAdmin(fakeEvent('GET', '/api/inference/keys'), 'keys');
		assert.equal(errRes.status, 503);
		const errText = await errRes.text();
		assert.ok(!errText.includes('ext-secret-token'));
		assert.ok(!errText.includes('42000'));
	} finally {
		setBridge(undefined);
		globalThis.fetch = origFetch;
		if (origMock === undefined) delete process.env.AURORA_MOCK;
		else process.env.AURORA_MOCK = origMock;
		if (origUrl === undefined) delete process.env.CHALDEA_GATEWAY_ADMIN_URL;
		else process.env.CHALDEA_GATEWAY_ADMIN_URL = origUrl;
		if (origToken === undefined) delete process.env.CHALDEA_GATEWAY_ADMIN_TOKEN;
		else process.env.CHALDEA_GATEWAY_ADMIN_TOKEN = origToken;
	}
});

test('validateGatewayKeyId rejects traversal and malformed IDs', () => {
	assert.equal(validateGatewayKeyId('vk_abc123XYZ-'), true);
	for (const bad of ['', '..', '../keys', 'a/b', 'a?b=1', 'a%2fb', 'a'.repeat(65)]) {
		assert.equal(validateGatewayKeyId(bad), false, `expected invalid key id '${bad}'`);
	}
});

test('AURORA_MOCK=1 gateway simulator supports full key CRUD, rotate, revoke, requests cursor pagination, and usage with gRPC continuations', async () => {
	const origMock = process.env.AURORA_MOCK;
	try {
		process.env.AURORA_MOCK = '1';
		resetMockForTests();

		// Status
		const statusRes = await proxyGatewayAdmin(fakeEvent('GET', '/api/inference/status'), 'status', {
			isStatus: true
		});
		assert.equal(statusRes.status, 200);
		const status = (await statusRes.json()) as GatewayStatus;
		assert.equal(status.state, 'running');
		assert.ok(status.total_keys >= 2);
		assert.ok(status.active_keys >= 1);
		assert.equal(status.retention_days, 30);

		// List keys (never leaks secret or secret_hash)
		const keysRes = await proxyGatewayAdmin(fakeEvent('GET', '/api/inference/keys'), 'keys');
		assert.equal(keysRes.status, 200);
		const keysPayload = (await keysRes.json()) as { keys: VirtualKeyRecord[] };
		assert.ok(keysPayload.keys.length >= 2);
		for (const key of keysPayload.keys) {
			assert.equal('secret' in key, false);
			assert.equal('secret_hash' in key, false);
			assert.equal(key.key_prefix, `sk-chaldea-vk_${key.id}`);
		}

		// Create key (validation + 201)
		const badCreate = await proxyGatewayAdmin(
			fakeEvent('POST', '/api/inference/keys', { name: '   ' }),
			'keys'
		);
		assert.equal(badCreate.status, 400);

		const createdRes = await proxyGatewayAdmin(
			fakeEvent('POST', '/api/inference/keys', { name: 'ci-runner', notes: 'nightly evals' }),
			'keys'
		);
		assert.equal(createdRes.status, 201);
		const created = (await createdRes.json()) as VirtualKeySecretResponse;
		assert.equal(created.key.name, 'ci-runner');
		assert.equal(created.key.notes, 'nightly evals');
		assert.equal(created.key.enabled, true);
		assert.equal(created.key.revoked_at_ms, null);
		assert.match(created.secret, /^sk-chaldea-vk_[A-Za-z0-9_-]+_[A-Za-z0-9_-]+$/);

		// Patch key
		const patchedRes = await proxyGatewayAdmin(
			fakeEvent('PATCH', `/api/inference/keys/${created.key.id}`, {
				name: 'ci-runner-v2',
				enabled: false
			}),
			`keys/${created.key.id}`
		);
		assert.equal(patchedRes.status, 200);
		const patched = (await patchedRes.json()) as { key: VirtualKeyRecord };
		assert.equal(patched.key.name, 'ci-runner-v2');
		assert.equal(patched.key.enabled, false);

		// Rotate key
		const rotatedRes = await proxyGatewayAdmin(
			fakeEvent('POST', `/api/inference/keys/${created.key.id}/rotate`),
			`keys/${created.key.id}/rotate`
		);
		assert.equal(rotatedRes.status, 200);
		const rotated = (await rotatedRes.json()) as VirtualKeySecretResponse;
		assert.notEqual(rotated.secret, created.secret);
		assert.ok(rotated.key.rotated_at_ms !== null);

		// Revoke key (DELETE), then subsequent PATCH/rotate must 409
		const revokedRes = await proxyGatewayAdmin(
			fakeEvent('DELETE', `/api/inference/keys/${created.key.id}`),
			`keys/${created.key.id}`
		);
		assert.equal(revokedRes.status, 200);
		const revoked = (await revokedRes.json()) as { key: VirtualKeyRecord };
		assert.equal(revoked.key.enabled, false);
		assert.ok(revoked.key.revoked_at_ms !== null);

		const patchRevoked = await proxyGatewayAdmin(
			fakeEvent('PATCH', `/api/inference/keys/${created.key.id}`, { enabled: true }),
			`keys/${created.key.id}`
		);
		assert.equal(patchRevoked.status, 409);

		const rotateRevoked = await proxyGatewayAdmin(
			fakeEvent('POST', `/api/inference/keys/${created.key.id}/rotate`),
			`keys/${created.key.id}/rotate`
		);
		assert.equal(rotateRevoked.status, 409);

		// Missing key returns 404
		const missingRes = await proxyGatewayAdmin(
			fakeEvent('DELETE', '/api/inference/keys/does_not_exist'),
			'keys/does_not_exist'
		);
		assert.equal(missingRes.status, 404);

		// Requests pagination & filters (including gRPC continuations KV reuse)
		const page1Res = await proxyGatewayAdmin(
			fakeEvent('GET', '/api/inference/requests?limit=3'),
			'requests'
		);
		assert.equal(page1Res.status, 200);
		const page1 = (await page1Res.json()) as GatewayRequestsPage;
		assert.equal(page1.requests.length, 3);
		assert.ok(page1.next_cursor, 'expected cursor for next page');
		assert.match(page1.next_cursor, /^\d+:\d+$/);

		const page2Res = await proxyGatewayAdmin(
			fakeEvent(
				'GET',
				`/api/inference/requests?limit=3&cursor=${encodeURIComponent(page1.next_cursor)}`
			),
			'requests'
		);
		assert.equal(page2Res.status, 200);
		const page2 = (await page2Res.json()) as GatewayRequestsPage;
		assert.ok(page2.requests.length > 0);
		const page1Ids = new Set(page1.requests.map((r) => r.id));
		for (const item of page2.requests) {
			assert.equal(page1Ids.has(item.id), false, 'cursor page must not overlap previous page');
		}

		const badCursor = await proxyGatewayAdmin(
			fakeEvent('GET', '/api/inference/requests?cursor=not-a-cursor'),
			'requests'
		);
		assert.equal(badCursor.status, 400);

		const grpcRes = await proxyGatewayAdmin(
			fakeEvent('GET', '/api/inference/requests?protocol=continuations'),
			'requests'
		);
		assert.equal(grpcRes.status, 200);
		const grpcPage = (await grpcRes.json()) as GatewayRequestsPage;
		assert.ok(grpcPage.requests.length >= 2, 'must include gRPC continuations fixtures');
		assert.ok(
			grpcPage.requests.some((r) => (r.cached_tokens ?? 0) > 0),
			'gRPC continuations fixtures must demonstrate KV-cache token reuse'
		);

		const errorsRes = await proxyGatewayAdmin(
			fakeEvent('GET', '/api/inference/requests?errors_only=true'),
			'requests'
		);
		assert.equal(errorsRes.status, 200);
		const errorsPage = (await errorsRes.json()) as GatewayRequestsPage;
		assert.ok(errorsPage.requests.length >= 1);
		assert.ok(errorsPage.requests.every((r) => r.status >= 400 || r.error_code !== null));

		// Protocol parity for responses and media fixtures
		const responsesRes = await proxyGatewayAdmin(
			fakeEvent('GET', '/api/inference/requests?protocol=responses'),
			'requests'
		);
		assert.equal(responsesRes.status, 200);
		const responsesPage = (await responsesRes.json()) as GatewayRequestsPage;
		assert.ok(responsesPage.requests.length >= 1);
		assert.ok(responsesPage.requests.every((r) => r.endpoint === '/v1/responses'));

		const mediaRes = await proxyGatewayAdmin(
			fakeEvent('GET', '/api/inference/requests?protocol=media'),
			'requests'
		);
		assert.equal(mediaRes.status, 200);
		const mediaPage = (await mediaRes.json()) as GatewayRequestsPage;
		assert.ok(mediaPage.requests.length >= 1);
		assert.ok(mediaPage.requests.every((r) => r.endpoint === '/v1/images/generations'));

		// Query validation parity: invalid errors_only / status / non-positive limit -> 400; limit > 200 clamps cleanly
		for (const badQuery of ['errors_only=maybe', 'status=999', 'limit=0', 'limit=-5']) {
			const badRes = await proxyGatewayAdmin(
				fakeEvent('GET', `/api/inference/requests?${badQuery}`),
				'requests'
			);
			assert.equal(badRes.status, 400, `expected 400 for query '${badQuery}'`);
		}
		const clampedLimitRes = await proxyGatewayAdmin(
			fakeEvent('GET', '/api/inference/requests?limit=500'),
			'requests'
		);
		assert.equal(clampedLimitRes.status, 200);

		// Usage summary (totals, hourly buckets, top_models, top_keys enriched with key_name/key_prefix)
		const usageRes = await proxyGatewayAdmin(fakeEvent('GET', '/api/inference/usage'), 'usage');
		assert.equal(usageRes.status, 200);
		const usage = (await usageRes.json()) as GatewayUsageSummary;
		assert.ok(usage.to_ms > usage.from_ms);
		assert.ok(usage.totals.requests > 0);
		assert.ok(usage.totals.cached_tokens > 0);
		assert.ok(usage.buckets.length > 0);
		assert.ok(usage.top_models.length > 0);
		assert.ok(usage.top_keys.length > 0);
		assert.ok(
			usage.top_keys.every((k) => k.key_name !== null && k.key_prefix !== null),
			'top_keys must be enriched with key_name and key_prefix'
		);
	} finally {
		resetMockForTests();
		if (origMock === undefined) delete process.env.AURORA_MOCK;
		else process.env.AURORA_MOCK = origMock;
	}
});

test('hooks.server.ts protects all /api/inference/* routes behind session authentication', () => {
	const hooksPath = path.resolve(
		path.dirname(fileURLToPath(import.meta.url)),
		'../../hooks.server.ts'
	);
	const hooksSrc = fs.readFileSync(hooksPath, 'utf8');
	assert.equal(
		hooksSrc.includes('/api/inference'),
		false,
		'/api/inference/* must never be allowlisted as a public API route'
	);
	assert.match(hooksSrc, /if \(pathname\.startsWith\('\/api\/'\)\)/);
});

test('proxyGatewayAdmin handles mid-body socket reset and timeout cleanly as degraded/503', async () => {
	const origFetch = globalThis.fetch;
	const origMock = process.env.AURORA_MOCK;
	try {
		delete process.env.AURORA_MOCK;
		setBridge({
			mode: 'running',
			adminUrl: 'http://127.0.0.1:41999',
			adminToken: 'tok-reset-secret',
			listenAddr: '0.0.0.0:3001',
			lastError: null,
			restartCount: 3
		});

		const makeMidBodyResetResponse = () =>
			new Response(
				new ReadableStream({
					start(controller) {
						controller.enqueue(new TextEncoder().encode('{"partial":'));
						controller.error(new Error('ECONNRESET mid-body'));
					}
				}),
				{ status: 200, headers: { 'Content-Type': 'application/json' } }
			);

		globalThis.fetch = (async () => makeMidBodyResetResponse()) as unknown as typeof fetch;

		const statusRes = await proxyGatewayAdmin(fakeEvent('GET', '/api/inference/status'), 'status', {
			isStatus: true
		});
		assert.equal(statusRes.status, 200);
		const statusBody = (await statusRes.json()) as GatewayStatus;
		assert.equal(statusBody.state, 'degraded');
		assert.equal(statusBody.restart_count, 3);
		assert.match(statusBody.last_error ?? '', /unreachable/i);

		const keysRes = await proxyGatewayAdmin(fakeEvent('GET', '/api/inference/keys'), 'keys');
		assert.equal(keysRes.status, 503);
		const keysText = await keysRes.text();
		assert.ok(!keysText.includes('tok-reset-secret'));

		// Stalled body honors timeoutMs inside try/catch before finally clears timer.
		globalThis.fetch = (async (_input: RequestInfo | URL, init?: RequestInit) =>
			new Response(
				new ReadableStream({
					start(controller) {
						init?.signal?.addEventListener('abort', () => controller.error(new Error('aborted')), {
							once: true
						});
					}
				}),
				{ status: 200, headers: { 'Content-Type': 'application/json' } }
			)) as unknown as typeof fetch;

		const timedOutRes = await proxyGatewayAdmin(fakeEvent('GET', '/api/inference/keys'), 'keys', {
			timeoutMs: 25
		});
		assert.equal(timedOutRes.status, 503);
	} finally {
		setBridge(undefined);
		globalThis.fetch = origFetch;
		if (origMock === undefined) delete process.env.AURORA_MOCK;
		else process.env.AURORA_MOCK = origMock;
	}
});

test('isLoopbackAdminUrl rejects credentials, search, hash, and non-root paths; missing external token sets explicit last_error', async () => {
	assert.equal(isLoopbackAdminUrl('http://127.0.0.1:41000'), true);
	assert.equal(isLoopbackAdminUrl('http://127.0.0.1:41000/'), true);
	assert.equal(isLoopbackAdminUrl('http://[::1]:41000'), true);
	assert.equal(isLoopbackAdminUrl('http://localhost:41000'), true);

	for (const bad of [
		'https://127.0.0.1:41000',
		'http://user:pass@127.0.0.1:41000',
		'http://user@127.0.0.1:41000',
		'http://127.0.0.1:41000/admin',
		'http://127.0.0.1:41000?a=1',
		'http://127.0.0.1:41000/?a=1',
		'http://127.0.0.1:41000#frag',
		'http://127.0.0.1:41000?',
		'http://192.0.2.10:41000'
	]) {
		assert.equal(isLoopbackAdminUrl(bad), false, `expected rejection for '${bad}'`);
	}

	const origMock = process.env.AURORA_MOCK;
	const origUrl = process.env.CHALDEA_GATEWAY_ADMIN_URL;
	const origToken = process.env.CHALDEA_GATEWAY_ADMIN_TOKEN;
	try {
		delete process.env.AURORA_MOCK;
		setBridge(undefined);
		process.env.CHALDEA_GATEWAY_ADMIN_URL = 'http://127.0.0.1:42000';
		delete process.env.CHALDEA_GATEWAY_ADMIN_TOKEN;

		const res = await proxyGatewayAdmin(fakeEvent('GET', '/api/inference/status'), 'status', {
			isStatus: true
		});
		assert.equal(res.status, 200);
		const body = (await res.json()) as GatewayStatus;
		assert.equal(body.state, 'degraded');
		assert.match(body.last_error ?? '', /CHALDEA_GATEWAY_ADMIN_TOKEN/);
	} finally {
		setBridge(undefined);
		if (origMock === undefined) delete process.env.AURORA_MOCK;
		else process.env.AURORA_MOCK = origMock;
		if (origUrl === undefined) delete process.env.CHALDEA_GATEWAY_ADMIN_URL;
		else process.env.CHALDEA_GATEWAY_ADMIN_URL = origUrl;
		if (origToken === undefined) delete process.env.CHALDEA_GATEWAY_ADMIN_TOKEN;
		else process.env.CHALDEA_GATEWAY_ADMIN_TOKEN = origToken;
	}
});

test('dispatchInferenceRoute enforces exact (method, segments) allowlist, key ID validation, and 404 fallback', async () => {
	const origMock = process.env.AURORA_MOCK;
	try {
		process.env.AURORA_MOCK = '1';
		resetMockForTests();

		assert.equal(
			(await dispatchInferenceRoute(fakeEvent('GET', '/api/inference/status'), 'status')).status,
			200
		);
		assert.equal(
			(await dispatchInferenceRoute(fakeEvent('GET', '/api/inference/keys'), 'keys')).status,
			200
		);
		assert.equal(
			(await dispatchInferenceRoute(fakeEvent('GET', '/api/inference/usage'), 'usage')).status,
			200
		);
		assert.equal(
			(await dispatchInferenceRoute(fakeEvent('GET', '/api/inference/requests'), 'requests'))
				.status,
			200
		);

		const createdRes = await dispatchInferenceRoute(
			fakeEvent('POST', '/api/inference/keys', { name: 'route-test' }),
			'keys'
		);
		assert.equal(createdRes.status, 201);
		const created = (await createdRes.json()) as VirtualKeySecretResponse;

		assert.equal(
			(
				await dispatchInferenceRoute(
					fakeEvent('PATCH', `/api/inference/keys/${created.key.id}`, { enabled: false }),
					`keys/${created.key.id}`
				)
			).status,
			200
		);
		assert.equal(
			(
				await dispatchInferenceRoute(
					fakeEvent('POST', `/api/inference/keys/${created.key.id}/rotate`),
					`keys/${created.key.id}/rotate`
				)
			).status,
			200
		);
		assert.equal(
			(
				await dispatchInferenceRoute(
					fakeEvent('DELETE', `/api/inference/keys/${created.key.id}`),
					`keys/${created.key.id}`
				)
			).status,
			200
		);

		// Invalid key IDs return 400
		assert.equal(
			(
				await dispatchInferenceRoute(
					fakeEvent('PATCH', '/api/inference/keys/bad.id', { enabled: true }),
					'keys/bad.id'
				)
			).status,
			400
		);
		assert.equal(
			(
				await dispatchInferenceRoute(
					fakeEvent('POST', '/api/inference/keys/bad.id/rotate'),
					'keys/bad.id/rotate'
				)
			).status,
			400
		);

		// Unmatched paths and disallowed methods return 404
		for (const [method, subpath] of [
			['GET', ''],
			['POST', 'status'],
			['DELETE', 'keys'],
			['GET', 'keys/opencode01AB'],
			['GET', 'keys/opencode01AB/rotate'],
			['POST', 'usage'],
			['POST', 'requests'],
			['GET', 'unknown'],
			['GET', 'keys/opencode01AB/extra']
		] as const) {
			const res = await dispatchInferenceRoute(
				fakeEvent(method, `/api/inference/${subpath}`),
				subpath
			);
			assert.equal(res.status, 404, `expected 404 for ${method} /api/inference/${subpath}`);
		}
	} finally {
		resetMockForTests();
		if (origMock === undefined) delete process.env.AURORA_MOCK;
		else process.env.AURORA_MOCK = origMock;
	}
});
