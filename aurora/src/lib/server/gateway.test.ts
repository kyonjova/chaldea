import assert from 'node:assert/strict';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import test from 'node:test';
import { fileURLToPath } from 'node:url';
import type { RequestEvent } from '@sveltejs/kit';
import {
	GATEWAY_BRIDGE_SYMBOL as SERVER_GATEWAY_BRIDGE_SYMBOL,
	isLoopbackAdminUrl as serverIsLoopbackAdminUrl
} from '../../../server.ts';
import { handle } from '../../hooks.server.ts';
import type {
	GatewayRequestsPage,
	GatewayStatus,
	GatewayUsageSummary,
	VirtualKeyRecord,
	VirtualKeySecretResponse
} from '../types.ts';
import { registerFirstAdmin, resetAuthStateForTests, setSessionCookie } from './auth.ts';
import {
	dispatchInferenceRoute,
	GATEWAY_BRIDGE_SYMBOL,
	isLoopbackAdminUrl,
	MAX_ADMIN_REQUEST_BODY_BYTES,
	MAX_ADMIN_RESPONSE_BODY_BYTES,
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

		const expectedRetryAt = Date.now() + 8_000;
		setBridge({
			mode: 'degraded',
			adminUrl: null,
			adminToken: null,
			listenAddr: null,
			lastError: 'chaldea-gateway exited unexpectedly (exit code 1)',
			restartCount: 2,
			nextRetryAt: expectedRetryAt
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
		assert.equal(degradedBody.next_retry_at, expectedRetryAt);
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
		assert.equal(status.restart_count, 0);
		assert.equal(status.next_retry_at, null);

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

test('hooks.server.ts enforces session auth (401) and same-origin CSRF (403) on /api/inference/* behaviorally', async () => {
	const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'aurora-inference-hook-'));
	const prevDataDir = process.env.AURORA_DATA_DIR;
	const prevDisable = process.env.AURORA_DISABLE_AUTH;
	const prevOrigin = process.env.ORIGIN;
	const prevEmail = process.env.AURORA_ADMIN_EMAIL;
	const prevPass = process.env.AURORA_ADMIN_PASSWORD;

	const cookieJar = new Map<string, string>();
	const makeHookEvent = (
		method: string,
		urlPath: string,
		opts: { headers?: Record<string, string>; body?: unknown; withSession?: boolean } = {}
	): RequestEvent => {
		const url = new URL(`http://aurora.local${urlPath}`);
		const headers = new Headers(opts.headers);
		if (opts.body !== undefined && !headers.has('Content-Type')) {
			headers.set('Content-Type', 'application/json');
		}
		const req = new Request(url, {
			method,
			headers,
			body: opts.body !== undefined ? JSON.stringify(opts.body) : undefined
		});
		const jar = opts.withSession ? cookieJar : new Map<string, string>();
		return {
			url,
			request: req,
			locals: {} as App.Locals,
			cookies: {
				get: (name: string) => jar.get(name),
				getAll: () => [...jar.entries()].map(([name, value]) => ({ name, value })),
				set: (name: string, value: string) => {
					jar.set(name, value);
				},
				delete: (name: string) => {
					jar.delete(name);
				},
				serialize: () => ''
			}
		} as unknown as RequestEvent;
	};

	try {
		process.env.AURORA_DATA_DIR = dir;
		delete process.env.AURORA_DISABLE_AUTH;
		process.env.ORIGIN = 'http://aurora.local';
		delete process.env.AURORA_ADMIN_EMAIL;
		delete process.env.AURORA_ADMIN_PASSWORD;
		resetAuthStateForTests();

		const reg = await registerFirstAdmin('ops@chaldea.local', 'correct-horse-battery');
		assert.equal(reg.ok, true);
		await setSessionCookie(
			makeHookEvent('POST', '/api/auth/login', { withSession: true }),
			'ops@chaldea.local'
		);

		// 1. Unauthenticated GET /api/inference/* MUST return 401 without calling resolve.
		for (const route of [
			'/api/inference/status',
			'/api/inference/keys',
			'/api/inference/usage',
			'/api/inference/requests'
		]) {
			let resolved = false;
			const res = await handle({
				event: makeHookEvent('GET', route),
				resolve: async () => {
					resolved = true;
					return new Response('ok', { status: 200 });
				}
			});
			assert.equal(res.status, 401, `expected 401 for unauthenticated GET ${route}`);
			assert.equal(resolved, false, `resolve must not run for unauthenticated GET ${route}`);
		}

		// 2. Unauthenticated same-origin POST /api/inference/keys MUST return 401.
		{
			let resolved = false;
			const res = await handle({
				event: makeHookEvent('POST', '/api/inference/keys', {
					headers: { Origin: 'http://aurora.local', 'Sec-Fetch-Site': 'same-origin' },
					body: { name: 'unauth-key' }
				}),
				resolve: async () => {
					resolved = true;
					return new Response('ok', { status: 201 });
				}
			});
			assert.equal(res.status, 401);
			assert.equal(resolved, false);
		}

		// 3. Cross-origin POST /api/inference/keys (mismatched Origin) MUST return 403 even with a valid session.
		{
			let resolved = false;
			const res = await handle({
				event: makeHookEvent('POST', '/api/inference/keys', {
					withSession: true,
					headers: { Origin: 'http://evil.example' },
					body: { name: 'csrf-key' }
				}),
				resolve: async () => {
					resolved = true;
					return new Response('ok', { status: 201 });
				}
			});
			assert.equal(res.status, 403);
			assert.equal(resolved, false);
		}

		// 4. Cross-site Sec-Fetch-Site DELETE /api/inference/keys/:id MUST return 403 even with a valid session.
		{
			let resolved = false;
			const res = await handle({
				event: makeHookEvent('DELETE', '/api/inference/keys/opencode01AB', {
					withSession: true,
					headers: { 'Sec-Fetch-Site': 'cross-site' }
				}),
				resolve: async () => {
					resolved = true;
					return new Response('ok', { status: 200 });
				}
			});
			assert.equal(res.status, 403);
			assert.equal(resolved, false);
		}

		// 5. Authenticated same-origin GET and POST /api/inference/keys pass the hook cleanly.
		{
			let resolved = false;
			const event = makeHookEvent('GET', '/api/inference/keys', { withSession: true });
			const res = await handle({
				event,
				resolve: async () => {
					resolved = true;
					return new Response(JSON.stringify({ keys: [] }), {
						status: 200,
						headers: { 'Content-Type': 'application/json' }
					});
				}
			});
			assert.equal(res.status, 200);
			assert.equal(resolved, true);
			assert.equal(event.locals.user?.email, 'ops@chaldea.local');
			assert.equal(res.headers.get('X-Frame-Options'), 'DENY');
		}

		{
			let resolved = false;
			const event = makeHookEvent('POST', '/api/inference/keys', {
				withSession: true,
				headers: { Origin: 'http://aurora.local', 'Sec-Fetch-Site': 'same-origin' },
				body: { name: 'ok-key' }
			});
			const res = await handle({
				event,
				resolve: async () => {
					resolved = true;
					return new Response(JSON.stringify({ ok: true }), {
						status: 201,
						headers: { 'Content-Type': 'application/json' }
					});
				}
			});
			assert.equal(res.status, 201);
			assert.equal(resolved, true);
		}

		// Extra defense-in-depth source guard: /api/inference must never appear in PUBLIC_API_PATHS.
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
	} finally {
		resetAuthStateForTests();
		if (prevDataDir === undefined) delete process.env.AURORA_DATA_DIR;
		else process.env.AURORA_DATA_DIR = prevDataDir;
		if (prevDisable === undefined) delete process.env.AURORA_DISABLE_AUTH;
		else process.env.AURORA_DISABLE_AUTH = prevDisable;
		if (prevOrigin === undefined) delete process.env.ORIGIN;
		else process.env.ORIGIN = prevOrigin;
		if (prevEmail === undefined) delete process.env.AURORA_ADMIN_EMAIL;
		else process.env.AURORA_ADMIN_EMAIL = prevEmail;
		if (prevPass === undefined) delete process.env.AURORA_ADMIN_PASSWORD;
		else process.env.AURORA_ADMIN_PASSWORD = prevPass;
		fs.rmSync(dir, { recursive: true, force: true });
	}
});

test('server.ts and gateway.ts share identical GATEWAY_BRIDGE_SYMBOL and isLoopbackAdminUrl parity vectors', () => {
	assert.equal(GATEWAY_BRIDGE_SYMBOL, SERVER_GATEWAY_BRIDGE_SYMBOL);

	const vectors: Array<[string, boolean]> = [
		['http://127.0.0.1:41000', true],
		['http://127.0.0.1:41000/', true],
		['http://[::1]:41000', true],
		['http://[::1]:41000/', true],
		['http://localhost:41000', true],
		['http://LOCALHOST:41000/', true],
		['https://127.0.0.1:41000', false],
		['http://user:pass@127.0.0.1:41000', false],
		['http://user@127.0.0.1:41000', false],
		['http://127.0.0.1:41000/admin', false],
		['http://127.0.0.1:41000?a=1', false],
		['http://127.0.0.1:41000/?a=1', false],
		['http://127.0.0.1:41000#frag', false],
		['http://127.0.0.1:41000?', false],
		['http://127.0.0.1:41000#', false],
		['http://192.0.2.10:41000', false],
		['http://0.0.0.0:41000', false],
		['not-a-url', false],
		['', false]
	];

	for (const [candidate, expected] of vectors) {
		assert.equal(
			isLoopbackAdminUrl(candidate),
			expected,
			`gateway.isLoopbackAdminUrl('${candidate}') mismatch`
		);
		assert.equal(
			serverIsLoopbackAdminUrl(candidate),
			expected,
			`server.isLoopbackAdminUrl('${candidate}') mismatch`
		);
		assert.equal(
			isLoopbackAdminUrl(candidate),
			serverIsLoopbackAdminUrl(candidate),
			`server.ts vs gateway.ts parity drift for '${candidate}'`
		);
	}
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

test('proxyGatewayAdmin enforces 64 KiB request cap, 4 MiB response cap, and request body read timeout', async () => {
	const origFetch = globalThis.fetch;
	const origMock = process.env.AURORA_MOCK;
	let fetchCalls = 0;
	try {
		delete process.env.AURORA_MOCK;
		setBridge({
			mode: 'running',
			adminUrl: 'http://127.0.0.1:41998',
			adminToken: 'tok-cap-secret',
			listenAddr: '0.0.0.0:3001',
			lastError: null,
			restartCount: 0,
			nextRetryAt: null
		});

		globalThis.fetch = (async () => {
			fetchCalls += 1;
			return new Response(JSON.stringify({ ok: true }), {
				status: 200,
				headers: { 'Content-Type': 'application/json' }
			});
		}) as unknown as typeof fetch;

		// 1. Oversized Content-Length rejects immediately with 413 without calling fetch.
		const clUrl = new URL('http://127.0.0.1:3000/api/inference/keys');
		const clReq = new Request(clUrl, {
			method: 'POST',
			headers: {
				'Content-Type': 'application/json',
				'Content-Length': String(MAX_ADMIN_REQUEST_BODY_BYTES + 1)
			},
			body: JSON.stringify({ name: 'small-actual-body' })
		});
		const clRes = await proxyGatewayAdmin(
			{ request: clReq, url: clUrl } as unknown as RequestEvent,
			'keys'
		);
		assert.equal(clRes.status, 413);
		assert.equal(fetchCalls, 0);

		// 2. Oversized streamed body (without Content-Length) aborts with 413 without calling fetch.
		const oversizedStream = new ReadableStream<Uint8Array>({
			start(controller) {
				controller.enqueue(new Uint8Array(MAX_ADMIN_REQUEST_BODY_BYTES / 2));
				controller.enqueue(new Uint8Array(MAX_ADMIN_REQUEST_BODY_BYTES / 2 + 16));
				controller.close();
			}
		});
		const streamUrl = new URL('http://127.0.0.1:3000/api/inference/keys');
		const streamReq = new Request(streamUrl, {
			method: 'POST',
			headers: { 'Content-Type': 'application/json' },
			body: oversizedStream,
			// @ts-expect-error Node 24 undici RequestInit requires duplex for streaming bodies
			duplex: 'half'
		});
		const streamRes = await proxyGatewayAdmin(
			{ request: streamReq, url: streamUrl } as unknown as RequestEvent,
			'keys'
		);
		assert.equal(streamRes.status, 413);
		assert.equal(fetchCalls, 0);

		// 3. Stalled request body upload times out before calling fetch.
		const stalledStream = new ReadableStream<Uint8Array>({
			start(controller) {
				controller.enqueue(new TextEncoder().encode('{"name":"slow'));
			}
		});
		const slowUrl = new URL('http://127.0.0.1:3000/api/inference/keys');
		const slowReq = new Request(slowUrl, {
			method: 'POST',
			headers: { 'Content-Type': 'application/json' },
			body: stalledStream,
			// @ts-expect-error Node 24 undici RequestInit requires duplex for streaming bodies
			duplex: 'half'
		});
		const slowRes = await proxyGatewayAdmin(
			{ request: slowReq, url: slowUrl } as unknown as RequestEvent,
			'keys',
			{ timeoutMs: 30 }
		);
		assert.equal(slowRes.status, 408);
		assert.equal(fetchCalls, 0);

		// 4. Oversized upstream response Content-Length rejects with 502.
		globalThis.fetch = (async () =>
			new Response('ok', {
				status: 200,
				headers: {
					'Content-Type': 'application/json',
					'Content-Length': String(MAX_ADMIN_RESPONSE_BODY_BYTES + 1)
				}
			})) as unknown as typeof fetch;
		const hugeClRes = await proxyGatewayAdmin(fakeEvent('GET', '/api/inference/keys'), 'keys');
		assert.equal(hugeClRes.status, 502);

		// 5. Oversized streamed upstream response (no Content-Length) rejects with 502.
		globalThis.fetch = (async () =>
			new Response(
				new ReadableStream<Uint8Array>({
					start(controller) {
						const chunk = new Uint8Array(1024 * 1024);
						for (let i = 0; i < 5; i += 1) {
							controller.enqueue(chunk);
						}
						controller.close();
					}
				}),
				{ status: 200, headers: { 'Content-Type': 'application/json' } }
			)) as unknown as typeof fetch;
		const hugeStreamRes = await proxyGatewayAdmin(fakeEvent('GET', '/api/inference/keys'), 'keys');
		assert.equal(hugeStreamRes.status, 502);
	} finally {
		setBridge(undefined);
		globalThis.fetch = origFetch;
		if (origMock === undefined) delete process.env.AURORA_MOCK;
		else process.env.AURORA_MOCK = origMock;
	}
});

test('proxyGatewayAdmin handles pre-aborted request signals cleanly and cancels request body streams', async () => {
	const origFetch = globalThis.fetch;
	const origMock = process.env.AURORA_MOCK;
	let fetchCalls = 0;
	let observedSignalAborted: boolean | null = null;
	try {
		delete process.env.AURORA_MOCK;
		setBridge({
			mode: 'running',
			adminUrl: 'http://127.0.0.1:41997',
			adminToken: 'tok-abort-secret',
			listenAddr: '0.0.0.0:3001',
			lastError: null,
			restartCount: 0,
			nextRetryAt: null
		});

		globalThis.fetch = (async (_input: RequestInfo | URL, init?: RequestInit) => {
			fetchCalls += 1;
			observedSignalAborted = init?.signal?.aborted ?? false;
			if (init?.signal?.aborted) {
				throw new DOMException('The operation was aborted.', 'AbortError');
			}
			return new Response(JSON.stringify({ keys: [] }), {
				status: 200,
				headers: { 'Content-Type': 'application/json' }
			});
		}) as unknown as typeof fetch;

		// 1. Pre-aborted POST with streaming body cancels the stream and returns 400 without calling fetch.
		let streamCancelled = false;
		const bodyStream = new ReadableStream<Uint8Array>({
			start(controller) {
				controller.enqueue(new TextEncoder().encode('{"name":"aborted"}'));
			},
			cancel() {
				streamCancelled = true;
			}
		});
		const preAbortedPost = new AbortController();
		preAbortedPost.abort();
		const postUrl = new URL('http://127.0.0.1:3000/api/inference/keys');
		const postReq = new Request(postUrl, {
			method: 'POST',
			headers: { 'Content-Type': 'application/json' },
			body: bodyStream,
			signal: preAbortedPost.signal,
			// @ts-expect-error Node 24 undici RequestInit requires duplex for streaming bodies
			duplex: 'half'
		});
		const postRes = await proxyGatewayAdmin(
			{ request: postReq, url: postUrl } as unknown as RequestEvent,
			'keys'
		);
		assert.equal(postRes.status, 400);
		assert.equal(fetchCalls, 0);
		assert.equal(streamCancelled, true);

		// 2. Pre-aborted GET propagates an already-aborted signal to upstream fetch immediately.
		const preAbortedGet = new AbortController();
		preAbortedGet.abort();
		const getUrl = new URL('http://127.0.0.1:3000/api/inference/keys');
		const getReq = new Request(getUrl, {
			method: 'GET',
			signal: preAbortedGet.signal
		});
		const getRes = await proxyGatewayAdmin(
			{ request: getReq, url: getUrl } as unknown as RequestEvent,
			'keys',
			{ timeoutMs: 5_000 }
		);
		assert.equal(getRes.status, 503);
		assert.equal(fetchCalls, 1);
		assert.equal(observedSignalAborted, true);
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

test('gateway bridge reports shutting_down status and 503 Aurora is shutting down instead of standby', async () => {
	const origMock = process.env.AURORA_MOCK;
	const origUsageRetention = process.env.CHALDEA_GATEWAY_USAGE_RETENTION_DAYS;
	try {
		delete process.env.AURORA_MOCK;
		process.env.CHALDEA_GATEWAY_USAGE_RETENTION_DAYS = '90';
		setBridge({
			mode: 'shutting_down',
			adminUrl: null,
			adminToken: null,
			listenAddr: null,
			lastError: 'Aurora is shutting down',
			restartCount: 0,
			nextRetryAt: null
		});

		const statusRes = await proxyGatewayAdmin(fakeEvent('GET', '/api/inference/status'), 'status', {
			isStatus: true
		});
		assert.equal(statusRes.status, 200);
		const statusBody = (await statusRes.json()) as GatewayStatus;
		assert.equal(statusBody.state, 'shutting_down');
		assert.equal(statusBody.usage_retention_days, 90);
		assert.equal(statusBody.last_error, 'Aurora is shutting down');

		const keysRes = await proxyGatewayAdmin(fakeEvent('GET', '/api/inference/keys'), 'keys');
		assert.equal(keysRes.status, 503);
		const keysBody = (await keysRes.json()) as { error: string };
		assert.equal(keysBody.error, 'Aurora is shutting down');
		assert.equal(keysBody.error.includes('UPLINK_INFERENCE_URL'), false);
	} finally {
		setBridge(undefined);
		if (origMock === undefined) delete process.env.AURORA_MOCK;
		else process.env.AURORA_MOCK = origMock;
		if (origUsageRetention === undefined) delete process.env.CHALDEA_GATEWAY_USAGE_RETENTION_DAYS;
		else process.env.CHALDEA_GATEWAY_USAGE_RETENTION_DAYS = origUsageRetention;
	}
});

test('mock gateway matches Rust admin query validation error strings and usage_retention_days defaults', async () => {
	const origMock = process.env.AURORA_MOCK;
	const origUsageRetention = process.env.CHALDEA_GATEWAY_USAGE_RETENTION_DAYS;
	try {
		process.env.AURORA_MOCK = '1';
		delete process.env.CHALDEA_GATEWAY_USAGE_RETENTION_DAYS;
		resetMockForTests();

		const statusRes = await proxyGatewayAdmin(fakeEvent('GET', '/api/inference/status'), 'status', {
			isStatus: true
		});
		assert.equal(statusRes.status, 200);
		const status = (await statusRes.json()) as GatewayStatus;
		assert.equal(status.usage_retention_days, 365);

		// Invalid values above max 3650 fall back to default 365; 0 means unlimited.
		process.env.CHALDEA_GATEWAY_USAGE_RETENTION_DAYS = '0';
		const unlimitedStatus = (await (
			await proxyGatewayAdmin(fakeEvent('GET', '/api/inference/status'), 'status', {
				isStatus: true
			})
		).json()) as GatewayStatus;
		assert.equal(unlimitedStatus.usage_retention_days, 0);

		process.env.CHALDEA_GATEWAY_USAGE_RETENTION_DAYS = '9999';
		const fallbackStatus = (await (
			await proxyGatewayAdmin(fakeEvent('GET', '/api/inference/status'), 'status', {
				isStatus: true
			})
		).json()) as GatewayStatus;
		assert.equal(fallbackStatus.usage_retention_days, 365);

		const requestCases: Array<[string, string]> = [
			['limit=-1', "invalid numeric query parameter 'limit'"],
			['limit=abc', "invalid numeric query parameter 'limit'"],
			['limit=0', 'limit must be >= 1'],
			['cursor=not-a-cursor', 'invalid cursor format; expected <started_at_ms>:<id>'],
			['cursor=1:2:3', 'invalid cursor format; expected <started_at_ms>:<id>'],
			['cursor=abc:1', 'invalid cursor timestamp'],
			['cursor=1:abc', 'invalid cursor id'],
			['cursor=-1:0', 'cursor values must be non-negative'],
			['cursor=1:-2', 'cursor values must be non-negative'],
			['status=-1', "invalid status query parameter 'status'"],
			['status=999', 'status must be a valid HTTP status code (100-599)'],
			['errors_only=maybe', "invalid boolean query parameter 'errors_only'"],
			['from_ms=abc', "invalid integer query parameter 'from_ms'"],
			['to_ms=abc', "invalid integer query parameter 'to_ms'"]
		];

		for (const [qs, expectedError] of requestCases) {
			const res = await proxyGatewayAdmin(
				fakeEvent('GET', `/api/inference/requests?${qs}`),
				'requests'
			);
			assert.equal(res.status, 400, `expected 400 for requests?${qs}`);
			const body = (await res.json()) as { error: string };
			assert.equal(body.error, expectedError, `error message mismatch for requests?${qs}`);
		}

		const invertedUsage = await proxyGatewayAdmin(
			fakeEvent('GET', '/api/inference/usage?from_ms=2000&to_ms=1000'),
			'usage'
		);
		assert.equal(invertedUsage.status, 400);
		assert.deepEqual(await invertedUsage.json(), { error: 'from_ms must be <= to_ms' });
	} finally {
		resetMockForTests();
		if (origMock === undefined) delete process.env.AURORA_MOCK;
		else process.env.AURORA_MOCK = origMock;
		if (origUsageRetention === undefined) delete process.env.CHALDEA_GATEWAY_USAGE_RETENTION_DAYS;
		else process.env.CHALDEA_GATEWAY_USAGE_RETENTION_DAYS = origUsageRetention;
	}
});
