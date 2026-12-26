import assert from 'node:assert/strict';
import test from 'node:test';
import { proxyToUplink, validateUplinkSubpath } from './uplink.ts';

test('validateUplinkSubpath rejects traversal, delimiters, and encoded bypasses while allowing normal paths', () => {
	assert.deepEqual(validateUplinkSubpath('health'), ['health']);
	assert.deepEqual(validateUplinkSubpath('services/orca-server/start'), [
		'services',
		'orca-server',
		'start'
	]);

	for (const bad of [
		'',
		'auth/../config',
		'auth/..%2fconfig',
		'../metrics',
		'services/./foo',
		'services//foo',
		'services\\foo',
		'config?foo=1',
		'config#frag',
		'config\r\nX-Injected: 1'
	]) {
		assert.equal(validateUplinkSubpath(bad), null, `expected rejection for '${bad}'`);
	}
});

test('proxyToUplink returns 400 on path traversal and redacts UPLINK_URL on 502', async () => {
	const origFetch = globalThis.fetch;
	const origMock = process.env.AURORA_MOCK;
	const origUrl = process.env.UPLINK_URL;
	try {
		delete process.env.AURORA_MOCK;
		process.env.UPLINK_URL = 'https://192.0.2.99:7575';

		const mkEvent = (path: string) =>
			({
				url: new URL(`http://aurora.local/api/${path}`),
				request: new Request(`http://aurora.local/api/${path}`, { method: 'GET' })
			}) as unknown as Parameters<typeof proxyToUplink>[0];

		const badRes = await proxyToUplink(mkEvent('auth/../maintenance/shutdown'), 'auth/../maintenance/shutdown');
		assert.equal(badRes.status, 400);

		globalThis.fetch = (async () => {
			throw new Error('ECONNREFUSED 192.0.2.99:7575');
		}) as unknown as typeof fetch;

		const failRes = await proxyToUplink(mkEvent('health'), 'health');
		assert.equal(failRes.status, 502);
		const body = (await failRes.json()) as { error: string };
		assert.equal(body.error, 'Unable to reach Chaldea Uplink');
		assert.ok(!body.error.includes('192.0.2.99'));
	} finally {
		globalThis.fetch = origFetch;
		if (origMock === undefined) delete process.env.AURORA_MOCK;
		else process.env.AURORA_MOCK = origMock;
		if (origUrl === undefined) delete process.env.UPLINK_URL;
		else process.env.UPLINK_URL = origUrl;
	}
});

test('proxyToUplink allowlist-forwards attachment and security headers when present and omits them when absent', async () => {
	const origFetch = globalThis.fetch;
	const origMock = process.env.AURORA_MOCK;
	const origUrl = process.env.UPLINK_URL;
	try {
		delete process.env.AURORA_MOCK;
		process.env.UPLINK_URL = 'http://192.0.2.10:7575';

		const mkEvent = (path: string) =>
			({
				url: new URL(`http://aurora.local/api/${path}`),
				request: new Request(`http://aurora.local/api/${path}`, { method: 'GET' })
			}) as unknown as Parameters<typeof proxyToUplink>[0];

		globalThis.fetch = (async () =>
			new Response('<html>sandboxed</html>', {
				status: 200,
				headers: {
					'Content-Type': 'application/octet-stream',
					'Content-Disposition': 'attachment; filename="tetris.html"',
					'Content-Length': '22',
					'X-Content-Type-Options': 'nosniff',
					'Content-Security-Policy': 'sandbox',
					'X-Internal-Secret': 'do-not-leak',
					'Set-Cookie': 'upstream=1'
				}
			})) as unknown as typeof fetch;

		const artifactRes = await proxyToUplink(
			mkEvent('benchmark/artifacts/tetris.html'),
			'benchmark/artifacts/tetris.html'
		);
		assert.equal(artifactRes.status, 200);
		assert.equal(artifactRes.headers.get('content-type'), 'application/octet-stream');
		assert.equal(artifactRes.headers.get('cache-control'), 'no-store');
		assert.equal(
			artifactRes.headers.get('content-disposition'),
			'attachment; filename="tetris.html"'
		);
		assert.equal(artifactRes.headers.get('content-length'), '22');
		assert.equal(artifactRes.headers.get('x-content-type-options'), 'nosniff');
		assert.equal(artifactRes.headers.get('content-security-policy'), 'sandbox');
		assert.equal(artifactRes.headers.get('x-internal-secret'), null);
		assert.equal(artifactRes.headers.get('set-cookie'), null);

		globalThis.fetch = (async () =>
			new Response(JSON.stringify({ ok: true }), {
				status: 200,
				headers: {
					'Content-Type': 'application/json',
					'X-Custom-Upstream': 'ignored'
				}
			})) as unknown as typeof fetch;

		const plainRes = await proxyToUplink(mkEvent('health'), 'health');
		assert.equal(plainRes.status, 200);
		assert.equal(plainRes.headers.get('content-type'), 'application/json');
		assert.equal(plainRes.headers.get('cache-control'), 'no-store');
		assert.equal(plainRes.headers.get('content-disposition'), null);
		assert.equal(plainRes.headers.get('content-length'), null);
		assert.equal(plainRes.headers.get('x-content-type-options'), null);
		assert.equal(plainRes.headers.get('content-security-policy'), null);
		assert.equal(plainRes.headers.get('x-custom-upstream'), null);
	} finally {
		globalThis.fetch = origFetch;
		if (origMock === undefined) delete process.env.AURORA_MOCK;
		else process.env.AURORA_MOCK = origMock;
		if (origUrl === undefined) delete process.env.UPLINK_URL;
		else process.env.UPLINK_URL = origUrl;
	}
});

test('proxyToUplink forwards Content-Length only when Content-Encoding is absent', async () => {
	const origFetch = globalThis.fetch;
	const origMock = process.env.AURORA_MOCK;
	const origUrl = process.env.UPLINK_URL;
	try {
		delete process.env.AURORA_MOCK;
		process.env.UPLINK_URL = 'http://192.0.2.10:7575';

		const mkEvent = (path: string) =>
			({
				url: new URL(`http://aurora.local/api/${path}`),
				request: new Request(`http://aurora.local/api/${path}`, { method: 'GET' })
			}) as unknown as Parameters<typeof proxyToUplink>[0];

		globalThis.fetch = (async () =>
			new Response('plain payload', {
				status: 200,
				headers: {
					'Content-Type': 'application/octet-stream',
					'Content-Length': '13',
					'Content-Disposition': 'attachment; filename="plain.txt"'
				}
			})) as unknown as typeof fetch;

		const uncompressedRes = await proxyToUplink(
			mkEvent('benchmark/artifacts/plain.txt'),
			'benchmark/artifacts/plain.txt'
		);
		assert.equal(uncompressedRes.status, 200);
		assert.equal(uncompressedRes.headers.get('content-length'), '13');
		assert.equal(
			uncompressedRes.headers.get('content-disposition'),
			'attachment; filename="plain.txt"'
		);

		globalThis.fetch = (async () =>
			new Response('decompressed payload from undici', {
				status: 200,
				headers: {
					'Content-Type': 'application/octet-stream',
					'Content-Encoding': 'gzip',
					'Content-Length': '18',
					'Content-Disposition': 'attachment; filename="compressed.txt"',
					'X-Content-Type-Options': 'nosniff'
				}
			})) as unknown as typeof fetch;

		const compressedRes = await proxyToUplink(
			mkEvent('benchmark/artifacts/compressed.txt'),
			'benchmark/artifacts/compressed.txt'
		);
		assert.equal(compressedRes.status, 200);
		assert.equal(compressedRes.headers.get('content-length'), null);
		assert.equal(
			compressedRes.headers.get('content-disposition'),
			'attachment; filename="compressed.txt"'
		);
		assert.equal(compressedRes.headers.get('x-content-type-options'), 'nosniff');
	} finally {
		globalThis.fetch = origFetch;
		if (origMock === undefined) delete process.env.AURORA_MOCK;
		else process.env.AURORA_MOCK = origMock;
		if (origUrl === undefined) delete process.env.UPLINK_URL;
		else process.env.UPLINK_URL = origUrl;
	}
});

test('proxyToUplink rejects /api/inference/* locally with 404 so unmatched inference paths never reach Uplink', async () => {
	const origFetch = globalThis.fetch;
	const origMock = process.env.AURORA_MOCK;
	const origUrl = process.env.UPLINK_URL;
	let fetchCalls = 0;
	try {
		process.env.UPLINK_URL = 'http://192.0.2.10:7575';
		globalThis.fetch = (async () => {
			fetchCalls += 1;
			return new Response('{}', { status: 200 });
		}) as unknown as typeof fetch;

		const mkEvent = (subpath: string) =>
			({
				url: new URL(`http://aurora.local/api/${subpath}`),
				request: new Request(`http://aurora.local/api/${subpath}`, { method: 'GET' })
			}) as unknown as Parameters<typeof proxyToUplink>[0];

		delete process.env.AURORA_MOCK;
		const resLive = await proxyToUplink(mkEvent('inference/unknown'), 'inference/unknown');
		assert.equal(resLive.status, 404);
		assert.equal(fetchCalls, 0);

		const resNested = await proxyToUplink(mkEvent('inference/keys/foo/bar'), 'inference/keys/foo/bar');
		assert.equal(resNested.status, 404);
		assert.equal(fetchCalls, 0);

		process.env.AURORA_MOCK = '1';
		const resMock = await proxyToUplink(mkEvent('inference/unknown'), 'inference/unknown');
		assert.equal(resMock.status, 404);
		assert.equal(fetchCalls, 0);
	} finally {
		globalThis.fetch = origFetch;
		if (origMock === undefined) delete process.env.AURORA_MOCK;
		else process.env.AURORA_MOCK = origMock;
		if (origUrl === undefined) delete process.env.UPLINK_URL;
		else process.env.UPLINK_URL = origUrl;
	}
});
