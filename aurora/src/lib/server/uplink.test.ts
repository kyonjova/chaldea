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
