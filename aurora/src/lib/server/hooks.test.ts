import assert from 'node:assert/strict';
import test from 'node:test';
import type { RequestEvent } from '@sveltejs/kit';
import { handle } from '../../hooks.server.ts';

function makeEvent(urlStr: string, method = 'GET'): RequestEvent {
	const url = new URL(urlStr);
	return {
		url,
		request: new Request(urlStr, { method }),
		locals: {} as App.Locals,
		cookies: {
			get: () => undefined,
			getAll: () => [],
			set: () => {},
			delete: () => {},
			serialize: () => ''
		}
	} as unknown as RequestEvent;
}

test('hooks.server applies strict anti-framing headers without frame-src self', async () => {
	const prevDisable = process.env.AURORA_DISABLE_AUTH;
	const prevProto = process.env.PROTOCOL_HEADER;
	const prevOrigin = process.env.ORIGIN;
	try {
		process.env.AURORA_DISABLE_AUTH = '1';
		delete process.env.PROTOCOL_HEADER;
		delete process.env.ORIGIN;

		const response = await handle({
			event: makeEvent('http://aurora.local/api/aurora/health'),
			resolve: async () => new Response(JSON.stringify({ ok: true }), { status: 200 })
		});

		assert.equal(response.headers.get('X-Frame-Options'), 'DENY');
		const csp = response.headers.get('Content-Security-Policy') ?? '';
		assert.ok(
			csp.includes("frame-ancestors 'none'"),
			`expected frame-ancestors 'none' in CSP, got: ${csp}`
		);
		assert.equal(
			csp.includes("frame-src 'self'"),
			false,
			`expected CSP not to include frame-src 'self', got: ${csp}`
		);
		assert.equal(response.headers.get('X-Content-Type-Options'), 'nosniff');
	} finally {
		if (prevDisable === undefined) delete process.env.AURORA_DISABLE_AUTH;
		else process.env.AURORA_DISABLE_AUTH = prevDisable;
		if (prevProto === undefined) delete process.env.PROTOCOL_HEADER;
		else process.env.PROTOCOL_HEADER = prevProto;
		if (prevOrigin === undefined) delete process.env.ORIGIN;
		else process.env.ORIGIN = prevOrigin;
	}
});

test('hooks.server enforces DENY and frame-ancestors none on error and immutable responses', async () => {
	const prevDisable = process.env.AURORA_DISABLE_AUTH;
	try {
		process.env.AURORA_DISABLE_AUTH = '1';

		// Simulate an immutable Response (e.g., Response.redirect or fetch response).
		const immutable = Response.redirect('http://aurora.local/', 302);
		const response = await handle({
			event: makeEvent('http://aurora.local/api/aurora/health'),
			resolve: async () => immutable
		});

		assert.equal(response.headers.get('X-Frame-Options'), 'DENY');
		const csp = response.headers.get('Content-Security-Policy') ?? '';
		assert.ok(csp.includes("frame-ancestors 'none'"));
		assert.equal(csp.includes("frame-src 'self'"), false);
	} finally {
		if (prevDisable === undefined) delete process.env.AURORA_DISABLE_AUTH;
		else process.env.AURORA_DISABLE_AUTH = prevDisable;
	}
});
