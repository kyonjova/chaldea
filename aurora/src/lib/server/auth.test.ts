import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import type { RequestEvent } from '@sveltejs/kit';
import { handle } from '../../hooks.server.ts';
import { POST as loginPost } from '../../routes/api/auth/login/+server.ts';
import { POST as setupPost } from '../../routes/api/auth/setup/+server.ts';
import {
	AuthCorruptError,
	MISSING_ADDRESS_HEADER_IP,
	checkAuthRateLimit,
	enforceAuthPostPrelude,
	getClientIp,
	isRequestHttps,
	isSetupRequired,
	readSessionUser,
	recordAuthAuditEvent,
	recordAuthFailure,
	recordAuthSuccess,
	registerFirstAdmin,
	resetAuthStateForTests,
	shouldAuditMissingAddressHeader,
	verifyLogin
} from './auth.ts';

test('async scrypt registration, login, and live auth.json reload/deletion', async () => {
	const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'aurora-auth-test-'));
	const prevDataDir = process.env.AURORA_DATA_DIR;
	const prevDisable = process.env.AURORA_DISABLE_AUTH;
	const prevEmail = process.env.AURORA_ADMIN_EMAIL;
	const prevPass = process.env.AURORA_ADMIN_PASSWORD;
	try {
		process.env.AURORA_DATA_DIR = dir;
		delete process.env.AURORA_DISABLE_AUTH;
		delete process.env.AURORA_ADMIN_EMAIL;
		delete process.env.AURORA_ADMIN_PASSWORD;
		resetAuthStateForTests();

		assert.equal(await isSetupRequired(), true);

		const reg = await registerFirstAdmin('ops@chaldea.local', 'correct-horse-battery');
		assert.deepEqual(reg, { ok: true, email: 'ops@chaldea.local' });
		assert.equal(await isSetupRequired(), false);

		const okLogin = await verifyLogin('ops@chaldea.local', 'correct-horse-battery');
		assert.deepEqual(okLogin, { ok: true, email: 'ops@chaldea.local' });

		const badLogin = await verifyLogin('ops@chaldea.local', 'wrong-password');
		assert.equal(badLogin.ok, false);

		// Deleting auth.json on disk immediately triggers setupRequired without restart (CR-2).
		fs.unlinkSync(path.join(dir, 'auth.json'));
		assert.equal(await isSetupRequired(), true);

		// Re-registering with a rotated password works immediately.
		const reg2 = await registerFirstAdmin('ops2@chaldea.local', 'rotated-password-99');
		assert.deepEqual(reg2, { ok: true, email: 'ops2@chaldea.local' });
		const okLogin2 = await verifyLogin('ops2@chaldea.local', 'rotated-password-99');
		assert.deepEqual(okLogin2, { ok: true, email: 'ops2@chaldea.local' });
	} finally {
		resetAuthStateForTests();
		if (prevDataDir === undefined) delete process.env.AURORA_DATA_DIR;
		else process.env.AURORA_DATA_DIR = prevDataDir;
		if (prevDisable === undefined) delete process.env.AURORA_DISABLE_AUTH;
		else process.env.AURORA_DISABLE_AUTH = prevDisable;
		if (prevEmail === undefined) delete process.env.AURORA_ADMIN_EMAIL;
		else process.env.AURORA_ADMIN_EMAIL = prevEmail;
		if (prevPass === undefined) delete process.env.AURORA_ADMIN_PASSWORD;
		else process.env.AURORA_ADMIN_PASSWORD = prevPass;
		fs.rmSync(dir, { recursive: true, force: true });
	}
});

test('per-IP lockout, global rate cap, and failed-auth audit persistence', async () => {
	const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'aurora-ratelimit-test-'));
	const prevDataDir = process.env.AURORA_DATA_DIR;
	try {
		process.env.AURORA_DATA_DIR = dir;
		resetAuthStateForTests();

		const baseNow = 1_800_000_000_000;
		const ip = '192.0.2.99';
		for (let i = 0; i < 5; i++) {
			assert.equal(checkAuthRateLimit(ip, baseNow + i * 100).allowed, true);
			recordAuthFailure(ip, baseNow + i * 100);
		}
		// 6th attempt from same IP is locked out for 60s.
		const blocked = checkAuthRateLimit(ip, baseNow + 1000);
		assert.equal(blocked.allowed, false);
		assert.equal(blocked.reason, 'ip_locked_out');
		assert.ok((blocked.retryAfterSeconds ?? 0) >= 59);

		// Once lockout expires, a clean success resets consecutive failures to 0.
		const recovered = checkAuthRateLimit(ip, baseNow + 61_000);
		assert.equal(recovered.allowed, true);
		if (recovered.allowed) {
			recordAuthSuccess(ip, recovered.attempt);
		}
		assert.equal(checkAuthRateLimit(ip, baseNow + 61_100).allowed, true);
		recordAuthFailure(ip, baseNow + 61_100);
		assert.equal(checkAuthRateLimit(ip, baseNow + 61_200).allowed, true);

		// Global ceiling stops rotating-IP floods.
		resetAuthStateForTests();
		for (let i = 0; i < 30; i++) {
			assert.equal(checkAuthRateLimit(`192.0.2.${i}`, baseNow + i * 10).allowed, true);
		}
		const globalBlocked = checkAuthRateLimit('192.0.2.250', baseNow + 500);
		assert.equal(globalBlocked.allowed, false);
		assert.equal(globalBlocked.reason, 'global_rate_limit');

		// Audit event writes 0600 JSONL record.
		await recordAuthAuditEvent({
			event: 'login_failed',
			ip: '192.0.2.99',
			email: 'ops@chaldea.local',
			reason: 'Invalid email or password'
		});
		const auditPath = path.join(dir, 'auth-audit.jsonl');
		const mode = fs.statSync(auditPath).mode & 0o777;
		assert.equal(mode, 0o600);
		const lines = fs.readFileSync(auditPath, 'utf8').trim().split('\n');
		assert.equal(lines.length, 1);
		const parsed = JSON.parse(lines[0]) as { event: string; ip: string };
		assert.equal(parsed.event, 'login_failed');
		assert.equal(parsed.ip, '192.0.2.99');

		// P-1 + Q-7: 'unknown' clients are capped to 5/min without lockout escalation and
		// cannot exhaust the 30/min global budget for identified operators.
		resetAuthStateForTests();
		for (let i = 0; i < 5; i++) {
			assert.equal(checkAuthRateLimit('unknown', baseNow + i * 100).allowed, true);
			recordAuthFailure('unknown', baseNow + i * 100);
		}
		// 6th..40th attempts from 'unknown' are rejected without burning globalAttempts.
		for (let i = 5; i < 40; i++) {
			const res = checkAuthRateLimit('unknown', baseNow + i * 100);
			assert.equal(res.allowed, false);
			assert.equal(res.reason, 'unknown_ip_rate_limit');
		}
		// Identified operator still has headroom in the global 30/min budget (Q-7).
		assert.equal(checkAuthRateLimit('192.0.2.99', baseNow + 5000).allowed, true);
		// No exponential lockout persisted on 'unknown': after the 60s window passes, it resumes (P-1).
		const resumedUnknown = checkAuthRateLimit('unknown', baseNow + 61_000);
		assert.equal(resumedUnknown.allowed, true);
		// Successful 'unknown' logins refund their slot so legitimate traffic is unaffected.
		if (resumedUnknown.allowed) {
			recordAuthSuccess('unknown', resumedUnknown.attempt);
		}
		for (let i = 0; i < 10; i++) {
			const unkDec = checkAuthRateLimit('unknown', baseNow + 61_500 + i * 50);
			assert.equal(unkDec.allowed, true);
			if (unkDec.allowed) {
				recordAuthSuccess('unknown', unkDec.attempt);
			}
		}

		// S-3: when ADDRESS_HEADER is configured and the header is absent, getClientIp returns
		// MISSING_ADDRESS_HEADER_IP and checkAuthRateLimit fails closed without spending global/unknown slots.
		const prevAddrHeader = process.env.ADDRESS_HEADER;
		try {
			resetAuthStateForTests();
			process.env.ADDRESS_HEADER = 'x-forwarded-for';
			const fakeEvent = {
				getClientAddress() {
					throw new Error('Address header not present');
				},
				request: new Request('http://aurora.local/api/auth/login')
			} as unknown as Parameters<typeof getClientIp>[0];
			const missingIp = getClientIp(fakeEvent);
			assert.equal(missingIp, MISSING_ADDRESS_HEADER_IP);
			for (let i = 0; i < 40; i++) {
				const res = checkAuthRateLimit(missingIp, baseNow + i * 10);
				assert.equal(res.allowed, false);
				assert.equal(res.reason, 'missing_address_header');
			}
			// Neither global nor unknown budget was consumed by missing-header requests.
			assert.equal(checkAuthRateLimit('192.0.2.99', baseNow + 500).allowed, true);
			assert.equal(checkAuthRateLimit('unknown', baseNow + 600).allowed, true);
		} finally {
			if (prevAddrHeader === undefined) delete process.env.ADDRESS_HEADER;
			else process.env.ADDRESS_HEADER = prevAddrHeader;
		}

		// P-4: legitimate successful logins refund the global 30/min budget.
		resetAuthStateForTests();
		for (let i = 0; i < 35; i++) {
			const dec = checkAuthRateLimit('192.0.2.5', baseNow + i * 100);
			assert.equal(dec.allowed, true);
			if (dec.allowed) {
				recordAuthSuccess('192.0.2.5', dec.attempt);
			}
		}

		// P-3: auth-audit.jsonl rotates to .1 when reaching maxBytes cap.
		await recordAuthAuditEvent(
			{
				event: 'login_failed',
				ip: '192.0.2.99',
				reason: 'trigger-rotate'
			},
			10 // tiny cap to verify rotation
		);
		assert.equal(fs.existsSync(`${auditPath}.1`), true);
		assert.equal(fs.existsSync(auditPath), true);
	} finally {
		resetAuthStateForTests();
		if (prevDataDir === undefined) delete process.env.AURORA_DATA_DIR;
		else process.env.AURORA_DATA_DIR = prevDataDir;
		fs.rmSync(dir, { recursive: true, force: true });
	}
});

test('H2: short X-Forwarded-For fails closed when fewer entries than XFF_DEPTH', () => {
	const prevAddrHeader = process.env.ADDRESS_HEADER;
	const prevXffDepth = process.env.XFF_DEPTH;
	try {
		process.env.ADDRESS_HEADER = 'x-forwarded-for';
		process.env.XFF_DEPTH = '2';

		const mkEvent = (xff: string) =>
			({
				getClientAddress() {
					throw new Error('use fallback');
				},
				request: new Request('http://aurora.local/api/auth/login', {
					headers: { 'x-forwarded-for': xff }
				})
			}) as unknown as Parameters<typeof getClientIp>[0];

		// Single spoofed hop with XFF_DEPTH=2 MUST fail closed instead of trusting parts[0].
		assert.equal(getClientIp(mkEvent('198.51.100.77')), MISSING_ADDRESS_HEADER_IP);
		// Even if getClientAddress() returns a value, ADDRESS_HEADER + XFF_DEPTH validation still runs first.
		const withAdapterAddr = {
			getClientAddress() {
				return '198.51.100.77';
			},
			request: new Request('http://aurora.local/api/auth/login', {
				headers: { 'x-forwarded-for': '198.51.100.77' }
			})
		} as unknown as Parameters<typeof getClientIp>[0];
		assert.equal(getClientIp(withAdapterAddr), MISSING_ADDRESS_HEADER_IP);
		// Invalid XFF_DEPTH (including leading zeros and whitespace padding, L-2) fails closed.
		for (const bad of ['0', 'bad', '0032', ' 1 ', '-1', '99']) {
			process.env.XFF_DEPTH = bad;
			assert.equal(getClientIp(mkEvent('203.0.113.5, 198.51.100.10')), MISSING_ADDRESS_HEADER_IP);
		}
		process.env.XFF_DEPTH = '2';

		// L-1: missing-address-header audit writes are capped per 60s window so bursts cannot rotate out real events.
		resetAuthStateForTests();
		let admitted = 0;
		for (let i = 0; i < 50; i++) {
			if (shouldAuditMissingAddressHeader(1_900_000_000_000 + i * 100)) admitted++;
		}
		assert.equal(admitted, 10);
		// Next window resets cleanly.
		assert.equal(shouldAuditMissingAddressHeader(1_900_000_061_000), true);
		// Exact depth picks the trusted hop at parts.length - depth.
		assert.equal(getClientIp(mkEvent('203.0.113.5, 198.51.100.10')), '203.0.113.5');
		// Extra spoofed prefix hops are ignored; trusted hop is still parts.length - depth.
		assert.equal(getClientIp(mkEvent('198.51.100.1, 203.0.113.9, 198.51.100.10')), '203.0.113.9');
		// Direct mode (ADDRESS_HEADER unset) ignores X-Forwarded-For completely.
		delete process.env.ADDRESS_HEADER;
		assert.equal(
			getClientIp({
				getClientAddress() {
					return '192.0.2.55';
				},
				request: new Request('http://aurora.local/api/auth/login', {
					headers: { 'x-forwarded-for': '198.51.100.1' }
				})
			} as unknown as Parameters<typeof getClientIp>[0]),
			'192.0.2.55'
		);
	} finally {
		if (prevAddrHeader === undefined) delete process.env.ADDRESS_HEADER;
		else process.env.ADDRESS_HEADER = prevAddrHeader;
		if (prevXffDepth === undefined) delete process.env.XFF_DEPTH;
		else process.env.XFF_DEPTH = prevXffDepth;
	}
});

test('H5: concurrent registerFirstAdmin allows strictly one winner via O_EXCL', async () => {
	const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'aurora-race-test-'));
	const prevDataDir = process.env.AURORA_DATA_DIR;
	const prevDisable = process.env.AURORA_DISABLE_AUTH;
	const prevEmail = process.env.AURORA_ADMIN_EMAIL;
	const prevPass = process.env.AURORA_ADMIN_PASSWORD;
	try {
		process.env.AURORA_DATA_DIR = dir;
		delete process.env.AURORA_DISABLE_AUTH;
		delete process.env.AURORA_ADMIN_EMAIL;
		delete process.env.AURORA_ADMIN_PASSWORD;
		resetAuthStateForTests();

		const candidates = [
			['alice@chaldea.local', 'alice-password-111'],
			['bob@chaldea.local', 'bob-password-222'],
			['carol@chaldea.local', 'carol-password-333']
		] as const;

		const results = await Promise.all(
			candidates.map(([email, pw]) => registerFirstAdmin(email, pw))
		);
		const winners = results.filter((r) => r.ok);
		const losers = results.filter((r) => !r.ok);
		assert.equal(winners.length, 1);
		assert.equal(losers.length, 2);
		for (const loser of losers) {
			assert.equal(loser.ok, false);
			if (!loser.ok) assert.match(loser.error, /already registered/i);
		}

		const winnerEmail = winners[0].ok ? winners[0].email : '';
		const winnerPair = candidates.find(([email]) => email === winnerEmail)!;
		assert.deepEqual(await verifyLogin(winnerPair[0], winnerPair[1]), {
			ok: true,
			email: winnerEmail
		});
		for (const [email, pw] of candidates) {
			if (email !== winnerEmail) {
				assert.equal((await verifyLogin(email, pw)).ok, false);
			}
		}
	} finally {
		resetAuthStateForTests();
		if (prevDataDir === undefined) delete process.env.AURORA_DATA_DIR;
		else process.env.AURORA_DATA_DIR = prevDataDir;
		if (prevDisable === undefined) delete process.env.AURORA_DISABLE_AUTH;
		else process.env.AURORA_DISABLE_AUTH = prevDisable;
		if (prevEmail === undefined) delete process.env.AURORA_ADMIN_EMAIL;
		else process.env.AURORA_ADMIN_EMAIL = prevEmail;
		if (prevPass === undefined) delete process.env.AURORA_ADMIN_PASSWORD;
		else process.env.AURORA_ADMIN_PASSWORD = prevPass;
		fs.rmSync(dir, { recursive: true, force: true });
	}
});

test('enforceAuthPostPrelude unifies missing-XFF 400, invalid JSON 400, and 429 Retry-After across login & setup', async () => {
	const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'aurora-prelude-test-'));
	const prevDataDir = process.env.AURORA_DATA_DIR;
	const prevAddrHeader = process.env.ADDRESS_HEADER;
	const prevXffDepth = process.env.XFF_DEPTH;
	try {
		process.env.AURORA_DATA_DIR = dir;
		process.env.ADDRESS_HEADER = 'x-forwarded-for';
		process.env.XFF_DEPTH = '2';
		resetAuthStateForTests();

		// Short XFF returns 400 with unified message for both setup and login without touching body.
		for (const kind of ['setup', 'login'] as const) {
			const shortXffEvent = {
				getClientAddress() {
					return '198.51.100.1';
				},
				request: new Request(`http://aurora.local/api/auth/${kind}`, {
					method: 'POST',
					headers: { 'x-forwarded-for': '198.51.100.1' },
					body: 'not-even-json'
				})
			} as unknown as Parameters<typeof enforceAuthPostPrelude>[0];
			const res = await enforceAuthPostPrelude(shortXffEvent, kind);
			assert.equal(res.ok, false);
			if (!res.ok) {
				assert.equal(res.response.status, 400);
				const payload = (await res.response.json()) as { error: string };
				assert.match(payload.error, /XFF_DEPTH/);
			}
		}

		// Direct mode: invalid JSON returns 400, valid JSON returns normalized credentials,
		// and locked-out IP returns 429 with Retry-After.
		delete process.env.ADDRESS_HEADER;
		delete process.env.XFF_DEPTH;
		resetAuthStateForTests();

		const mkDirect = (body: string, ip = '192.0.2.42') =>
			({
				getClientAddress: () => ip,
				request: new Request('http://aurora.local/api/auth/login', {
					method: 'POST',
					headers: { 'Content-Type': 'application/json' },
					body
				})
			}) as unknown as Parameters<typeof enforceAuthPostPrelude>[0];

		for (const malformed of ['{broken', 'null', '[]', '"text"']) {
			const badJson = await enforceAuthPostPrelude(mkDirect(malformed), 'login');
			assert.equal(badJson.ok, false);
			if (!badJson.ok) {
				assert.equal(badJson.response.status, 400);
				const payload = (await badJson.response.json()) as { error: string };
				assert.equal(payload.error, 'Invalid JSON body');
			}
		}

		const valid = await enforceAuthPostPrelude(
			mkDirect(JSON.stringify({ email: 'ops@chaldea.local', password: 'secret' })),
			'login'
		);
		assert.equal(valid.ok, true);
		if (valid.ok) {
			assert.equal(valid.ip, '192.0.2.42');
			assert.equal(valid.email, 'ops@chaldea.local');
			assert.equal(valid.password, 'secret');
		}

		for (let i = 0; i < 5; i++) recordAuthFailure('192.0.2.88');
		const limited = await enforceAuthPostPrelude(
			mkDirect(JSON.stringify({ email: 'ops@chaldea.local', password: 'secret' }), '192.0.2.88'),
			'login'
		);
		assert.equal(limited.ok, false);
		if (!limited.ok) {
			assert.equal(limited.response.status, 429);
			assert.ok(Number(limited.response.headers.get('Retry-After')) >= 1);
		}
	} finally {
		resetAuthStateForTests();
		if (prevDataDir === undefined) delete process.env.AURORA_DATA_DIR;
		else process.env.AURORA_DATA_DIR = prevDataDir;
		if (prevAddrHeader === undefined) delete process.env.ADDRESS_HEADER;
		else process.env.ADDRESS_HEADER = prevAddrHeader;
		if (prevXffDepth === undefined) delete process.env.XFF_DEPTH;
		else process.env.XFF_DEPTH = prevXffDepth;
		fs.rmSync(dir, { recursive: true, force: true });
	}
});

test('isRequestHttps ignores x-forwarded-proto unless PROTOCOL_HEADER is explicitly set and handles adapter-node fallback', () => {
	const prevProtoHeader = process.env.PROTOCOL_HEADER;
	const prevOrigin = process.env.ORIGIN;
	const mkEvent = (
		urlStr: string,
		headers?: Record<string, string>,
		encrypted?: boolean
	) =>
		({
			url: new URL(urlStr),
			request: new Request(urlStr, { headers }),
			platform:
				encrypted === undefined ? undefined : { req: { socket: { encrypted } } }
		}) as unknown as Parameters<typeof isRequestHttps>[0];

	try {
		delete process.env.PROTOCOL_HEADER;
		delete process.env.ORIGIN;
		assert.equal(
			isRequestHttps(mkEvent('http://aurora.local/login', { 'x-forwarded-proto': 'https' })),
			false
		);
		// Even when adapter-node synthesizes https: URL, an unencrypted socket on direct LAN HTTP returns false.
		assert.equal(isRequestHttps(mkEvent('https://192.0.2.20:3000/login', undefined, false)), false);
		assert.equal(isRequestHttps(mkEvent('https://192.0.2.20:3000/login', undefined, true)), true);

		// Explicit ORIGIN governs scheme when PROTOCOL_HEADER is unset.
		process.env.ORIGIN = 'http://192.0.2.20:3000';
		assert.equal(isRequestHttps(mkEvent('https://192.0.2.20:3000/login')), false);
		process.env.ORIGIN = 'https://aurora.example.com';
		assert.equal(isRequestHttps(mkEvent('http://aurora.local/login')), true);

		// Explicit PROTOCOL_HEADER takes precedence behind a TLS-terminating reverse proxy.
		process.env.PROTOCOL_HEADER = 'x-forwarded-proto';
		assert.equal(
			isRequestHttps(mkEvent('http://aurora.local/login', { 'x-forwarded-proto': 'https, http' })),
			true
		);
		assert.equal(
			isRequestHttps(mkEvent('http://aurora.local/login', { 'x-forwarded-proto': 'http' })),
			false
		);

		// When PROTOCOL_HEADER is configured but absent on the request, fall back to ORIGIN
		// so Secure cookies and HSTS stay aligned with hooks.server.ts CSRF origin checks.
		process.env.ORIGIN = 'https://aurora.example.com';
		assert.equal(isRequestHttps(mkEvent('http://aurora.local/login')), true);
		// An explicit x-forwarded-proto: http header still overrides ORIGIN.
		assert.equal(
			isRequestHttps(mkEvent('http://aurora.local/login', { 'x-forwarded-proto': 'http' })),
			false
		);
		process.env.ORIGIN = 'http://192.0.2.20:3000';
		assert.equal(isRequestHttps(mkEvent('http://aurora.local/login')), false);
		delete process.env.ORIGIN;
		assert.equal(isRequestHttps(mkEvent('http://aurora.local/login')), false);
	} finally {
		if (prevProtoHeader === undefined) delete process.env.PROTOCOL_HEADER;
		else process.env.PROTOCOL_HEADER = prevProtoHeader;
		if (prevOrigin === undefined) delete process.env.ORIGIN;
		else process.env.ORIGIN = prevOrigin;
	}
});

test('corrupt or schema-invalid auth.json fails closed with AuthCorruptError and 503 via hooks without env fallback or /setup', async () => {
	const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'aurora-auth-corrupt-'));
	const prevDataDir = process.env.AURORA_DATA_DIR;
	const prevDisable = process.env.AURORA_DISABLE_AUTH;
	const prevEmail = process.env.AURORA_ADMIN_EMAIL;
	const prevPass = process.env.AURORA_ADMIN_PASSWORD;

	const makeHookEvent = (urlStr: string, method = 'GET'): RequestEvent => {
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
	};

	const emptyCookies = {
		get: () => undefined,
		getAll: () => [],
		set: () => {},
		delete: () => {},
		serialize: () => ''
	} as unknown as Parameters<typeof readSessionUser>[0];

	try {
		process.env.AURORA_DATA_DIR = dir;
		delete process.env.AURORA_DISABLE_AUTH;
		// Even with env bootstrap configured, a corrupt auth.json must fail closed instead of switching accounts.
		process.env.AURORA_ADMIN_EMAIL = 'env-admin@chaldea.local';
		process.env.AURORA_ADMIN_PASSWORD = 'env-admin-password-123';
		resetAuthStateForTests();

		const authPath = path.join(dir, 'auth.json');
		fs.writeFileSync(authPath, '{"version": 1, "email": "truncated', { mode: 0o600 });

		await assert.rejects(() => isSetupRequired(), AuthCorruptError);
		await assert.rejects(() => readSessionUser(emptyCookies), AuthCorruptError);
		await assert.rejects(
			() => verifyLogin('env-admin@chaldea.local', 'env-admin-password-123'),
			AuthCorruptError
		);
		await assert.rejects(
			() => registerFirstAdmin('new@chaldea.local', 'new-password-12345'),
			AuthCorruptError
		);

		// Valid JSON missing required fields also fails closed.
		fs.writeFileSync(
			authPath,
			JSON.stringify({ version: 1, email: 'ops@chaldea.local' }),
			{ mode: 0o600 }
		);
		await assert.rejects(() => isSetupRequired(), AuthCorruptError);

		// hooks.server.ts returns 503 on auth endpoints, protected APIs, and pages (never opening /setup).
		for (const [method, route] of [
			['GET', '/api/auth/status'],
			['POST', '/api/auth/login'],
			['POST', '/api/auth/setup'],
			['GET', '/api/metrics']
		] as const) {
			let resolved = false;
			const res = await handle({
				event: makeHookEvent(`http://aurora.local${route}`, method),
				resolve: async () => {
					resolved = true;
					return new Response('ok', { status: 200 });
				}
			});
			assert.equal(res.status, 503, `expected 503 for ${method} ${route}`);
			assert.equal(resolved, false);
			const body = (await res.json()) as { error: string };
			assert.match(body.error, /Credentials file is unreadable or corrupt/i);
		}

		for (const pagePath of ['/', '/login', '/setup']) {
			const res = await handle({
				event: makeHookEvent(`http://aurora.local${pagePath}`),
				resolve: async () => new Response('ok', { status: 200 })
			});
			assert.equal(res.status, 503, `expected 503 for page ${pagePath}`);
			assert.match(await res.text(), /Credentials file is unreadable or corrupt/i);
		}

		// Liveness probe continues responding while credentials are repaired.
		const healthRes = await handle({
			event: makeHookEvent('http://aurora.local/api/aurora/health'),
			resolve: async () => new Response(JSON.stringify({ ok: true }), { status: 200 })
		});
		assert.equal(healthRes.status, 200);

		// Removing the corrupt file immediately allows env bootstrap / setup without restart.
		fs.unlinkSync(authPath);
		assert.equal(await isSetupRequired(), false);
		assert.deepEqual(
			await verifyLogin('env-admin@chaldea.local', 'env-admin-password-123'),
			{ ok: true, email: 'env-admin@chaldea.local' }
		);
	} finally {
		resetAuthStateForTests();
		if (prevDataDir === undefined) delete process.env.AURORA_DATA_DIR;
		else process.env.AURORA_DATA_DIR = prevDataDir;
		if (prevDisable === undefined) delete process.env.AURORA_DISABLE_AUTH;
		else process.env.AURORA_DISABLE_AUTH = prevDisable;
		if (prevEmail === undefined) delete process.env.AURORA_ADMIN_EMAIL;
		else process.env.AURORA_ADMIN_EMAIL = prevEmail;
		if (prevPass === undefined) delete process.env.AURORA_ADMIN_PASSWORD;
		else process.env.AURORA_ADMIN_PASSWORD = prevPass;
		fs.rmSync(dir, { recursive: true, force: true });
	}
});

test('recordAuthSuccess refunds only the exact attempt token and preserves concurrent failures', () => {
	resetAuthStateForTests();
	const baseNow = 1_950_000_000_000;

	try {
		// 1. Interleaved global attempts: refunding operator's attempt token must not refund attacker's newer slot,
		//    and double-refunding the same token must be a no-op.
		for (let i = 0; i < 28; i++) {
			assert.equal(checkAuthRateLimit(`192.0.2.${100 + i}`, baseNow + i * 10).allowed, true);
		}
		const opDecision = checkAuthRateLimit('192.0.2.1', baseNow + 300);
		assert.equal(opDecision.allowed, true);
		assert.ok(opDecision.attempt);
		const attackerDecision = checkAuthRateLimit('192.0.2.200', baseNow + 310);
		assert.equal(attackerDecision.allowed, true);
		assert.ok(attackerDecision.attempt);

		// Global cap (30) is now full.
		assert.equal(checkAuthRateLimit('192.0.2.201', baseNow + 320).allowed, false);

		// Refund operator's exact token twice -> opens strictly 1 slot (not 2!).
		recordAuthSuccess('192.0.2.1', opDecision.attempt);
		recordAuthSuccess('192.0.2.1', opDecision.attempt);
		assert.equal(checkAuthRateLimit('192.0.2.202', baseNow + 330).allowed, true);
		assert.equal(checkAuthRateLimit('192.0.2.203', baseNow + 340).allowed, false);

		// 2. Concurrent failure on the same IP after a valid attempt was admitted must NOT have its
		//    lockout or failure counter cleared when the earlier attempt succeeds.
		resetAuthStateForTests();
		const sharedIp = '192.0.2.50';
		for (let i = 0; i < 4; i++) {
			assert.equal(checkAuthRateLimit(sharedIp, baseNow + i * 10).allowed, true);
			recordAuthFailure(sharedIp, baseNow + i * 10);
		}
		const goodAttempt = checkAuthRateLimit(sharedIp, baseNow + 100);
		assert.equal(goodAttempt.allowed, true);
		assert.ok(goodAttempt.attempt);
		const concurrentBad = checkAuthRateLimit(sharedIp, baseNow + 110);
		assert.equal(concurrentBad.allowed, true);
		recordAuthFailure(sharedIp, baseNow + 120); // 5th failure -> IP is now locked out!

		// Earlier good login finishes and refunds its token -> lockout from newer failure MUST remain active.
		recordAuthSuccess(sharedIp, goodAttempt.attempt);
		const afterRace = checkAuthRateLimit(sharedIp, baseNow + 150);
		assert.equal(afterRace.allowed, false);
		assert.equal(afterRace.reason, 'ip_locked_out');

		// 3. Clean success with no newer failure clears consecutive failure count properly.
		resetAuthStateForTests();
		for (let i = 0; i < 4; i++) {
			assert.equal(checkAuthRateLimit(sharedIp, baseNow + i * 10).allowed, true);
			recordAuthFailure(sharedIp, baseNow + i * 10);
		}
		const cleanGood = checkAuthRateLimit(sharedIp, baseNow + 200);
		assert.equal(cleanGood.allowed, true);
		assert.ok(cleanGood.attempt);
		recordAuthSuccess(sharedIp, cleanGood.attempt);
		// Subsequent single failure should NOT trigger lockout (consecutiveFailures was reset to 0).
		assert.equal(checkAuthRateLimit(sharedIp, baseNow + 210).allowed, true);
		recordAuthFailure(sharedIp, baseNow + 210);
		assert.equal(checkAuthRateLimit(sharedIp, baseNow + 220).allowed, true);

		// 4. Unknown-IP token refund removes only the specific attempt.
		resetAuthStateForTests();
		const unknownTokens = [];
		for (let i = 0; i < 5; i++) {
			const dec = checkAuthRateLimit('unknown', baseNow + i * 10);
			assert.equal(dec.allowed, true);
			unknownTokens.push(dec.attempt!);
		}
		assert.equal(checkAuthRateLimit('unknown', baseNow + 60).allowed, false);
		recordAuthSuccess('unknown', unknownTokens[1]);
		recordAuthSuccess('unknown', unknownTokens[1]);
		assert.equal(checkAuthRateLimit('unknown', baseNow + 70).allowed, true);
		assert.equal(checkAuthRateLimit('unknown', baseNow + 80).allowed, false);
	} finally {
		resetAuthStateForTests();
	}
});

test('POST /api/auth/login and /api/auth/setup pass exact attempt tokens so concurrent failures stay locked out', async () => {
	const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'aurora-route-attempt-test-'));
	const prevDataDir = process.env.AURORA_DATA_DIR;
	const prevDisable = process.env.AURORA_DISABLE_AUTH;
	const prevEmail = process.env.AURORA_ADMIN_EMAIL;
	const prevPass = process.env.AURORA_ADMIN_PASSWORD;

	const makeAuthRouteEvent = (
		urlStr: string,
		ip: string,
		delayedBody: Promise<unknown>
	): RequestEvent => {
		const url = new URL(urlStr);
		return {
			url,
			getClientAddress: () => ip,
			request: {
				method: 'POST',
				headers: new Headers({ 'Content-Type': 'application/json' }),
				json: () => delayedBody
			} as unknown as Request,
			locals: {} as App.Locals,
			cookies: {
				get: () => undefined,
				getAll: () => [],
				set: () => {},
				delete: () => {},
				serialize: () => ''
			}
		} as unknown as RequestEvent;
	};

	try {
		process.env.AURORA_DATA_DIR = dir;
		delete process.env.AURORA_DISABLE_AUTH;
		delete process.env.AURORA_ADMIN_EMAIL;
		delete process.env.AURORA_ADMIN_PASSWORD;
		resetAuthStateForTests();

		const sharedIp = '192.0.2.77';

		// 1. Setup route: admit a valid setup request while 4 prior failures exist, then record a
		//    5th concurrent failure (locking out the IP) before the valid setup finishes parsing body.
		for (let i = 0; i < 4; i++) {
			const badSetup = await setupPost(
				makeAuthRouteEvent(
					'http://aurora.local/api/auth/setup',
					sharedIp,
					Promise.resolve({ email: 'bad', password: 'short' })
				) as Parameters<typeof setupPost>[0]
			);
			assert.equal(badSetup.status, 400);
		}

		let releaseSetupBody!: (val: unknown) => void;
		const setupBodyPromise = new Promise((resolve) => {
			releaseSetupBody = resolve;
		});
		const inFlightSetup = setupPost(
			makeAuthRouteEvent(
				'http://aurora.local/api/auth/setup',
				sharedIp,
				setupBodyPromise
			) as Parameters<typeof setupPost>[0]
		);

		// Concurrent 5th failure arrives while inFlightSetup already passed checkAuthRateLimit.
		const fifthSetupFail = await setupPost(
			makeAuthRouteEvent(
				'http://aurora.local/api/auth/setup',
				sharedIp,
				Promise.resolve({ email: 'bad', password: 'short' })
			) as Parameters<typeof setupPost>[0]
		);
		assert.equal(fifthSetupFail.status, 400);

		releaseSetupBody({ email: 'ops@chaldea.local', password: 'correct-horse-battery' });
		const setupRes = await inFlightSetup;
		assert.equal(setupRes.status, 201);

		// The lockout triggered by the newer 5th failure MUST still block subsequent attempts.
		const postSetupCheck = checkAuthRateLimit(sharedIp);
		assert.equal(postSetupCheck.allowed, false);
		assert.equal(postSetupCheck.reason, 'ip_locked_out');

		// 2. Login route: same race between an earlier valid login and a newer 5th failed login.
		resetAuthStateForTests();
		for (let i = 0; i < 4; i++) {
			const badLogin = await loginPost(
				makeAuthRouteEvent(
					'http://aurora.local/api/auth/login',
					sharedIp,
					Promise.resolve({ email: 'ops@chaldea.local', password: 'wrong-password' })
				) as Parameters<typeof loginPost>[0]
			);
			assert.equal(badLogin.status, 401);
		}

		let releaseLoginBody!: (val: unknown) => void;
		const loginBodyPromise = new Promise((resolve) => {
			releaseLoginBody = resolve;
		});
		const inFlightLogin = loginPost(
			makeAuthRouteEvent(
				'http://aurora.local/api/auth/login',
				sharedIp,
				loginBodyPromise
			) as Parameters<typeof loginPost>[0]
		);

		const fifthLoginFail = await loginPost(
			makeAuthRouteEvent(
				'http://aurora.local/api/auth/login',
				sharedIp,
				Promise.resolve({ email: 'ops@chaldea.local', password: 'wrong-password' })
			) as Parameters<typeof loginPost>[0]
		);
		assert.equal(fifthLoginFail.status, 401);

		releaseLoginBody({ email: 'ops@chaldea.local', password: 'correct-horse-battery' });
		const loginRes = await inFlightLogin;
		assert.equal(loginRes.status, 200);

		const postLoginCheck = checkAuthRateLimit(sharedIp);
		assert.equal(postLoginCheck.allowed, false);
		assert.equal(postLoginCheck.reason, 'ip_locked_out');
	} finally {
		resetAuthStateForTests();
		if (prevDataDir === undefined) delete process.env.AURORA_DATA_DIR;
		else process.env.AURORA_DATA_DIR = prevDataDir;
		if (prevDisable === undefined) delete process.env.AURORA_DISABLE_AUTH;
		else process.env.AURORA_DISABLE_AUTH = prevDisable;
		if (prevEmail === undefined) delete process.env.AURORA_ADMIN_EMAIL;
		else process.env.AURORA_ADMIN_EMAIL = prevEmail;
		if (prevPass === undefined) delete process.env.AURORA_ADMIN_PASSWORD;
		else process.env.AURORA_ADMIN_PASSWORD = prevPass;
		fs.rmSync(dir, { recursive: true, force: true });
	}
});
