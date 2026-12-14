import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import {
	MISSING_ADDRESS_HEADER_IP,
	checkAuthRateLimit,
	enforceAuthPostPrelude,
	getClientIp,
	isRequestHttps,
	isSetupRequired,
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

		// Success clears consecutive failure lockout.
		recordAuthSuccess(ip);
		assert.equal(checkAuthRateLimit(ip, baseNow + 1000).allowed, true);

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
		assert.equal(checkAuthRateLimit('unknown', baseNow + 61_000).allowed, true);
		// Successful 'unknown' logins refund their slot so legitimate traffic is unaffected.
		recordAuthSuccess('unknown');
		for (let i = 0; i < 10; i++) {
			assert.equal(checkAuthRateLimit('unknown', baseNow + 61_500 + i * 50).allowed, true);
			recordAuthSuccess('unknown');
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
			assert.equal(checkAuthRateLimit('192.0.2.5', baseNow + i * 100).allowed, true);
			recordAuthSuccess('192.0.2.5');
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
	} finally {
		if (prevProtoHeader === undefined) delete process.env.PROTOCOL_HEADER;
		else process.env.PROTOCOL_HEADER = prevProtoHeader;
		if (prevOrigin === undefined) delete process.env.ORIGIN;
		else process.env.ORIGIN = prevOrigin;
	}
});
