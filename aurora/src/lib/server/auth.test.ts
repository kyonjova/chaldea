import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import {
	MISSING_ADDRESS_HEADER_IP,
	checkAuthRateLimit,
	getClientIp,
	isSetupRequired,
	recordAuthAuditEvent,
	recordAuthFailure,
	recordAuthSuccess,
	registerFirstAdmin,
	resetAuthStateForTests,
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
