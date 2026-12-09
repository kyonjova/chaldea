import crypto from 'node:crypto';
import fs from 'node:fs';
import path from 'node:path';
import type { Cookies, RequestEvent } from '@sveltejs/kit';

export const SESSION_COOKIE = 'chaldea_aurora_session';
const SESSION_TTL_MS = 30 * 24 * 60 * 60 * 1000; // 30 days

interface StoredAuth {
	version: 1;
	email: string;
	passwordHash: string; // "scrypt$<saltHex>$<hashHex>"
	sessionSecret: string; // 32-byte hex
	createdAt: string;
}

export interface SessionPayload {
	email: string;
	exp: number;
}

export function isAuthDisabled(): boolean {
	const v = (process.env.AURORA_DISABLE_AUTH ?? '').trim().toLowerCase();
	return v === '1' || v === 'true' || v === 'yes';
}

export function isMockMode(): boolean {
	const v = (process.env.AURORA_MOCK ?? '').trim().toLowerCase();
	return v === '1' || v === 'true' || v === 'yes';
}

function dataDir(): string {
	return process.env.AURORA_DATA_DIR?.trim() || path.resolve(process.cwd(), '.data');
}

function authFilePath(): string {
	return path.join(dataDir(), 'auth.json');
}

function hashPassword(password: string): string {
	const salt = crypto.randomBytes(16).toString('hex');
	const derived = crypto.scryptSync(password, salt, 64, { N: 16384, r: 8, p: 1 });
	return `scrypt$${salt}$${derived.toString('hex')}`;
}

function verifyPassword(password: string, encoded: string): boolean {
	const parts = encoded.split('$');
	if (parts.length !== 3 || parts[0] !== 'scrypt') return false;
	const [, salt, expectedHex] = parts;
	const expected = Buffer.from(expectedHex, 'hex');
	const actual = crypto.scryptSync(password, salt, expected.length, { N: 16384, r: 8, p: 1 });
	if (actual.length !== expected.length) return false;
	return crypto.timingSafeEqual(actual, expected);
}

let cachedAuth: StoredAuth | null | undefined = undefined;

function readAuthFile(): StoredAuth | null {
	if (cachedAuth !== undefined) return cachedAuth;

	// Optional env bootstrap for non-interactive Docker deployments
	const envEmail = process.env.AURORA_ADMIN_EMAIL?.trim().toLowerCase();
	const envPassword = process.env.AURORA_ADMIN_PASSWORD;
	const envSecret = process.env.AURORA_SESSION_SECRET?.trim();

	const file = authFilePath();
	if (fs.existsSync(file)) {
		try {
			const raw = fs.readFileSync(file, 'utf8');
			const parsed = JSON.parse(raw) as StoredAuth;
			if (parsed?.email && parsed?.passwordHash && parsed?.sessionSecret) {
				cachedAuth = parsed;
				return parsed;
			}
		} catch {
			// Fall through to null so corrupt file doesn't crash boot
		}
	}

	if (envEmail && envPassword && envPassword.length >= 8) {
		const bootstrapped: StoredAuth = {
			version: 1,
			email: envEmail,
			passwordHash: hashPassword(envPassword),
			sessionSecret:
				envSecret && envSecret.length >= 32
					? envSecret
					: crypto.randomBytes(32).toString('hex'),
			createdAt: new Date().toISOString()
		};
		cachedAuth = bootstrapped;
		return bootstrapped;
	}

	cachedAuth = null;
	return null;
}

export function isSetupRequired(): boolean {
	if (isAuthDisabled()) return false;
	return readAuthFile() === null;
}

export function registerFirstAdmin(email: string, password: string): { ok: true; email: string } | { ok: false; error: string } {
	if (isAuthDisabled()) {
		return { ok: false, error: 'Authentication is disabled via AURORA_DISABLE_AUTH' };
	}
	if (readAuthFile() !== null) {
		return { ok: false, error: 'Admin account is already registered' };
	}

	const cleanEmail = email.trim().toLowerCase();
	if (!cleanEmail || !/^[^\s@]+@[^\s@]+\.[^\s@]+$/.test(cleanEmail)) {
		return { ok: false, error: 'Enter a valid email address' };
	}
	if (password.length < 8) {
		return { ok: false, error: 'Password must be at least 8 characters' };
	}
	if (password.length > 256) {
		return { ok: false, error: 'Password is too long' };
	}

	const dir = dataDir();
	fs.mkdirSync(dir, { recursive: true, mode: 0o700 });

	const stored: StoredAuth = {
		version: 1,
		email: cleanEmail,
		passwordHash: hashPassword(password),
		sessionSecret:
			process.env.AURORA_SESSION_SECRET?.trim() || crypto.randomBytes(32).toString('hex'),
		createdAt: new Date().toISOString()
	};

	const target = authFilePath();
	const tmp = `${target}.${process.pid}.${crypto.randomBytes(4).toString('hex')}.tmp`;
	fs.writeFileSync(tmp, JSON.stringify(stored, null, 2) + '\n', { mode: 0o600 });
	fs.chmodSync(tmp, 0o600);
	fs.renameSync(tmp, target);

	cachedAuth = stored;
	return { ok: true, email: cleanEmail };
}

export function verifyLogin(email: string, password: string): { ok: true; email: string } | { ok: false; error: string } {
	const auth = readAuthFile();
	if (!auth) {
		return { ok: false, error: 'Admin account has not been set up yet' };
	}
	const cleanEmail = email.trim().toLowerCase();
	const emailMatches = cleanEmail === auth.email;
	const pwMatches = verifyPassword(password, auth.passwordHash);
	if (!emailMatches || !pwMatches) {
		return { ok: false, error: 'Invalid email or password' };
	}
	return { ok: true, email: auth.email };
}

function signToken(payload: SessionPayload, secret: string): string {
	const body = Buffer.from(JSON.stringify(payload)).toString('base64url');
	const sig = crypto.createHmac('sha256', secret).update(body).digest('base64url');
	return `${body}.${sig}`;
}

function verifyToken(token: string, secret: string): SessionPayload | null {
	const dot = token.indexOf('.');
	if (dot <= 0) return null;
	const body = token.slice(0, dot);
	const sig = token.slice(dot + 1);
	const expected = crypto.createHmac('sha256', secret).update(body).digest('base64url');
	const a = Buffer.from(sig);
	const b = Buffer.from(expected);
	if (a.length !== b.length || !crypto.timingSafeEqual(a, b)) return null;
	try {
		const parsed = JSON.parse(Buffer.from(body, 'base64url').toString('utf8')) as SessionPayload;
		if (!parsed?.email || typeof parsed.exp !== 'number' || parsed.exp <= Date.now()) {
			return null;
		}
		return parsed;
	} catch {
		return null;
	}
}

export function isRequestHttps(event: RequestEvent): boolean {
	const proto = event.request.headers.get('x-forwarded-proto')?.split(',')[0]?.trim().toLowerCase();
	if (proto === 'https') return true;
	return event.url.protocol === 'https:';
}

export function setSessionCookie(event: RequestEvent, email: string): void {
	const auth = readAuthFile();
	if (!auth) return;
	const token = signToken({ email, exp: Date.now() + SESSION_TTL_MS }, auth.sessionSecret);
	event.cookies.set(SESSION_COOKIE, token, {
		path: '/',
		httpOnly: true,
		sameSite: 'lax',
		secure: isRequestHttps(event),
		maxAge: Math.floor(SESSION_TTL_MS / 1000)
	});
}

export function clearSessionCookie(cookies: Cookies): void {
	cookies.delete(SESSION_COOKIE, { path: '/' });
}

export function readSessionUser(cookies: Cookies): { email: string } | null {
	if (isAuthDisabled()) {
		return { email: 'operator@local' };
	}
	const auth = readAuthFile();
	if (!auth) return null;
	const raw = cookies.get(SESSION_COOKIE);
	if (!raw) return null;
	const payload = verifyToken(raw, auth.sessionSecret);
	if (!payload || payload.email !== auth.email) return null;
	return { email: payload.email };
}
