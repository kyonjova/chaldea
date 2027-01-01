import crypto from 'node:crypto';
import fs from 'node:fs';
import fsp from 'node:fs/promises';
import path from 'node:path';
import type { Cookies, RequestEvent } from '@sveltejs/kit';

export const SESSION_COOKIE = 'chaldea_aurora_session';
export const MISSING_ADDRESS_HEADER_IP = 'missing_address_header';
export const AUTH_CORRUPT_MESSAGE =
	'Credentials file is unreadable or corrupt; inspect or remove auth.json on the Aurora host';

export class AuthCorruptError extends Error {
	readonly causeDetail?: string;

	constructor(detail?: string) {
		super(AUTH_CORRUPT_MESSAGE);
		this.name = 'AuthCorruptError';
		this.causeDetail = detail;
	}
}
const SESSION_TTL_MS = 30 * 24 * 60 * 60 * 1000; // 30 days
const SCRYPT_OPTIONS: crypto.ScryptOptions = { N: 16384, r: 8, p: 1 };

// Per-IP & global auth rate-limiting limits
const IP_WINDOW_MS = 5 * 60 * 1000; // 5 minutes
const IP_MAX_ATTEMPTS = 10;
const LOCKOUT_THRESHOLD = 5;
const BASE_LOCKOUT_MS = 60 * 1000; // 1 min, doubles per consecutive failure up to 16 min
const MAX_LOCKOUT_EXP = 4;
const GLOBAL_WINDOW_MS = 60 * 1000; // 1 minute
const GLOBAL_MAX_ATTEMPTS = 30;
const UNKNOWN_WINDOW_MS = 60 * 1000; // 1 minute
const UNKNOWN_MAX_ATTEMPTS = 5; // bounded share of global budget, no lockout escalation (P-1 + Q-7)
const MAX_TRACKED_IPS = 2048;
const AUTH_AUDIT_MAX_BYTES = 1024 * 1024; // 1 MiB active + 1 rotated archive = 2 MiB hard cap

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

export interface AuthRateLimitAttempt {
	readonly id: number;
	readonly ip: string;
	readonly timestamp: number;
	readonly scope: 'ip' | 'unknown';
}

export type RateLimitDecision =
	| { allowed: true; attempt: AuthRateLimitAttempt }
	| { allowed: false; retryAfterSeconds?: number; reason?: string; attempt?: undefined };

interface AttemptEntry {
	readonly id: number;
	readonly timestamp: number;
	readonly ip: string;
}

interface IpBucket {
	attempts: AttemptEntry[];
	consecutiveFailures: number;
	lockedUntil: number;
	lastFailureAt: number;
	lastFailureSeq: number;
	lastSeen: number;
}

const ipBuckets = new Map<string, IpBucket>();
let globalAttempts: AttemptEntry[] = [];
let unknownAttempts: AttemptEntry[] = [];
let rateLimitSeq = 0;

export function isAuthDisabled(): boolean {
	const v = (process.env.AURORA_DISABLE_AUTH ?? '').trim().toLowerCase();
	return v === '1' || v === 'true' || v === 'yes';
}

export function isMockMode(): boolean {
	const v = (process.env.AURORA_MOCK ?? '').trim().toLowerCase();
	return v === '1' || v === 'true' || v === 'yes';
}

export function getDataDir(): string {
	return process.env.AURORA_DATA_DIR?.trim() || path.resolve(process.cwd(), '.data');
}

function authFilePath(): string {
	return path.join(getDataDir(), 'auth.json');
}

function authAuditFilePath(): string {
	return path.join(getDataDir(), 'auth-audit.jsonl');
}

function scryptAsync(password: string, salt: string, keylen: number): Promise<Buffer> {
	return new Promise((resolve, reject) => {
		crypto.scrypt(password, salt, keylen, SCRYPT_OPTIONS, (err, derived) => {
			if (err) reject(err);
			else resolve(derived);
		});
	});
}

async function hashPassword(password: string): Promise<string> {
	const salt = crypto.randomBytes(16).toString('hex');
	const derived = await scryptAsync(password, salt, 64);
	return `scrypt$${salt}$${derived.toString('hex')}`;
}

const MAX_PASSWORD_LEN = 256;

function resolveSessionSecret(): string {
	const envSecret = process.env.AURORA_SESSION_SECRET?.trim() ?? '';
	return envSecret.length >= 32 ? envSecret : crypto.randomBytes(32).toString('hex');
}

async function verifyPassword(password: string, encoded: string): Promise<boolean> {
	if (password.length > MAX_PASSWORD_LEN) return false;
	const parts = encoded.split('$');
	if (parts.length !== 3 || parts[0] !== 'scrypt') return false;
	const [, salt, expectedHex] = parts;
	const expected = Buffer.from(expectedHex, 'hex');
	if (expected.length === 0) return false;
	const actual = await scryptAsync(password, salt, expected.length);
	if (actual.length !== expected.length) return false;
	return crypto.timingSafeEqual(actual, expected);
}

// Stat-stamped credential cache: automatically detects external edits, rotations, or deletion
// of `auth.json` and changes to `AURORA_ADMIN_*` env vars without restarting Aurora.
let cachedSource: 'none' | 'file' | 'env' = 'none';
let cachedFileStamp = '';
let cachedEnvHash = '';
let cachedAuth: StoredAuth | null = null;

function envBootstrapHash(email: string, password: string, secret: string): string {
	return crypto
		.createHash('sha256')
		.update(`${email}\0${password}\0${secret}`)
		.digest('hex');
}

function clearAuthCache(): void {
	cachedSource = 'none';
	cachedFileStamp = '';
	cachedEnvHash = '';
	cachedAuth = null;
}

function isValidStoredAuth(value: unknown): value is StoredAuth {
	if (!value || typeof value !== 'object' || Array.isArray(value)) return false;
	const rec = value as Record<string, unknown>;
	if (rec.version !== 1) return false;
	if (typeof rec.email !== 'string' || rec.email.trim().length === 0) return false;
	if (typeof rec.passwordHash !== 'string') return false;
	const hashParts = rec.passwordHash.split('$');
	if (
		hashParts.length !== 3 ||
		hashParts[0] !== 'scrypt' ||
		hashParts[1].length === 0 ||
		hashParts[2].length < 32 ||
		!/^[0-9a-f]+$/i.test(hashParts[2])
	) {
		return false;
	}
	if (typeof rec.sessionSecret !== 'string' || rec.sessionSecret.length < 32) return false;
	return true;
}

async function readAuthFile(): Promise<StoredAuth | null> {
	const file = authFilePath();
	let stat: fs.Stats | null = null;
	try {
		stat = await fsp.stat(file);
	} catch (err) {
		const code = (err as NodeJS.ErrnoException | null)?.code;
		if (code !== 'ENOENT') {
			clearAuthCache();
			const detail = err instanceof Error ? err.message : String(err);
			console.error(`[aurora-auth] Unable to stat credentials file ${file}: ${detail}`);
			throw new AuthCorruptError(detail);
		}
	}

	if (stat !== null) {
		if (!stat.isFile()) {
			clearAuthCache();
			console.error(`[aurora-auth] Credentials path ${file} is not a regular file`);
			throw new AuthCorruptError('credentials path is not a regular file');
		}
		const stamp = `${stat.mtimeMs}:${stat.ino}:${stat.size}`;
		if (cachedSource === 'file' && cachedFileStamp === stamp && cachedAuth) {
			return cachedAuth;
		}
		let raw: string;
		try {
			raw = await fsp.readFile(file, 'utf8');
		} catch (err) {
			const code = (err as NodeJS.ErrnoException | null)?.code;
			if (code === 'ENOENT') {
				stat = null;
			} else {
				clearAuthCache();
				const detail = err instanceof Error ? err.message : String(err);
				console.error(`[aurora-auth] Unable to read credentials file ${file}: ${detail}`);
				throw new AuthCorruptError(detail);
			}
		}
		if (stat !== null) {
			let parsed: unknown;
			try {
				parsed = JSON.parse(raw!);
			} catch (err) {
				clearAuthCache();
				const detail = err instanceof Error ? err.message : String(err);
				console.error(`[aurora-auth] Credentials file ${file} contains invalid JSON: ${detail}`);
				throw new AuthCorruptError(detail);
			}
			if (!isValidStoredAuth(parsed)) {
				clearAuthCache();
				console.error(
					`[aurora-auth] Credentials file ${file} is missing required fields or has an invalid schema`
				);
				throw new AuthCorruptError('invalid credentials schema');
			}
			cachedSource = 'file';
			cachedFileStamp = stamp;
			cachedEnvHash = '';
			cachedAuth = parsed;
			return parsed;
		}
	}

	// Optional env bootstrap for non-interactive Docker deployments when auth.json is absent
	const envEmail = process.env.AURORA_ADMIN_EMAIL?.trim().toLowerCase() ?? '';
	const envPassword = process.env.AURORA_ADMIN_PASSWORD ?? '';
	const envSecret = process.env.AURORA_SESSION_SECRET?.trim() ?? '';

	if (envEmail && envPassword && envPassword.length >= 8) {
		const digest = envBootstrapHash(envEmail, envPassword, envSecret);
		if (cachedSource === 'env' && cachedEnvHash === digest && cachedAuth) {
			return cachedAuth;
		}
		const bootstrapped: StoredAuth = {
			version: 1,
			email: envEmail,
			passwordHash: await hashPassword(envPassword),
			sessionSecret: resolveSessionSecret(),
			createdAt: new Date().toISOString()
		};
		cachedSource = 'env';
		cachedFileStamp = '';
		cachedEnvHash = digest;
		cachedAuth = bootstrapped;
		return bootstrapped;
	}

	clearAuthCache();
	return null;
}

let warnedShortXffDepth = false;
const MISSING_HEADER_AUDIT_WINDOW_MS = 60_000;
const MISSING_HEADER_AUDIT_MAX_PER_WINDOW = 10;
let missingHeaderAuditTimes: number[] = [];

export function shouldAuditMissingAddressHeader(now = Date.now()): boolean {
	missingHeaderAuditTimes = missingHeaderAuditTimes.filter(
		(t) => now - t < MISSING_HEADER_AUDIT_WINDOW_MS
	);
	if (missingHeaderAuditTimes.length >= MISSING_HEADER_AUDIT_MAX_PER_WINDOW) {
		return false;
	}
	missingHeaderAuditTimes.push(now);
	return true;
}

export function parseXffDepth(): number | null {
	const raw = process.env.XFF_DEPTH;
	if (raw === undefined || raw === '') return 1;
	// Reject leading zeros, whitespace padding, signs, or non-digits.
	if (!/^[1-9]\d*$/.test(raw)) return null;
	const parsed = Number.parseInt(raw, 10);
	return parsed >= 1 && parsed <= 32 ? parsed : null;
}

export function getClientIp(event: RequestEvent): string {
	// Only consult ADDRESS_HEADER when explicitly configured for a non-bypassable reverse-proxy
	// deployment (P-5); never trust client-supplied headers on direct exposure.
	// Validate ADDRESS_HEADER + XFF_DEPTH directly BEFORE falling back to getClientAddress() so
	// short-hop headers and invalid XFF_DEPTH values fail closed consistently (H-2 / L-2).
	const addrHeader = process.env.ADDRESS_HEADER?.trim().toLowerCase();
	if (addrHeader) {
		const depth = parseXffDepth();
		if (depth === null) {
			return MISSING_ADDRESS_HEADER_IP;
		}
		const raw = event.request.headers.get(addrHeader);
		if (raw) {
			const parts = raw
				.split(',')
				.map((s) => s.trim())
				.filter(Boolean);
			if (parts.length >= depth) {
				const picked = parts[parts.length - depth];
				if (picked) return picked;
			}
			if (!warnedShortXffDepth) {
				warnedShortXffDepth = true;
				console.warn(
					`[aurora] ${addrHeader} had ${parts.length} hop(s) but XFF_DEPTH=${depth}; failing closed. ` +
						'Ensure XFF_DEPTH matches your exact reverse-proxy hop count and Aurora port 3000 is not directly reachable.'
				);
			}
			return MISSING_ADDRESS_HEADER_IP;
		}
		// ADDRESS_HEADER is configured for a reverse proxy but the header is absent: fail closed
		// instead of sharing the `'unknown'` bucket.
		return MISSING_ADDRESS_HEADER_IP;
	}
	try {
		const addr = event.getClientAddress();
		if (addr) return addr;
	} catch {
		// Adapter may not expose getClientAddress in unit tests
	}
	return 'unknown';
}

function pruneBuckets(now: number): void {
	if (ipBuckets.size <= MAX_TRACKED_IPS) return;
	for (const [ip, b] of ipBuckets.entries()) {
		if (b.lockedUntil <= now && now - b.lastSeen > IP_WINDOW_MS) {
			ipBuckets.delete(ip);
		}
	}
	while (ipBuckets.size > MAX_TRACKED_IPS) {
		const oldestKey = ipBuckets.keys().next().value;
		if (!oldestKey) break;
		ipBuckets.delete(oldestKey);
	}
}

export function checkAuthRateLimit(ip: string, now = Date.now()): RateLimitDecision {
	pruneBuckets(now);

	const cleanIp = ip.trim();
	// 0. Fail closed when ADDRESS_HEADER is configured but absent on the request:
	// never consume global or unknown budget slots for a misrouted/bypassed proxy request.
	if (cleanIp === MISSING_ADDRESS_HEADER_IP) {
		return {
			allowed: false,
			retryAfterSeconds: 60,
			reason: 'missing_address_header'
		};
	}

	// 1. Global attempt ceiling across all sources
	globalAttempts = globalAttempts.filter((e) => now - e.timestamp < GLOBAL_WINDOW_MS);
	if (globalAttempts.length >= GLOBAL_MAX_ATTEMPTS) {
		const oldest = globalAttempts[0]?.timestamp ?? now;
		const retryAfterSeconds = Math.max(1, Math.ceil((oldest + GLOBAL_WINDOW_MS - now) / 1000));
		return {
			allowed: false,
			retryAfterSeconds,
			reason: 'global_rate_limit'
		};
	}

	// 2. Unidentifiable clients ('unknown') get a dedicated bounded sliding-window cap
	// without exponential lockout escalation while preventing missing-header clients from
	// exhausting the global ceiling for identified operators.
	if (!cleanIp || cleanIp === 'unknown') {
		unknownAttempts = unknownAttempts.filter((e) => now - e.timestamp < UNKNOWN_WINDOW_MS);
		if (unknownAttempts.length >= UNKNOWN_MAX_ATTEMPTS) {
			const oldest = unknownAttempts[0]?.timestamp ?? now;
			const retryAfterSeconds = Math.max(
				1,
				Math.ceil((oldest + UNKNOWN_WINDOW_MS - now) / 1000)
			);
			return {
				allowed: false,
				retryAfterSeconds,
				reason: 'unknown_ip_rate_limit'
			};
		}
		const id = ++rateLimitSeq;
		const entry: AttemptEntry = { id, timestamp: now, ip: 'unknown' };
		unknownAttempts.push(entry);
		globalAttempts.push(entry);
		return {
			allowed: true,
			attempt: { id, ip: 'unknown', timestamp: now, scope: 'unknown' }
		};
	}

	// 3. Per-IP lockout & sliding window
	let bucket = ipBuckets.get(cleanIp);
	if (!bucket) {
		bucket = {
			attempts: [],
			consecutiveFailures: 0,
			lockedUntil: 0,
			lastFailureAt: 0,
			lastFailureSeq: 0,
			lastSeen: now
		};
		ipBuckets.set(cleanIp, bucket);
	}
	bucket.lastSeen = now;
	if (bucket.lockedUntil > now) {
		return {
			allowed: false,
			retryAfterSeconds: Math.max(1, Math.ceil((bucket.lockedUntil - now) / 1000)),
			reason: 'ip_locked_out'
		};
	}
	bucket.attempts = bucket.attempts.filter((e) => now - e.timestamp < IP_WINDOW_MS);
	if (bucket.attempts.length >= IP_MAX_ATTEMPTS) {
		const oldest = bucket.attempts[0]?.timestamp ?? now;
		return {
			allowed: false,
			retryAfterSeconds: Math.max(1, Math.ceil((oldest + IP_WINDOW_MS - now) / 1000)),
			reason: 'ip_rate_limit'
		};
	}

	const id = ++rateLimitSeq;
	const entry: AttemptEntry = { id, timestamp: now, ip: cleanIp };
	bucket.attempts.push(entry);
	globalAttempts.push(entry);
	return {
		allowed: true,
		attempt: { id, ip: cleanIp, timestamp: now, scope: 'ip' }
	};
}

export function recordAuthFailure(ip: string, now = Date.now()): void {
	const cleanIp = ip.trim();
	if (!cleanIp || cleanIp === 'unknown' || cleanIp === MISSING_ADDRESS_HEADER_IP) return;
	const bucket = ipBuckets.get(cleanIp) ?? {
		attempts: [],
		consecutiveFailures: 0,
		lockedUntil: 0,
		lastFailureAt: 0,
		lastFailureSeq: 0,
		lastSeen: now
	};
	const failSeq = ++rateLimitSeq;
	bucket.consecutiveFailures += 1;
	bucket.lastFailureAt = Math.max(bucket.lastFailureAt, now);
	bucket.lastFailureSeq = failSeq;
	bucket.lastSeen = now;
	if (bucket.consecutiveFailures >= LOCKOUT_THRESHOLD) {
		const exp = Math.min(bucket.consecutiveFailures - LOCKOUT_THRESHOLD, MAX_LOCKOUT_EXP);
		bucket.lockedUntil = now + BASE_LOCKOUT_MS * 2 ** exp;
	}
	ipBuckets.set(cleanIp, bucket);
}

function removeAttemptById(entries: AttemptEntry[], id: number): boolean {
	const idx = entries.findIndex((entry) => entry.id === id);
	if (idx === -1) return false;
	entries.splice(idx, 1);
	return true;
}

export function recordAuthSuccess(ip: string, attempt: AuthRateLimitAttempt): void {
	const cleanIp = ip.trim();
	if (cleanIp === MISSING_ADDRESS_HEADER_IP) return;

	// Refund the exact accepted attempt so concurrent failures from other clients or
	// overlapping requests on the same IP are never dropped from rate-limit windows.
	removeAttemptById(globalAttempts, attempt.id);
	if (attempt.scope === 'unknown') {
		removeAttemptById(unknownAttempts, attempt.id);
		return;
	}
	const bucket = ipBuckets.get(attempt.ip);
	if (bucket) {
		removeAttemptById(bucket.attempts, attempt.id);
		if (bucket.lastFailureSeq < attempt.id && bucket.lastFailureAt <= attempt.timestamp) {
			bucket.consecutiveFailures = 0;
			bucket.lockedUntil = 0;
		}
	}
}

export function resetAuthStateForTests(): void {
	ipBuckets.clear();
	globalAttempts = [];
	unknownAttempts = [];
	rateLimitSeq = 0;
	missingHeaderAuditTimes = [];
	clearAuthCache();
}

export async function recordAuthAuditEvent(
	entry: {
		event: 'login_failed' | 'login_rate_limited' | 'setup_failed' | 'setup_rate_limited';
		ip: string;
		email?: string;
		reason: string;
	},
	maxBytes = AUTH_AUDIT_MAX_BYTES
): Promise<void> {
	const record = {
		at: Date.now(),
		category: 'auth',
		event: entry.event,
		ip: entry.ip,
		email: entry.email ? entry.email.trim().toLowerCase() : undefined,
		reason: entry.reason
	};
	const line = JSON.stringify(record);
	console.warn(`[aurora-auth] ${line}`);
	try {
		const dir = getDataDir();
		await fsp.mkdir(dir, { recursive: true, mode: 0o700 });
		const target = authAuditFilePath();
		// Rotate active file -> .1 once it reaches `maxBytes` (1 active + 1 archive hard cap, P-3).
		if (maxBytes > 0) {
			try {
				const stat = await fsp.stat(target);
				if (stat.size >= maxBytes) {
					await fsp.rename(target, `${target}.1`);
				}
			} catch {
				// File does not exist yet
			}
		}
		await fsp.appendFile(target, `${line}\n`, { mode: 0o600 });
	} catch {
		// Best-effort audit persistence; warning already logged to stderr
	}
}

export async function isSetupRequired(): Promise<boolean> {
	if (isAuthDisabled()) return false;
	return (await readAuthFile()) === null;
}

export async function registerFirstAdmin(
	email: string,
	password: string
): Promise<{ ok: true; email: string } | { ok: false; error: string }> {
	if (isAuthDisabled()) {
		return { ok: false, error: 'Authentication is disabled via AURORA_DISABLE_AUTH' };
	}
	if ((await readAuthFile()) !== null) {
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

	const dir = getDataDir();
	await fsp.mkdir(dir, { recursive: true, mode: 0o700 });
	await fsp.chmod(dir, 0o700).catch(() => {});

	const stored: StoredAuth = {
		version: 1,
		email: cleanEmail,
		passwordHash: await hashPassword(password),
		sessionSecret: resolveSessionSecret(),
		createdAt: new Date().toISOString()
	};

	const target = authFilePath();
	try {
		await fsp.writeFile(target, JSON.stringify(stored, null, 2) + '\n', {
			flag: 'wx',
			mode: 0o600
		});
		await fsp.chmod(target, 0o600);
	} catch (err) {
		const code = (err as NodeJS.ErrnoException | null)?.code;
		if (code === 'EEXIST') {
			return { ok: false, error: 'Admin account is already registered' };
		}
		throw err;
	}

	try {
		const stat = fs.statSync(target);
		cachedSource = 'file';
		cachedFileStamp = `${stat.mtimeMs}:${stat.ino}:${stat.size}`;
		cachedEnvHash = '';
		cachedAuth = stored;
	} catch {
		cachedSource = 'none';
		cachedAuth = null;
	}
	return { ok: true, email: cleanEmail };
}

export async function verifyLogin(
	email: string,
	password: string
): Promise<{ ok: true; email: string } | { ok: false; error: string }> {
	const auth = await readAuthFile();
	if (!auth) {
		return { ok: false, error: 'Admin account has not been set up yet' };
	}
	const cleanEmail = email.trim().toLowerCase();
	const emailMatches = cleanEmail === auth.email;
	const pwMatches = await verifyPassword(password, auth.passwordHash);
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
	const protoHeader = process.env.PROTOCOL_HEADER?.trim().toLowerCase();
	if (protoHeader) {
		const proto = event.request.headers.get(protoHeader)?.split(',')[0]?.trim().toLowerCase();
		if (proto) {
			return proto === 'https';
		}
		// When PROTOCOL_HEADER is configured but absent on the request, fall back to
		// ORIGIN so Secure cookies and HSTS stay aligned with CSRF origin validation.
		const configuredOrigin = process.env.ORIGIN?.trim().toLowerCase();
		if (configuredOrigin) {
			return configuredOrigin.startsWith('https://');
		}
		return false;
	}
	const configuredOrigin = process.env.ORIGIN?.trim().toLowerCase();
	if (configuredOrigin) {
		return configuredOrigin.startsWith('https://');
	}
	const rawReq = (event.platform as { req?: { socket?: { encrypted?: boolean } } } | undefined)
		?.req;
	if (rawReq) {
		return rawReq.socket?.encrypted === true;
	}
	return event.url.protocol === 'https:';
}

export async function setSessionCookie(event: RequestEvent, email: string): Promise<void> {
	const auth = await readAuthFile();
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

export async function readSessionUser(cookies: Cookies): Promise<{ email: string } | null> {
	if (isAuthDisabled()) {
		return { email: 'operator@local' };
	}
	const auth = await readAuthFile();
	if (!auth) return null;
	const raw = cookies.get(SESSION_COOKIE);
	if (!raw) return null;
	const payload = verifyToken(raw, auth.sessionSecret);
	if (!payload || payload.email !== auth.email) return null;
	return { email: payload.email };
}

export type AuthPostPreludeResult =
	| { ok: true; ip: string; email: string; password: string; attempt: AuthRateLimitAttempt }
	| { ok: false; response: Response };

/**
 * Shared rate-limit, missing-header audit cap, and JSON body parsing prelude for
 * `/api/auth/login` and `/api/auth/setup`.
 */
export async function enforceAuthPostPrelude(
	event: RequestEvent,
	kind: 'login' | 'setup'
): Promise<AuthPostPreludeResult> {
	const ip = getClientIp(event);
	const limit = checkAuthRateLimit(ip);
	if (!limit.allowed) {
		const isMissingHeader = limit.reason === 'missing_address_header';
		if (!isMissingHeader || shouldAuditMissingAddressHeader()) {
			await recordAuthAuditEvent({
				event: kind === 'login' ? 'login_rate_limited' : 'setup_rate_limited',
				ip,
				reason: limit.reason ?? 'rate_limited'
			});
		}
		if (isMissingHeader) {
			return {
				ok: false,
				response: new Response(
					JSON.stringify({
						error:
							'Reverse proxy address header is missing or has fewer hops than configured XFF_DEPTH'
					}),
					{ status: 400, headers: { 'Content-Type': 'application/json' } }
				)
			};
		}
		const retryAfter = limit.retryAfterSeconds ?? 60;
		return {
			ok: false,
			response: new Response(
				JSON.stringify({
					error: `Too many ${kind} attempts. Retry in ${retryAfter}s.`
				}),
				{
					status: 429,
					headers: {
						'Content-Type': 'application/json',
						'Retry-After': String(retryAfter)
					}
				}
			)
		};
	}

	let body: { email?: string; password?: string };
	try {
		const parsed: unknown = await event.request.json();
		if (!parsed || typeof parsed !== 'object' || Array.isArray(parsed)) {
			throw new TypeError('Expected JSON object');
		}
		body = parsed as { email?: string; password?: string };
	} catch {
		recordAuthFailure(ip);
		await recordAuthAuditEvent({
			event: kind === 'login' ? 'login_failed' : 'setup_failed',
			ip,
			reason: 'invalid_json'
		});
		return {
			ok: false,
			response: new Response(JSON.stringify({ error: 'Invalid JSON body' }), {
				status: 400,
				headers: { 'Content-Type': 'application/json' }
			})
		};
	}

	return {
		ok: true,
		ip,
		email: typeof body.email === 'string' ? body.email : '',
		password: typeof body.password === 'string' ? body.password : '',
		attempt: limit.attempt
	};
}
