import type { RequestEvent } from '@sveltejs/kit';
import type { GatewayStatus } from '../types.ts';
import { isMockMode } from './auth.ts';

export const GATEWAY_BRIDGE_SYMBOL = Symbol.for('chaldea.aurora.gatewayBridge');

export type GatewayBridgeMode = 'running' | 'degraded' | 'standby' | 'external' | 'shutting_down';

export interface GatewayBridgeState {
	mode: GatewayBridgeMode;
	adminUrl: string | null;
	adminToken: string | null;
	listenAddr: string | null;
	lastError: string | null;
	restartCount: number;
	nextRetryAt?: number | null;
}

interface GatewayBridge {
	getState(): GatewayBridgeState;
}

const DEFAULT_ADMIN_TIMEOUT_MS = 10_000;
export const MAX_ADMIN_REQUEST_BODY_BYTES = 64 * 1024;
export const MAX_ADMIN_RESPONSE_BODY_BYTES = 4 * 1024 * 1024;
const KEY_ID_PATTERN = /^[A-Za-z0-9_-]{1,64}$/;

class BodyTooLargeError extends Error {
	constructor() {
		super('Body exceeded size limit');
		this.name = 'BodyTooLargeError';
	}
}

class BodyAbortedError extends Error {
	constructor() {
		super('Body read aborted');
		this.name = 'BodyAbortedError';
	}
}

function parseContentLength(headers: Headers): number | null {
	const raw = headers.get('content-length')?.trim();
	if (!raw || !/^\d+$/.test(raw)) return null;
	const parsed = Number(raw);
	return Number.isSafeInteger(parsed) ? parsed : Number.MAX_SAFE_INTEGER;
}

async function readBoundedBytes(
	stream: ReadableStream<Uint8Array> | null,
	maxBytes: number,
	signal: AbortSignal
): Promise<Uint8Array<ArrayBuffer>> {
	if (signal.aborted) {
		void stream?.cancel().catch(() => {});
		throw new BodyAbortedError();
	}
	if (!stream) {
		return new Uint8Array(0);
	}

	const reader = stream.getReader();
	let onAbort: (() => void) | null = null;
	const abortPromise = new Promise<never>((_resolve, reject) => {
		onAbort = () => {
			reject(new BodyAbortedError());
			void reader.cancel().catch(() => {});
		};
		signal.addEventListener('abort', onAbort, { once: true });
	});
	// Prevent unhandled rejection if signal aborts right as reader settles.
	abortPromise.catch(() => {});

	const chunks: Uint8Array[] = [];
	let total = 0;
	try {
		for (;;) {
			const { done, value } = await Promise.race([reader.read(), abortPromise]);
			if (signal.aborted) {
				throw new BodyAbortedError();
			}
			if (done) break;
			if (value && value.byteLength > 0) {
				total += value.byteLength;
				if (total > maxBytes) {
					void reader.cancel().catch(() => {});
					throw new BodyTooLargeError();
				}
				chunks.push(value);
			}
		}
	} finally {
		if (onAbort) {
			signal.removeEventListener('abort', onAbort);
		}
		try {
			reader.releaseLock();
		} catch {
			// Reader may already be cancelled/released.
		}
	}

	const out = new Uint8Array(total);
	let offset = 0;
	for (const chunk of chunks) {
		out.set(chunk, offset);
		offset += chunk.byteLength;
	}
	return out;
}

export function validateGatewayKeyId(id: string): boolean {
	return KEY_ID_PATTERN.test(id);
}

export function isLoopbackAdminUrl(raw: string): boolean {
	if (raw.includes('?') || raw.includes('#')) return false;
	try {
		const url = new URL(raw);
		if (url.protocol !== 'http:') return false;
		if (url.username || url.password) return false;
		if (url.pathname !== '/' || url.search || url.hash) return false;
		const host = url.hostname.toLowerCase();
		return host === '127.0.0.1' || host === '::1' || host === '[::1]' || host === 'localhost';
	} catch {
		return false;
	}
}

function readBridgeStatePerRequest(): GatewayBridgeState {
	const bridge = (globalThis as Record<PropertyKey, unknown>)[GATEWAY_BRIDGE_SYMBOL] as
		GatewayBridge | undefined;
	if (bridge && typeof bridge.getState === 'function') {
		return bridge.getState();
	}

	const envAdminUrl = process.env.CHALDEA_GATEWAY_ADMIN_URL?.trim() || '';
	if (envAdminUrl) {
		const envAdminToken = process.env.CHALDEA_GATEWAY_ADMIN_TOKEN?.trim() || null;
		return {
			mode: 'external',
			adminUrl: envAdminUrl.replace(/\/+$/, ''),
			adminToken: envAdminToken,
			listenAddr: null,
			lastError: envAdminToken
				? null
				: 'CHALDEA_GATEWAY_ADMIN_TOKEN is not configured for CHALDEA_GATEWAY_ADMIN_URL',
			restartCount: 0,
			nextRetryAt: null
		};
	}

	return {
		mode: 'standby',
		adminUrl: null,
		adminToken: null,
		listenAddr: null,
		lastError: null,
		restartCount: 0,
		nextRetryAt: null
	};
}

function lookupEnvTrimmed(primary: string, fallback: string): string {
	const p = process.env[primary]?.trim();
	if (p) return p;
	const f = process.env[fallback]?.trim();
	return f ?? '';
}

export function configuredModelPrefix(): string {
	return lookupEnvTrimmed('CHALDEA_GATEWAY_MODEL_PREFIX', 'AURORA_GATEWAY_MODEL_PREFIX');
}

export function configuredRetentionDays(): number {
	const raw = lookupEnvTrimmed(
		'CHALDEA_GATEWAY_REQUEST_RETENTION_DAYS',
		'AURORA_GATEWAY_REQUEST_RETENTION_DAYS'
	);
	if (/^\d+$/.test(raw)) {
		const parsed = Number.parseInt(raw, 10);
		if (parsed >= 0 && parsed <= 4_294_967_295) return parsed;
	}
	return 30;
}

export function configuredUsageRetentionDays(): number {
	const raw = lookupEnvTrimmed(
		'CHALDEA_GATEWAY_USAGE_RETENTION_DAYS',
		'AURORA_GATEWAY_USAGE_RETENTION_DAYS'
	);
	if (/^\d+$/.test(raw)) {
		const parsed = Number.parseInt(raw, 10);
		if (parsed >= 0 && parsed <= 3650) return parsed;
	}
	return 365;
}

function buildOfflineStatus(
	state: 'standby' | 'degraded' | 'shutting_down',
	lastError: string | null = null,
	restartCount = 0,
	nextRetryAt: number | null = null
): GatewayStatus {
	return {
		state,
		listen_addr: null,
		model_prefix: configuredModelPrefix(),
		active_streams: 0,
		active_keys: 0,
		total_keys: 0,
		log_dropped_total: 0,
		store_errors_total: 0,
		parse_fallbacks_total: 0,
		retention_days: configuredRetentionDays(),
		usage_retention_days: configuredUsageRetentionDays(),
		uptime_secs: 0,
		...(lastError !== null ? { last_error: lastError } : {}),
		...(restartCount > 0 ? { restart_count: restartCount } : {}),
		...(nextRetryAt !== null ? { next_retry_at: nextRetryAt } : {})
	};
}

function jsonResponse(body: unknown, status = 200): Response {
	return new Response(JSON.stringify(body), {
		status,
		headers: {
			'Content-Type': 'application/json',
			'Cache-Control': 'no-store'
		}
	});
}

export interface ProxyGatewayAdminOptions {
	isStatus?: boolean;
	timeoutMs?: number;
}

/**
 * Dispatch an allowlisted `/api/inference/*` route by exact `(method, segments)` pair,
 * rejecting malformed key IDs with `400` and unmatched routes with `404`.
 */
export async function dispatchInferenceRoute(
	event: RequestEvent,
	rawPath: string
): Promise<Response> {
	const method = event.request.method;
	const segments = rawPath ? rawPath.split('/') : [];

	if (segments.length === 1) {
		const [head] = segments;
		if (head === 'status' && method === 'GET') {
			return proxyGatewayAdmin(event, 'status', { isStatus: true });
		}
		if (head === 'keys' && (method === 'GET' || method === 'POST')) {
			return proxyGatewayAdmin(event, 'keys');
		}
		if (head === 'usage' && method === 'GET') {
			return proxyGatewayAdmin(event, 'usage');
		}
		if (head === 'requests' && method === 'GET') {
			return proxyGatewayAdmin(event, 'requests');
		}
	} else if (
		segments.length === 2 &&
		segments[0] === 'keys' &&
		(method === 'PATCH' || method === 'DELETE')
	) {
		const id = segments[1];
		if (!validateGatewayKeyId(id)) {
			return jsonResponse({ error: 'Invalid virtual key ID' }, 400);
		}
		return proxyGatewayAdmin(event, `keys/${encodeURIComponent(id)}`);
	} else if (
		segments.length === 3 &&
		segments[0] === 'keys' &&
		segments[2] === 'rotate' &&
		method === 'POST'
	) {
		const id = segments[1];
		if (!validateGatewayKeyId(id)) {
			return jsonResponse({ error: 'Invalid virtual key ID' }, 400);
		}
		return proxyGatewayAdmin(event, `keys/${encodeURIComponent(id)}/rotate`);
	}

	return jsonResponse({ error: 'Unknown inference API route' }, 404);
}

/**
 * Forward a session-authenticated `/api/inference/*` request to `chaldea-gateway`'s
 * loopback admin API (or `AURORA_MOCK=1` simulator). Reads `globalThis` bridge state
 * on every request so post-boot gateway respawns with new ephemeral ports work seamlessly.
 */
export async function proxyGatewayAdmin(
	event: RequestEvent,
	adminPath: string,
	options: ProxyGatewayAdminOptions = {}
): Promise<Response> {
	const cleanPath = adminPath.replace(/^\/+/, '');
	if (isMockMode()) {
		const { handleMockGatewayApi } = await import('./mock-gateway.ts');
		return handleMockGatewayApi(event, cleanPath);
	}

	const bridge = readBridgeStatePerRequest();
	if (bridge.mode === 'shutting_down') {
		if (options.isStatus) {
			return jsonResponse(
				buildOfflineStatus('shutting_down', bridge.lastError ?? 'Aurora is shutting down'),
				200
			);
		}
		return jsonResponse({ error: 'Aurora is shutting down' }, 503);
	}

	if (bridge.mode === 'standby') {
		if (options.isStatus) {
			return jsonResponse(buildOfflineStatus('standby'), 200);
		}
		return jsonResponse(
			{ error: 'Inference gateway is in standby mode (UPLINK_INFERENCE_URL is not configured)' },
			503
		);
	}

	if (
		bridge.mode === 'degraded' ||
		!bridge.adminUrl ||
		!bridge.adminToken ||
		!isLoopbackAdminUrl(bridge.adminUrl)
	) {
		const reason =
			bridge.lastError ??
			(bridge.adminUrl && !bridge.adminToken
				? 'CHALDEA_GATEWAY_ADMIN_TOKEN is not configured for CHALDEA_GATEWAY_ADMIN_URL'
				: 'Inference gateway admin endpoint is unavailable');
		if (options.isStatus) {
			return jsonResponse(
				buildOfflineStatus('degraded', reason, bridge.restartCount, bridge.nextRetryAt ?? null),
				200
			);
		}
		return jsonResponse({ error: 'Inference gateway is temporarily unavailable' }, 503);
	}

	const baseUrl = new URL(`${bridge.adminUrl}/admin/`);
	const target = new URL(cleanPath, baseUrl);
	if (!target.pathname.startsWith(baseUrl.pathname)) {
		return jsonResponse({ error: 'Invalid gateway admin path' }, 400);
	}
	target.search = event.url.search || '';

	const headers = new Headers();
	headers.set('X-Chaldea-Admin-Token', bridge.adminToken);
	const contentType = event.request.headers.get('content-type');
	if (contentType) headers.set('Content-Type', contentType);
	const accept = event.request.headers.get('accept');
	if (accept) headers.set('Accept', accept);

	const method = event.request.method;
	const hasBody = method !== 'GET' && method !== 'HEAD';

	if (hasBody) {
		const declaredLen = parseContentLength(event.request.headers);
		if (declaredLen !== null && declaredLen > MAX_ADMIN_REQUEST_BODY_BYTES) {
			return jsonResponse({ error: 'Request body exceeds 64 KiB limit' }, 413);
		}
	}

	const timeoutMs = options.timeoutMs ?? DEFAULT_ADMIN_TIMEOUT_MS;
	const controller = new AbortController();
	let timedOut = false;
	const timer = setTimeout(() => {
		timedOut = true;
		controller.abort();
	}, timeoutMs);
	timer.unref?.();
	const onRequestAbort = () => controller.abort();
	if (event.request.signal.aborted) {
		controller.abort();
	} else {
		event.request.signal.addEventListener('abort', onRequestAbort, { once: true });
	}

	let upstream: Response;
	let responseBytes: Uint8Array<ArrayBuffer>;
	try {
		let body: Uint8Array<ArrayBuffer> | undefined;
		if (hasBody && event.request.body !== null) {
			try {
				body = await readBoundedBytes(
					event.request.body,
					MAX_ADMIN_REQUEST_BODY_BYTES,
					controller.signal
				);
			} catch (err) {
				if (err instanceof BodyTooLargeError) {
					return jsonResponse({ error: 'Request body exceeds 64 KiB limit' }, 413);
				}
				if (timedOut) {
					return jsonResponse({ error: 'Request body read timed out' }, 408);
				}
				return jsonResponse({ error: 'Failed to read request body' }, 400);
			}
		}

		upstream = await fetch(target.toString(), {
			method,
			headers,
			body,
			signal: controller.signal
		});

		const upstreamDeclaredLen = parseContentLength(upstream.headers);
		if (upstreamDeclaredLen !== null && upstreamDeclaredLen > MAX_ADMIN_RESPONSE_BODY_BYTES) {
			void upstream.body?.cancel().catch(() => {});
			return jsonResponse({ error: 'Gateway admin response exceeded size limit' }, 502);
		}

		try {
			responseBytes = await readBoundedBytes(
				upstream.body,
				MAX_ADMIN_RESPONSE_BODY_BYTES,
				controller.signal
			);
		} catch (err) {
			if (err instanceof BodyTooLargeError) {
				return jsonResponse({ error: 'Gateway admin response exceeded size limit' }, 502);
			}
			throw err;
		}
	} catch {
		console.warn(`[aurora] Gateway admin request failed (${method} /admin/${cleanPath})`);
		if (options.isStatus) {
			return jsonResponse(
				buildOfflineStatus(
					'degraded',
					'Gateway admin endpoint unreachable',
					bridge.restartCount,
					bridge.nextRetryAt ?? null
				),
				200
			);
		}
		return jsonResponse({ error: 'Inference gateway is temporarily unavailable' }, 503);
	} finally {
		clearTimeout(timer);
		event.request.signal.removeEventListener('abort', onRequestAbort);
	}

	const upstreamCt = upstream.headers.get('content-type') || 'application/json';
	return new Response(responseBytes.byteLength > 0 ? responseBytes : null, {
		status: upstream.status,
		headers: {
			'Content-Type': upstreamCt,
			'Cache-Control': 'no-store'
		}
	});
}
