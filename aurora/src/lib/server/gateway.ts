import type { RequestEvent } from '@sveltejs/kit';
import type { GatewayStatus } from '../types.ts';
import { isMockMode } from './auth.ts';

export const GATEWAY_BRIDGE_SYMBOL = Symbol.for('chaldea.aurora.gatewayBridge');

export type GatewayBridgeMode = 'running' | 'degraded' | 'standby' | 'external';

export interface GatewayBridgeState {
	mode: GatewayBridgeMode;
	adminUrl: string | null;
	adminToken: string | null;
	listenAddr: string | null;
	lastError: string | null;
	restartCount: number;
}

interface GatewayBridge {
	getState(): GatewayBridgeState;
}

const DEFAULT_ADMIN_TIMEOUT_MS = 10_000;
const KEY_ID_PATTERN = /^[A-Za-z0-9_-]{1,64}$/;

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
			restartCount: 0
		};
	}

	return {
		mode: 'standby',
		adminUrl: null,
		adminToken: null,
		listenAddr: null,
		lastError: null,
		restartCount: 0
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

function buildOfflineStatus(
	state: 'standby' | 'degraded',
	lastError: string | null = null,
	restartCount = 0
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
		uptime_secs: 0,
		...(lastError !== null ? { last_error: lastError } : {}),
		...(restartCount > 0 ? { restart_count: restartCount } : {})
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
			return jsonResponse(buildOfflineStatus('degraded', reason, bridge.restartCount), 200);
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
	const body = hasBody ? await event.request.arrayBuffer() : undefined;

	const timeoutMs = options.timeoutMs ?? DEFAULT_ADMIN_TIMEOUT_MS;
	const controller = new AbortController();
	const timer = setTimeout(() => controller.abort(), timeoutMs);
	timer.unref?.();
	const onRequestAbort = () => controller.abort();
	event.request.signal.addEventListener('abort', onRequestAbort, { once: true });

	let upstream: Response;
	let responseText: string;
	try {
		upstream = await fetch(target.toString(), {
			method,
			headers,
			body,
			signal: controller.signal
		});
		responseText = await upstream.text();
	} catch {
		console.warn(`[aurora] Gateway admin request failed (${method} /admin/${cleanPath})`);
		if (options.isStatus) {
			return jsonResponse(
				buildOfflineStatus('degraded', 'Gateway admin endpoint unreachable', bridge.restartCount),
				200
			);
		}
		return jsonResponse({ error: 'Inference gateway is temporarily unavailable' }, 503);
	} finally {
		clearTimeout(timer);
		event.request.signal.removeEventListener('abort', onRequestAbort);
	}

	const upstreamCt = upstream.headers.get('content-type') || 'application/json';
	return new Response(responseText, {
		status: upstream.status,
		headers: {
			'Content-Type': upstreamCt,
			'Cache-Control': 'no-store'
		}
	});
}
