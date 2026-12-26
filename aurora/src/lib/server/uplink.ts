import type { RequestEvent } from '@sveltejs/kit';
import { isMockMode } from './auth.ts';

const FORWARDED_RESPONSE_HEADERS = [
	'Content-Disposition',
	'Content-Length',
	'X-Content-Type-Options',
	'Content-Security-Policy'
] as const;

export function uplinkBaseUrl(): string {
	return (process.env.UPLINK_URL?.trim() || 'http://127.0.0.1:7575').replace(/\/+$/, '');
}

export function uplinkApiKey(): string {
	return process.env.UPLINK_API_KEY?.trim() || '';
}

/**
 * Validate an Uplink `/api/{subpath}` catch-all parameter so traversal segments, backslashes,
 * query/fragment delimiters, or residual percent-encodings can never escape `/api/`.
 */
export function validateUplinkSubpath(subpath: string): string[] | null {
	if (!subpath || /[\\?#%\r\n]/.test(subpath)) return null;
	const segments = subpath.split('/');
	if (segments.some((seg) => !seg || seg === '.' || seg === '..')) return null;
	return segments;
}

/**
 * Forward `/api/*` requests to Uplink (or the built-in 4-Spark mock simulator when `AURORA_MOCK=1`).
 * Never exposes `UPLINK_API_KEY` to the browser and disables reverse-proxy buffering on SSE streams.
 */
export async function proxyToUplink(event: RequestEvent, subpath: string): Promise<Response> {
	const segments = validateUplinkSubpath(subpath);
	if (!segments) {
		return new Response(JSON.stringify({ error: 'Invalid API path' }), {
			status: 400,
			headers: { 'Content-Type': 'application/json' }
		});
	}

	if (segments[0] === 'inference') {
		return new Response(JSON.stringify({ error: 'Unknown inference API route' }), {
			status: 404,
			headers: { 'Content-Type': 'application/json', 'Cache-Control': 'no-store' }
		});
	}

	if (isMockMode()) {
		const { handleMockApi } = await import('./mock');
		return handleMockApi(event, segments.join('/'));
	}

	const base = uplinkBaseUrl();
	const baseUrl = new URL(`${base}/api/`);
	const target = new URL(segments.map(encodeURIComponent).join('/'), baseUrl);
	if (!target.pathname.startsWith(baseUrl.pathname)) {
		return new Response(JSON.stringify({ error: 'Invalid API path' }), {
			status: 400,
			headers: { 'Content-Type': 'application/json' }
		});
	}
	target.search = event.url.search || '';
	const targetUrl = target.toString();

	const headers = new Headers();
	const key = uplinkApiKey();
	if (key) {
		headers.set('Authorization', `Bearer ${key}`);
	}

	const contentType = event.request.headers.get('content-type');
	if (contentType) headers.set('Content-Type', contentType);

	const accept = event.request.headers.get('accept');
	if (accept) headers.set('Accept', accept);

	const method = event.request.method;
	const hasBody = method !== 'GET' && method !== 'HEAD';
	const body = hasBody ? await event.request.arrayBuffer() : undefined;

	const controller = new AbortController();
	event.request.signal.addEventListener('abort', () => controller.abort(), { once: true });

	let upstream: Response;
	try {
		upstream = await fetch(targetUrl, {
			method,
			headers,
			body,
			signal: controller.signal
		});
	} catch (err) {
		const msg = err instanceof Error ? err.message : String(err);
		console.warn(`[aurora] Uplink proxy error (${base}): ${msg}`);
		return new Response(
			JSON.stringify({
				error: 'Unable to reach Chaldea Uplink'
			}),
			{
				status: 502,
				headers: { 'Content-Type': 'application/json' }
			}
		);
	}

	const outHeaders = new Headers();
	const upstreamCt = upstream.headers.get('content-type') || 'application/json';
	outHeaders.set('Content-Type', upstreamCt);

	const isSse = upstreamCt.toLowerCase().includes('text/event-stream');
	if (isSse) {
		outHeaders.set('Cache-Control', 'no-cache, no-transform');
		outHeaders.set('Connection', 'keep-alive');
		// Critical for Nginx Proxy Manager / reverse proxies so SSE streams flush immediately
		outHeaders.set('X-Accel-Buffering', 'no');
	} else {
		outHeaders.set('Cache-Control', 'no-store');
	}

	const hasContentEncoding = upstream.headers.has('content-encoding');
	for (const headerName of FORWARDED_RESPONSE_HEADERS) {
		if (headerName === 'Content-Length' && hasContentEncoding) continue;
		const headerValue = upstream.headers.get(headerName);
		if (headerValue !== null) {
			outHeaders.set(headerName, headerValue);
		}
	}

	return new Response(upstream.body, {
		status: upstream.status,
		headers: outHeaders
	});
}
