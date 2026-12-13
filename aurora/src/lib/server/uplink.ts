import type { RequestEvent } from '@sveltejs/kit';
import { isMockMode } from './auth.ts';

export function uplinkBaseUrl(): string {
	return (process.env.UPLINK_URL?.trim() || 'http://127.0.0.1:7575').replace(/\/+$/, '');
}

export function uplinkApiKey(): string {
	return process.env.UPLINK_API_KEY?.trim() || '';
}

/**
 * Forward `/api/*` requests to Uplink (or the built-in 4-Spark mock simulator when `AURORA_MOCK=1`).
 * Never exposes `UPLINK_API_KEY` to the browser and disables reverse-proxy buffering on SSE streams.
 */
export async function proxyToUplink(event: RequestEvent, subpath: string): Promise<Response> {
	if (isMockMode()) {
		const { handleMockApi } = await import('./mock');
		return handleMockApi(event, subpath);
	}

	const base = uplinkBaseUrl();
	const query = event.url.search || '';
	const targetUrl = `${base}/api/${subpath}${query}`;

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
		return new Response(
			JSON.stringify({
				error: `Unable to reach Uplink at ${base}: ${msg}`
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

	return new Response(upstream.body, {
		status: upstream.status,
		headers: outHeaders
	});
}
