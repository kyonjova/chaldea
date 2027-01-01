import { redirect } from '@sveltejs/kit';
import type { Handle } from '@sveltejs/kit/hooks';
import {
	AuthCorruptError,
	isAuthDisabled,
	isMockMode,
	isRequestHttps,
	isSetupRequired,
	readSessionUser
} from './lib/server/auth.ts';

const CONTENT_SECURITY_POLICY = [
	"default-src 'self'",
	"script-src 'self' 'unsafe-inline'",
	"style-src 'self' 'unsafe-inline'",
	"img-src 'self' data: blob:",
	"font-src 'self' data:",
	"connect-src 'self'",
	"frame-ancestors 'none'",
	"base-uri 'self'",
	"form-action 'self'",
	"object-src 'none'"
].join('; ');

function applySecurityHeaders(response: Response, https: boolean): Response {
	const setHeaders = (headers: Headers) => {
		if (!headers.has('Content-Security-Policy')) {
			headers.set('Content-Security-Policy', CONTENT_SECURITY_POLICY);
		}
		if (!headers.has('X-Frame-Options')) {
			headers.set('X-Frame-Options', 'DENY');
		}
		if (!headers.has('X-Content-Type-Options')) {
			headers.set('X-Content-Type-Options', 'nosniff');
		}
		if (!headers.has('Referrer-Policy')) {
			headers.set('Referrer-Policy', 'strict-origin-when-cross-origin');
		}
		if (!headers.has('Permissions-Policy')) {
			headers.set('Permissions-Policy', 'camera=(), microphone=(), geolocation=()');
		}
		if (https && !headers.has('Strict-Transport-Security')) {
			headers.set('Strict-Transport-Security', 'max-age=31536000; includeSubDomains');
		}
	};
	try {
		setHeaders(response.headers);
		return response;
	} catch {
		const headers = new Headers(response.headers);
		setHeaders(headers);
		return new Response(response.body, {
			status: response.status,
			statusText: response.statusText,
			headers
		});
	}
}

let warnedProxyConfig = false;
function warnProxyMisconfigurationOnce(): void {
	if (warnedProxyConfig || isAuthDisabled()) return;
	warnedProxyConfig = true;
	const origin = process.env.ORIGIN?.trim().toLowerCase() ?? '';
	const protoHeader = process.env.PROTOCOL_HEADER?.trim() ?? '';
	const addrHeader = process.env.ADDRESS_HEADER?.trim() ?? '';
	const xffDepth = process.env.XFF_DEPTH?.trim() ?? '';
	if ((origin.startsWith('https://') || protoHeader.length > 0) && addrHeader.length === 0) {
		console.warn(
			'[aurora] Reverse-proxy HTTPS detected (ORIGIN/PROTOCOL_HEADER set) without ADDRESS_HEADER. ' +
				'Set ADDRESS_HEADER=x-forwarded-for (and explicit XFF_DEPTH matching your proxy hop count) ' +
				'and isolate Aurora port 3000 behind your proxy so login rate-limiting tracks real client IPs.'
		);
	} else if (addrHeader.length > 0 && xffDepth.length === 0) {
		console.warn(
			`[aurora] ADDRESS_HEADER=${addrHeader} is set without explicit XFF_DEPTH (defaulting to 1). ` +
				'Set XFF_DEPTH to the exact number of trusted reverse proxies in front of Aurora and ensure port 3000 is not directly reachable.'
		);
	}
}

const HEALTH_PROBE_PATHS = new Set(['/api/health', '/api/ready', '/api/aurora/health']);

const PUBLIC_API_PATHS = new Set([
	'/api/auth/login',
	'/api/auth/logout',
	'/api/auth/setup',
	'/api/auth/status',
	'/api/health',
	'/api/ready',
	'/api/aurora/health'
]);

const MUTATING_METHODS = new Set(['POST', 'PUT', 'PATCH', 'DELETE']);

export const handle: Handle = async ({ event, resolve }) => {
	warnProxyMisconfigurationOnce();
	const disabled = isAuthDisabled();
	const https = isRequestHttps(event);
	const { pathname } = event.url;

	let setupRequired = false;
	let user: { email: string } | null = null;
	try {
		setupRequired = await isSetupRequired();
		user = await readSessionUser(event.cookies);
	} catch (err) {
		if (err instanceof AuthCorruptError) {
			if (HEALTH_PROBE_PATHS.has(pathname)) {
				event.locals.user = null;
				event.locals.mockMode = isMockMode();
				event.locals.authMode = 'login';
				return applySecurityHeaders(await resolve(event), https);
			}
			if (pathname.startsWith('/api/')) {
				return applySecurityHeaders(
					new Response(JSON.stringify({ error: err.message }), {
						status: 503,
						headers: {
							'Content-Type': 'application/json',
							'Cache-Control': 'no-store'
						}
					}),
					https
				);
			}
			return applySecurityHeaders(
				new Response(err.message, {
					status: 503,
					headers: {
						'Content-Type': 'text/plain; charset=utf-8',
						'Cache-Control': 'no-store'
					}
				}),
				https
			);
		}
		throw err;
	}

	event.locals.user = user;
	event.locals.mockMode = isMockMode();
	event.locals.authMode = disabled
		? 'disabled'
		: setupRequired
			? 'setup'
			: user
				? 'authenticated'
				: 'login';

	// Enforce same-origin checks on all state-changing requests regardless of Content-Type
	// (protects empty-body and Blob POSTs against cross-port / same-site CSRF).
	if (MUTATING_METHODS.has(event.request.method)) {
		const secFetchSite = event.request.headers.get('sec-fetch-site')?.trim().toLowerCase();
		const reqOrigin = event.request.headers.get('origin')?.trim();
		const rawConfiguredOrigin = process.env.ORIGIN?.trim();
		let configuredOrigin = '';
		if (rawConfiguredOrigin) {
			try {
				configuredOrigin = new URL(rawConfiguredOrigin).origin;
			} catch {
				configuredOrigin = rawConfiguredOrigin.replace(/\/+$/, '');
			}
		}
		const expectedOrigin = configuredOrigin || `${https ? 'https:' : 'http:'}//${event.url.host}`;
		if (
			(secFetchSite && secFetchSite !== 'same-origin' && secFetchSite !== 'none') ||
			(reqOrigin && reqOrigin !== expectedOrigin)
		) {
			return applySecurityHeaders(
				new Response(JSON.stringify({ error: 'Cross-origin mutation forbidden' }), {
					status: 403,
					headers: { 'Content-Type': 'application/json' }
				}),
				https
			);
		}
	}

	// Public auth endpoints and unauthenticated health/liveness probes (exact allowlist; never
	// use prefix matching that could be bypassed with percent-encoded `..%2f` segments).
	if (PUBLIC_API_PATHS.has(pathname)) {
		return applySecurityHeaders(await resolve(event), https);
	}

	// Protected API proxy routes
	if (pathname.startsWith('/api/')) {
		if (!disabled && !user) {
			return applySecurityHeaders(
				new Response(JSON.stringify({ error: 'Authentication required' }), {
					status: 401,
					headers: { 'Content-Type': 'application/json' }
				}),
				https
			);
		}
		return applySecurityHeaders(await resolve(event), https);
	}

	// Auth pages
	if (pathname === '/setup') {
		if (disabled || !setupRequired) {
			throw redirect(302, user ? '/' : '/login');
		}
		return applySecurityHeaders(await resolve(event), https);
	}

	if (pathname === '/login') {
		if (disabled || user) {
			throw redirect(302, '/');
		}
		if (setupRequired) {
			throw redirect(302, '/setup');
		}
		return applySecurityHeaders(await resolve(event), https);
	}

	// All app pages require authentication unless disabled
	if (!disabled && !user) {
		throw redirect(302, setupRequired ? '/setup' : '/login');
	}

	return applySecurityHeaders(await resolve(event), https);
};
