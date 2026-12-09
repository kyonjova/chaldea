import { redirect, type Handle } from '@sveltejs/kit';
import {
	isAuthDisabled,
	isMockMode,
	isRequestHttps,
	isSetupRequired,
	readSessionUser
} from '$lib/server/auth';

const CONTENT_SECURITY_POLICY = [
	"default-src 'self'",
	"script-src 'self' 'unsafe-inline'",
	"style-src 'self' 'unsafe-inline'",
	"img-src 'self' data: blob:",
	"font-src 'self' data:",
	"connect-src 'self'",
	"frame-src 'self'",
	"frame-ancestors 'self'",
	"base-uri 'self'",
	"form-action 'self'",
	"object-src 'none'"
].join('; ');

function applySecurityHeaders(response: Response, https: boolean): Response {
	const setHeaders = (headers: Headers) => {
		if (!headers.has('Content-Security-Policy')) {
			headers.set('Content-Security-Policy', CONTENT_SECURITY_POLICY);
		}
		// SAMEORIGIN (not DENY) is required because `/mobile` embeds `<iframe src="/">`.
		if (!headers.has('X-Frame-Options')) {
			headers.set('X-Frame-Options', 'SAMEORIGIN');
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

export const handle: Handle = async ({ event, resolve }) => {
	const disabled = isAuthDisabled();
	const setupRequired = await isSetupRequired();
	const user = await readSessionUser(event.cookies);
	const https = isRequestHttps(event);

	event.locals.user = user;
	event.locals.mockMode = isMockMode();
	event.locals.authMode = disabled
		? 'disabled'
		: setupRequired
			? 'setup'
			: user
				? 'authenticated'
				: 'login';

	const { pathname } = event.url;

	// Public auth endpoints and unauthenticated health/liveness probes
	if (
		pathname.startsWith('/api/auth/') ||
		pathname === '/api/health' ||
		pathname === '/api/ready' ||
		pathname === '/api/aurora/health'
	) {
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
