import { redirect, type Handle } from '@sveltejs/kit';
import { isAuthDisabled, isMockMode, isSetupRequired, readSessionUser } from '$lib/server/auth';

export const handle: Handle = async ({ event, resolve }) => {
	const disabled = isAuthDisabled();
	const setupRequired = isSetupRequired();
	const user = readSessionUser(event.cookies);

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

	// Public auth endpoints and unauthenticated health probe
	if (pathname.startsWith('/api/auth/') || pathname === '/api/health') {
		return resolve(event);
	}

	// Protected API proxy routes
	if (pathname.startsWith('/api/')) {
		if (!disabled && !user) {
			return new Response(JSON.stringify({ error: 'Authentication required' }), {
				status: 401,
				headers: { 'Content-Type': 'application/json' }
			});
		}
		return resolve(event);
	}

	// Auth pages
	if (pathname === '/setup') {
		if (disabled || !setupRequired) {
			throw redirect(302, user ? '/' : '/login');
		}
		return resolve(event);
	}

	if (pathname === '/login') {
		if (disabled || user) {
			throw redirect(302, '/');
		}
		if (setupRequired) {
			throw redirect(302, '/setup');
		}
		return resolve(event);
	}

	// All app pages require authentication unless disabled
	if (!disabled && !user) {
		throw redirect(302, setupRequired ? '/setup' : '/login');
	}

	return resolve(event);
};
