import { json } from '@sveltejs/kit';
import type { RequestHandler } from './$types';
import {
	checkAuthRateLimit,
	getClientIp,
	recordAuthAuditEvent,
	recordAuthFailure,
	recordAuthSuccess,
	registerFirstAdmin,
	setSessionCookie
} from '$lib/server/auth';

export const POST: RequestHandler = async (event) => {
	const ip = getClientIp(event);
	const limit = checkAuthRateLimit(ip);
	if (!limit.allowed) {
		await recordAuthAuditEvent({
			event: 'setup_rate_limited',
			ip,
			reason: limit.reason ?? 'rate_limited'
		});
		if (limit.reason === 'missing_address_header') {
			return json({ error: 'Reverse proxy address header is missing' }, { status: 400 });
		}
		return json(
			{ error: `Too many setup attempts. Retry in ${limit.retryAfterSeconds ?? 60}s.` },
			{
				status: 429,
				headers: { 'Retry-After': String(limit.retryAfterSeconds ?? 60) }
			}
		);
	}

	let body: { email?: string; password?: string };
	try {
		body = (await event.request.json()) as { email?: string; password?: string };
	} catch {
		recordAuthFailure(ip);
		await recordAuthAuditEvent({
			event: 'setup_failed',
			ip,
			reason: 'invalid_json'
		});
		return json({ error: 'Invalid JSON body' }, { status: 400 });
	}

	const email = typeof body.email === 'string' ? body.email : '';
	const password = typeof body.password === 'string' ? body.password : '';
	const res = await registerFirstAdmin(email, password);
	if (!res.ok) {
		const status = res.error.includes('already registered') ? 409 : 400;
		// Only count input-validation 400s toward lockout; stale 409 setup POSTs carry no
		// password guess and must not lock out legitimate logins (P-2).
		if (status !== 409) {
			recordAuthFailure(ip);
		}
		await recordAuthAuditEvent({
			event: 'setup_failed',
			ip,
			email,
			reason: res.error
		});
		return json({ error: res.error }, { status });
	}

	recordAuthSuccess(ip);
	await setSessionCookie(event, res.email);
	return json({ ok: true, user: { email: res.email } }, { status: 201 });
};
