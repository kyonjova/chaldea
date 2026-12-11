import { json } from '@sveltejs/kit';
import type { RequestHandler } from './$types';
import {
	checkAuthRateLimit,
	getClientIp,
	recordAuthAuditEvent,
	recordAuthFailure,
	recordAuthSuccess,
	setSessionCookie,
	shouldAuditMissingAddressHeader,
	verifyLogin
} from '$lib/server/auth';

export const POST: RequestHandler = async (event) => {
	const ip = getClientIp(event);
	const limit = checkAuthRateLimit(ip);
	if (!limit.allowed) {
		const isMissingHeader = limit.reason === 'missing_address_header';
		if (!isMissingHeader || shouldAuditMissingAddressHeader()) {
			await recordAuthAuditEvent({
				event: 'login_rate_limited',
				ip,
				reason: limit.reason ?? 'rate_limited'
			});
		}
		if (isMissingHeader) {
			return json(
				{
					error:
						'Reverse proxy address header is missing or has fewer hops than configured XFF_DEPTH'
				},
				{ status: 400 }
			);
		}
		return json(
			{ error: `Too many login attempts. Retry in ${limit.retryAfterSeconds ?? 60}s.` },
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
			event: 'login_failed',
			ip,
			reason: 'invalid_json'
		});
		return json({ error: 'Invalid JSON body' }, { status: 400 });
	}

	const email = typeof body.email === 'string' ? body.email : '';
	const password = typeof body.password === 'string' ? body.password : '';
	const res = await verifyLogin(email, password);
	if (!res.ok) {
		recordAuthFailure(ip);
		await recordAuthAuditEvent({
			event: 'login_failed',
			ip,
			email,
			reason: res.error
		});
		return json({ error: res.error }, { status: 401 });
	}

	recordAuthSuccess(ip);
	await setSessionCookie(event, res.email);
	return json({ ok: true, user: { email: res.email } });
};
