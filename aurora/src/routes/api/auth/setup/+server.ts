import { json } from '@sveltejs/kit';
import type { RequestHandler } from './$types';
import {
	enforceAuthPostPrelude,
	recordAuthAuditEvent,
	recordAuthFailure,
	recordAuthSuccess,
	registerFirstAdmin,
	setSessionCookie
} from '../../../../lib/server/auth.ts';

export const POST: RequestHandler = async (event) => {
	const prelude = await enforceAuthPostPrelude(event, 'setup');
	if (!prelude.ok) return prelude.response;

	const { ip, email, password, attempt } = prelude;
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

	recordAuthSuccess(ip, attempt);
	await setSessionCookie(event, res.email);
	return json({ ok: true, user: { email: res.email } }, { status: 201 });
};
