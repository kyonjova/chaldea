import { json } from '@sveltejs/kit';
import type { RequestHandler } from './$types';
import {
	enforceAuthPostPrelude,
	recordAuthAuditEvent,
	recordAuthFailure,
	recordAuthSuccess,
	setSessionCookie,
	verifyLogin
} from '../../../../lib/server/auth.ts';

export const POST: RequestHandler = async (event) => {
	const prelude = await enforceAuthPostPrelude(event, 'login');
	if (!prelude.ok) return prelude.response;

	const { ip, email, password, attempt } = prelude;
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

	recordAuthSuccess(ip, attempt);
	await setSessionCookie(event, res.email);
	return json({ ok: true, user: { email: res.email } });
};
