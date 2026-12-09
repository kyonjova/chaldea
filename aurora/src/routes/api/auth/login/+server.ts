import { json } from '@sveltejs/kit';
import type { RequestHandler } from './$types';
import { setSessionCookie, verifyLogin } from '$lib/server/auth';

export const POST: RequestHandler = async (event) => {
	let body: { email?: string; password?: string };
	try {
		body = (await event.request.json()) as { email?: string; password?: string };
	} catch {
		return json({ error: 'Invalid JSON body' }, { status: 400 });
	}

	const res = verifyLogin(body.email ?? '', body.password ?? '');
	if (!res.ok) {
		return json({ error: res.error }, { status: 401 });
	}

	setSessionCookie(event, res.email);
	return json({ ok: true, user: { email: res.email } });
};
