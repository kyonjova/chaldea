import { json } from '@sveltejs/kit';
import type { RequestHandler } from './$types';
import { registerFirstAdmin, setSessionCookie } from '$lib/server/auth';

export const POST: RequestHandler = async (event) => {
	let body: { email?: string; password?: string };
	try {
		body = (await event.request.json()) as { email?: string; password?: string };
	} catch {
		return json({ error: 'Invalid JSON body' }, { status: 400 });
	}

	const res = registerFirstAdmin(body.email ?? '', body.password ?? '');
	if (!res.ok) {
		const status = res.error.includes('already registered') ? 409 : 400;
		return json({ error: res.error }, { status });
	}

	setSessionCookie(event, res.email);
	return json({ ok: true, user: { email: res.email } }, { status: 201 });
};
