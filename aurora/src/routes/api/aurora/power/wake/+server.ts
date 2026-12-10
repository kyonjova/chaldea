import { json, type RequestHandler } from '@sveltejs/kit';
import { getPowerController } from '$lib/server/power';

export const POST: RequestHandler = async ({ request }) => {
	let body: { target_id?: string; force_while_online?: boolean } = {};
	try {
		const txt = await request.text();
		if (txt.trim()) body = JSON.parse(txt) as typeof body;
	} catch {
		return json({ error: 'invalid JSON body' }, { status: 400 });
	}
	const res = await getPowerController().startWake({
		targetId: body.target_id,
		forceWhileOnline: Boolean(body.force_while_online)
	});
	return json(res.body, { status: res.status, headers: { 'Cache-Control': 'no-store' } });
};
