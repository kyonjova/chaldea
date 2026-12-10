import { json, type RequestHandler } from '@sveltejs/kit';
import { getPowerController } from '$lib/server/power';

export const POST: RequestHandler = async ({ request }) => {
	let body: {
		target_id?: string;
		unload_first?: boolean;
		force_shutdown?: boolean;
		settle_seconds?: number;
	} = {};
	try {
		const txt = await request.text();
		if (txt.trim()) body = JSON.parse(txt) as typeof body;
	} catch {
		return json({ error: 'invalid JSON body' }, { status: 400 });
	}
	const res = await getPowerController().startGracefulCycle({
		targetId: body.target_id,
		unloadFirst: Boolean(body.unload_first),
		forceShutdown: Boolean(body.force_shutdown),
		settleSeconds: typeof body.settle_seconds === 'number' ? body.settle_seconds : undefined
	});
	return json(res.body, { status: res.status, headers: { 'Cache-Control': 'no-store' } });
};
