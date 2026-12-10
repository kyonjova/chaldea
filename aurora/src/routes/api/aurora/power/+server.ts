import { json, type RequestHandler } from '@sveltejs/kit';
import { getPowerController } from '$lib/server/power';

export const GET: RequestHandler = async () => {
	const status = await getPowerController().getStatus();
	return json(status, { headers: { 'Cache-Control': 'no-store' } });
};
