import { json } from '@sveltejs/kit';
import type { RequestHandler } from './$types';

/** Local Aurora container liveness probe (decoupled from Uplink/Flare cluster readiness). */
export const GET: RequestHandler = async () => {
	return json({
		status: 'ok',
		service: 'aurora',
		at: Date.now()
	});
};
