import type { RequestHandler } from './$types';
import { proxyGatewayAdmin, validateGatewayKeyId } from '$lib/server/gateway';

export const POST: RequestHandler = async (event) => {
	const id = event.params.id;
	if (!validateGatewayKeyId(id)) {
		return new Response(JSON.stringify({ error: 'Invalid virtual key ID' }), {
			status: 400,
			headers: { 'Content-Type': 'application/json', 'Cache-Control': 'no-store' }
		});
	}
	return proxyGatewayAdmin(event, `keys/${encodeURIComponent(id)}/rotate`);
};
