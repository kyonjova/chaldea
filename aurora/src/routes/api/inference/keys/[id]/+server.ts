import type { RequestHandler } from './$types';
import { proxyGatewayAdmin, validateGatewayKeyId } from '$lib/server/gateway';

function invalidKeyIdResponse(): Response {
	return new Response(JSON.stringify({ error: 'Invalid virtual key ID' }), {
		status: 400,
		headers: { 'Content-Type': 'application/json', 'Cache-Control': 'no-store' }
	});
}

export const PATCH: RequestHandler = async (event) => {
	const id = event.params.id;
	if (!validateGatewayKeyId(id)) return invalidKeyIdResponse();
	return proxyGatewayAdmin(event, `keys/${encodeURIComponent(id)}`);
};

export const DELETE: RequestHandler = async (event) => {
	const id = event.params.id;
	if (!validateGatewayKeyId(id)) return invalidKeyIdResponse();
	return proxyGatewayAdmin(event, `keys/${encodeURIComponent(id)}`);
};
