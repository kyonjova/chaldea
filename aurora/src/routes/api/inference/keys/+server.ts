import type { RequestHandler } from './$types';
import { proxyGatewayAdmin } from '$lib/server/gateway';

export const GET: RequestHandler = async (event) => {
	return proxyGatewayAdmin(event, 'keys');
};

export const POST: RequestHandler = async (event) => {
	return proxyGatewayAdmin(event, 'keys');
};
