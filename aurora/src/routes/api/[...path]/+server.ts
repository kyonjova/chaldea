import type { RequestHandler } from './$types';
import { proxyToUplink } from '$lib/server/uplink';

const forward: RequestHandler = async (event) => {
	return proxyToUplink(event, event.params.path);
};

export const GET = forward;
export const POST = forward;
export const PUT = forward;
export const PATCH = forward;
export const DELETE = forward;
