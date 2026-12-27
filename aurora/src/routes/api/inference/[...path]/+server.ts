import type { RequestHandler } from './$types';
import { dispatchInferenceRoute } from '$lib/server/gateway';

const forward: RequestHandler = async (event) => {
	return dispatchInferenceRoute(event, event.params.path);
};

export const GET = forward;
export const POST = forward;
export const PUT = forward;
export const PATCH = forward;
export const DELETE = forward;
