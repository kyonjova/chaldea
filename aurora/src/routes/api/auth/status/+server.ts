import { json } from '@sveltejs/kit';
import type { RequestHandler } from './$types';

export const GET: RequestHandler = async ({ locals }) => {
	return json({
		authMode: locals.authMode,
		user: locals.user,
		mockMode: locals.mockMode
	});
};
