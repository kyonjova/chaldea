import type { LayoutServerLoad } from './$types';
import auroraPackage from '../../package.json';

export const load: LayoutServerLoad = async ({ locals }) => {
	return {
		user: locals.user,
		authMode: locals.authMode,
		mockMode: locals.mockMode,
		version: locals.user ? auroraPackage.version : null
	};
};
