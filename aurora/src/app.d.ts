// See https://svelte.dev/docs/kit/types#app.d.ts
declare global {
	namespace App {
		interface Locals {
			user: { email: string } | null;
			authMode: 'disabled' | 'setup' | 'login' | 'authenticated';
			mockMode: boolean;
		}
	}
}

export {};
