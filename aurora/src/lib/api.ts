/**
 * Shared client-side JSON API helpers for Aurora.
 *
 * Centralizes `Content-Type: application/json`, defensive JSON decoding, network/stream-abort
 * handling, and uniform `error` extraction while preserving HTTP status codes and structured
 * error payloads (e.g. `409 Conflict` with `holders`, `busy`, or `active_workloads`).
 */

export type ApiResult<T = Record<string, unknown>> =
	| { ok: true; status: number; data: T }
	| { ok: false; status: number; error: string; data: Partial<T> & { error?: string } };

export interface ApiRequestOptions {
	method?: string;
	body?: unknown;
	cache?: RequestCache;
	/** Label used when the server returns a non-2xx response without an `error` field. */
	fallbackError?: string;
	/** Message used when `fetch()` or body streaming fails (offline / interrupted). */
	networkError?: string;
	/** When `false`, empty `2xx` / `204` responses are treated as failure (used by `fetchJsonOrNull`). */
	allowEmptyBody?: boolean;
	/** Optional AbortSignal to cancel in-flight fetch requests. */
	signal?: AbortSignal;
}

function asRecord(value: unknown): Record<string, unknown> {
	return value !== null && typeof value === 'object' && !Array.isArray(value)
		? (value as Record<string, unknown>)
		: {};
}

export async function apiRequest<T = Record<string, unknown>>(
	url: string,
	opts: ApiRequestOptions = {}
): Promise<ApiResult<T>> {
	const init: RequestInit = {};
	if (opts.method) init.method = opts.method;
	if (opts.cache) init.cache = opts.cache;
	if (opts.signal) init.signal = opts.signal;
	if (opts.body !== undefined) {
		init.headers = { 'Content-Type': 'application/json' };
		init.body = JSON.stringify(opts.body);
	}

	let res: Response;
	try {
		res = await fetch(url, init);
	} catch (e) {
		const message =
			opts.networkError ?? (e instanceof Error && e.message ? e.message : 'Network request failed');
		return { ok: false, status: 0, error: message, data: {} };
	}

	let text: string;
	try {
		text = await res.text();
	} catch (e) {
		const message =
			opts.networkError ??
			(e instanceof Error && e.message ? e.message : 'Network response interrupted');
		return { ok: false, status: 0, error: message, data: {} };
	}

	const trimmed = text.trim();
	const isEmpty = res.status === 204 || trimmed.length === 0;
	let raw: unknown = {};
	let jsonValid = isEmpty;
	if (!isEmpty) {
		try {
			raw = JSON.parse(trimmed);
			jsonValid = true;
		} catch {
			raw = {};
		}
	}

	if (res.ok) {
		if (!jsonValid || (isEmpty && opts.allowEmptyBody === false)) {
			return {
				ok: false,
				status: res.status,
				error: opts.fallbackError
					? `${opts.fallbackError} (invalid JSON)`
					: `Invalid JSON response (${res.status})`,
				data: {}
			};
		}
		return { ok: true, status: res.status, data: raw as T };
	}

	const rec = asRecord(raw);
	const serverError = typeof rec.error === 'string' && rec.error.trim() ? rec.error.trim() : null;
	const fallback = opts.fallbackError
		? `${opts.fallbackError} (${res.status})`
		: `Request failed (${res.status})`;
	return {
		ok: false,
		status: res.status,
		error: serverError ?? fallback,
		data: rec as Partial<T> & { error?: string }
	};
}

export function apiGet<T = Record<string, unknown>>(
	url: string,
	opts: Omit<ApiRequestOptions, 'method' | 'body'> = {}
): Promise<ApiResult<T>> {
	return apiRequest<T>(url, { ...opts, method: 'GET' });
}

export function apiPost<T = Record<string, unknown>>(
	url: string,
	body?: unknown,
	opts: Omit<ApiRequestOptions, 'method' | 'body'> = {}
): Promise<ApiResult<T>> {
	return apiRequest<T>(url, { ...opts, method: 'POST', body });
}

export function apiPatch<T = Record<string, unknown>>(
	url: string,
	body?: unknown,
	opts: Omit<ApiRequestOptions, 'method' | 'body'> = {}
): Promise<ApiResult<T>> {
	return apiRequest<T>(url, { ...opts, method: 'PATCH', body });
}

export function apiDelete<T = Record<string, unknown>>(
	url: string,
	opts: Omit<ApiRequestOptions, 'method' | 'body'> = {}
): Promise<ApiResult<T>> {
	return apiRequest<T>(url, { ...opts, method: 'DELETE' });
}

/** Silent GET helper returning parsed JSON on 2xx or `null` on HTTP, stream, empty, or JSON failure. */
export async function fetchJsonOrNull<T>(
	url: string,
	opts: { cache?: RequestCache } = {}
): Promise<T | null> {
	const res = await apiGet<T>(url, { ...opts, allowEmptyBody: false });
	return res.ok ? res.data : null;
}
