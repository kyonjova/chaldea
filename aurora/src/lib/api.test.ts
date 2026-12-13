import assert from 'node:assert/strict';
import test from 'node:test';
import { apiDelete, apiGet, apiPost, fetchJsonOrNull } from './api.ts';

function withMockFetch(
	fn: (input: string | URL | Request, init?: RequestInit) => Promise<Response> | Response,
	run: () => Promise<void>
): Promise<void> {
	const orig = globalThis.fetch;
	globalThis.fetch = fn as typeof fetch;
	return run().finally(() => {
		globalThis.fetch = orig;
	});
}

test('apiPost encodes JSON body, extracts structured 409 payloads, and formats fallback errors', async () => {
	let captured: { url: string; init?: RequestInit } | null = null;
	await withMockFetch(
		(input, init) => {
			captured = { url: String(input), init };
			return new Response(JSON.stringify({ ok: true, id: 7 }), { status: 202 });
		},
		async () => {
			const res = await apiPost<{ ok: boolean; id: number }>('/api/test', { force: true });
			assert.equal(res.ok, true);
			if (res.ok) {
				assert.equal(res.status, 202);
				assert.equal(res.data.id, 7);
			}
			assert.equal(captured?.url, '/api/test');
			assert.equal(captured?.init?.method, 'POST');
			assert.deepEqual(captured?.init?.headers, { 'Content-Type': 'application/json' });
			assert.equal(captured?.init?.body, '{"force":true}');
		}
	);

	// 409 Conflict preserves typed error payload alongside status and message
	await withMockFetch(
		() =>
			new Response(JSON.stringify({ error: 'busy', holders: ['glm53f'] }), {
				status: 409
			}),
		async () => {
			const res = await apiPost<{ holders?: string[] }>('/api/groups/a/start', {});
			assert.equal(res.ok, false);
			if (!res.ok) {
				assert.equal(res.status, 409);
				assert.equal(res.error, 'busy');
				assert.deepEqual(res.data.holders, ['glm53f']);
			}
		}
	);

	// Non-JSON error body falls back to fallbackError + status
	await withMockFetch(
		() => new Response('upstream bad gateway', { status: 502 }),
		async () => {
			const res = await apiDelete('/api/services/foo', { fallbackError: 'Delete failed' });
			assert.equal(res.ok, false);
			if (!res.ok) {
				assert.equal(res.status, 502);
				assert.equal(res.error, 'Delete failed (502)');
			}
		}
	);
});

test('apiGet and fetchJsonOrNull handle network failures without throwing', async () => {
	await withMockFetch(
		() => {
			throw new Error('ECONNREFUSED');
		},
		async () => {
			const res = await apiGet('/api/health', { networkError: 'Could not reach Aurora server.' });
			assert.equal(res.ok, false);
			if (!res.ok) {
				assert.equal(res.status, 0);
				assert.equal(res.error, 'Could not reach Aurora server.');
			}
			const nullable = await fetchJsonOrNull('/api/health');
			assert.equal(nullable, null);
		}
	);
});

test('apiRequest rejects mid-body 2xx stream aborts and non-JSON 200 payloads while allowing empty 204 POSTs', async () => {
	// Interrupted chunked stream on 200 OK
	await withMockFetch(
		() =>
			({
				ok: true,
				status: 200,
				text: async () => {
					throw new Error('stream reset');
				}
			}) as unknown as Response,
		async () => {
			const res = await apiGet('/api/metrics');
			assert.equal(res.ok, false);
			if (!res.ok) {
				assert.equal(res.status, 0);
				assert.equal(res.error, 'stream reset');
			}
			assert.equal(await fetchJsonOrNull('/api/metrics'), null);
		}
	);

	// HTML proxy page with 200 OK must not masquerade as `{}`
	await withMockFetch(
		() => new Response('<html>bad proxy</html>', { status: 200 }),
		async () => {
			const res = await apiGet('/api/groups', { fallbackError: 'Load failed' });
			assert.equal(res.ok, false);
			if (!res.ok) {
				assert.equal(res.status, 200);
				assert.equal(res.error, 'Load failed (invalid JSON)');
			}
			assert.equal(await fetchJsonOrNull('/api/groups'), null);
		}
	);

	// 204 No Content succeeds for action POSTs, but returns null from fetchJsonOrNull
	await withMockFetch(
		() => new Response(null, { status: 204 }),
		async () => {
			const postRes = await apiPost('/api/auth/logout');
			assert.equal(postRes.ok, true);
			assert.equal(await fetchJsonOrNull('/api/groups'), null);
		}
	);
});
