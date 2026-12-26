import crypto from 'node:crypto';
import type { RequestEvent } from '@sveltejs/kit';
import type {
	GatewayRequestLog,
	GatewayRequestsPage,
	GatewayStatus,
	GatewayUsageBucket,
	GatewayUsageByKey,
	GatewayUsageByModel,
	GatewayUsageSummary,
	GatewayUsageTotals,
	VirtualKeyRecord
} from '../types.ts';
import { jsonRes } from './mock-http.ts';

const VIRTUAL_KEY_PREFIX = 'sk-chaldea-vk_';
const MAX_KEY_NAME_CHARS = 80;
const MAX_KEY_NOTES_CHARS = 1024;
const HOUR_MS = 3_600_000;
const DAY_MS = 24 * HOUR_MS;
const MAX_REQUEST_LIMIT = 200;
const TOP_BREAKDOWN_LIMIT = 20;

interface MockKeyState {
	record: VirtualKeyRecord;
}

function lookupEnvTrimmed(primary: string, fallback: string): string {
	const p = process.env[primary]?.trim();
	if (p) return p;
	const f = process.env[fallback]?.trim();
	return f ?? '';
}

function configuredModelPrefix(): string {
	return lookupEnvTrimmed('CHALDEA_GATEWAY_MODEL_PREFIX', 'AURORA_GATEWAY_MODEL_PREFIX');
}

function configuredRetentionDays(): number {
	const raw = lookupEnvTrimmed(
		'CHALDEA_GATEWAY_REQUEST_RETENTION_DAYS',
		'AURORA_GATEWAY_REQUEST_RETENTION_DAYS'
	);
	if (/^\d+$/.test(raw)) {
		const parsed = Number.parseInt(raw, 10);
		if (parsed >= 0 && parsed <= 4_294_967_295) return parsed;
	}
	return 30;
}

function effectiveModel(row: Pick<GatewayRequestLog, 'served_model' | 'requested_model'>): string {
	if (row.served_model && row.served_model.length > 0) return row.served_model;
	if (row.requested_model && row.requested_model.length > 0) return row.requested_model;
	return '_unknown';
}

function compareAscii(a: string, b: string): number {
	return a < b ? -1 : a > b ? 1 : 0;
}

function mintKeyId(): string {
	return crypto.randomBytes(9).toString('base64url');
}

function mintKeySecret(id: string): { secret: string; prefix: string } {
	const raw = crypto.randomBytes(32).toString('base64url');
	const secret = `${VIRTUAL_KEY_PREFIX}${id}_${raw}`;
	return {
		secret,
		prefix: `${VIRTUAL_KEY_PREFIX}${id}`
	};
}

function parseOptionalInt(
	raw: string | null,
	name: string
): { ok: true; value: number | null } | { ok: false; error: string } {
	if (raw === null || raw.trim() === '') return { ok: true, value: null };
	if (!/^-?\d+$/.test(raw.trim())) {
		return { ok: false, error: `Invalid numeric query parameter '${name}'` };
	}
	const parsed = Number.parseInt(raw.trim(), 10);
	if (!Number.isSafeInteger(parsed)) {
		return { ok: false, error: `Numeric query parameter '${name}' out of range` };
	}
	return { ok: true, value: parsed };
}

function parseOptionalBool(
	raw: string | null,
	name: string
): { ok: true; value: boolean } | { ok: false; error: string } {
	if (raw === null) return { ok: true, value: false };
	const normalized = raw.trim().toLowerCase();
	if (normalized === '' || normalized === 'false' || normalized === '0') {
		return { ok: true, value: false };
	}
	if (normalized === 'true' || normalized === '1') {
		return { ok: true, value: true };
	}
	return { ok: false, error: `Invalid boolean query parameter '${name}'` };
}

function parseCursor(
	raw: string | null
):
	{ ok: true; value: { started_at_ms: number; id: number } | null } | { ok: false; error: string } {
	if (raw === null || raw.trim() === '') return { ok: true, value: null };
	const match = /^(\d+):(\d+)$/.exec(raw.trim());
	if (!match) {
		return { ok: false, error: "Invalid cursor format; expected '<started_at_ms>:<id>'" };
	}
	const started_at_ms = Number.parseInt(match[1], 10);
	const id = Number.parseInt(match[2], 10);
	if (!Number.isSafeInteger(started_at_ms) || !Number.isSafeInteger(id)) {
		return { ok: false, error: 'Cursor values out of range' };
	}
	return { ok: true, value: { started_at_ms, id } };
}

class MockGateway {
	private startedAt = Date.now();
	private keys = new Map<string, MockKeyState>();
	private logs: GatewayRequestLog[] = [];

	constructor() {
		const now = Date.now();
		const kWorkstation: VirtualKeyRecord = {
			id: 'opencode01AB',
			name: 'opencode-workstation',
			key_prefix: 'sk-chaldea-vk_opencode01AB',
			enabled: true,
			notes: 'Primary coding workstation (OpenAI + Anthropic + gRPC continuations)',
			created_at_ms: now - 14 * DAY_MS,
			updated_at_ms: now - 2 * DAY_MS,
			rotated_at_ms: now - 5 * DAY_MS,
			revoked_at_ms: null,
			last_used_at_ms: now - 35_000
		};
		const kClaudeCi: VirtualKeyRecord = {
			id: 'claudeci02CD',
			name: 'claude-code-ci',
			key_prefix: 'sk-chaldea-vk_claudeci02CD',
			enabled: true,
			notes: 'Automated PR review & eval harness',
			created_at_ms: now - 9 * DAY_MS,
			updated_at_ms: now - 9 * DAY_MS,
			rotated_at_ms: null,
			revoked_at_ms: null,
			last_used_at_ms: now - 180_000
		};
		const kLegacy: VirtualKeyRecord = {
			id: 'legacy03EFGH',
			name: 'legacy-bench',
			key_prefix: 'sk-chaldea-vk_legacy03EFGH',
			enabled: false,
			notes: 'Retired benchmark client',
			created_at_ms: now - 30 * DAY_MS,
			updated_at_ms: now - 7 * DAY_MS,
			rotated_at_ms: null,
			revoked_at_ms: now - 7 * DAY_MS,
			last_used_at_ms: now - 8 * DAY_MS
		};
		for (const record of [kWorkstation, kClaudeCi, kLegacy]) {
			this.keys.set(record.id, { record });
		}

		// Seed realistic HTTP (OpenAI, Anthropic, Responses, Images, Audio) and gRPC
		// ContinuationService (Session multi-turn KV reuse + Append) request logs.
		const seed: Omit<GatewayRequestLog, 'id'>[] = [
			{
				request_id: 'req_mock_101:t0',
				cluster_id: 'default',
				started_at_ms: now - 45_000,
				ended_at_ms: now - 42_180,
				duration_ms: 2_820,
				ttft_ms: 142,
				key_id: kWorkstation.id,
				key_name_snapshot: kWorkstation.name,
				endpoint: '/flare.continuations.v1.ContinuationService/Session',
				protocol: 'continuations',
				requested_model: 'DeepSeek-V4.1-Flash',
				served_model: 'DeepSeek-V4.1-Flash',
				chaldea_group: 'ds41f',
				streaming: true,
				status: 200,
				error_code: null,
				prompt_tokens: 18_420,
				completion_tokens: 412,
				total_tokens: 18_832,
				cached_tokens: 16_900,
				reasoning_tokens: 128,
				bytes_in: 4_820,
				bytes_out: 19_410,
				media_kind: null,
				media_meta_json: null
			},
			{
				request_id: 'req_mock_101:t1',
				cluster_id: 'default',
				started_at_ms: now - 35_000,
				ended_at_ms: now - 32_940,
				duration_ms: 2_060,
				ttft_ms: 88,
				key_id: kWorkstation.id,
				key_name_snapshot: kWorkstation.name,
				endpoint: '/flare.continuations.v1.ContinuationService/Session',
				protocol: 'continuations',
				requested_model: 'DeepSeek-V4.1-Flash',
				served_model: 'DeepSeek-V4.1-Flash',
				chaldea_group: 'ds41f',
				streaming: true,
				status: 200,
				error_code: null,
				prompt_tokens: 19_210,
				completion_tokens: 348,
				total_tokens: 19_558,
				cached_tokens: 18_790,
				reasoning_tokens: 94,
				bytes_in: 2_140,
				bytes_out: 16_280,
				media_kind: null,
				media_meta_json: null
			},
			{
				request_id: 'req_mock_102',
				cluster_id: 'default',
				started_at_ms: now - 110_000,
				ended_at_ms: now - 109_280,
				duration_ms: 720,
				ttft_ms: null,
				key_id: kWorkstation.id,
				key_name_snapshot: kWorkstation.name,
				endpoint: '/flare.continuations.v1.ContinuationService/Append',
				protocol: 'continuations',
				requested_model: 'DeepSeek-V4.1-Flash',
				served_model: 'DeepSeek-V4.1-Flash',
				chaldea_group: 'ds41f',
				streaming: false,
				status: 200,
				error_code: null,
				prompt_tokens: 12_400,
				completion_tokens: 0,
				total_tokens: 12_400,
				cached_tokens: 10_850,
				reasoning_tokens: 0,
				bytes_in: 38_400,
				bytes_out: 312,
				media_kind: null,
				media_meta_json: null
			},
			{
				request_id: 'req_mock_103',
				cluster_id: 'default',
				started_at_ms: now - 180_000,
				ended_at_ms: now - 175_650,
				duration_ms: 4_350,
				ttft_ms: 215,
				key_id: kClaudeCi.id,
				key_name_snapshot: kClaudeCi.name,
				endpoint: '/v1/messages',
				protocol: 'anthropic',
				requested_model: 'DeepSeek-V4.1-Flash',
				served_model: 'DeepSeek-V4.1-Flash',
				chaldea_group: 'ds41f',
				streaming: true,
				status: 200,
				error_code: null,
				prompt_tokens: 14_600,
				completion_tokens: 684,
				total_tokens: 15_284,
				cached_tokens: 11_200,
				reasoning_tokens: 210,
				bytes_in: 42_100,
				bytes_out: 28_640,
				media_kind: null,
				media_meta_json: null
			},
			{
				request_id: 'req_mock_104',
				cluster_id: 'default',
				started_at_ms: now - 420_000,
				ended_at_ms: now - 416_800,
				duration_ms: 3_200,
				ttft_ms: 194,
				key_id: kWorkstation.id,
				key_name_snapshot: kWorkstation.name,
				endpoint: '/v1/chat/completions',
				protocol: 'openai',
				requested_model: 'DeepSeek-V4.1-Flash',
				served_model: 'DeepSeek-V4.1-Flash',
				chaldea_group: 'ds41f',
				streaming: true,
				status: 200,
				error_code: null,
				prompt_tokens: 8_240,
				completion_tokens: 512,
				total_tokens: 8_752,
				cached_tokens: 4_900,
				reasoning_tokens: 164,
				bytes_in: 24_800,
				bytes_out: 21_900,
				media_kind: null,
				media_meta_json: null
			},
			{
				request_id: 'req_mock_105',
				cluster_id: 'default',
				started_at_ms: now - 3_900_000,
				ended_at_ms: now - 3_894_100,
				duration_ms: 5_900,
				ttft_ms: 310,
				key_id: kClaudeCi.id,
				key_name_snapshot: kClaudeCi.name,
				endpoint: '/v1/responses',
				protocol: 'responses',
				requested_model: 'Qwen3.8-235B',
				served_model: 'Qwen3.8-235B',
				chaldea_group: 'qwen235b',
				streaming: true,
				status: 200,
				error_code: null,
				prompt_tokens: 6_120,
				completion_tokens: 790,
				total_tokens: 6_910,
				cached_tokens: 2_400,
				reasoning_tokens: 312,
				bytes_in: 19_200,
				bytes_out: 31_400,
				media_kind: null,
				media_meta_json: null
			},
			{
				request_id: 'req_mock_106',
				cluster_id: 'default',
				started_at_ms: now - 7_500_000,
				ended_at_ms: now - 7_495_600,
				duration_ms: 4_400,
				ttft_ms: null,
				key_id: kWorkstation.id,
				key_name_snapshot: kWorkstation.name,
				endpoint: '/v1/images/generations',
				protocol: 'media',
				requested_model: 'FLUX.2-dev',
				served_model: 'FLUX.2-dev',
				chaldea_group: 'flux2',
				streaming: false,
				status: 200,
				error_code: null,
				prompt_tokens: null,
				completion_tokens: null,
				total_tokens: null,
				cached_tokens: null,
				reasoning_tokens: null,
				bytes_in: 384,
				bytes_out: 1_842_000,
				media_kind: 'image',
				media_meta_json: JSON.stringify({ n: 1, size: '1024x1024' })
			},
			{
				request_id: 'req_mock_107',
				cluster_id: 'default',
				started_at_ms: now - 10_900_000,
				ended_at_ms: now - 10_898_400,
				duration_ms: 1_600,
				ttft_ms: null,
				key_id: kClaudeCi.id,
				key_name_snapshot: kClaudeCi.name,
				endpoint: '/v1/chat/completions',
				protocol: 'openai',
				requested_model: 'Qwen3.8-235B',
				served_model: null,
				chaldea_group: null,
				streaming: true,
				status: 502,
				error_code: 'upstream_error',
				prompt_tokens: null,
				completion_tokens: null,
				total_tokens: null,
				cached_tokens: null,
				reasoning_tokens: null,
				bytes_in: 4_200,
				bytes_out: 168,
				media_kind: null,
				media_meta_json: null
			},
			{
				request_id: 'req_mock_108',
				cluster_id: 'default',
				started_at_ms: now - 5_400_000,
				ended_at_ms: now - 5_399_910,
				duration_ms: 90,
				ttft_ms: null,
				key_id: kWorkstation.id,
				key_name_snapshot: kWorkstation.name,
				endpoint: '/flare.continuations.v1.ContinuationService/GetContinuation',
				protocol: 'continuations',
				requested_model: null,
				served_model: null,
				chaldea_group: null,
				streaming: false,
				status: 200,
				error_code: 'grpc_5',
				prompt_tokens: null,
				completion_tokens: null,
				total_tokens: null,
				cached_tokens: null,
				reasoning_tokens: null,
				bytes_in: 128,
				bytes_out: 0,
				media_kind: null,
				media_meta_json: null
			}
		];

		this.logs = seed
			.sort((a, b) => a.started_at_ms - b.started_at_ms)
			.map((row, idx) => ({ id: idx + 1, ...row }));
	}

	private getStatus(): GatewayStatus {
		let activeKeys = 0;
		for (const { record } of this.keys.values()) {
			if (record.enabled && record.revoked_at_ms === null) activeKeys += 1;
		}
		return {
			state: 'running',
			listen_addr: '0.0.0.0:3001',
			model_prefix: configuredModelPrefix(),
			active_streams: 1,
			active_keys: activeKeys,
			total_keys: this.keys.size,
			log_dropped_total: 0,
			store_errors_total: 0,
			parse_fallbacks_total: 0,
			retention_days: configuredRetentionDays(),
			uptime_secs: Math.max(1, Math.floor((Date.now() - this.startedAt) / 1000))
		};
	}

	private listKeys(): VirtualKeyRecord[] {
		return [...this.keys.values()]
			.map((k) => ({ ...k.record }))
			.sort((a, b) => b.created_at_ms - a.created_at_ms);
	}

	private createKey(body: Record<string, unknown>): Response {
		const rawName = typeof body.name === 'string' ? body.name.trim() : '';
		if (!rawName || rawName.length > MAX_KEY_NAME_CHARS) {
			return jsonRes(
				{ error: `Key name must be between 1 and ${MAX_KEY_NAME_CHARS} characters` },
				400
			);
		}
		const rawNotes = body.notes === undefined || body.notes === null ? '' : body.notes;
		if (typeof rawNotes !== 'string' || rawNotes.length > MAX_KEY_NOTES_CHARS) {
			return jsonRes(
				{ error: `Key notes must be a string up to ${MAX_KEY_NOTES_CHARS} characters` },
				400
			);
		}

		const id = mintKeyId();
		const { secret, prefix } = mintKeySecret(id);
		const now = Date.now();
		const record: VirtualKeyRecord = {
			id,
			name: rawName,
			key_prefix: prefix,
			enabled: true,
			notes: rawNotes.trim(),
			created_at_ms: now,
			updated_at_ms: now,
			rotated_at_ms: null,
			revoked_at_ms: null,
			last_used_at_ms: null
		};
		this.keys.set(id, { record });
		return jsonRes({ key: { ...record }, secret }, 201);
	}

	private updateKey(id: string, body: Record<string, unknown>): Response {
		const existing = this.keys.get(id);
		if (!existing) return jsonRes({ error: 'Virtual key not found' }, 404);
		if (existing.record.revoked_at_ms !== null) {
			return jsonRes({ error: 'Cannot modify a revoked virtual key' }, 409);
		}

		let nextName = existing.record.name;
		if (body.name !== undefined) {
			if (typeof body.name !== 'string') {
				return jsonRes({ error: 'name must be a string' }, 400);
			}
			const trimmed = body.name.trim();
			if (!trimmed || trimmed.length > MAX_KEY_NAME_CHARS) {
				return jsonRes(
					{ error: `Key name must be between 1 and ${MAX_KEY_NAME_CHARS} characters` },
					400
				);
			}
			nextName = trimmed;
		}

		let nextNotes = existing.record.notes;
		if (body.notes !== undefined) {
			if (typeof body.notes !== 'string' || body.notes.length > MAX_KEY_NOTES_CHARS) {
				return jsonRes(
					{ error: `Key notes must be a string up to ${MAX_KEY_NOTES_CHARS} characters` },
					400
				);
			}
			nextNotes = body.notes.trim();
		}

		let nextEnabled = existing.record.enabled;
		if (body.enabled !== undefined) {
			if (typeof body.enabled !== 'boolean') {
				return jsonRes({ error: 'enabled must be a boolean' }, 400);
			}
			nextEnabled = body.enabled;
		}

		existing.record = {
			...existing.record,
			name: nextName,
			notes: nextNotes,
			enabled: nextEnabled,
			updated_at_ms: Date.now()
		};
		return jsonRes({ key: { ...existing.record } }, 200);
	}

	private rotateKey(id: string): Response {
		const existing = this.keys.get(id);
		if (!existing) return jsonRes({ error: 'Virtual key not found' }, 404);
		if (existing.record.revoked_at_ms !== null) {
			return jsonRes({ error: 'Cannot rotate a revoked virtual key' }, 409);
		}
		const { secret, prefix } = mintKeySecret(id);
		const now = Date.now();
		existing.record = {
			...existing.record,
			key_prefix: prefix,
			rotated_at_ms: now,
			updated_at_ms: now
		};
		return jsonRes({ key: { ...existing.record }, secret }, 200);
	}

	private revokeKey(id: string): Response {
		const existing = this.keys.get(id);
		if (!existing) return jsonRes({ error: 'Virtual key not found' }, 404);
		const now = Date.now();
		if (existing.record.revoked_at_ms === null) {
			existing.record = {
				...existing.record,
				enabled: false,
				revoked_at_ms: now,
				updated_at_ms: now
			};
		}
		return jsonRes({ key: { ...existing.record } }, 200);
	}

	private queryRequests(searchParams: URLSearchParams): Response {
		const limitParsed = parseOptionalInt(searchParams.get('limit'), 'limit');
		if (!limitParsed.ok) return jsonRes({ error: limitParsed.error }, 400);
		if (limitParsed.value !== null && limitParsed.value < 1) {
			return jsonRes({ error: 'limit must be >= 1' }, 400);
		}
		const limit = Math.min(limitParsed.value ?? 50, MAX_REQUEST_LIMIT);

		const cursorParsed = parseCursor(searchParams.get('cursor'));
		if (!cursorParsed.ok) return jsonRes({ error: cursorParsed.error }, 400);

		const statusParsed = parseOptionalInt(searchParams.get('status'), 'status');
		if (!statusParsed.ok) return jsonRes({ error: statusParsed.error }, 400);
		if (statusParsed.value !== null && (statusParsed.value < 100 || statusParsed.value > 599)) {
			return jsonRes({ error: 'status must be a valid HTTP status code (100-599)' }, 400);
		}

		const fromParsed = parseOptionalInt(searchParams.get('from_ms'), 'from_ms');
		if (!fromParsed.ok) return jsonRes({ error: fromParsed.error }, 400);

		const toParsed = parseOptionalInt(searchParams.get('to_ms'), 'to_ms');
		if (!toParsed.ok) return jsonRes({ error: toParsed.error }, 400);

		const keyId = searchParams.get('key_id')?.trim() || null;
		const model = searchParams.get('model')?.trim() || null;
		const protocol = searchParams.get('protocol')?.trim() || null;
		const endpoint = searchParams.get('endpoint')?.trim() || null;
		const errorsOnlyParsed = parseOptionalBool(searchParams.get('errors_only'), 'errors_only');
		if (!errorsOnlyParsed.ok) return jsonRes({ error: errorsOnlyParsed.error }, 400);
		const errorsOnly = errorsOnlyParsed.value;

		const filtered = this.logs
			.filter((row) => {
				if (keyId && row.key_id !== keyId) return false;
				if (model && effectiveModel(row) !== model) return false;
				if (protocol && row.protocol !== protocol) return false;
				if (endpoint && row.endpoint !== endpoint) return false;
				if (statusParsed.value !== null && row.status !== statusParsed.value) return false;
				if (errorsOnly && row.status < 400 && row.error_code === null) return false;
				if (fromParsed.value !== null && row.started_at_ms < fromParsed.value) return false;
				if (toParsed.value !== null && row.started_at_ms > toParsed.value) return false;
				if (cursorParsed.value) {
					const c = cursorParsed.value;
					if (
						row.started_at_ms > c.started_at_ms ||
						(row.started_at_ms === c.started_at_ms && row.id >= c.id)
					) {
						return false;
					}
				}
				return true;
			})
			.sort((a, b) => b.started_at_ms - a.started_at_ms || b.id - a.id);

		const pageItems = filtered.slice(0, limit);
		const hasMore = filtered.length > limit;
		const last = pageItems.at(-1);
		const page: GatewayRequestsPage = {
			requests: pageItems.map((r) => ({ ...r })),
			next_cursor: hasMore && last ? `${last.started_at_ms}:${last.id}` : null
		};
		return jsonRes(page, 200);
	}

	private queryUsage(searchParams: URLSearchParams): Response {
		const now = Date.now();
		const fromParsed = parseOptionalInt(searchParams.get('from_ms'), 'from_ms');
		if (!fromParsed.ok) return jsonRes({ error: fromParsed.error }, 400);
		const toParsed = parseOptionalInt(searchParams.get('to_ms'), 'to_ms');
		if (!toParsed.ok) return jsonRes({ error: toParsed.error }, 400);

		const toMs = toParsed.value ?? now;
		const fromMs = fromParsed.value ?? toMs - DAY_MS;
		if (fromMs > toMs) {
			return jsonRes({ error: 'from_ms must be less than or equal to to_ms' }, 400);
		}

		const keyId = searchParams.get('key_id')?.trim() || null;
		const model = searchParams.get('model')?.trim() || null;
		const clusterId = searchParams.get('cluster_id')?.trim() || null;

		const totals: GatewayUsageTotals = {
			requests: 0,
			errors: 0,
			prompt_tokens: 0,
			completion_tokens: 0,
			cached_tokens: 0,
			reasoning_tokens: 0,
			total_tokens: 0,
			bytes_in: 0,
			bytes_out: 0,
			ttft_sum_ms: 0,
			ttft_count: 0,
			duration_sum_ms: 0
		};

		const bucketsMap = new Map<number, GatewayUsageBucket>();
		const modelsMap = new Map<string, GatewayUsageByModel>();
		const keysMap = new Map<string, GatewayUsageByKey>();

		const fromBucketMs = Math.floor(fromMs / HOUR_MS) * HOUR_MS;

		for (const row of this.logs) {
			const hourBucketMs = Math.floor(row.started_at_ms / HOUR_MS) * HOUR_MS;
			if (hourBucketMs < fromBucketMs || hourBucketMs > toMs) continue;
			if (keyId && row.key_id !== keyId) continue;
			const rowModel = effectiveModel(row);
			if (model && rowModel !== model) continue;
			if (clusterId && row.cluster_id !== clusterId) continue;

			const isError = row.status >= 400 || row.error_code !== null ? 1 : 0;
			const prompt = Math.max(0, row.prompt_tokens ?? 0);
			const completion = Math.max(0, row.completion_tokens ?? 0);
			const cached = Math.max(0, row.cached_tokens ?? 0);
			const reasoning = Math.max(0, row.reasoning_tokens ?? 0);
			const total = Math.max(0, row.total_tokens ?? 0);
			const duration = Math.max(0, row.duration_ms);

			totals.requests += 1;
			totals.errors += isError;
			totals.prompt_tokens += prompt;
			totals.completion_tokens += completion;
			totals.cached_tokens += cached;
			totals.reasoning_tokens += reasoning;
			totals.total_tokens += total;
			totals.bytes_in += row.bytes_in;
			totals.bytes_out += row.bytes_out;
			totals.duration_sum_ms += duration;
			if (row.ttft_ms !== null) {
				totals.ttft_sum_ms += Math.max(0, row.ttft_ms);
				totals.ttft_count += 1;
			}

			let bucket = bucketsMap.get(hourBucketMs);
			if (!bucket) {
				bucket = {
					hour_bucket_ms: hourBucketMs,
					requests: 0,
					errors: 0,
					prompt_tokens: 0,
					completion_tokens: 0,
					cached_tokens: 0,
					reasoning_tokens: 0,
					total_tokens: 0,
					bytes_in: 0,
					bytes_out: 0,
					ttft_sum_ms: 0,
					ttft_count: 0,
					duration_sum_ms: 0
				};
				bucketsMap.set(hourBucketMs, bucket);
			}
			bucket.requests += 1;
			bucket.errors += isError;
			bucket.prompt_tokens += prompt;
			bucket.completion_tokens += completion;
			bucket.cached_tokens += cached;
			bucket.reasoning_tokens += reasoning;
			bucket.total_tokens += total;
			bucket.bytes_in += row.bytes_in;
			bucket.bytes_out += row.bytes_out;
			bucket.duration_sum_ms += duration;
			if (row.ttft_ms !== null) {
				bucket.ttft_sum_ms += Math.max(0, row.ttft_ms);
				bucket.ttft_count += 1;
			}

			let byModel = modelsMap.get(rowModel);
			if (!byModel) {
				byModel = {
					model: rowModel,
					requests: 0,
					errors: 0,
					total_tokens: 0,
					cached_tokens: 0,
					bytes_out: 0,
					duration_sum_ms: 0
				};
				modelsMap.set(rowModel, byModel);
			}
			byModel.requests += 1;
			byModel.errors += isError;
			byModel.total_tokens += total;
			byModel.cached_tokens += cached;
			byModel.bytes_out += row.bytes_out;
			byModel.duration_sum_ms += duration;

			let byKey = keysMap.get(row.key_id);
			if (!byKey) {
				const keyRec = this.keys.get(row.key_id)?.record ?? null;
				byKey = {
					key_id: row.key_id,
					key_name: keyRec?.name ?? row.key_name_snapshot ?? null,
					key_prefix: keyRec?.key_prefix ?? null,
					requests: 0,
					errors: 0,
					total_tokens: 0,
					cached_tokens: 0,
					bytes_out: 0,
					duration_sum_ms: 0
				};
				keysMap.set(row.key_id, byKey);
			}
			byKey.requests += 1;
			byKey.errors += isError;
			byKey.total_tokens += total;
			byKey.cached_tokens += cached;
			byKey.bytes_out += row.bytes_out;
			byKey.duration_sum_ms += duration;
		}

		const summary: GatewayUsageSummary = {
			from_ms: fromMs,
			to_ms: toMs,
			totals,
			buckets: [...bucketsMap.values()].sort((a, b) => a.hour_bucket_ms - b.hour_bucket_ms),
			top_models: [...modelsMap.values()]
				.sort(
					(a, b) =>
						b.requests - a.requests ||
						b.total_tokens - a.total_tokens ||
						compareAscii(a.model, b.model)
				)
				.slice(0, TOP_BREAKDOWN_LIMIT),
			top_keys: [...keysMap.values()]
				.sort(
					(a, b) =>
						b.requests - a.requests ||
						b.total_tokens - a.total_tokens ||
						compareAscii(a.key_id, b.key_id)
				)
				.slice(0, TOP_BREAKDOWN_LIMIT)
		};
		return jsonRes(summary, 200);
	}

	async handle(event: RequestEvent, adminPath: string): Promise<Response> {
		const method = event.request.method;
		const cleanPath = adminPath.replace(/^\/+/, '');

		let parsedBody: Record<string, unknown> = {};
		if (method === 'POST' || method === 'PATCH' || method === 'PUT') {
			const text = await event.request.text();
			if (text.trim()) {
				try {
					const parsed: unknown = JSON.parse(text);
					if (parsed && typeof parsed === 'object' && !Array.isArray(parsed)) {
						parsedBody = parsed as Record<string, unknown>;
					} else {
						return jsonRes({ error: 'Invalid JSON request body' }, 400);
					}
				} catch {
					return jsonRes({ error: 'Invalid JSON request body' }, 400);
				}
			}
		}

		if (cleanPath === 'status' && method === 'GET') {
			return jsonRes(this.getStatus(), 200);
		}
		if (cleanPath === 'keys' && method === 'GET') {
			return jsonRes({ keys: this.listKeys() }, 200);
		}
		if (cleanPath === 'keys' && method === 'POST') {
			return this.createKey(parsedBody);
		}

		const rotateMatch = /^keys\/([^/]+)\/rotate$/.exec(cleanPath);
		if (rotateMatch && method === 'POST') {
			return this.rotateKey(decodeURIComponent(rotateMatch[1]));
		}

		const keyMatch = /^keys\/([^/]+)$/.exec(cleanPath);
		if (keyMatch && method === 'PATCH') {
			return this.updateKey(decodeURIComponent(keyMatch[1]), parsedBody);
		}
		if (keyMatch && method === 'DELETE') {
			return this.revokeKey(decodeURIComponent(keyMatch[1]));
		}

		if (cleanPath === 'requests' && method === 'GET') {
			return this.queryRequests(event.url.searchParams);
		}
		if (cleanPath === 'usage' && method === 'GET') {
			return this.queryUsage(event.url.searchParams);
		}

		return jsonRes({ error: 'Unknown inference API route' }, 404);
	}
}

let singleton: MockGateway | null = null;
function getMockGateway(): MockGateway {
	if (!singleton) singleton = new MockGateway();
	return singleton;
}

export function resetMockGatewayForTests(): void {
	singleton = null;
}

export async function handleMockGatewayApi(
	event: RequestEvent,
	adminPath: string
): Promise<Response> {
	return getMockGateway().handle(event, adminPath);
}
