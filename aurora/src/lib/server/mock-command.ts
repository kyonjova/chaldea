import net from 'node:net';
import type { GroupPlanRequest, GroupPlanResponse, OrbitRunSpec } from '$lib/types';
import { isClusterCorePath, isValidHfCoreRef } from '../format.ts';
import { GIB, NODE_NAMES } from './mock-fixtures.ts';

const CORE_PARAM_NAME_RE = /^[A-Za-z0-9_][A-Za-z0-9_.-]{0,63}$/;
const BLOCKED_EXTRA_FLAGS = new Set([
	'--nodes',
	'--cluster',
	'--name',
	'--persistent',
	'--detach',
	'--dry-run',
	'--publisher-keys',
	'--dangerously-accept-publisher',
	'--dangerously-approve-key',
	'--core-parameter',
	'--allow-origin',
	'--orbit-file',
	'--key-file',
	'--config',
	'--help',
	'--version'
]);

const SAFE_TOKEN_RE = /^[A-Za-z0-9_.-]+$/;
const SIZE_VALUE_RE = /^(-)?(\d+(?:\.\d+)?)([kmgt]?i?b?)?$/i;

function isSafeSizeSpec(raw: string): boolean {
	const trimmed = raw.trim();
	const rest = trimmed.startsWith('-') ? trimmed.slice(1) : trimmed;
	return rest.length > 0 && rest.length <= 32 && /^[A-Za-z0-9.]+$/.test(rest);
}

function isSafeSleepDuration(raw: string): boolean {
	const trimmed = raw.trim();
	if (/^off$/i.test(trimmed)) return true;
	const match = /^(\d+)([smh]?)$/i.exec(trimmed);
	return Boolean(match && match[1].length <= 9 && Number(match[1]) > 0);
}

function isValidHostname(host: string): boolean {
	if (!host || host.length > 253) return false;
	for (const label of host.split('.')) {
		if (!label || label.length > 63) return false;
		if (label.startsWith('-') || label.endsWith('-')) return false;
		if (!/^[A-Za-z0-9-]+$/.test(label)) return false;
	}
	return true;
}

export function validateAndCanonicalizeOrigin(raw: string): { ok: true; value: string } | { ok: false; error: string } {
	const trimmed = raw.trim();
	if (
		!trimmed ||
		trimmed.toLowerCase() === 'null' ||
		trimmed.length > 256 ||
		/[\x00-\x08\x0a-\x1f\x7f]/.test(raw) ||
		/\s/.test(trimmed)
	) {
		return { ok: false, error: `invalid allow_origin '${raw}'` };
	}
	const sep = trimmed.indexOf('://');
	if (sep < 0) {
		return {
			ok: false,
			error: `invalid allow_origin '${trimmed}' (expected http://host[:port] or https://host[:port])`
		};
	}
	const scheme = trimmed.slice(0, sep).toLowerCase();
	const authority = trimmed.slice(sep + 3);
	if (scheme !== 'http' && scheme !== 'https') {
		return { ok: false, error: `invalid allow_origin '${trimmed}' (scheme must be http or https)` };
	}
	if (!authority || /[/?#@*\\]/.test(authority)) {
		return {
			ok: false,
			error: `invalid allow_origin '${trimmed}' (must not include path, query, fragment, userinfo, or wildcards)`
		};
	}

	let hostCanonical: string;
	let portRaw: string | null = null;
	if (authority.startsWith('[')) {
		const closeIdx = authority.indexOf(']');
		if (closeIdx < 0) {
			return { ok: false, error: `invalid allow_origin '${trimmed}' (unclosed IPv6 bracket)` };
		}
		const ipv6 = authority.slice(1, closeIdx);
		if (net.isIPv6(ipv6) === false) {
			return { ok: false, error: `invalid allow_origin '${trimmed}' (invalid bracketed IPv6 host)` };
		}
		const rest = authority.slice(closeIdx + 1);
		if (rest.length > 0) {
			if (!rest.startsWith(':')) return { ok: false, error: `invalid allow_origin '${trimmed}'` };
			portRaw = rest.slice(1);
		}
		hostCanonical = `[${ipv6.toLowerCase()}]`;
	} else {
		if (authority.includes('[') || authority.includes(']')) {
			return { ok: false, error: `invalid allow_origin '${trimmed}'` };
		}
		const colonIdx = authority.indexOf(':');
		const host = colonIdx >= 0 ? authority.slice(0, colonIdx) : authority;
		portRaw = colonIdx >= 0 ? authority.slice(colonIdx + 1) : null;
		if (!net.isIPv4(host) && !isValidHostname(host)) {
			return {
				ok: false,
				error: `invalid allow_origin '${trimmed}' (invalid hostname or IPv4 address)`
			};
		}
		hostCanonical = host.toLowerCase();
	}

	let portSuffix = '';
	if (portRaw !== null) {
		if (!/^\d+$/.test(portRaw)) {
			return { ok: false, error: `invalid port in allow_origin '${trimmed}'` };
		}
		const port = Number(portRaw);
		if (!Number.isInteger(port) || port < 1 || port > 65535) {
			return { ok: false, error: `port must be 1..=65535 in allow_origin '${trimmed}'` };
		}
		portSuffix = `:${port}`;
	}
	return { ok: true, value: `${scheme}://${hostCanonical}${portSuffix}` };
}

const MOCK_NODE_MEM_GIB = 122;

function parseMemoryLimitGiB(limit: string | null | undefined): number | null {
	const raw = (limit ?? '').trim();
	if (!raw || /^greedy$/i.test(raw)) return null;
	const m = SIZE_VALUE_RE.exec(raw);
	if (!m) return null;
	const isHeadroom = Boolean(m[1]);
	const num = Number(m[2]);
	if (!Number.isFinite(num) || num <= 0) return null;
	const unit = (m[3] ?? '').toLowerCase();
	if (!unit && !isHeadroom && num <= 1) {
		return MOCK_NODE_MEM_GIB * num;
	}
	let gib: number;
	if (unit.startsWith('t')) gib = num * 1024;
	else if (!unit || unit.startsWith('g')) gib = num;
	else if (unit.startsWith('m')) gib = num / 1024;
	else if (unit.startsWith('k')) gib = num / (1024 * 1024);
	else gib = num / GIB;
	return isHeadroom ? Math.max(0, MOCK_NODE_MEM_GIB - gib) : gib;
}

function formatF32(narrowed: number): string {
	if (narrowed === 0) return '0';
	for (let p = 1; p <= 9; p += 1) {
		const candidate = Number(narrowed.toPrecision(p));
		if (Math.fround(candidate) === narrowed) {
			return String(candidate);
		}
	}
	return String(narrowed);
}

export function buildCommandPreview(spec: OrbitRunSpec) {
	const rawCore = (spec.core ?? '').trim();
	if (!rawCore) {
		return { error: 'core path or owner/repo[@rev] is required' };
	}
	if (/^https?:\/\//i.test(rawCore)) {
		return {
			error:
				'Paste full Hugging Face URLs through "Verify & Pull README" first (flare orbit run expects owner/repo[@rev] or an absolute /path/to/core)'
		};
	}
	const isAbsPath = isClusterCorePath(rawCore);
	const isHfRepo = isValidHfCoreRef(rawCore);
	if (!isAbsPath && !isHfRepo) {
		return {
			error: `invalid core '${rawCore}' — pick a downloaded core, enter an absolute /path/to/core, or use owner/repo[@rev]`
		};
	}

	const nodes = spec.nodes?.length > 0 ? spec.nodes : [...NODE_NAMES];
	const roceFlag =
		spec.roce_topology === 'ring' || (spec.roce_topology !== 'direct' && nodes.length === 4)
			? '--roce-ring'
			: spec.roce_topology === 'chain' || nodes.length === 3
				? '--roce-chain'
				: null;
	const coreArg =
		spec.read_in_place && rawCore.startsWith('/mnt/models')
			? `${nodes[0]}:${rawCore}`
			: rawCore;
	const args = [coreArg, '--nodes', nodes.join(',')];
	if (roceFlag) args.push(roceFlag);
	if (spec.roce_proxy && roceFlag) args.push('--roce-proxy');
	if (spec.name) args.push('--name', spec.name);
	if (spec.persistent) args.push('--persistent');
	if (spec.dry_run) args.push('--dry-run');
	else args.push('--detach');
	if (spec.host) args.push('--host', spec.host);
	if (spec.port) args.push('--port', String(spec.port));
	if (spec.served_model_name) args.push('--served-model-name', spec.served_model_name);
	if (spec.embedding_table_storage) args.push('--embedding-table-storage', spec.embedding_table_storage);
	if (spec.embedding_table_cache_size) args.push('--embedding-table-cache-size', spec.embedding_table_cache_size);
	if (spec.embedding_table_workers) args.push('--embedding-table-workers', String(spec.embedding_table_workers));
	if (spec.embedding_table_resident_scales) args.push('--embedding-table-resident-scales');
	if (spec.mtp_draft_tokens) args.push('--mtp-draft-tokens', String(spec.mtp_draft_tokens));
	if (spec.mtp_adaptive_verification) args.push('--mtp-adaptive-verification');
	if (spec.mtp_adaptive_verification_alpha != null) {
		args.push('--mtp-adaptive-verification-alpha', String(spec.mtp_adaptive_verification_alpha));
	}
		if (spec.lossless_kv_compression) args.push('--lossless-kv-compression', spec.lossless_kv_compression);
		if (spec.memory_limit) args.push('--memory-limit', spec.memory_limit);
		if (spec.audio_voices_dir?.trim()) {
			const dir = spec.audio_voices_dir.trim();
			if (
				!dir.startsWith('/') ||
				dir.includes('..') ||
				!/^[A-Za-z0-9_./:@-]+$/.test(dir)
			) {
				return {
					error: `invalid audio_voices_dir '${dir}' (must be an absolute path without '..')`
				};
			}
			args.push('--audio-voices-dir', dir);
		}
		if (spec.sleep_on_idle?.trim()) {
			const duration = spec.sleep_on_idle.trim();
			const match = /^(\d+)([smh]?)$/i.exec(duration);
			const valid =
				/^off$/i.test(duration) ||
				Boolean(match && match[1].length <= 9 && Number(match[1]) > 0);
			if (!valid) {
				return {
					error: `invalid sleep_on_idle '${duration}' (expected off or a positive duration such as 30s, 5m, or 1h)`
				};
			}
			args.push('--sleep-on-idle', duration);
		}
		if (spec.sleep_on_idle_level?.trim()) {
			const level = spec.sleep_on_idle_level.trim().toLowerCase();
			if (!['auto', '1', '2'].includes(level)) {
				return { error: `invalid sleep_on_idle_level '${level}' (expected auto, 1, or 2)` };
			}
			args.push('--sleep-on-idle-level', level);
		}
		if (spec.wake_on_request) args.push('--wake-on-request');
		if (spec.publisher_keys) args.push('--publisher-keys', spec.publisher_keys);
	if (spec.approve_publisher) args.push('--dangerously-accept-publisher', spec.approve_publisher);
	if (spec.approve_key_fingerprint) args.push('--dangerously-approve-key', spec.approve_key_fingerprint);
	if (spec.core_parameters !== undefined) {
		if (!Array.isArray(spec.core_parameters)) {
			return { error: 'core_parameters must be an array' };
		}
		if (spec.core_parameters.length > 64) {
			return { error: 'too many core_parameters (max 64 entries)' };
		}
		const deduped = new Map<string, number>();
		for (const param of spec.core_parameters) {
			if (!param || typeof param !== 'object' || typeof param.name !== 'string') {
				return { error: 'invalid core_parameter entry (expected { name, value })' };
			}
			const name = param.name.trim();
			if (!CORE_PARAM_NAME_RE.test(name)) {
				return {
					error: `invalid core_parameter name '${name}' (expected 1..=64 ASCII chars matching [A-Za-z0-9_][A-Za-z0-9_.-]*)`
				};
			}
			if (typeof param.value !== 'number' || !Number.isFinite(param.value)) {
				return { error: `invalid core_parameter '${name}' value (must be finite)` };
			}
			let narrowed = Math.fround(param.value);
			if (!Number.isFinite(narrowed)) {
				return { error: `core_parameter '${name}' value overflows finite f32 range` };
			}
			if (narrowed === 0) narrowed = 0;
			deduped.set(name, narrowed);
		}
		const sortedNames = [...deduped.keys()].sort((a, b) => (a < b ? -1 : a > b ? 1 : 0));
		for (const name of sortedNames) {
			args.push('--core-parameter', `${name}=${formatF32(deduped.get(name)!)}`);
		}
	}
	if (spec.allow_origins !== undefined) {
		if (!Array.isArray(spec.allow_origins)) {
			return { error: 'allow_origins must be an array' };
		}
		if (spec.allow_origins.length > 16) {
			return { error: 'too many allow_origins (max 16 entries)' };
		}
		const seen = new Set<string>();
		for (const rawOrigin of spec.allow_origins) {
			if (typeof rawOrigin !== 'string') {
				return { error: 'invalid allow_origin entry (expected string)' };
			}
			const parsed = validateAndCanonicalizeOrigin(rawOrigin);
			if (!parsed.ok) return { error: parsed.error };
			if (seen.has(parsed.value)) {
				return { error: `duplicate allow_origin '${parsed.value}'` };
			}
			seen.add(parsed.value);
			args.push('--allow-origin', parsed.value);
		}
	}
	if (Array.isArray(spec.extra_args)) {
		for (const tok of spec.extra_args) {
			const clean = tok.trim();
			if (!clean) continue;
			const eqIdx = clean.indexOf('=');
			const fullFlag = eqIdx >= 0 ? clean.slice(0, eqIdx) : clean;
			if (fullFlag.startsWith('--dangerously-') || BLOCKED_EXTRA_FLAGS.has(fullFlag)) {
				return {
					error: `flag '${fullFlag}' cannot be passed via extra_args (use its dedicated field)`
				};
			}
			args.push(clean);
		}
	}

	const warnings: string[] = [];
	if (rawCore.startsWith('/mnt/models') && !spec.read_in_place) {
		warnings.push('Core path is under /mnt/models — Orbit will stage slices into each Spark’s fast local NVMe cache.');
	}
	return {
		args,
		command: `flare orbit run ${args.join(' ')}`,
		persistent: Boolean(spec.persistent),
		dry_run: Boolean(spec.dry_run),
		nodes,
		roce_flag: roceFlag,
		transport: roceFlag ? roceFlag.replace('--', '') : nodes.length === 2 ? 'direct' : 'single',
		warnings
	};
}

export function buildPlanPreview(
	req: GroupPlanRequest
): GroupPlanResponse | { error: string; status?: number } {
	const rawCore = (req.core ?? '').trim();
	if (!rawCore) {
		return { error: 'core path or owner/repo[@rev] is required', status: 400 };
	}
	const isAbsPath = isClusterCorePath(rawCore);
	const isHfRepo = isValidHfCoreRef(rawCore);
	if (!isAbsPath && !isHfRepo) {
		return { error: `invalid core reference '${rawCore}'`, status: 400 };
	}

	const cleanNodes = Array.isArray(req.nodes)
		? req.nodes.map((n) => String(n).trim()).filter(Boolean)
		: [];
	for (const n of cleanNodes) {
		if (!SAFE_TOKEN_RE.test(n)) {
			return { error: `invalid node name '${n}'`, status: 400 };
		}
	}
	if (cleanNodes.length > 1) {
		return {
			error:
				'flare plan previews single-host deployments only; use Dry Run for multi-host Orbit placement',
			status: 400
		};
	}

	const overrideNode = req.node?.trim() || null;
	if (overrideNode && !SAFE_TOKEN_RE.test(overrideNode)) {
		return { error: `invalid node name '${overrideNode}'`, status: 400 };
	}
	if (cleanNodes[0] && overrideNode && cleanNodes[0].toLowerCase() !== overrideNode.toLowerCase()) {
		return {
			error: `conflicting target nodes: node='${overrideNode}' and nodes=['${cleanNodes[0]}']`,
			status: 400
		};
	}
	const targetNode = cleanNodes[0] ?? overrideNode ?? NODE_NAMES[0];
	if (!(NODE_NAMES as readonly string[]).includes(targetNode)) {
		return { error: `unknown cluster node '${targetNode}'`, status: 400 };
	}

	if (req.allow_remote !== undefined && typeof req.allow_remote !== 'boolean') {
		return { error: 'allow_remote must be a boolean', status: 400 };
	}

	const strippedCore = rawCore.replace(/^[a-zA-Z0-9._-]+:(?=\/)/, '');
	const allowRemote = req.allow_remote === true && isHfRepo && !isAbsPath;
	const args = allowRemote ? ['plan', strippedCore] : ['plan', strippedCore, '--offline'];
	if (req.gpus?.trim()) {
		const gpus = req.gpus.trim();
		if (!/^\d+(?:[,-]\d+)*$/.test(gpus)) {
			return { error: `invalid gpus '${gpus}' (expected GPU indices such as 0 or 0,1)`, status: 400 };
		}
		args.push('--gpus', gpus);
	}
	if (req.embedding_table_storage) {
		if (!['disk', 'ram'].includes(req.embedding_table_storage)) {
			return {
				error: `invalid embedding_table_storage '${req.embedding_table_storage}' (expected 'disk' or 'ram')`,
				status: 400
			};
		}
		args.push('--embedding-table-storage', req.embedding_table_storage);
	}
	if (req.embedding_table_cache_size?.trim()) {
		const sz = req.embedding_table_cache_size.trim();
		if (sz.startsWith('-') || !isSafeSizeSpec(sz)) {
			return { error: `invalid embedding_table_cache_size '${sz}'`, status: 400 };
		}
		args.push('--embedding-table-cache-size', sz);
	}
	if (req.embedding_table_workers != null) {
		if (![1, 2, 4, 8].includes(req.embedding_table_workers)) {
			return {
				error: `embedding_table_workers must be 1, 2, 4, or 8 (got ${req.embedding_table_workers})`,
				status: 400
			};
		}
		args.push('--embedding-table-workers', String(req.embedding_table_workers));
	}
	if (req.embedding_table_resident_scales === true) {
		args.push('--embedding-table-resident-scales');
	} else if (req.embedding_table_resident_scales === false) {
		args.push('--no-embedding-table-resident-scales');
	}
	if (req.mtp_draft_tokens != null) {
		if (
			!Number.isInteger(req.mtp_draft_tokens) ||
			req.mtp_draft_tokens < 0 ||
			req.mtp_draft_tokens > 16
		) {
			return {
				error: `mtp_draft_tokens must be 0..=16 (got ${req.mtp_draft_tokens})`,
				status: 400
			};
		}
		args.push('--mtp-draft-tokens', String(req.mtp_draft_tokens));
	}
	if (req.mtp_adaptive_verification === true) {
		args.push('--mtp-adaptive-verification');
	} else if (req.mtp_adaptive_verification === false) {
		args.push('--no-mtp-adaptive-verification');
	}
	if (req.mtp_adaptive_verification_alpha != null) {
		const alpha = req.mtp_adaptive_verification_alpha;
		if (typeof alpha !== 'number' || !Number.isFinite(alpha) || alpha <= 0 || alpha > 10) {
			return {
				error: 'mtp_adaptive_verification_alpha must be between 0 and 10',
				status: 400
			};
		}
		args.push('--mtp-adaptive-verification-alpha', String(alpha));
	}
	if (req.lossless_kv_compression) {
		if (!['off', 'cpu', 'gpu'].includes(req.lossless_kv_compression)) {
			return {
				error: `invalid lossless_kv_compression '${req.lossless_kv_compression}' (expected 'off', 'cpu', or 'gpu')`,
				status: 400
			};
		}
		args.push('--lossless-kv-compression', req.lossless_kv_compression);
	}
	if (req.memory_limit?.trim()) {
		const limit = req.memory_limit.trim();
		if (!isSafeSizeSpec(limit)) {
			return { error: `invalid memory_limit '${limit}'`, status: 400 };
		}
		args.push(`--memory-limit=${limit}`);
	}
	if (req.sleep_on_idle?.trim()) {
		const duration = req.sleep_on_idle.trim();
		if (!isSafeSleepDuration(duration)) {
			return {
				error: `invalid sleep_on_idle '${duration}' (expected off or a positive duration such as 30s, 5m, or 1h)`,
				status: 400
			};
		}
		args.push('--sleep-on-idle', duration);
	}
	if (req.sleep_on_idle_level?.trim()) {
		const level = req.sleep_on_idle_level.trim().toLowerCase();
		if (!['auto', '1', '2'].includes(level)) {
			return {
				error: `invalid sleep_on_idle_level '${level}' (expected auto, 1, or 2)`,
				status: 400
			};
		}
		args.push('--sleep-on-idle-level', level);
	}
	if (req.wake_on_request) {
		args.push('--wake-on-request');
	}
	if (Array.isArray(req.core_parameters) && req.core_parameters.length > 0) {
		for (const p of req.core_parameters) {
			if (!p || typeof p.name !== 'string' || !CORE_PARAM_NAME_RE.test(p.name.trim())) {
				return { error: `invalid core_parameter '${p?.name ?? ''}'`, status: 400 };
			}
			if (typeof p.value !== 'number' || !Number.isFinite(p.value)) {
				return { error: `invalid core_parameter '${p.name}' value`, status: 400 };
			}
			args.push('--core-parameter', `${p.name.trim()}=${formatF32(Math.fround(p.value))}`);
		}
	}
	args.push('--json');

	const limitGib = parseMemoryLimitGiB(req.memory_limit);
	if (limitGib !== null && limitGib < 16) {
		return {
			error: `no candidate deployment fits within ${limitGib.toFixed(2)} GiB unified budget (minimum pool requires 24.00 GiB)`,
			status: 422
		};
	}

	const kvBoost = req.lossless_kv_compression === 'gpu' ? 2.2 : req.lossless_kv_compression === 'cpu' ? 1.8 : 1;
	const usePool = limitGib !== null && limitGib < 72;
	const budgetLabel = limitGib !== null ? `${limitGib.toFixed(2)} GiB` : '117.00 GiB';
	const deployment = usePool ? 'gb10-tp1-pool' : 'gb10-tp1-resident';
	const candidates = usePool
		? [
				{
					id: 'gb10-tp1-resident',
					selected: false,
					reason: `needs 71.02 GiB > ${budgetLabel} unified budget`
				},
				{
					id: 'gb10-tp1-pool',
					selected: true,
					reason: `fits within ${budgetLabel} budget`
				}
			]
		: [
				{
					id: 'gb10-tp1-resident',
					selected: true,
					reason: `fits within ${budgetLabel} unified budget (all weights resident)`
				},
				{
					id: 'gb10-tp1-pool',
					selected: false,
					reason: 'lower priority than resident deployment'
				}
			];

	const poolBytes = Math.round((usePool ? Math.max(18, (limitGib ?? 64) - 23.3) : 46.8) * GIB);
	const deviceKvTokens = Math.round((usePool ? 262_144 : 524_288) * kvBoost);
	const concurrency = usePool ? 32 : 64;
	const concurrencyReason = usePool
		? 'capped by pooled device KV cache budget'
		: 'capped by core default max_concurrency';
	const memoryClass = 'unified';
	const estimates = {
		pool_bytes: poolBytes,
		concurrency,
		device_kv_tokens: deviceKvTokens,
		host_kv_tokens: usePool ? 131_072 : 0
	};
	const occupiedLimitBytes = Math.round((limitGib ?? 117) * GIB);
	const fixedDeviceBytes = Math.max(0, occupiedLimitBytes - poolBytes);
	const downloadBytes = allowRemote ? Math.round(42.5 * GIB) : undefined;
	const downloadFiles = allowRemote ? 18 : undefined;
	const raw = {
		...(allowRemote
			? {
					source: {
						remote: true,
						download_bytes: downloadBytes,
						download_files: downloadFiles
					}
				}
			: {}),
		deployment_candidates: candidates.map((c) => ({
			deployment: c.id,
			tensor_parallel: 1,
			mode: c.id.endsWith('-pool') ? 'pool' : 'resident',
			outcome: c.selected ? 'selected' : 'rejected',
			reason: c.reason
		})),
		ranks: [
			{
				rank: 0,
				memory_class: memoryClass,
				fixed_device_bytes: fixedDeviceBytes,
				occupied_limit_bytes: occupiedLimitBytes,
				estimated_cache_and_pool_bytes: poolBytes
			}
		],
		estimates: {
			concurrency,
			concurrency_reason: concurrencyReason,
			device_kv_tokens: deviceKvTokens,
			host_kv_tokens: estimates.host_kv_tokens,
			cache: {
				device_pools: [{ name: 'kv_and_weight_pool', bytes: poolBytes }]
			}
		}
	};
	return {
		node: targetNode,
		command: `flare ${args.join(' ')}`,
		deployment,
		candidates,
		estimates,
		concurrency_reason: concurrencyReason,
		memory_class: memoryClass,
		...(allowRemote ? { download_bytes: downloadBytes, download_files: downloadFiles } : {}),
		raw
	};
}
