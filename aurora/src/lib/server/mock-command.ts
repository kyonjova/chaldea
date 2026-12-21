import type { OrbitRunSpec } from '$lib/types';
import { NODE_NAMES } from './mock-fixtures.ts';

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
	'--orbit-file',
	'--key-file',
	'--config',
	'--help',
	'--version'
]);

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
	const isAbsPath = rawCore.startsWith('/') || /^[a-zA-Z0-9._-]+:\/\S+/.test(rawCore);
	const isHfRepo = /^[a-zA-Z0-9._-]+\/[a-zA-Z0-9._-]+(@[a-zA-Z0-9._/-]+)?$/.test(rawCore);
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
