import type { FlareDetail, NodeAgentInfo } from './types.ts';

const KIB = 1024;
const MIB = 1024 ** 2;
const GIB = 1024 ** 3;
const TIB = 1024 ** 4;

export function fmtBytes(bytes?: number | null, digits = 1): string {
	if (bytes == null || !Number.isFinite(bytes)) return '—';
	if (bytes >= TIB) return `${(bytes / TIB).toFixed(digits)}T`;
	if (bytes >= GIB) return `${(bytes / GIB).toFixed(digits)}G`;
	if (bytes >= MIB) return `${(bytes / MIB).toFixed(0)}M`;
	if (bytes >= KIB) return `${(bytes / KIB).toFixed(0)}K`;
	return `${bytes}B`;
}

export function fmtGib(bytes?: number | null, digits = 0): string {
	if (bytes == null || !Number.isFinite(bytes)) return '—';
	return `${(bytes / GIB).toFixed(digits)}G`;
}

export function fmtTokens(n?: number | null): string {
	if (n == null || !Number.isFinite(n)) return '—';
	if (n >= 1_000_000) return `${(n / 1_000_000).toFixed(2)}M`;
	if (n >= 1_000) return `${(n / 1_000).toFixed(1)}K`;
	return String(Math.round(n));
}

export function fmtTps(n?: number | null): string {
	if (n == null || !Number.isFinite(n)) return '0.0';
	if (n >= 1000) return n.toFixed(0);
	return n.toFixed(1);
}

export function fmtRateBps(bps?: number | null): string {
	if (bps == null || !Number.isFinite(bps) || bps <= 0) return '0 B/s';
	if (bps >= GIB) return `${(bps / GIB).toFixed(1)} GB/s`;
	if (bps >= MIB) return `${(bps / MIB).toFixed(1)} MB/s`;
	if (bps >= KIB) return `${(bps / KIB).toFixed(0)} KB/s`;
	return `${bps.toFixed(0)} B/s`;
}

export function fmtUptime(seconds?: number | null): string {
	if (seconds == null || seconds < 0) return '—';
	const d = Math.floor(seconds / 86400);
	const h = Math.floor((seconds % 86400) / 3600);
	const m = Math.floor((seconds % 3600) / 60);
	const s = Math.floor(seconds % 60);
	if (d > 0) return `${d}d ${h}h`;
	if (h > 0) return `${h}h ${m}m`;
	if (m > 0) return `${m}m ${s}s`;
	return `${s}s`;
}

export function fmtTs(ms?: number | null): string {
	if (!ms) return '—';
	return new Date(ms).toLocaleTimeString([], {
		hour: '2-digit',
		minute: '2-digit',
		second: '2-digit'
	});
}

export function fmtDateTime(ms?: number | null): string {
	if (!ms) return '—';
	return new Date(ms).toLocaleString([], {
		month: 'short',
		day: 'numeric',
		hour: '2-digit',
		minute: '2-digit'
	});
}

export function formatCliVersion(version?: string | null): string | null {
	const raw = version?.trim();
	if (!raw) return null;
	return raw.startsWith('v') || raw.startsWith('V') ? raw : `v${raw}`;
}

export function formatAgentTooltip(agent?: NodeAgentInfo | null): string {
	if (!agent) return '';
	const lines: string[] = [];
	if (agent.cli_version) lines.push(`Orbit CLI: ${agent.cli_version}`);
	if (agent.os || agent.arch) {
		lines.push(`Platform: ${[agent.os, agent.arch].filter(Boolean).join('/')}`);
	}
	lines.push(`RoCE transport: ${agent.roce_transport ? 'enabled' : 'disabled'}`);
	lines.push(`Self-update: ${agent.self_update ? 'supported' : 'unsupported (pre-v0.8.0)'}`);
	if (agent.instance_id) lines.push(`Instance ID: ${agent.instance_id}`);
	return lines.join('\n');
}

export interface ModelModalityClassification {
	inputModalities: string[];
	outputModalities: string[];
	acceptsImage: boolean;
	acceptsVideo: boolean;
	acceptsAudio: boolean;
	producesImage: boolean;
	producesVideo: boolean;
	producesAudio: boolean;
	producesMedia: boolean;
	producesAudioSpeech: boolean;
	servesEmbeddings: boolean;
	servesRerank: boolean;
	producesText: boolean;
	isDedicatedAsr: boolean;
	servesChatText: boolean;
	servesAudioTranscription: boolean;
	isAudioDiffusion: boolean;
	isPureVideo: boolean;
	isPureDiffusion: boolean;
	isOmni: boolean;
	isEncode: boolean;
}

export function classifyModelModalities(
	model?: FlareDetail['model'] | null
): ModelModalityClassification {
	const arrow = model?.modality ?? '';
	const arrowIdx = arrow.indexOf('->');
	const parseSide = (explicit: string[] | undefined, fallback: string): string[] => {
		if (explicit && explicit.length > 0) {
			return explicit.map((m) => m.trim().toLowerCase()).filter(Boolean);
		}
		if (!fallback) return [];
		return fallback
			.split('+')
			.map((m) => m.trim().toLowerCase())
			.filter(Boolean);
	};

	const inputModalities = parseSide(
		model?.input_modalities,
		arrowIdx > 0 ? arrow.slice(0, arrowIdx) : ''
	);
	const outputModalities = parseSide(
		model?.output_modalities,
		arrowIdx >= 0 ? arrow.slice(arrowIdx + 2) : ''
	);

	const acceptsImage = inputModalities.includes('image');
	const acceptsVideo = inputModalities.includes('video');
	const acceptsAudio = inputModalities.includes('audio');
	const producesImage = outputModalities.includes('image');
	const producesVideo =
		outputModalities.includes('video') || (model?.video_variants?.length ?? 0) > 0;
	const producesAudio =
		outputModalities.includes('audio') || Boolean(model?.video_variants?.some((v) => v.has_audio));
	const producesMedia = producesImage || producesVideo;
	const producesAudioSpeech = producesAudio && !producesMedia;
	const servesEmbeddings =
		(model?.embedding_dim ?? 0) > 0 ||
		outputModalities.includes('embedding') ||
		outputModalities.includes('embeddings');
	const servesRerank =
		(model?.score_dim ?? 0) > 0 ||
		outputModalities.includes('rerank') ||
		outputModalities.includes('score');
	const producesText =
		(outputModalities.length === 0 && !producesVideo && !servesEmbeddings && !servesRerank) ||
		outputModalities.includes('text');
	const isDedicatedAsr =
		acceptsAudio &&
		!inputModalities.includes('text') &&
		producesText &&
		!producesMedia &&
		!producesAudio &&
		!servesEmbeddings &&
		!servesRerank;
	const servesChatText = producesText && !isDedicatedAsr;
	const servesAudioTranscription = acceptsAudio && producesText;
	const isAudioDiffusion = producesAudioSpeech && !producesText && model?.steps != null;
	const isPureVideo = producesVideo && !producesText && !producesImage;
	const isPureDiffusion = producesMedia && !producesText;
	const isOmni = producesMedia && producesText;
	const isEncode = (servesEmbeddings || servesRerank) && !producesText && !producesMedia;

	return {
		inputModalities,
		outputModalities,
		acceptsImage,
		acceptsVideo,
		acceptsAudio,
		producesImage,
		producesVideo,
		producesAudio,
		producesMedia,
		producesAudioSpeech,
		servesEmbeddings,
		servesRerank,
		producesText,
		isDedicatedAsr,
		servesChatText,
		servesAudioTranscription,
		isAudioDiffusion,
		isPureVideo,
		isPureDiffusion,
		isOmni,
		isEncode
	};
}

/** Deterministic JSON serialization sorting object keys recursively for dirty-check comparisons. */
export function stableJson(value: unknown): string {
	if (value === null || typeof value !== 'object') {
		return value === undefined ? 'null' : JSON.stringify(value);
	}
	if (Array.isArray(value)) return `[${value.map(stableJson).join(',')}]`;
	const rec = value as Record<string, unknown>;
	const keys = Object.keys(rec)
		.filter((k) => rec[k] !== undefined)
		.sort();
	return `{${keys.map((k) => `${JSON.stringify(k)}:${stableJson(rec[k])}`).join(',')}}`;
}

const CONTROL_CHAR_RE = /[\x00-\x1f\x7f]/;
const URI_SCHEME_RE = /^[A-Za-z][A-Za-z0-9+.-]*:\/\//;
const CORE_PATH_CHARS_RE = /^[A-Za-z0-9._/@-]+$/;
const HF_SEGMENT_RE = /^[A-Za-z0-9_][A-Za-z0-9._-]*$/;
const HF_REVISION_RE = /^[A-Za-z0-9._/-]+$/;
const NODE_PREFIX_RE = /^[A-Za-z0-9._-]+$/;

/**
 * Validate a cluster-local or `<node>:/abs/path` FLARE core path matching Uplink's
 * `validate_contained_core_ref` lexical rules. Rejects URI schemes (`file:///...`, `https://...`),
 * relative paths (`./foo`, `../foo`), traversal (`..`), whitespace, and control characters.
 */
export function isClusterCorePath(raw: string): boolean {
	if (CONTROL_CHAR_RE.test(raw)) return false;
	const trimmed = raw.trim();
	if (
		!trimmed ||
		trimmed.length > 256 ||
		trimmed.includes('..') ||
		trimmed.includes('\\') ||
		/\s/.test(trimmed) ||
		URI_SCHEME_RE.test(trimmed)
	) {
		return false;
	}
	if (trimmed.startsWith('/')) {
		return !trimmed.startsWith('//') && CORE_PATH_CHARS_RE.test(trimmed);
	}
	const colonIdx = trimmed.indexOf(':');
	if (colonIdx <= 0) return false;
	const node = trimmed.slice(0, colonIdx);
	const path = trimmed.slice(colonIdx + 1);
	if (node.startsWith('-') || node === '.' || !NODE_PREFIX_RE.test(node)) {
		return false;
	}
	return path.startsWith('/') && !path.startsWith('//') && CORE_PATH_CHARS_RE.test(path);
}

/**
 * Validate a Hugging Face core repository reference (`owner/name[@revision]`) matching Uplink's
 * `validate_contained_core_ref`, `is_valid_hf_repo`, and `is_valid_revision` rules.
 */
export function isValidHfCoreRef(raw: string): boolean {
	if (CONTROL_CHAR_RE.test(raw)) return false;
	const trimmed = raw.trim();
	if (
		!trimmed ||
		trimmed.length > 256 ||
		trimmed.startsWith('-') ||
		trimmed.startsWith('/') ||
		trimmed.includes('..') ||
		trimmed.includes('\\') ||
		/\s/.test(trimmed) ||
		!CORE_PATH_CHARS_RE.test(trimmed)
	) {
		return false;
	}
	const atIdx = trimmed.indexOf('@');
	if (atIdx >= 0 && trimmed.indexOf('@', atIdx + 1) >= 0) return false;
	const repo = atIdx >= 0 ? trimmed.slice(0, atIdx) : trimmed;
	const rev = atIdx >= 0 ? trimmed.slice(atIdx + 1) : null;

	const slashIdx = repo.indexOf('/');
	if (slashIdx <= 0 || repo.indexOf('/', slashIdx + 1) >= 0) return false;
	const owner = repo.slice(0, slashIdx);
	const name = repo.slice(slashIdx + 1);
	if (!HF_SEGMENT_RE.test(owner) || !HF_SEGMENT_RE.test(name)) return false;

	if (rev !== null) {
		if (
			rev.length === 0 ||
			rev.length > 128 ||
			rev.startsWith('-') ||
			rev.startsWith('/') ||
			rev.endsWith('/') ||
			rev.includes('//') ||
			rev.includes('..') ||
			!HF_REVISION_RE.test(rev)
		) {
			return false;
		}
	}
	return true;
}
