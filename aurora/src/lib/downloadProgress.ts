import type { DownloadJob } from '$lib/types';

export interface DownloadProgress {
	percent: number | null;
	filesDone: number | null;
	filesTotal: number | null;
	bytesDone: number | null;
	bytesTotal: number | null;
	rateBps: number | null;
	filesPerSec: number | null;
	etaSeconds: number | null;
}

const EMPTY_PROGRESS: DownloadProgress = {
	percent: null,
	filesDone: null,
	filesTotal: null,
	bytesDone: null,
	bytesTotal: null,
	rateBps: null,
	filesPerSec: null,
	etaSeconds: null
};

const UNIT_MULT: Record<string, number> = {
	'': 1,
	b: 1,
	k: 1024,
	kb: 1024,
	kib: 1024,
	m: 1024 ** 2,
	mb: 1024 ** 2,
	mib: 1024 ** 2,
	g: 1024 ** 3,
	gb: 1024 ** 3,
	gib: 1024 ** 3,
	t: 1024 ** 4,
	tb: 1024 ** 4,
	tib: 1024 ** 4
};

function unitMultiplier(unit: string): number | null {
	const key = unit.toLowerCase();
	return UNIT_MULT[key] ?? null;
}

function parseTimeToSeconds(raw: string): number | null {
	const m = /^(\d+):(\d{2})(?::(\d{2}))?$/.exec(raw.trim());
	if (!m) return null;
	if (m[3] !== undefined) {
		return Number(m[1]) * 3600 + Number(m[2]) * 60 + Number(m[3]);
	}
	return Number(m[1]) * 60 + Number(m[2]);
}

function parseRate(raw: string): number | null {
	const m = /([\d.]+)\s*([KMGT]?i?B)\/s/i.exec(raw);
	if (!m) return null;
	const bps = parseNumberWithUnit(m[1], m[2]);
	return bps !== null && bps > 0 ? bps : null;
}

/** Parse tqdm item rates such as `1.66it/s` or `1.50s/it` into positive items per second. */
function parseItemRate(raw: string): number | null {
	const it = /([\d.]+)\s*it\/s/i.exec(raw);
	if (it) {
		const value = Number(it[1]);
		return Number.isFinite(value) && value > 0 ? value : null;
	}
	const sec = /([\d.]+)\s*s\/it/i.exec(raw);
	if (sec) {
		const value = Number(sec[1]);
		return Number.isFinite(value) && value > 0 ? 1 / value : null;
	}
	return null;
}

interface BracketInfo {
	etaSeconds: number | null;
	rateBps: number | null;
	filesPerSec: number | null;
}

/** Extract `[elapsed<remaining, rate]` metadata from a tqdm bracket. */
function parseBracket(bracket: string): BracketInfo {
	const eta = /<([\d:]+)/.exec(bracket)?.[1];
	return {
		etaSeconds: eta ? parseTimeToSeconds(eta) : null,
		rateBps: parseRate(bracket),
		filesPerSec: parseItemRate(bracket)
	};
}

interface ParsedBar {
	kind: 'files' | 'bar';
	percent: number;
	filesDone: number | null;
	filesTotal: number | null;
	bytesDone: number | null;
	bytesTotal: number | null;
	bracket: BracketInfo;
}

function parseBarLine(line: string): ParsedBar | null {
	const filesMatch =
		/Fetching\s+\d+\s+files?:\s*(\d+)%\|[^|\n]*\|\s*(\d+)\/(\d+)\s*\[([^\]]*)\]/.exec(
			line
		);
	if (filesMatch) {
		return {
			kind: 'files',
			percent: clampPercent(Number(filesMatch[1])),
			filesDone: Number(filesMatch[2]),
			filesTotal: Number(filesMatch[3]),
			bytesDone: null,
			bytesTotal: null,
			bracket: parseBracket(filesMatch[4])
		};
	}
	const barMatch = /(\d+)%\|[^|\n]*\|\s*([^\[\n]+?)\s*\[([^\]]*)\]/.exec(line);
	if (!barMatch) return null;
	const params = barMatch[2].trim();
	const slash = params.split('/');
	if (slash.length !== 2) return null;
	const left = /^([\d.]+)\s*([KMGT]?i?B|[KMGT])?$/.exec(slash[0].trim());
	const right = /^([\d.]+)\s*([KMGT]?i?B|[KMGT])$/.exec(slash[1].trim());
	if (!left || !right) return null;
	const bytesDone = parseNumberWithUnit(left[1], left[2] ?? '');
	const bytesTotal = parseNumberWithUnit(right[1], right[2]);
	return {
		kind: 'bar',
		percent: clampPercent(Number(barMatch[1])),
		filesDone: null,
		filesTotal: null,
		bytesDone,
		bytesTotal,
		bracket: parseBracket(barMatch[3])
	};
}

/**
 * Parse progress from tqdm / `hf` / `flare` log lines.
 *
 * When an overall `Fetching N files:` bar is present in the tail, percent, file counts, and
 * rate/ETA come exclusively from it; per-file worker bars are ignored so parallel downloads
 * cannot make the job percentage or throughput jump between files. File-count bars report
 * `filesPerSec` (`it/s` or `s/it`) because `hf download` hides byte bars when stderr is piped.
 * When no overall bar is present (for example a single-file `flare download`), the newest byte
 * bar is treated as the job bar and reports byte throughput in `rateBps`. If the 400-line tail
 * evicted the overall bar, the parser falls back to the newest byte bar. `rsync --info=progress2`
 * relocate output has no `%|bar|` segment and yields no progress here.
 */
export function parseDownloadProgress(log: string[] | undefined): DownloadProgress {
	if (!log || log.length === 0) return EMPTY_PROGRESS;
	let overall: ParsedBar | null = null;
	let dataBar: ParsedBar | null = null;
	for (let i = log.length - 1; i >= 0; i--) {
		const line = log[i];
		if (!line) continue;
		const parsed = parseBarLine(line);
		if (!parsed) continue;
		if (parsed.kind === 'files') {
			overall = parsed;
			break;
		}
		if (!dataBar) dataBar = parsed;
	}
	const chosen = overall ?? dataBar;
	if (!chosen) return EMPTY_PROGRESS;
	const useOverall = chosen.kind === 'files';
	const total = useOverall ? chosen.filesTotal : chosen.bytesTotal;
	if (total !== null && total <= 0) return EMPTY_PROGRESS;
	return {
		percent: chosen.percent,
		filesDone: useOverall ? chosen.filesDone : null,
		filesTotal: useOverall ? chosen.filesTotal : null,
		bytesDone: useOverall ? null : chosen.bytesDone,
		bytesTotal: useOverall ? null : chosen.bytesTotal,
		rateBps: chosen.bracket.rateBps,
		filesPerSec: chosen.bracket.filesPerSec,
		etaSeconds: chosen.bracket.etaSeconds
	};
}

function parseNumberWithUnit(num: string, unit: string): number | null {
	const value = Number(num);
	const mult = unitMultiplier(unit);
	if (!Number.isFinite(value) || value < 0 || mult === null) return null;
	return value * mult;
}

function clampPercent(n: number): number {
	return Number.isFinite(n) ? Math.max(0, Math.min(100, n)) : 0;
}

export function fmtEta(seconds?: number | null): string | null {
	if (seconds == null || !Number.isFinite(seconds) || seconds < 0) return null;
	const secs = Math.round(seconds);
	if (secs < 60) return `${secs}s`;
	const mins = Math.floor(secs / 60);
	if (mins < 60) return `${mins}m ${secs % 60}s`;
	return `${Math.floor(mins / 60)}h ${mins % 60}m`;
}

/** Whether a job card should be visible: while running, or for 5 minutes after completion. */
export function isDownloadCardVisible(
	job: DownloadJob | null,
	nowMs: number,
	dismissedId: number | null,
	finishedAtLocalMs: number | null = null
): boolean {
	if (!job) return false;
	if (job.state === 'running') return true;
	if (dismissedId === job.id) return false;
	const finishedAt = finishedAtLocalMs ?? job.finished_at;
	if (!finishedAt) return true;
	const elapsed = nowMs - finishedAt;
	return elapsed < 5 * 60 * 1000;
}

/** Completed progress for display: `succeeded` shows 100%, others show no progress bar. */
export function displayProgress(job: DownloadJob, parsed: DownloadProgress): DownloadProgress {
	if (job.state === 'running') return parsed;
	if (job.state === 'succeeded') {
		return {
			percent: 100,
			filesDone: parsed.filesDone,
			filesTotal: parsed.filesTotal,
			bytesDone: null,
			bytesTotal: null,
			rateBps: null,
			filesPerSec: null,
			etaSeconds: null
		};
	}
	return { ...EMPTY_PROGRESS };
}

/**
 * Merge a REST `/api/downloads` snapshot into the SSE-owned current job without letting a stale
 * `running` snapshot overwrite a terminal state for the same job id.
 */
export function mergeDownloadSnapshot(
	current: DownloadJob | null,
	incoming: DownloadJob | null
): DownloadJob | null {
	if (!incoming) {
		// Missing snapshot never cancels a job we still believe is running; SSE delivers the end.
		return current && current.state === 'running' ? current : null;
	}
	if (!current || incoming.id > current.id) return incoming;
	if (incoming.id < current.id) return current;
	if (current.state !== 'running' && incoming.state === 'running') return current;
	if (incoming.state === 'running' && current.state === 'running') {
		return (incoming.log?.length ?? 0) >= (current.log?.length ?? 0) ? incoming : current;
	}
	return incoming;
}
