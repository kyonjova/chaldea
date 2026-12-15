import type { DownloadJob } from '$lib/types';

export interface DownloadProgress {
	percent: number | null;
	filesDone: number | null;
	filesTotal: number | null;
	bytesDone: number | null;
	bytesTotal: number | null;
	rateBps: number | null;
	rateText: string | null;
	etaSeconds: number | null;
}

const EMPTY_PROGRESS: DownloadProgress = {
	percent: null,
	filesDone: null,
	filesTotal: null,
	bytesDone: null,
	bytesTotal: null,
	rateBps: null,
	rateText: null,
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

function parseRate(raw: string): { bps: number; text: string } | null {
	const m = /([\d.]+)\s*([KMGT]?i?B)\/s/i.exec(raw);
	if (!m) return null;
	const bps = parseNumberWithUnit(m[1], m[2]);
	if (bps === null) return null;
	return { bps, text: `${m[1]} ${m[2]}/s` };
}

interface BracketInfo {
	etaSeconds: number | null;
	rateBps: number | null;
	rateText: string | null;
}

/** Extract `[elapsed<remaining, rate]` metadata from a tqdm bracket. */
function parseBracket(bracket: string): BracketInfo {
	const eta = /<([\d:]+)/.exec(bracket)?.[1];
	const rate = parseRate(bracket);
	return {
		etaSeconds: eta ? parseTimeToSeconds(eta) : null,
		rateBps: rate?.bps ?? null,
		rateText: rate?.text ?? null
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
		/Fetching\s+\d+\s+files?:\s*(\d+)%\|[^|\n]*\|\s*(\d+)\/(\d+)\s*\[([^\]]*)\]/.exec(line);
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
	const pair = /^([\d.]+)\s*([KMGT]?i?B|[KMGT])?\s*\/\s*([\d.]+)\s*([KMGT]?i?B|[KMGT])$/i.exec(
		params
	);
	const unit = (g: string | undefined) => (g ?? '').replace(/i/i, '');
	const isFileBar = pair !== null && !pair[2] && !pair[4];
	const bytesDone = pair && !isFileBar ? parseNumberWithUnit(pair[1], unit(pair[2])) : null;
	const bytesTotal = pair && !isFileBar ? parseNumberWithUnit(pair[3], unit(pair[4])) : null;
	return {
		kind: isFileBar ? 'files' : 'bar',
		percent: clampPercent(Number(barMatch[1])),
		filesDone: isFileBar && pair ? Number(pair[1]) : null,
		filesTotal: isFileBar && pair ? Number(pair[3]) : null,
		bytesDone,
		bytesTotal,
		bracket: parseBracket(barMatch[3])
	};
}

/**
 * Parse progress from tqdm / `hf` / `flare` log lines.
 *
 * Percent and file counts come only from the overall `Fetching N files:` bar (never from a
 * single-file `n/total` bar, which would make the job percentage jump between parallel workers).
 * Rate/ETA come from the newest bar; byte progress prefers the newest per-file byte bar, then
 * falls back to the overall bar when it carries byte sizes.
 */
export function parseDownloadProgress(log: string[] | undefined): DownloadProgress {
	if (!log || log.length === 0) return EMPTY_PROGRESS;
	let overall: ParsedBar | null = null;
	let dataBar: ParsedBar | null = null;
	let newestBar: ParsedBar | null = null;
	let newestBracket: BracketInfo | null = null;
	for (let i = log.length - 1; i >= 0; i--) {
		const line = log[i];
		if (!line) continue;
		const parsed = parseBarLine(line);
		if (!parsed) continue;
		if (!newestBracket) newestBracket = parsed.bracket;
		if (!newestBar) newestBar = parsed;
		if (!overall && parsed.kind === 'files' && parsed.filesTotal !== null) {
			overall = parsed;
		}
		if (!dataBar && parsed.bytesTotal !== null) {
			dataBar = parsed;
		}
	}
	const chosen = overall ?? dataBar ?? newestBar;
	if (!chosen) return EMPTY_PROGRESS;
	const out: DownloadProgress = {
		percent: chosen.percent,
		filesDone: overall?.filesDone ?? null,
		filesTotal: overall?.filesTotal ?? null,
		bytesDone: dataBar?.bytesDone ?? null,
		bytesTotal: dataBar?.bytesTotal ?? null,
		rateBps: newestBracket?.rateBps ?? null,
		rateText: newestBracket?.rateText ?? null,
		etaSeconds: newestBracket?.etaSeconds ?? null
	};
	if (
		out.percent === null &&
		out.bytesDone !== null &&
		out.bytesTotal !== null &&
		out.bytesTotal > 0
	) {
		out.percent = Math.min(100, Math.round((out.bytesDone / out.bytesTotal) * 100));
	}
	return out;
}

function parseNumberWithUnit(num: string, unit: string): number | null {
	const value = Number(num);
	const mult = unitMultiplier(unit);
	if (!Number.isFinite(value) || value <= 0 || mult === null) return null;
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
		return { ...parsed, percent: 100, rateBps: null, rateText: null, etaSeconds: null };
	}
	return { ...EMPTY_PROGRESS };
}
