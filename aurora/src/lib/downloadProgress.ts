import type { DownloadJob } from '$lib/types';

export interface DownloadProgress {
	fraction: number | null;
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
	fraction: null,
	percent: null,
	filesDone: null,
	filesTotal: null,
	bytesDone: null,
	bytesTotal: null,
	rateBps: null,
	rateText: null,
	etaSeconds: null
};

function parseTimeToSeconds(raw: string): number | null {
	const m = /^(\d+):(\d{2})(?::(\d{2}))?$/.exec(raw.trim());
	if (!m) return null;
	if (m[3] !== undefined) {
		return Number(m[1]) * 3600 + Number(m[2]) * 60 + Number(m[3]);
	}
	return Number(m[1]) * 60 + Number(m[2]);
}

function parseRate(raw: string): { bps: number; text: string } | null {
	const m = /([\d.]+)\s*(B|KB|KiB|MB|MiB|GB|GiB|file|files)\/s/i.exec(raw);
	if (!m) return null;
	const value = Number(m[1]);
	if (!Number.isFinite(value) || value <= 0) return null;
	const unit = m[2].toLowerCase();
	const mult =
		unit === 'gb' || unit === 'gib'
			? 1024 ** 3
			: unit === 'mb' || unit === 'mib'
				? 1024 ** 2
				: unit === 'kb' || unit === 'kib'
					? 1024
					: 1;
	return { bps: value * mult, text: `${m[1]} ${m[2]}/s` };
}

function parseByteSize(raw: string): number | null {
	const m = /([\d.]+)\s*(B|KB|KiB|MB|MiB|GB|GiB)\b/i.exec(raw);
	if (!m) return null;
	const value = Number(m[1]);
	if (!Number.isFinite(value) || value <= 0) return null;
	const unit = m[2].toLowerCase();
	const mult =
		unit === 'gb' || unit === 'gib'
			? 1024 ** 3
			: unit === 'mb' || unit === 'mib'
				? 1024 ** 2
				: unit === 'kb' || unit === 'kib'
					? 1024
					: 1;
	return value * mult;
}

/**
 * Parse live progress out of tqdm / `hf` / `flare` streaming log lines. Scans from the newest
 * line backwards so the most recent progress bar wins.
 */
export function parseDownloadProgress(log: string[] | undefined): DownloadProgress {
	if (!log || log.length === 0) return EMPTY_PROGRESS;
	for (let i = log.length - 1; i >= 0; i--) {
		const line = log[i];
		if (!line) continue;
		const out: DownloadProgress = { ...EMPTY_PROGRESS };
		let matched = false;

		// Files progress: `Fetching 12 files: 50%|...| 6/12 [00:10<00:10, 1.2it/s]`
		const filesMatch = /(\d+)%[^|\n]*\|\s*(\d+)\/(\d+)\s*\[([^\]]*)\]/.exec(line);
		if (filesMatch) {
			matched = true;
			out.percent = Math.max(0, Math.min(100, Number(filesMatch[1])));
			out.filesDone = Number(filesMatch[2]);
			out.filesTotal = Number(filesMatch[3]);
			out.fraction = out.percent / 100;
			const bracket = filesMatch[4];
			const eta = /<([\d:]+)/.exec(bracket)?.[1];
			if (eta) out.etaSeconds = parseTimeToSeconds(eta);
			const rate = parseRate(bracket);
			if (rate) {
				out.rateBps = rate.bps;
				out.rateText = rate.text;
			}
		}

		// Byte progress: `45%|████| 123M/456M [00:10<01:20, 12.3MB/s]`
		const bytePercent = /(\d+)%[^|\n]*\|\s*([^|\n]+)\|/.exec(line);
		if (bytePercent) {
			matched = true;
			const pct = Math.max(0, Math.min(100, Number(bytePercent[1])));
			if (out.percent === null || pct > out.percent) {
				out.percent = pct;
				out.fraction = pct / 100;
			}
		}
		const bytePair = /([\d.]+\s*[KMGTP]?i?B)\s*\/\s*([\d.]+\s*[KMGTP]?i?B)/i.exec(line);
		if (bytePair) {
			matched = true;
			out.bytesDone = parseByteSize(bytePair[1]);
			out.bytesTotal = parseByteSize(bytePair[2]);
			if (
				out.bytesDone !== null &&
				out.bytesTotal !== null &&
				out.bytesTotal > 0 &&
				out.percent === null
			) {
				out.fraction = Math.max(0, Math.min(1, out.bytesDone / out.bytesTotal));
				out.percent = Math.round(out.fraction * 100);
			}
		}
		// `XXXX| 12/48 [00:10<00:20, 0.5s/it]` without explicit percent
		const bareCount = /\|\s*(\d+)\/(\d+)\s*\[([^\]]*)\]/.exec(line);
		if (bareCount && !filesMatch) {
			matched = true;
			const done = Number(bareCount[1]);
			const total = Number(bareCount[2]);
			out.filesDone = done;
			out.filesTotal = total;
			if (total > 0) {
				out.fraction = Math.max(0, Math.min(1, done / total));
				if (out.percent === null) out.percent = Math.round(out.fraction * 100);
			}
			const bracket = bareCount[3];
			const eta = /<([\d:]+)/.exec(bracket)?.[1];
			if (eta) out.etaSeconds = parseTimeToSeconds(eta);
			const rate = parseRate(bracket);
			if (rate) {
				out.rateBps = rate.bps;
				out.rateText = rate.text;
			}
		}

		// tqdm bracket speed/ETA on byte-progress bars (e.g. `[00:20<00:30, 25.0MB/s]`).
		if (out.etaSeconds === null || out.rateBps === null) {
			const bracketMatch = /\[([^\]]*)\]/.exec(line);
			if (bracketMatch) {
				const bracket = bracketMatch[1];
				if (out.etaSeconds === null) {
					const eta = /<([\d:]+)/.exec(bracket)?.[1];
					if (eta) out.etaSeconds = parseTimeToSeconds(eta);
				}
				if (out.rateBps === null) {
					const rate = parseRate(bracket);
					if (rate) {
						out.rateBps = rate.bps;
						out.rateText = rate.text;
					}
				}
			}
		}

		// Speed / ETA mentioned without a full bar (e.g. `dl 45.3 MB/s, ETA 00:12`).
		if (!matched) {
			const rate = parseRate(line);
			const etaMatch = /\bETA\s+(\d+:\d{2}(?::\d{2})?)/i.exec(line);
			const pctMatch = /\b(\d{1,3})%/.exec(line);
			const bytesMatch = /([\d.]+\s*[KMGTP]?i?B)\s+of\s+([\d.]+\s*[KMGTP]?i?B)/i.exec(line);
			if (rate || etaMatch || pctMatch || bytesMatch) {
				matched = true;
				if (rate) {
					out.rateBps = rate.bps;
					out.rateText = rate.text;
				}
				if (etaMatch) out.etaSeconds = parseTimeToSeconds(etaMatch[1]);
				if (pctMatch) {
					const pct = Math.max(0, Math.min(100, Number(pctMatch[1])));
					out.percent = pct;
					out.fraction = pct / 100;
				}
				if (bytesMatch) {
					out.bytesDone = parseByteSize(bytesMatch[1]);
					out.bytesTotal = parseByteSize(bytesMatch[2]);
					if (
						out.bytesDone !== null &&
						out.bytesTotal !== null &&
						out.bytesTotal > 0 &&
						out.percent === null
					) {
						out.fraction = Math.max(0, Math.min(1, out.bytesDone / out.bytesTotal));
						out.percent = Math.round(out.fraction * 100);
					}
				}
			}
		}

		if (matched) return out;
	}
	return EMPTY_PROGRESS;
}

export function fmtEta(seconds?: number | null): string | null {
	if (seconds == null || !Number.isFinite(seconds) || seconds < 0) return null;
	const secs = Math.round(seconds);
	if (secs < 60) return `${secs}s`;
	const mins = Math.floor(secs / 60);
	const rem = secs % 60;
	if (mins < 60) return `${mins}m ${rem}s`;
	const hrs = Math.floor(mins / 60);
	return `${hrs}h ${mins % 60}m`;
}

/** Whether a finished job should still be visible in the Active Download card (5-minute window). */
export function isDownloadCardVisible(
	job: DownloadJob | null,
	now: number,
	dismissedId: number | null
): boolean {
	if (!job) return false;
	if (job.state === 'running') return true;
	if (dismissedId === job.id) return false;
	if (!job.finished_at) return true;
	return now - job.finished_at < 5 * 60 * 1000;
}
