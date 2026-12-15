import assert from 'node:assert/strict';
import test from 'node:test';
import {
	displayProgress,
	fmtEta,
	isDownloadCardVisible,
	mergeDownloadSnapshot,
	parseDownloadProgress
} from './downloadProgress.ts';
import type { DownloadJob } from './types.ts';

test('parseDownloadProgress reads real hf file-count frames with it/s and s/it rates', () => {
	const log = [
		'Fetching 4 files:  25%|██▌       | 1/4 [00:00<00:01,  1.66it/s]',
		'Fetching 4 files:  50%|█████     | 2/4 [00:01<00:01,  1.66it/s]',
		'Fetching 4 files:  75%|███████▌  | 3/4 [00:02<00:00,  1.50it/s]'
	];
	const p = parseDownloadProgress(log);
	assert.equal(p.percent, 75);
	assert.equal(p.filesDone, 3);
	assert.equal(p.filesTotal, 4);
	assert.equal(p.filesPerSec, 1.5);
	assert.equal(p.rateBps, null, 'hf file-count bars carry no byte throughput');
	assert.equal(p.etaSeconds, 0);
	assert.equal(fmtEta(90), '1m 30s');
	const slow = parseDownloadProgress(['Fetching 2 files:  50%|█████     | 1/2 [00:05<00:05,  2.00s/it]']);
	assert.equal(slow.filesPerSec, 0.5);

	// Overall frames stay exclusive even when per-file bars appear after them.
	const mixed = [
		'Fetching 12 files:  50%|█████     | 6/12 [00:10<00:12,  1.50it/s]',
		'Downloading model-00002-of-00002.safetensors:  98%|██████████| 1.96G/2.00G [00:03<00:00, 61.0MB/s]',
		'Downloading model-00001-of-00002.safetensors:   3%|▎         | 60.0M/2.00G [00:00<00:30, 12.0MB/s]'
	];
	const m = parseDownloadProgress(mixed);
	assert.equal(m.percent, 50);
	assert.equal(m.filesPerSec, 1.5);
	assert.equal(m.rateBps, null);
	assert.equal(m.bytesDone, null);
});

test('parseDownloadProgress parses byte bars for flare including zero numerator frames', () => {
	const zero = parseDownloadProgress(['Downloading:   0%|          | 0.00/2.00G [00:00<?, ?B/s]']);
	assert.equal(zero.percent, 0);
	assert.equal(zero.bytesDone, 0);
	assert.equal(zero.bytesTotal, 2 * 1024 ** 3);
	assert.equal(zero.rateBps, null);

	const tqdm = parseDownloadProgress([
		'Downloading shard:  45%|████▌     | 2.21G/4.92G [00:10<01:20, 35.4MB/s]'
	]);
	assert.equal(tqdm.percent, 45);
	assert.equal(tqdm.bytesDone, 2.21 * 1024 ** 3);
	assert.equal(tqdm.bytesTotal, 4.92 * 1024 ** 3);
	assert.equal(tqdm.rateBps, 35.4 * 1024 ** 2);
	assert.equal(tqdm.etaSeconds, 80);

	const suffixed = parseDownloadProgress([
		'40%|████      | 400.00MiB/1.00GiB [00:20<00:30, 25.0MB/s]'
	]);
	assert.equal(suffixed.percent, 40);
	assert.equal(suffixed.bytesDone, 400 * 1024 ** 2);
	assert.equal(suffixed.bytesTotal, 1024 ** 3);
	assert.equal(suffixed.etaSeconds, 30);
});

test('parseDownloadProgress ignores lines without a real progress bar', () => {
	const log = [
		'warning: target filesystem is 91% full',
		'[hf] resolving org/model @ main'
	];
	const p = parseDownloadProgress(log);
	assert.equal(p.percent, null);
	assert.equal(p.rateBps, null);
	assert.equal(parseDownloadProgress([]).percent, null);
});

const baseJob: DownloadJob = {
	id: 7,
	state: 'running',
	mode: 'hf',
	target: 'models',
	repository: 'org/model',
	revision: 'main',
	dir_name: 'model',
	target_dir: '/mnt/models/model'
};

test('isDownloadCardVisible uses local finish time when controller clock differs and honors dismiss', () => {
	const now = 10_000_000;
	assert.equal(isDownloadCardVisible(baseJob, now, null), true);
	const done = { ...baseJob, state: 'succeeded', finished_at: now - 60_000 };
	assert.equal(isDownloadCardVisible(done, now, null), true);
	assert.equal(isDownloadCardVisible(done, now, 7), false);
	assert.equal(isDownloadCardVisible(done, now + 5 * 60_000, null), false);
	assert.equal(isDownloadCardVisible(done, now, null, now - 1000), true);
	assert.equal(isDownloadCardVisible(done, now, null, now - 6 * 60_000), false);
	assert.equal(isDownloadCardVisible(null, now, null), false);
});

test('mergeDownloadSnapshot never lets a stale running snapshot overwrite a terminal job', () => {
	const running = { ...baseJob, log: ['a', 'b'] };
	const succeeded = { ...baseJob, state: 'succeeded', finished_at: 500, log: ['a', 'b'] };
	assert.equal(mergeDownloadSnapshot(null, running), running);
	assert.equal(mergeDownloadSnapshot(running, succeeded), succeeded, 'terminal wins');
	assert.equal(mergeDownloadSnapshot(succeeded, running), succeeded, 'stale running ignored');
	assert.equal(mergeDownloadSnapshot(running, { ...running, log: ['a', 'b', 'c'] })?.log?.length, 3);
	assert.equal(mergeDownloadSnapshot(running, null), running, 'missing snapshot keeps running job');
	assert.equal(mergeDownloadSnapshot(succeeded, null), null);
	const newer = { ...baseJob, id: 8, state: 'running' };
	assert.equal(mergeDownloadSnapshot(succeeded, newer), newer);
	assert.equal(mergeDownloadSnapshot(newer, succeeded), newer, 'older id ignored');
});

test('displayProgress clears stale rate/ETA and renders failed/cancelled without progress', () => {
	const stale = {
		percent: 87,
		filesDone: 5,
		filesTotal: 12,
		bytesDone: null,
		bytesTotal: null,
		rateBps: 61 * 1024 ** 2,
		filesPerSec: 1.5,
		etaSeconds: 0
	};
	const ok = displayProgress({ ...baseJob, state: 'succeeded' }, stale);
	assert.equal(ok.percent, 100);
	assert.equal(ok.rateBps, null);
	assert.equal(ok.filesPerSec, null);
	assert.equal(ok.etaSeconds, null);
	for (const state of ['failed', 'cancelled']) {
		const failed = displayProgress({ ...baseJob, state }, stale);
		assert.equal(failed.percent, null);
		assert.equal(failed.rateBps, null);
	}
	const running = displayProgress(baseJob, stale);
	assert.equal(running.percent, 87);
});
