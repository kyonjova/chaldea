import assert from 'node:assert/strict';
import test from 'node:test';
import {
	displayProgress,
	fmtEta,
	isDownloadCardVisible,
	parseDownloadProgress
} from './downloadProgress.ts';
import type { DownloadJob } from './types.ts';

test('parseDownloadProgress uses only the overall Fetching bar when present', () => {
	const log = [
		'Fetching 12 files:  50%|█████     | 6/12 [00:10<00:12, 1.50MiB/s]',
		'Downloading model-00002-of-00002.safetensors:  98%|██████████| 1.96G/2.00G [00:03<00:00, 61.0MB/s]',
		'Downloading model-00001-of-00002.safetensors:   3%|▎         | 60.0M/2.00G [00:00<00:30, 12.0MB/s]'
	];
	const p = parseDownloadProgress(log);
	assert.equal(p.percent, 50);
	assert.equal(p.filesDone, 6);
	assert.equal(p.filesTotal, 12);
	assert.equal(p.bytesDone, null, 'per-file byte counts are not job totals');
	assert.equal(p.rateBps, 1.5 * 1024 ** 2);
	assert.equal(p.rateText, '1.50 MiB/s');
	assert.equal(fmtEta(p.etaSeconds), '12s');
	assert.equal(fmtEta(90), '1m 30s');
});

test('parseDownloadProgress parses tqdm byte bars without B suffix and standard suffixes', () => {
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

test('isDownloadCardVisible uses local finish time when controller clock differs and honors dismiss', () => {
	const base: DownloadJob = {
		id: 7,
		state: 'running',
		mode: 'hf',
		target: 'models',
		repository: 'org/model',
		revision: 'main',
		dir_name: 'model',
		target_dir: '/mnt/models/model'
	};
	const now = 10_000_000;
	assert.equal(isDownloadCardVisible(base, now, null), true);
	const done = { ...base, state: 'succeeded', finished_at: now - 60_000 };
	assert.equal(isDownloadCardVisible(done, now, null), true);
	assert.equal(isDownloadCardVisible(done, now, 7), false);
	assert.equal(isDownloadCardVisible(done, now + 5 * 60_000, null), false);
	// Local finish observation overrides a skewed controller timestamp.
	assert.equal(isDownloadCardVisible(done, now, null, now - 1000), true);
	assert.equal(isDownloadCardVisible(done, now, null, now - 6 * 60_000), false);
	assert.equal(isDownloadCardVisible(null, now, null), false);
});

test('displayProgress clears stale rate/ETA and renders failed/cancelled without progress', () => {
	const base: DownloadJob = {
		id: 9,
		state: 'succeeded',
		mode: 'hf',
		target: 'models',
		repository: 'org/model',
		revision: 'main',
		dir_name: 'model',
		target_dir: '/mnt/models/model'
	};
	const stale = {
		percent: 87,
		filesDone: 5,
		filesTotal: 12,
		bytesDone: null,
		bytesTotal: null,
		rateBps: 61 * 1024 ** 2,
		rateText: '61.0MB/s',
		etaSeconds: 0
	};
	const ok = displayProgress(base, stale);
	assert.equal(ok.percent, 100);
	assert.equal(ok.rateBps, null);
	assert.equal(ok.rateText, null);
	assert.equal(ok.etaSeconds, null);
	for (const state of ['failed', 'cancelled']) {
		const failed = displayProgress({ ...base, state }, stale);
		assert.equal(failed.percent, null);
		assert.equal(failed.rateBps, null);
	}
	const running = displayProgress({ ...base, state: 'running' }, stale);
	assert.equal(running.percent, 87);
});
