import assert from 'node:assert/strict';
import test from 'node:test';
import { fmtEta, isDownloadCardVisible, parseDownloadProgress } from './downloadProgress.ts';
import { hfRepoUrl } from './hf.ts';
import type { DownloadJob } from './types.ts';

test('parseDownloadProgress extracts tqdm file count, percent, rate, and ETA', () => {
	const log = [
		'[hf] resolving org/model @ main',
		'Fetching 12 files:  50%|█████     | 6/12 [00:10<00:12, 1.50MiB/s]',
	];
	const p = parseDownloadProgress(log);
	assert.equal(p.percent, 50);
	assert.equal(p.fraction, 0.5);
	assert.equal(p.filesDone, 6);
	assert.equal(p.filesTotal, 12);
	assert.equal(p.rateBps, 1.5 * 1024 ** 2);
	assert.equal(p.rateText, '1.50 MiB/s');
	assert.equal(p.etaSeconds, 12);
	assert.equal(fmtEta(p.etaSeconds), '12s');
	assert.equal(fmtEta(90), '1m 30s');
});

test('parseDownloadProgress handles byte progress and plain speed/ETA lines', () => {
	const byteLine = ['40%|████      | 400MB/1.00GB [00:20<00:30, 25.0MB/s]'];
	const p = parseDownloadProgress(byteLine);
	assert.equal(p.percent, 40);
	assert.equal(p.rateBps, 25 * 1024 ** 2);
	assert.equal(p.etaSeconds, 30);

	const plain = parseDownloadProgress(['downloading 512 MiB of 1.0 GiB at 12.5 MB/s, ETA 00:40']);
	assert.equal(plain.percent, 50);
	assert.equal(plain.rateBps, 12.5 * 1024 ** 2);
	assert.equal(plain.etaSeconds, 40);
	assert.equal(parseDownloadProgress([]).percent, null);
	assert.equal(parseDownloadProgress(['no progress here']).fraction, null);
});

test('isDownloadCardVisible respects running state, 5-minute auto-hide window, and manual dismiss', () => {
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
	assert.equal(isDownloadCardVisible(done, now + 3 * 60_000, null), true);
	assert.equal(isDownloadCardVisible(done, now + 5 * 60_000, null), false);
	assert.equal(isDownloadCardVisible(null, now, null), false);
});

test('hfRepoUrl validates owner/name repository links and rejects unsafe values', () => {
	assert.equal(
		hfRepoUrl('local-inference-lab/DeepSeek-V4.1-Flash-1017-FLARE'),
		'https://huggingface.co/local-inference-lab/DeepSeek-V4.1-Flash-1017-FLARE'
	);
	for (const bad of [
		null,
		'',
		'no-slash',
		'a/b/c',
		'-owner/repo',
		'../evil/repo',
		'owner/bad name',
		'owner/..',
		'https://evil.example/x'
	]) {
		assert.equal(hfRepoUrl(bad), null, `expected ${String(bad)} to be rejected`);
	}
});
