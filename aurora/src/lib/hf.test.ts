import assert from 'node:assert/strict';
import test from 'node:test';
import { hfRepoUrl } from './hf.ts';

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
