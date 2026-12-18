import assert from 'node:assert/strict';
import test from 'node:test';
import { toolRepoUrl } from './tools.ts';

test('toolRepoUrl links owner/name repositories and rejects unsupported values', () => {
	assert.equal(toolRepoUrl('NVIDIA/hyperflare-inference'), 'https://github.com/NVIDIA/hyperflare-inference');
	assert.equal(toolRepoUrl('huggingface/huggingface_hub'), 'https://github.com/huggingface/huggingface_hub');
	assert.equal(toolRepoUrl('https://example.com/tool'), 'https://example.com/tool');
	assert.equal(toolRepoUrl('  '), null);
	assert.equal(toolRepoUrl(null), null);
	assert.equal(toolRepoUrl('javascript:alert(1)'), null);
	assert.equal(toolRepoUrl('not a repo'), null);
});
