import assert from 'node:assert/strict';
import test from 'node:test';
import { coreCardTone, coreLocalStatusLabel, corePrimaryAction } from './coreStatus.ts';

test('coreCardTone highlights downloaded cores green and available updates amber', () => {
	assert.equal(coreCardTone({ local_status: 'up_to_date', matches_cluster: false }), 'ok');
	assert.equal(coreCardTone({ local_status: 'update_available', matches_cluster: true }), 'amber');
	// Non-downloaded cards keep the cluster-match cue.
	assert.equal(coreCardTone({ local_status: 'not_downloaded', matches_cluster: true }), 'ok');
	assert.equal(coreCardTone({ local_status: 'not_downloaded', matches_cluster: false }), 'default');
	assert.equal(coreCardTone({ local_status: 'present_unverified', matches_cluster: false }), 'default');
});

test('corePrimaryAction replaces the redundant Download CTA for local copies', () => {
	assert.equal(corePrimaryAction({ local_status: 'up_to_date' }), 'none');
	assert.equal(corePrimaryAction({ local_status: 'update_available' }), 'update');
	assert.equal(corePrimaryAction({ local_status: 'not_downloaded' }), 'download');
	assert.equal(corePrimaryAction({ local_status: 'present_unverified' }), 'download');
});

test('coreLocalStatusLabel renders readable status text', () => {
	assert.equal(coreLocalStatusLabel('up_to_date'), 'up to date');
	assert.equal(coreLocalStatusLabel('update_available'), 'update available');
	assert.equal(coreLocalStatusLabel('present_unverified'), 'present (unverified)');
	assert.equal(coreLocalStatusLabel('not_downloaded'), 'not downloaded');
	assert.equal(coreLocalStatusLabel('some_other_status'), 'some other status');
});
