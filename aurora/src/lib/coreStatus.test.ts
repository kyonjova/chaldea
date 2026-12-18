import assert from 'node:assert/strict';
import test from 'node:test';
import { coreCardTone, coreLocalStatusLabel, corePrimaryAction } from './coreStatus.ts';

test('coreCardTone highlights downloaded cores green and available updates amber', () => {
	assert.equal(
		coreCardTone({
			local_status: 'up_to_date',
			local_status_verified: true,
			matches_cluster: false
		}),
		'ok'
	);
	assert.equal(
		coreCardTone({
			local_status: 'update_available',
			local_status_verified: true,
			matches_cluster: true
		}),
		'amber'
	);
	// Non-downloaded cards keep the cluster-match cue.
	assert.equal(
		coreCardTone({
			local_status: 'not_downloaded',
			local_status_verified: false,
			matches_cluster: true
		}),
		'ok'
	);
	assert.equal(
		coreCardTone({
			local_status: 'not_downloaded',
			local_status_verified: false,
			matches_cluster: false
		}),
		'default'
	);
	assert.equal(
		coreCardTone({
			local_status: 'present_unverified',
			local_status_verified: false,
			matches_cluster: false
		}),
		'default'
	);
});

test('corePrimaryAction replaces the redundant Download CTA for local copies', () => {
	assert.equal(
		corePrimaryAction({ local_status: 'up_to_date', local_status_verified: true }),
		'none'
	);
	assert.equal(
		corePrimaryAction({ local_status: 'up_to_date', local_status_verified: false }),
		'redownload'
	);
	assert.equal(
		corePrimaryAction({ local_status: 'update_available', local_status_verified: true }),
		'update'
	);
	assert.equal(
		corePrimaryAction({ local_status: 'not_downloaded', local_status_verified: false }),
		'download'
	);
	assert.equal(
		corePrimaryAction({ local_status: 'present_unverified', local_status_verified: false }),
		'download'
	);
});

test('coreLocalStatusLabel renders readable status text', () => {
	assert.equal(coreLocalStatusLabel('up_to_date'), 'up to date');
	assert.equal(coreLocalStatusLabel('update_available'), 'update available');
	assert.equal(coreLocalStatusLabel('present_unverified'), 'present (unverified)');
	assert.equal(coreLocalStatusLabel('not_downloaded'), 'not downloaded');
	assert.equal(coreLocalStatusLabel('some_other_status'), 'some other status');
});
