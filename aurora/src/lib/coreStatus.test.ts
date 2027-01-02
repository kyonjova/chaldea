import assert from 'node:assert/strict';
import test from 'node:test';
import {
	canStageDirectly,
	coreCardTone,
	coreLocalStatusLabel,
	corePrimaryAction
} from './coreStatus.ts';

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

test('canStageDirectly enforces disk fit, publisher safety, revision, and TP node count', () => {
	assert.equal(
		canStageDirectly({
			fits_disk: true,
			publisher_warning: null,
			recommended_revision: 'main',
			suggested_tp: 2,
			suggested_nodes: ['spark-0', 'spark-1']
		}),
		true
	);
	assert.equal(
		canStageDirectly({
			fits_disk: true,
			publisher_warning: null,
			recommended_revision: 'gb10-tp1',
			suggested_tp: null,
			suggested_nodes: ['spark-0']
		}),
		true
	);

	// Rejects unknown/insufficient disk fit, publisher warnings, missing revision, or missing/undersized nodes.
	assert.equal(
		canStageDirectly({
			fits_disk: null,
			publisher_warning: null,
			recommended_revision: 'gb10-tp1',
			suggested_tp: 1,
			suggested_nodes: ['spark-0']
		}),
		false
	);
	assert.equal(
		canStageDirectly({
			fits_disk: undefined,
			publisher_warning: null,
			recommended_revision: 'gb10-tp1',
			suggested_tp: 1,
			suggested_nodes: ['spark-0']
		}),
		false
	);
	assert.equal(
		canStageDirectly({
			fits_disk: false,
			publisher_warning: null,
			recommended_revision: 'main',
			suggested_tp: 1,
			suggested_nodes: ['spark-0']
		}),
		false
	);
	assert.equal(
		canStageDirectly({
			fits_disk: true,
			publisher_warning: 'Unverified community publisher',
			recommended_revision: 'main',
			suggested_tp: 1,
			suggested_nodes: ['spark-0']
		}),
		false
	);
	assert.equal(
		canStageDirectly({
			fits_disk: true,
			publisher_warning: null,
			recommended_revision: null,
			suggested_tp: 1,
			suggested_nodes: ['spark-0']
		}),
		false
	);
	assert.equal(
		canStageDirectly({
			fits_disk: true,
			publisher_warning: null,
			recommended_revision: 'main',
			suggested_tp: 1,
			suggested_nodes: []
		}),
		false
	);
	assert.equal(
		canStageDirectly({
			fits_disk: true,
			publisher_warning: null,
			recommended_revision: 'main',
			suggested_tp: 4,
			suggested_nodes: ['spark-0', 'spark-1']
		}),
		false
	);
});
