import assert from 'node:assert/strict';
import test from 'node:test';
import {
	buildParityTargetIdentity,
	deriveParityIdentityFromSnapshot,
	didFlareJobTransition,
	diffParityTargetIdentity,
	effectiveSubsetNodes,
	isActiveFlareJob,
	isNodeSelected,
	pruneExcludedNodes,
	selectedNodes,
	shouldAcceptJobSnapshot,
	shouldAcceptSnapshotParity,
	toggleNodeSelection
} from './flareUpdateSelection.ts';
import type { FlareParityReport, FlareUpdateJob, FlareUpdateSettings } from './types.ts';

const CLUSTER = ['spark-0', 'spark-1', 'spark-2', 'spark-3'];

const BASE_SETTINGS: FlareUpdateSettings = {
	enabled: true,
	channel: 'source',
	target_version: null,
	core_dir: '~/hyperflare/repos/hyperflare-inference',
	core_repo_url: 'https://github.com/NVIDIA/hyperflare-inference.git',
	core_branch: 'main',
	build_selene: true,
	install_agent: true,
	update_recipes: true,
	recipes_nodes: 'all',
	recipes_dir: '~/hyperflare/repos/hyperflare-recipes',
	recipes_repo_url: 'https://github.com/local-inference-lab/hyperflare-recipes.git',
	recipes_branch: 'main',
	update_diffusion_recipes: false,
	diffusion_recipes_dir: '~/hyperflare/repos/hyperflare-diffusion-recipes',
	diffusion_recipes_repo_url:
		'https://github.com/local-inference-lab/hyperflare-diffusion-recipes.git',
	diffusion_recipes_branch: 'main',
	build_timeout_seconds: 1800
};

function makeJob(overrides: Partial<FlareUpdateJob> = {}): FlareUpdateJob {
	return {
		id: 5,
		state: 'building',
		requested_by: 'aurora',
		started_at: 10_000,
		finished_at: null,
		target: {
			channel: 'source',
			target_version: null,
			core_dir: BASE_SETTINGS.core_dir,
			core_repo_url: BASE_SETTINGS.core_repo_url,
			core_branch: BASE_SETTINGS.core_branch,
			build_selene: true,
			install_agent: true,
			update_recipes: true,
			recipes_nodes: 'all',
			recipes_dir: BASE_SETTINGS.recipes_dir,
			recipes_repo_url: BASE_SETTINGS.recipes_repo_url,
			recipes_branch: BASE_SETTINGS.recipes_branch,
			clean_dirty: false
		},
		agents_untouched: true,
		parity_ok: null,
		parity_mismatches: [],
		any_failed: false,
		error: null,
		order: CLUSTER,
		nodes: {},
		...overrides
	};
}

test('default empty excludedNodes selects all nodes and sends empty whole-cluster subset', () => {
	for (const node of CLUSTER) {
		assert.equal(isNodeSelected([], node), true);
	}
	assert.deepEqual(selectedNodes([], CLUSTER), CLUSTER);
	assert.deepEqual(effectiveSubsetNodes([], CLUSTER, false), []);
});

test('unchecking a single node excludes only that node and never inverts the selection', () => {
	const excluded = toggleNodeSelection([], CLUSTER, 'spark-2');
	assert.deepEqual(excluded, ['spark-2']);
	assert.equal(isNodeSelected(excluded, 'spark-0'), true);
	assert.equal(isNodeSelected(excluded, 'spark-1'), true);
	assert.equal(isNodeSelected(excluded, 'spark-2'), false);
	assert.equal(isNodeSelected(excluded, 'spark-3'), true);
	assert.deepEqual(effectiveSubsetNodes(excluded, CLUSTER, false), [
		'spark-0',
		'spark-1',
		'spark-3'
	]);
});

test('re-checking the excluded node restores whole-cluster empty subset', () => {
	const afterUncheck = toggleNodeSelection([], CLUSTER, 'spark-2');
	const afterRecheck = toggleNodeSelection(afterUncheck, CLUSTER, 'spark-2');
	assert.deepEqual(afterRecheck, []);
	assert.deepEqual(effectiveSubsetNodes(afterRecheck, CLUSTER, false), []);
});

test('cannot uncheck the final remaining selected node', () => {
	let excluded: string[] = [];
	excluded = toggleNodeSelection(excluded, CLUSTER, 'spark-0');
	excluded = toggleNodeSelection(excluded, CLUSTER, 'spark-1');
	excluded = toggleNodeSelection(excluded, CLUSTER, 'spark-2');
	assert.deepEqual(effectiveSubsetNodes(excluded, CLUSTER, false), ['spark-3']);

	// Attempting to uncheck spark-3 must keep spark-3 selected.
	const unchanged = toggleNodeSelection(excluded, CLUSTER, 'spark-3');
	assert.deepEqual(unchanged, excluded);
	assert.deepEqual(effectiveSubsetNodes(unchanged, CLUSTER, false), ['spark-3']);
});

test('stale node names removed from the cluster never widen a partial subset to all nodes', () => {
	const excluded = ['spark-2'];
	// Remove spark-3 (which was selected); spark-2 must remain excluded.
	const shrunk = ['spark-0', 'spark-1', 'spark-2'];
	assert.deepEqual(pruneExcludedNodes(excluded, shrunk), ['spark-2']);
	assert.deepEqual(effectiveSubsetNodes(excluded, shrunk, false), ['spark-0', 'spark-1']);

	// Remove spark-2 (which was excluded); remaining nodes are all selected.
	const withoutExcluded = ['spark-0', 'spark-1', 'spark-3'];
	assert.deepEqual(pruneExcludedNodes(excluded, withoutExcluded), []);
	assert.deepEqual(effectiveSubsetNodes(excluded, withoutExcluded, false), []);

	// If the sole selected node disappears, selection safely resets to all remaining nodes.
	const onlySpark3Selected = ['spark-0', 'spark-1', 'spark-2'];
	assert.deepEqual(pruneExcludedNodes(onlySpark3Selected, shrunk), []);
	assert.deepEqual(effectiveSubsetNodes(onlySpark3Selected, shrunk, false), []);
});

test('release channel always produces empty subset regardless of exclusions', () => {
	assert.deepEqual(effectiveSubsetNodes(['spark-2'], CLUSTER, true), []);
});

test('shouldAcceptJobSnapshot blocks GET from clobbering newer SSE job state', () => {
	const sseActive = makeJob({ id: 7, state: 'building' });
	const stalePreStart = makeJob({ id: 6, state: 'succeeded', finished_at: 9_000 });

	// SSE fired while GET was in flight -> reject snapshot even if incoming looks valid.
	assert.equal(
		shouldAcceptJobSnapshot(sseActive, null, {
			startSseEpoch: 0,
			currentSseEpoch: 1,
			lastSseJobId: 7
		}),
		false
	);

	// GET returned older job id than SSE -> reject.
	assert.equal(
		shouldAcceptJobSnapshot(sseActive, stalePreStart, {
			startSseEpoch: 1,
			currentSseEpoch: 1,
			lastSseJobId: 7
		}),
		false
	);

	// GET returned active stage for a job that SSE already marked finished -> reject.
	const sseFinished = makeJob({ id: 7, state: 'succeeded', finished_at: 20_000 });
	assert.equal(
		shouldAcceptJobSnapshot(sseFinished, sseActive, {
			startSseEpoch: 2,
			currentSseEpoch: 2,
			lastSseJobId: 7
		}),
		false
	);

	// GET returned same job id & stage while SSE tracks it -> preserve live SSE logs.
	assert.equal(
		shouldAcceptJobSnapshot(sseActive, makeJob({ id: 7, state: 'building' }), {
			startSseEpoch: 1,
			currentSseEpoch: 1,
			lastSseJobId: 7
		}),
		false
	);

	// Explicit backfill-only mode (after terminal SSE) never touches job state.
	assert.equal(
		shouldAcceptJobSnapshot(sseFinished, makeJob({ id: 8, state: 'resolving' }), {
			startSseEpoch: 2,
			currentSseEpoch: 2,
			lastSseJobId: 7,
			allowJobUpdate: false
		}),
		false
	);

	// Initial mount GET before any SSE event arrived hydrates cleanly.
	assert.equal(
		shouldAcceptJobSnapshot(null, sseActive, {
			startSseEpoch: 0,
			currentSseEpoch: 0,
			lastSseJobId: null
		}),
		true
	);

	// Reconnect GET with no intervening SSE event clears a server-cleared job.
	assert.equal(
		shouldAcceptJobSnapshot(sseFinished, null, {
			startSseEpoch: 2,
			currentSseEpoch: 2,
			lastSseJobId: 7
		}),
		true
	);
});

test('diffParityTargetIdentity flags channel, release target version, repo/branch, and node-subset changes', () => {
	const sourceVerified = buildParityTargetIdentity({
		channel: 'source',
		coreRepoUrl: BASE_SETTINGS.core_repo_url,
		coreBranch: 'main',
		recipesEnabled: true,
		recipesRepoUrl: BASE_SETTINGS.recipes_repo_url,
		recipesBranch: 'main',
		diffusionEnabled: false,
		nodes: [],
		allNodes: CLUSTER
	});

	// Exact match -> no stale reasons.
	assert.deepEqual(diffParityTargetIdentity(sourceVerified, sourceVerified, CLUSTER), []);

	// Switching channel marks parity stale.
	const releaseSelected = buildParityTargetIdentity({
		channel: 'release',
		targetVersion: 'v0.8.0'
	});
	const channelDiff = diffParityTargetIdentity(sourceVerified, releaseSelected, CLUSTER);
	assert.equal(channelDiff.length, 1);
	assert.match(channelDiff[0], /channel switched/i);

	// Release verify against latest is flagged stale when a one-run target_version override is entered,
	// and verifying that target_version clears the mismatch.
	const releaseVerifiedDefault = buildParityTargetIdentity({
		channel: 'release',
		targetVersion: ''
	});
	const versionDiff = diffParityTargetIdentity(releaseVerifiedDefault, releaseSelected, CLUSTER);
	assert.equal(versionDiff.length, 1);
	assert.match(versionDiff[0], /target version changed/i);
	assert.equal(versionDiff[0].includes('saved default'), false);

	// Normalized v-prefix matches (`v0.8.0` vs `0.8.0`).
	const releaseVerifiedPinned = buildParityTargetIdentity({
		channel: 'release',
		targetVersion: '0.8.0'
	});
	assert.deepEqual(diffParityTargetIdentity(releaseVerifiedPinned, releaseSelected, CLUSTER), []);

	// Source branch and node subset changes are both reported.
	const sourceModified = buildParityTargetIdentity({
		channel: 'source',
		coreRepoUrl: BASE_SETTINGS.core_repo_url,
		coreBranch: 'feat/test',
		recipesEnabled: true,
		recipesRepoUrl: BASE_SETTINGS.recipes_repo_url,
		recipesBranch: 'main',
		diffusionEnabled: false,
		nodes: ['spark-0', 'spark-1'],
		allNodes: CLUSTER
	});
	const sourceDiff = diffParityTargetIdentity(sourceVerified, sourceModified, CLUSTER);
	assert.equal(sourceDiff.length, 2);
	assert.match(sourceDiff[0], /core .*@feat\/test/);
	assert.match(sourceDiff[1], /nodes \(spark-0, spark-1\)/);
});

test('deriveParityIdentityFromSnapshot reconstructs verified source subset and release job version', () => {
	const sourceReport: FlareParityReport = {
		checked_at: 50_000,
		channel: 'source',
		parity_ok: true,
		mismatches: [],
		order: ['spark-0', 'spark-1'],
		nodes: {},
		remote: {
			core_repo_url: 'https://github.com/example/fork.git',
			core_branch: 'dev',
			upstream_core_url: BASE_SETTINGS.core_repo_url,
			upstream_core_branch: 'main',
			recipes_checked: true,
			recipes_repo_url: BASE_SETTINGS.recipes_repo_url,
			recipes_branch: 'main'
		}
	};
	const derivedSource = deriveParityIdentityFromSnapshot(
		sourceReport,
		BASE_SETTINGS,
		null,
		CLUSTER
	);
	assert.equal(derivedSource.channel, 'source');
	assert.equal(derivedSource.coreBranch, 'dev');
	assert.deepEqual(derivedSource.nodes, ['spark-0', 'spark-1']);

	const releaseReport: FlareParityReport = {
		checked_at: 60_000,
		channel: 'release',
		parity_ok: true,
		mismatches: [],
		order: CLUSTER,
		nodes: {},
		remote: null
	};
	const releaseJob = makeJob({
		started_at: 55_000,
		finished_at: 60_000,
		state: 'succeeded',
		target: {
			...makeJob().target,
			channel: 'release',
			target_version: 'v0.8.2'
		}
	});
	const derivedRelease = deriveParityIdentityFromSnapshot(
		releaseReport,
		BASE_SETTINGS,
		releaseJob,
		CLUSTER
	);
	assert.equal(derivedRelease.channel, 'release');
	assert.equal(derivedRelease.targetVersion, 'v0.8.2');
});

test('isActiveFlareJob and didFlareJobTransition detect running/terminal transitions without firing on log-only updates', () => {
	assert.equal(isActiveFlareJob(null), false);
	assert.equal(isActiveFlareJob(makeJob({ state: 'resolving' })), true);
	assert.equal(isActiveFlareJob(makeJob({ state: 'building' })), true);
	assert.equal(isActiveFlareJob(makeJob({ state: 'installing' })), true);
	assert.equal(isActiveFlareJob(makeJob({ state: 'verifying' })), true);
	assert.equal(isActiveFlareJob(makeJob({ state: 'succeeded', finished_at: 10 })), false);
	assert.equal(isActiveFlareJob(makeJob({ state: 'failed', finished_at: 10 })), false);
	assert.equal(isActiveFlareJob(makeJob({ state: 'cancelled', finished_at: 10 })), false);

	const building7 = makeJob({ id: 7, state: 'building' });
	const succeeded7 = makeJob({ id: 7, state: 'succeeded', finished_at: 10 });
	const failed7 = makeJob({ id: 7, state: 'failed', finished_at: 10 });
	const cancelled7 = makeJob({ id: 7, state: 'cancelled', finished_at: 10 });
	const resolving8 = makeJob({ id: 8, state: 'resolving' });

	assert.equal(didFlareJobTransition(null, null), false);
	assert.equal(didFlareJobTransition(building7, null), false);
	assert.equal(didFlareJobTransition(null, building7), true);
	// Hydrating a pre-existing historical terminal job on mount/reconnect is NOT an active transition.
	assert.equal(didFlareJobTransition(null, succeeded7), false);
	assert.equal(didFlareJobTransition(null, failed7), false);
	assert.equal(didFlareJobTransition(null, cancelled7), false);
	assert.equal(didFlareJobTransition(building7, { ...building7 }), false);
	assert.equal(didFlareJobTransition(building7, succeeded7), true);
	assert.equal(didFlareJobTransition(succeeded7, resolving8), true);
});

test('shouldAcceptSnapshotParity rejects pre-job, active-job, older, and touched parity while accepting valid post-update parity', () => {
	const makeParity = (checked_at: number, parity_ok = true): FlareParityReport => ({
		checked_at,
		channel: 'source',
		parity_ok,
		mismatches: [],
		order: CLUSTER,
		nodes: {},
		remote: null
	});

	const failedJob = makeJob({
		id: 9,
		state: 'failed',
		started_at: 20_000,
		finished_at: 25_000
	});
	const cancelledJob = makeJob({
		id: 10,
		state: 'cancelled',
		started_at: 20_000,
		finished_at: 22_000
	});
	const succeededJob = makeJob({
		id: 11,
		state: 'succeeded',
		started_at: 20_000,
		finished_at: 30_000
	});
	const activeJob = makeJob({
		id: 12,
		state: 'installing',
		started_at: 40_000,
		finished_at: null
	});

	const preJobParity = makeParity(15_000);
	const postJobParity = makeParity(30_000);
	const newerManualParity = makeParity(35_000);

	// Rejects missing incoming parity or active job.
	assert.equal(shouldAcceptSnapshotParity(null, null, succeededJob, true), false);
	assert.equal(shouldAcceptSnapshotParity(null, makeParity(45_000), activeJob, true), false);

	// Rejects pre-update parity next to failed/cancelled post-T1 job.
	assert.equal(shouldAcceptSnapshotParity(null, preJobParity, failedJob, true), false);
	assert.equal(shouldAcceptSnapshotParity(null, preJobParity, cancelledJob, true), false);

	// Rejects background snapshot when manual verify started/completed while GET was in flight.
	assert.equal(shouldAcceptSnapshotParity(null, postJobParity, succeededJob, false), false);
	assert.equal(shouldAcceptSnapshotParity(null, postJobParity, null, false), false);

	// Rejects incoming parity older than previously installed parity.
	assert.equal(
		shouldAcceptSnapshotParity(newerManualParity, postJobParity, succeededJob, true),
		false
	);

	// Accepts valid post-update parity (checked_at >= started_at and >= prevParity.checked_at).
	assert.equal(shouldAcceptSnapshotParity(null, postJobParity, succeededJob, true), true);
	assert.equal(shouldAcceptSnapshotParity(preJobParity, postJobParity, succeededJob, true), true);
	assert.equal(
		shouldAcceptSnapshotParity(postJobParity, makeParity(30_000), succeededJob, true),
		true
	);
	assert.equal(shouldAcceptSnapshotParity(null, preJobParity, null, true), true);
});
