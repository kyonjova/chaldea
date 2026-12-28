import type {
	FlareParityReport,
	FlareUpdateChannel,
	FlareUpdateJob,
	FlareUpdateSettings
} from './types.ts';

function uniqueOrdered(items: readonly string[]): string[] {
	const seen = new Set<string>();
	const out: string[] = [];
	for (const item of items) {
		if (!seen.has(item)) {
			seen.add(item);
			out.push(item);
		}
	}
	return out;
}

/**
 * Intersect an exclusion list against the live cluster node list.
 * Stale names from removed nodes are dropped, and if excluding them would leave
 * zero nodes selected, the exclusion list resets to `[]` (all remaining nodes).
 */
export function pruneExcludedNodes(
	excluded: readonly string[],
	allNodes: readonly string[]
): string[] {
	const liveNodes = uniqueOrdered(allNodes);
	if (liveNodes.length === 0 || excluded.length === 0) return [];
	const liveSet = new Set(liveNodes);
	const valid = uniqueOrdered(excluded.filter((n) => liveSet.has(n)));
	if (valid.length >= liveNodes.length) {
		return [];
	}
	return valid;
}

export function isNodeSelected(excluded: readonly string[], name: string): boolean {
	return !excluded.includes(name);
}

export function selectedNodes(excluded: readonly string[], allNodes: readonly string[]): string[] {
	const liveNodes = uniqueOrdered(allNodes);
	const pruned = pruneExcludedNodes(excluded, liveNodes);
	if (pruned.length === 0) return liveNodes;
	const excludedSet = new Set(pruned);
	return liveNodes.filter((n) => !excludedSet.has(n));
}

/**
 * Toggle a single node in the exclusion set while keeping at least one node
 * selected whenever `allNodes` is non-empty.
 */
export function toggleNodeSelection(
	excluded: readonly string[],
	allNodes: readonly string[],
	name: string
): string[] {
	const liveNodes = uniqueOrdered(allNodes);
	const pruned = pruneExcludedNodes(excluded, liveNodes);
	if (!liveNodes.includes(name)) return pruned;

	if (pruned.includes(name)) {
		return pruned.filter((n) => n !== name);
	}

	// Refuse to uncheck the final remaining node.
	if (pruned.length + 1 >= liveNodes.length) {
		return pruned;
	}
	return [...pruned, name];
}

/**
 * Compute the `nodes` subset sent to `/api/flare-update/{start,verify}`.
 * Returns `[]` (whole cluster) in release mode or when every live node is selected.
 */
export function effectiveSubsetNodes(
	excluded: readonly string[],
	allNodes: readonly string[],
	isRelease: boolean
): string[] {
	if (isRelease) return [];
	const liveNodes = uniqueOrdered(allNodes);
	if (liveNodes.length === 0) return [];
	const pruned = pruneExcludedNodes(excluded, liveNodes);
	if (pruned.length === 0) return [];
	return selectedNodes(pruned, liveNodes);
}

const JOB_STATE_RANK: Record<string, number> = {
	resolving: 1,
	building: 2,
	installing: 3,
	verifying: 4,
	succeeded: 5,
	failed: 5,
	cancelled: 5
};

export function flareJobStateRank(state: string): number {
	return JOB_STATE_RANK[state] ?? 0;
}

export function isTerminalFlareJob(job: FlareUpdateJob | null | undefined): boolean {
	if (!job) return false;
	return job.finished_at != null || flareJobStateRank(job.state) >= 5;
}

export function isActiveFlareJob(job: FlareUpdateJob | null | undefined): boolean {
	if (!job) return false;
	return ['resolving', 'building', 'installing', 'verifying'].includes(job.state);
}

/**
 * Return true when an update snapshot starts an active job or advances/changes an
 * existing job's ID or state, meaning any previously cached parity badge or in-flight
 * verify is stale. Hydrating a pre-existing terminal job from `prev == null` is not a
 * live transition.
 */
export function didFlareJobTransition(
	prev: FlareUpdateJob | null | undefined,
	next: FlareUpdateJob | null | undefined
): boolean {
	if (!next) return false;
	if (prev == null) return isActiveFlareJob(next);
	return next.id !== prev.id || next.state !== prev.state;
}

/**
 * Decide whether a `GET /api/flare-update` snapshot's parity report may be installed
 * without overwriting a newer/in-flight manual verify or resurrecting pre-update parity
 * next to a failed or cancelled job.
 */
export function shouldAcceptSnapshotParity(
	prevParity: FlareParityReport | null | undefined,
	incomingParity: FlareParityReport | null | undefined,
	currentJob: FlareUpdateJob | null | undefined,
	parityUntouched: boolean
): boolean {
	if (!incomingParity || isActiveFlareJob(currentJob)) {
		return false;
	}
	if (!parityUntouched) {
		return false;
	}
	if (
		currentJob &&
		typeof currentJob.started_at === 'number' &&
		incomingParity.checked_at < currentJob.started_at
	) {
		return false;
	}
	if (prevParity && incomingParity.checked_at < prevParity.checked_at) {
		return false;
	}
	return true;
}

export interface JobSnapshotDecisionContext {
	startSseEpoch: number;
	currentSseEpoch: number;
	lastSseJobId: number | null;
	allowJobUpdate?: boolean;
}

/**
 * Decide whether a `GET /api/flare-update` job payload may replace the currently
 * displayed job without reverting newer SSE state.
 */
export function shouldAcceptJobSnapshot(
	current: FlareUpdateJob | null,
	incoming: FlareUpdateJob | null,
	ctx: JobSnapshotDecisionContext
): boolean {
	if (ctx.allowJobUpdate === false) return false;
	if (ctx.startSseEpoch !== ctx.currentSseEpoch) return false;

	if (incoming === null) {
		return current !== null;
	}

	if (ctx.lastSseJobId !== null && incoming.id < ctx.lastSseJobId) {
		return false;
	}

	if (current === null) return true;
	if (incoming.id < current.id) return false;
	if (incoming.id > current.id) return true;

	// Same job ID: never revert terminal -> active, never move backward in stage,
	// and never overwrite an SSE-tracked job at the same stage (which may have fresher logs).
	if (isTerminalFlareJob(current) && !isTerminalFlareJob(incoming)) {
		return false;
	}
	const curRank = flareJobStateRank(current.state);
	const nextRank = flareJobStateRank(incoming.state);
	if (nextRank < curRank) return false;
	if (nextRank === curRank && ctx.lastSseJobId === current.id) {
		return false;
	}
	return true;
}

export interface FlareParityTargetIdentity {
	channel: FlareUpdateChannel;
	targetVersion: string;
	coreRepoUrl: string;
	coreBranch: string;
	recipesRepoUrl: string;
	recipesBranch: string;
	diffusionRepoUrl: string;
	diffusionBranch: string;
	nodes: string[];
}

function normalizeVersionForCompare(version: string): string {
	return version.trim().replace(/^v/i, '').toLowerCase();
}

function shortRepoLabel(url: string): string {
	return url.trim().replace(/^https:\/\/github\.com\//, '');
}

function canonicalNodeScope(nodes: readonly string[], allNodes: readonly string[]): string[] {
	const liveNodes = uniqueOrdered(allNodes);
	const clean = uniqueOrdered(nodes.map((n) => n.trim()).filter(Boolean)).sort();
	if (clean.length === 0) return [];
	if (liveNodes.length > 0 && liveNodes.every((n) => clean.includes(n))) {
		return [];
	}
	return clean;
}

export function buildParityTargetIdentity(input: {
	channel: FlareUpdateChannel;
	targetVersion?: string | null;
	coreRepoUrl?: string | null;
	coreBranch?: string | null;
	recipesEnabled?: boolean;
	recipesRepoUrl?: string | null;
	recipesBranch?: string | null;
	diffusionEnabled?: boolean;
	diffusionRepoUrl?: string | null;
	diffusionBranch?: string | null;
	nodes?: readonly string[];
	allNodes?: readonly string[];
}): FlareParityTargetIdentity {
	if (input.channel === 'release') {
		return {
			channel: 'release',
			targetVersion: (input.targetVersion ?? '').trim(),
			coreRepoUrl: '',
			coreBranch: '',
			recipesRepoUrl: '',
			recipesBranch: '',
			diffusionRepoUrl: '',
			diffusionBranch: '',
			nodes: []
		};
	}

	return {
		channel: 'source',
		targetVersion: '',
		coreRepoUrl: (input.coreRepoUrl ?? '').trim(),
		coreBranch: (input.coreBranch ?? '').trim(),
		recipesRepoUrl: input.recipesEnabled ? (input.recipesRepoUrl ?? '').trim() : '',
		recipesBranch: input.recipesEnabled ? (input.recipesBranch ?? '').trim() : '',
		diffusionRepoUrl: input.diffusionEnabled ? (input.diffusionRepoUrl ?? '').trim() : '',
		diffusionBranch: input.diffusionEnabled ? (input.diffusionBranch ?? '').trim() : '',
		nodes: canonicalNodeScope(input.nodes ?? [], input.allNodes ?? [])
	};
}

export function deriveParityIdentityFromSnapshot(
	parity: FlareParityReport,
	settings: FlareUpdateSettings,
	job: FlareUpdateJob | null,
	allNodes: readonly string[]
): FlareParityTargetIdentity {
	const channel: FlareUpdateChannel = parity.channel ?? 'source';
	if (channel === 'release') {
		const fromReleaseJob =
			job?.target.channel === 'release' &&
			job.finished_at != null &&
			parity.checked_at >= job.started_at;
		const targetVersion = fromReleaseJob
			? (job.target.target_version ?? settings.target_version ?? '')
			: (settings.target_version ?? '');
		return buildParityTargetIdentity({
			channel: 'release',
			targetVersion
		});
	}

	const rem = parity.remote;
	const recipesEnabled = rem ? Boolean(rem.recipes_checked) : settings.update_recipes;
	const diffusionEnabled = rem
		? Boolean(rem.diffusion_recipes_checked)
		: settings.update_diffusion_recipes;
	return buildParityTargetIdentity({
		channel: 'source',
		coreRepoUrl: rem?.core_repo_url ?? settings.core_repo_url,
		coreBranch: rem?.core_branch ?? settings.core_branch,
		recipesEnabled,
		recipesRepoUrl: rem?.recipes_repo_url ?? settings.recipes_repo_url,
		recipesBranch: rem?.recipes_branch ?? settings.recipes_branch,
		diffusionEnabled,
		diffusionRepoUrl: rem?.diffusion_recipes_repo_url ?? settings.diffusion_recipes_repo_url,
		diffusionBranch: rem?.diffusion_recipes_branch ?? settings.diffusion_recipes_branch,
		nodes: parity.order,
		allNodes
	});
}

/**
 * Compare a parity report's verified target identity against the current UI selection.
 * Returns human-readable mismatch reasons; an empty array means the report matches.
 */
export function diffParityTargetIdentity(
	verified: FlareParityTargetIdentity,
	current: FlareParityTargetIdentity,
	allNodes: readonly string[]
): string[] {
	if (verified.channel !== current.channel) {
		const verifiedLabel = verified.channel === 'release' ? 'Release Binary' : 'Source Build';
		const currentLabel = current.channel === 'release' ? 'Release Binary' : 'Source Build';
		return [`channel switched (${verifiedLabel} verified, ${currentLabel} selected)`];
	}

	if (verified.channel === 'release') {
		const vNorm = normalizeVersionForCompare(verified.targetVersion);
		const cNorm = normalizeVersionForCompare(current.targetVersion);
		if (vNorm !== cNorm) {
			const verifiedTarget = verified.targetVersion || 'saved default (latest)';
			const selectedTarget = current.targetVersion || 'latest';
			return [
				`target version changed (${verifiedTarget} verified, ${selectedTarget} selected — Check Parity verifies the saved default)`
			];
		}
		return [];
	}

	const reasons: string[] = [];
	if (verified.coreRepoUrl !== current.coreRepoUrl || verified.coreBranch !== current.coreBranch) {
		reasons.push(`core ${shortRepoLabel(current.coreRepoUrl)}@${current.coreBranch}`);
	}
	if (
		verified.recipesRepoUrl !== current.recipesRepoUrl ||
		verified.recipesBranch !== current.recipesBranch
	) {
		reasons.push(
			current.recipesRepoUrl
				? `recipes ${shortRepoLabel(current.recipesRepoUrl)}@${current.recipesBranch}`
				: 'recipes disabled'
		);
	}
	if (
		verified.diffusionRepoUrl !== current.diffusionRepoUrl ||
		verified.diffusionBranch !== current.diffusionBranch
	) {
		reasons.push(
			current.diffusionRepoUrl
				? `diffusion ${shortRepoLabel(current.diffusionRepoUrl)}@${current.diffusionBranch}`
				: 'diffusion disabled'
		);
	}

	const verifiedNodes = canonicalNodeScope(verified.nodes, allNodes);
	const currentNodes = canonicalNodeScope(current.nodes, allNodes);
	if (
		verifiedNodes.length !== currentNodes.length ||
		verifiedNodes.some((n, i) => n !== currentNodes[i])
	) {
		reasons.push(`nodes (${currentNodes.length === 0 ? 'all Sparks' : currentNodes.join(', ')})`);
	}
	return reasons;
}
