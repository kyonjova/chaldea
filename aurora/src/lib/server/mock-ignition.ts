import type { IgnitionJob, IgnitionNodeCandidate } from '$lib/types';
import { GIB, NODE_NAMES, type MockGroupDef } from './mock-fixtures.ts';

export function buildMockIgnitionNodes(params: {
	activeJobs: Iterable<IgnitionJob>;
	runningGroups: string[];
	customGroups: MockGroupDef[];
}): IgnitionNodeCandidate[] {
	const { activeJobs, runningGroups, customGroups } = params;
	const activeMap = new Map<string, number>();
	for (const j of activeJobs) {
		if (j.state !== 'running') continue;
		for (const n of j.nodes?.length ? j.nodes : [j.node]) {
			activeMap.set(n, j.id);
		}
	}
	let picked = false;
	return NODE_NAMES.map((name, idx) => {
		const busyGroups = runningGroups.filter((g) => {
			const def = customGroups.find((d) => d.name === g);
			return !def || def.nodes.includes(name);
		});
		const activeJobId = activeMap.get(name) ?? null;
		const ignitionBusy = activeJobId != null;
		const idle = busyGroups.length === 0 && !ignitionBusy;
		const recommended = idle && !picked;
		if (recommended) picked = true;
		return {
			name,
			is_controller: idx === 0,
			reachable: true,
			idle,
			ignition_busy: ignitionBusy,
			active_job_id: activeJobId,
			busy_groups: busyGroups,
			mem_total_bytes: Math.round(128 * GIB),
			mem_free_bytes: Math.round((idle ? 120 : 28) * GIB),
			disk_free_bytes: Math.round(1800 * GIB),
			recommended
		};
	});
}

export function buildMockIgnitionPlacements(nodes: IgnitionNodeCandidate[]) {
	const idleSet = new Set(nodes.filter((n) => n.idle).map((n) => n.name));
	const out: Array<{
		tp_size: number;
		nodes: string[];
		roce_flag: string | null;
		transport_label: string;
	}> = [];
	for (const n of NODE_NAMES) {
		if (idleSet.has(n)) {
			out.push({ tp_size: 1, nodes: [n], roce_flag: null, transport_label: 'Single Spark' });
		}
	}
	const nLen = NODE_NAMES.length;
	for (let tp = 2; tp <= idleSet.size; tp++) {
		const seen = new Set<string>();
		for (let start = 0; start < nLen; start++) {
			const slice: string[] = [];
			for (let k = 0; k < tp; k++) slice.push(NODE_NAMES[(start + k) % nLen]);
			if (!slice.every((n) => idleSet.has(n))) continue;
			const key = tp === nLen ? [...slice].sort().join(',') : slice.join(',');
			if (seen.has(key)) continue;
			seen.add(key);
			const roce_flag = tp === nLen ? '--roce-ring' : tp >= 3 ? '--roce-chain' : null;
			const transport_label =
				roce_flag === '--roce-ring'
					? 'RoCE ring (--roce-ring)'
					: roce_flag === '--roce-chain'
						? 'RoCE chain (--roce-chain)'
						: 'Direct CX-7';
			out.push({ tp_size: tp, nodes: slice, roce_flag, transport_label });
		}
	}
	return out;
}
