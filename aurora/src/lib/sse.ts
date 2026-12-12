/**
 * Shared SSE subscriber for per-node streaming job endpoints (`/api/maintenance/stream`,
 * `/api/flare-update/stream`), deduplicating state updates and bounded 1500-line node log reducers.
 */
export interface NodeLogJobShape<N extends { log: string[] }> {
	id: number;
	nodes: Record<string, N>;
}

export function subscribeNodeLogs<N extends { log: string[] }, J extends NodeLogJobShape<N>>(
	url: string,
	getJob: () => J | null,
	setJob: (next: J) => void,
	onState?: (job: J) => void
): EventSource {
	const src = new EventSource(url);
	src.addEventListener('state', (ev) => {
		try {
			const job = JSON.parse((ev as MessageEvent).data) as J;
			setJob(job);
			onState?.(job);
		} catch {
			// Ignore malformed keepalive / partial frames
		}
	});
	src.addEventListener('line', (ev) => {
		try {
			const payload = JSON.parse((ev as MessageEvent).data) as {
				job: number;
				node: string;
				line: string;
			};
			const cur = getJob();
			if (cur && cur.id === payload.job && cur.nodes[payload.node]) {
				const prev = cur.nodes[payload.node];
				setJob({
					...cur,
					nodes: {
						...cur.nodes,
						[payload.node]: { ...prev, log: [...prev.log.slice(-1500), payload.line] }
					}
				});
			}
		} catch {
			// Ignore malformed frames
		}
	});
	return src;
}
