import type { Operation } from './types';

export interface OperationLogClear {
	id: number;
	seq: number;
}

/**
 * Return the operation log lines that remain visible after a clear. `log` is the server's
 * bounded (last 400) snapshot, while `log_seq` is the monotonic count of every line ever
 * appended. The cleared mark stores the sequence at clear time, so replayed snapshots and
 * repeated lines cannot resurrect cleared output.
 */
export function visibleOperationLog(
	operation: Pick<Operation, 'id' | 'log' | 'log_seq'> | null,
	cleared: OperationLogClear | null
): string[] {
	const log = operation?.log ?? [];
	if (!operation || !cleared || cleared.id !== operation.id) return [...log];
	const since = Math.max(0, operation.log_seq - cleared.seq);
	if (since <= 0) return [];
	return log.slice(Math.max(0, log.length - since));
}
