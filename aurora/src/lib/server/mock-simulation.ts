export async function sleepCancelable(ms: number, isCancelled: () => boolean): Promise<boolean> {
	const end = Date.now() + ms;
	while (Date.now() < end) {
		if (isCancelled()) return true;
		await new Promise((r) => setTimeout(r, 150));
	}
	return isCancelled();
}

export async function simulateMockJob<
	J extends {
		id: number;
		state: string;
		finished_at?: number | null;
		error?: string | null;
		log?: string[];
	}
>(opts: {
	job: J;
	lines: string[];
	delayMs: number;
	cancelError?: string;
	isCancelled: () => boolean;
	emit: (event: 'state' | 'line', data: unknown) => void;
	recordHistory: (job: J) => void;
	onSucceeded: () => void;
}) {
	const { job, lines, delayMs, cancelError, isCancelled, emit, recordHistory, onSucceeded } = opts;
	for (const line of lines) {
		if (isCancelled()) {
			job.state = 'cancelled';
			job.finished_at = Date.now();
			if (cancelError) job.error = cancelError;
			recordHistory(job);
			emit('state', job);
			return;
		}
		job.log = [...(job.log ?? []), line];
		emit('line', { job: job.id, line });
		await new Promise((r) => setTimeout(r, delayMs));
	}
	job.state = 'succeeded';
	job.finished_at = Date.now();
	recordHistory(job);
	emit('state', job);
	onSucceeded();
}
