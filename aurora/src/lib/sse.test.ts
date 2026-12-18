import assert from 'node:assert/strict';
import test from 'node:test';
import {
	createManagedEventSource,
	nextBackoffMs,
	subscribeJobStream,
	subscribeMultiJobStream,
	subscribeNodeLogs,
	type EventSourceLike
} from './sse.ts';

class FakeEventSource implements EventSourceLike {
	static instances: FakeEventSource[] = [];
	url: string;
	closed = false;
	private listeners = new Map<string, Array<(ev: Event) => void>>();

	constructor(url: string) {
		this.url = url;
		FakeEventSource.instances.push(this);
	}

	addEventListener(type: string, listener: (ev: Event) => void): void {
		const list = this.listeners.get(type) ?? [];
		list.push(listener);
		this.listeners.set(type, list);
	}

	close(): void {
		this.closed = true;
	}

	emit(type: string, data?: string): void {
		const ev = (data === undefined ? { type } : { type, data }) as unknown as Event;
		for (const fn of this.listeners.get(type) ?? []) {
			fn(ev);
		}
	}
}

test('nextBackoffMs stays bounded and jittered', () => {
	assert.equal(
		nextBackoffMs(0, () => 0),
		800
	);
	assert.equal(
		nextBackoffMs(0, () => 1),
		1200
	);
	assert.equal(
		nextBackoffMs(10, () => 0.5),
		30_000
	);
});

test('createManagedEventSource reconnects with isReconnect flag, stops on endEvent, and honors close()', async () => {
	FakeEventSource.instances = [];
	const opens: boolean[] = [];
	const lines: string[] = [];
	let ended = false;

	const handle = createManagedEventSource('/api/logs', {
		eventSourceCtor: FakeEventSource,
		backoffMs: () => 5,
		endEvent: 'end',
		onOpen: (isReconnect) => opens.push(isReconnect),
		onEnd: () => {
			ended = true;
		},
		events: {
			line: (d) => lines.push(d)
		}
	});

	assert.equal(FakeEventSource.instances.length, 1);
	const first = FakeEventSource.instances[0];
	first.emit('open');
	first.emit('line', 'hello');
	assert.deepEqual(opens, [false]);
	assert.deepEqual(lines, ['hello']);

	// Trigger error -> should close first and reconnect with isReconnect=true
	first.emit('error');
	assert.equal(first.closed, true);
	await new Promise((r) => setTimeout(r, 25));

	assert.equal(FakeEventSource.instances.length, 2);
	const second = FakeEventSource.instances[1];
	second.emit('open');
	assert.deepEqual(opens, [false, true]);

	// Terminal `end` closes permanently without scheduling another reconnect
	second.emit('end');
	assert.equal(ended, true);
	assert.equal(second.closed, true);
	await new Promise((r) => setTimeout(r, 25));
	assert.equal(FakeEventSource.instances.length, 2);

	handle.close();

	// If initial connect fails before ever firing `open`, the first real `open` reports isReconnect=false
	FakeEventSource.instances = [];
	const initialOpens: boolean[] = [];
	const retryHandle = createManagedEventSource('/api/logs', {
		eventSourceCtor: FakeEventSource,
		backoffMs: () => 5,
		onOpen: (isReconnect) => initialOpens.push(isReconnect),
		events: {}
	});
	FakeEventSource.instances[0].emit('error');
	await new Promise((r) => setTimeout(r, 25));
	assert.equal(FakeEventSource.instances.length, 2);
	FakeEventSource.instances[1].emit('open');
	assert.deepEqual(initialOpens, [false]);
	retryHandle.close();
});

test('createManagedEventSource cancels reconnect when beforeReconnect denies or close() races it', async () => {
	FakeEventSource.instances = [];
	let resolveGate!: (allow: boolean) => void;
	const handle = createManagedEventSource('/api/metrics/stream', {
		eventSourceCtor: FakeEventSource,
		backoffMs: () => 5,
		beforeReconnect: () =>
			new Promise<boolean>((resolve) => {
				resolveGate = resolve;
			}),
		events: {}
	});

	FakeEventSource.instances[0].emit('error');
	// Close while beforeReconnect is still pending
	handle.close();
	resolveGate(true);
	await new Promise((r) => setTimeout(r, 25));
	assert.equal(FakeEventSource.instances.length, 1);

	// Returning false from beforeReconnect also stops reconnect permanently
	FakeEventSource.instances = [];
	const handle2 = createManagedEventSource('/api/metrics/stream', {
		eventSourceCtor: FakeEventSource,
		backoffMs: () => 5,
		beforeReconnect: async () => false,
		events: {}
	});
	FakeEventSource.instances[0].emit('error');
	await new Promise((r) => setTimeout(r, 25));
	assert.equal(FakeEventSource.instances.length, 1);
	handle2.close();
});

test('subscribeJobStream, subscribeNodeLogs, and subscribeMultiJobStream filter by job id and bound log buffers', async () => {
	FakeEventSource.instances = [];
	const jobBox: { current: { id: number; state: string; log?: string[] } | null } = {
		current: null
	};
	const transitions: Array<[string | undefined, string]> = [];

	const jobHandle = subscribeJobStream({
		url: '/api/benchmark/stream',
		eventSourceCtor: FakeEventSource,
		maxLines: 2,
		getJob: () => jobBox.current,
		setJob: (next) => {
			jobBox.current = next;
		},
		onState: (next, prev) => transitions.push([prev?.state, next.state])
	});

	const src = FakeEventSource.instances[0];
	src.emit('state', JSON.stringify({ id: 5, state: 'running', log: [] }));
	src.emit('line', JSON.stringify({ id: 99, line: 'wrong-job' }));
	src.emit('line', JSON.stringify({ id: 5, line: 'a' }));
	src.emit('line', JSON.stringify({ id: 5, line: 'b' }));
	src.emit('line', JSON.stringify({ id: 5, line: 'c' }));
	src.emit('line', 'not-valid-json');
	assert.deepEqual(jobBox.current?.log, ['b', 'c']);
	src.emit('line', JSON.stringify({ id: 5, line: 'd' }));
	assert.deepEqual(jobBox.current?.log, ['c', 'd']);
	// Also accept `{ job, line }` emitted by `/api/downloads/stream` and `/api/catalog/ignition/stream`.
	src.emit('line', JSON.stringify({ job: 99, line: 'wrong-job-key' }));
	src.emit('line', JSON.stringify({ job: 5, line: 'e' }));
	assert.deepEqual(jobBox.current?.log, ['d', 'e']);
	assert.deepEqual(transitions, [[undefined, 'running']]);
	jobHandle.close();

	// Node logs
	FakeEventSource.instances = [];
	const nodeBox: { current: { id: number; nodes: Record<string, { log: string[] }> } | null } = {
		current: null
	};
	const nodeHandle = subscribeNodeLogs(
		'/api/maintenance/stream',
		() => nodeBox.current,
		(next) => {
			nodeBox.current = next;
		},
		undefined,
		{ eventSourceCtor: FakeEventSource }
	);
	const nsrc = FakeEventSource.instances[0];
	nsrc.emit('state', JSON.stringify({ id: 3, nodes: { spark0: { log: [] } } }));
	nsrc.emit('line', JSON.stringify({ job: 3, node: 'spark0', line: 'apt update' }));
	nsrc.emit('line', JSON.stringify({ job: 4, node: 'spark0', line: 'stale-job' }));
	assert.deepEqual(nodeBox.current?.nodes.spark0.log, ['apt update']);
	nodeHandle.close();

	// Multi-slot job pool stream (concurrent Ignition builds)
	FakeEventSource.instances = [];
	let multiJobs: Array<{ id: number; state: string; log?: string[] }> = [];
	const multiTransitions: Array<[number, string | undefined, string]> = [];
	const openFlags: boolean[] = [];
	const multiHandle = subscribeMultiJobStream({
		url: '/api/catalog/ignition/stream',
		eventSourceCtor: FakeEventSource,
		maxLines: 2,
		backoffMs: () => 5,
		getJobs: () => multiJobs,
		setJobs: (next) => {
			multiJobs = next;
		},
		onOpen: (isReconnect) => openFlags.push(isReconnect),
		onState: (job, prev) => multiTransitions.push([job.id, prev?.state, job.state])
	});
	const msrc = FakeEventSource.instances[0];
	msrc.emit('open', '');
	msrc.emit('state', JSON.stringify({ id: 10, state: 'running', log: [] }));
	msrc.emit('state', JSON.stringify({ id: 11, state: 'running', log: [] }));
	msrc.emit('line', JSON.stringify({ job: 10, line: 'r0-a' }));
	msrc.emit('line', JSON.stringify({ job: 11, line: 'r1-a' }));
	msrc.emit('line', JSON.stringify({ job: 10, line: 'r0-b' }));
	msrc.emit('line', JSON.stringify({ job: 10, line: 'r0-c' }));
	msrc.emit('state', JSON.stringify({ id: 10, state: 'succeeded', log: ['r0-b', 'r0-c'] }));
	assert.deepEqual(multiJobs.find((j) => j.id === 10)?.log, ['r0-b', 'r0-c']);
	assert.deepEqual(multiJobs.find((j) => j.id === 11)?.log, ['r1-a']);
	assert.deepEqual(multiTransitions, [
		[10, undefined, 'running'],
		[11, undefined, 'running'],
		[10, 'running', 'succeeded']
	]);
	// Trigger error -> reconnect and verify onOpen(true) fires on the second EventSource.
	msrc.emit('error', '');
	await new Promise((r) => setTimeout(r, 20));
	assert.equal(FakeEventSource.instances.length, 2);
	FakeEventSource.instances[1].emit('open', '');
	assert.deepEqual(openFlags, [false, true]);
	multiHandle.close();
});

test('subscribeJobStream propagates line seq into log_seq', () => {
	FakeEventSource.instances = [];
	const jobBox: {
		current: { id: number; state: string; log?: string[]; log_seq?: number } | null;
	} = { current: null };
	const handle = subscribeJobStream({
		url: '/api/operation/stream',
		eventSourceCtor: FakeEventSource,
		getJob: () => jobBox.current,
		setJob: (next) => {
			jobBox.current = next;
		}
	});
	const src = FakeEventSource.instances[0];
	src.emit('state', JSON.stringify({ id: 7, state: 'running', log: [], log_seq: 2 }));
	src.emit('line', JSON.stringify({ id: 7, line: 'new', seq: 3 }));
	assert.equal(jobBox.current?.log_seq, 3);
	assert.deepEqual(jobBox.current?.log, ['new']);
	handle.close();
});
