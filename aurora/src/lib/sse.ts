/**
 * Unified SSE lifecycle and reconnect controller for Aurora.
 *
 * Centralizes EventSource creation, exponential backoff with jitter, terminal `end` handling,
 * race-free `close()` cancellation across async auth probes, and typed job/node-log reducers.
 */

export interface SseHandle {
	close(): void;
}

export interface EventSourceLike {
	addEventListener(type: string, listener: (ev: Event) => void): void;
	close(): void;
}

export type EventSourceConstructor = new (url: string) => EventSourceLike;

export interface ManagedSseOptions {
	/** Map of SSE event names (`sample`, `state`, `line`, `entry`, ...) to raw string handlers. */
	events: Record<string, (data: string, ev: MessageEvent) => void>;
	/** Event name that terminates the stream cleanly without reconnecting (e.g. `'end'`). */
	endEvent?: string;
	onOpen?: (isReconnect: boolean) => void;
	onEnd?: () => void;
	onError?: () => void;
	/**
	 * Invoked after an `error` event before scheduling a reconnect. Return `false` (or resolve to
	 * `false`) to stop reconnecting permanently (e.g. after detecting an expired session).
	 */
	beforeReconnect?: () => boolean | Promise<boolean>;
	/** Whether to automatically reconnect with backoff after errors. Defaults to `true`. */
	reconnect?: boolean;
	/** Injectable backoff calculation (defaults to jittered exponential 1s..30s). */
	backoffMs?: (attempt: number) => number;
	/** Injectable EventSource constructor for deterministic unit testing. */
	eventSourceCtor?: EventSourceConstructor;
}

export function nextBackoffMs(attempt: number, random: () => number = Math.random): number {
	const base = Math.min(30_000, 1000 * 2 ** Math.min(attempt, 5));
	const jitter = 0.8 + random() * 0.4;
	return Math.round(base * jitter);
}

/** Wrap a typed JSON listener so malformed/keepalive frames are ignored safely. */
export function jsonEvent<T>(handler: (payload: T) => void): (data: string) => void {
	return (data: string) => {
		try {
			handler(JSON.parse(data) as T);
		} catch {
			// Ignore malformed keepalive / partial frames
		}
	};
}

export function createManagedEventSource(url: string, options: ManagedSseOptions): SseHandle {
	const Ctor: EventSourceConstructor =
		options.eventSourceCtor ?? (EventSource as unknown as EventSourceConstructor);
	const shouldReconnect = options.reconnect ?? true;
	const calcBackoff = options.backoffMs ?? nextBackoffMs;

	let closed = false;
	let active: EventSourceLike | null = null;
	let timer: ReturnType<typeof setTimeout> | null = null;
	let attempt = 0;
	let hasOpened = false;

	const clearTimer = () => {
		if (timer !== null) {
			clearTimeout(timer);
			timer = null;
		}
	};

	const close = () => {
		closed = true;
		clearTimer();
		active?.close();
		active = null;
	};

	const connect = () => {
		if (closed) return;
		clearTimer();
		active?.close();

		const src = new Ctor(url);
		active = src;

		src.addEventListener('open', () => {
			if (closed || active !== src) return;
			const isReconnect = hasOpened;
			hasOpened = true;
			attempt = 0;
			options.onOpen?.(isReconnect);
		});

		for (const [name, handler] of Object.entries(options.events)) {
			src.addEventListener(name, (ev) => {
				if (closed || active !== src) return;
				const msg = ev as MessageEvent;
				handler(typeof msg.data === 'string' ? msg.data : String(msg.data ?? ''), msg);
			});
		}

		if (options.endEvent) {
			src.addEventListener(options.endEvent, () => {
				if (closed || active !== src) return;
				close();
				options.onEnd?.();
			});
		}

		src.addEventListener('error', () => {
			if (closed || active !== src) return;
			src.close();
			active = null;
			options.onError?.();
			if (!shouldReconnect || closed) return;

			const check = options.beforeReconnect ? options.beforeReconnect() : true;
			void Promise.resolve(check)
				.then((allow) => {
					if (!allow || closed || timer !== null || active !== null) return;
					const delay = calcBackoff(attempt++);
					timer = setTimeout(() => {
						timer = null;
						connect();
					}, delay);
				})
				.catch(() => {
					// If the reconnect guard itself throws, fall back to retrying unless closed.
					if (closed || timer !== null || active !== null) return;
					const delay = calcBackoff(attempt++);
					timer = setTimeout(() => {
						timer = null;
						connect();
					}, delay);
				});
		});
	};

	connect();
	return { close };
}

function appendBounded(lines: readonly string[], next: string, maxLines: number): string[] {
	if (maxLines <= 1) return [next];
	return [...lines.slice(-(maxLines - 1)), next];
}

export interface JobStreamShape {
	id: number;
	log?: string[];
	log_seq?: number;
}

export interface JobStreamOptions<J extends JobStreamShape> {
	url: string;
	getJob: () => J | null;
	setJob: (next: J) => void;
	onState?: (job: J, prev: J | null) => void;
	maxLines?: number;
	beforeReconnect?: () => boolean | Promise<boolean>;
	backoffMs?: (attempt: number) => number;
	eventSourceCtor?: EventSourceConstructor;
}

/**
 * Shared SSE subscriber for single-stream job endpoints (`/api/operation/stream`,
 * `/api/downloads/stream`, `/api/benchmark/stream`)
 * emitting `state` and `{ id | job, line }` events.
 */
export function subscribeJobStream<J extends JobStreamShape>(
	options: JobStreamOptions<J>
): SseHandle {
	const cap = options.maxLines ?? 400;
	return createManagedEventSource(options.url, {
		beforeReconnect: options.beforeReconnect,
		backoffMs: options.backoffMs,
		eventSourceCtor: options.eventSourceCtor,
		events: {
			state: jsonEvent<J>((job) => {
				const prev = options.getJob();
				options.setJob(job);
				options.onState?.(job, prev);
			}),
			line: jsonEvent<{ id?: number; job?: number; line: string; seq?: number }>((payload) => {
				const cur = options.getJob();
				const eventId = payload.id ?? payload.job;
				if (cur && eventId !== undefined && cur.id === eventId) {
					options.setJob({
						...cur,
						log: appendBounded(cur.log ?? [], payload.line, cap),
						...(payload.seq !== undefined ? { log_seq: payload.seq } : {})
					});
				}
			})
		}
	});
}

export interface MultiJobStreamOptions<J extends JobStreamShape> {
	url: string;
	getJobs: () => J[];
	setJobs: (next: J[]) => void;
	onState?: (job: J, prev: J | undefined) => void;
	onOpen?: (isReconnect: boolean) => void;
	maxLines?: number;
	beforeReconnect?: () => boolean | Promise<boolean>;
	backoffMs?: (attempt: number) => number;
	eventSourceCtor?: EventSourceConstructor;
}

/**
 * Shared SSE subscriber for multi-slot job pools (e.g. `/api/catalog/ignition/stream`) where
 * multiple jobs can run concurrently on disjoint Spark sets.
 */
export function subscribeMultiJobStream<J extends JobStreamShape>(
	options: MultiJobStreamOptions<J>
): SseHandle {
	const cap = options.maxLines ?? 800;
	return createManagedEventSource(options.url, {
		onOpen: options.onOpen,
		beforeReconnect: options.beforeReconnect,
		backoffMs: options.backoffMs,
		eventSourceCtor: options.eventSourceCtor,
		events: {
			state: jsonEvent<J>((job) => {
				const list = options.getJobs();
				const prev = list.find((item) => item.id === job.id);
				const idx = list.findIndex((item) => item.id === job.id);
				const next = idx >= 0 ? list.map((item, i) => (i === idx ? job : item)) : [...list, job];
				options.setJobs(next);
				options.onState?.(job, prev);
			}),
			line: jsonEvent<{ id?: number; job?: number; line: string }>((payload) => {
				const eventId = payload.id ?? payload.job;
				if (eventId === undefined) return;
				const list = options.getJobs();
				const idx = list.findIndex((item) => item.id === eventId);
				if (idx < 0) return;
				const target = list[idx];
				const updated = {
					...target,
					log: appendBounded(target.log ?? [], payload.line, cap)
				};
				options.setJobs(list.map((item, i) => (i === idx ? updated : item)));
			})
		}
	});
}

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
	onState?: (job: J) => void,
	extra?: Pick<
		ManagedSseOptions,
		'beforeReconnect' | 'backoffMs' | 'eventSourceCtor' | 'onOpen'
	> & {
		onCleared?: () => void;
	}
): SseHandle {
	const events: Record<string, (data: string, ev: MessageEvent) => void> = {
		state: jsonEvent<J>((job) => {
			setJob(job);
			onState?.(job);
		}),
		line: jsonEvent<{ job: number; node: string; line: string }>((payload) => {
			const cur = getJob();
			if (cur && cur.id === payload.job && cur.nodes[payload.node]) {
				const prev = cur.nodes[payload.node];
				setJob({
					...cur,
					nodes: {
						...cur.nodes,
						[payload.node]: { ...prev, log: appendBounded(prev.log, payload.line, 1500) }
					}
				});
			}
		})
	};
	if (extra?.onCleared) {
		events.cleared = () => {
			extra.onCleared?.();
		};
	}
	return createManagedEventSource(url, {
		onOpen: extra?.onOpen,
		beforeReconnect: extra?.beforeReconnect,
		backoffMs: extra?.backoffMs,
		eventSourceCtor: extra?.eventSourceCtor,
		events
	});
}
