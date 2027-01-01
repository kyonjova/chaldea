import { spawn, type ChildProcess } from 'node:child_process';
import crypto from 'node:crypto';
import fs from 'node:fs';
import { rm } from 'node:fs/promises';
import http, { type IncomingMessage, type ServerResponse } from 'node:http';
import type { AddressInfo } from 'node:net';
import path from 'node:path';
import type { Readable } from 'node:stream';
import { fileURLToPath } from 'node:url';

export const GATEWAY_BRIDGE_SYMBOL = Symbol.for('chaldea.aurora.gatewayBridge');

export type GatewayBridgeMode = 'running' | 'degraded' | 'standby' | 'external' | 'shutting_down';

export interface GatewayBridgeState {
	mode: GatewayBridgeMode;
	adminUrl: string | null;
	adminToken: string | null;
	listenAddr: string | null;
	lastError: string | null;
	restartCount: number;
	nextRetryAt: number | null;
}

export interface GatewayBridge {
	getState(): GatewayBridgeState;
}

export type HttpRequestHandler = (
	req: IncomingMessage,
	res: ServerResponse,
	next: () => void
) => void;

export interface StartAuroraServerOptions {
	env?: NodeJS.ProcessEnv;
	host?: string;
	port?: number;
	socketPath?: string | false;
	handler?: HttpRequestHandler;
	handlerModulePath?: string;
	gatewayBin?: string;
	readyTimeoutMs?: number;
	backoffBaseMs?: number;
	backoffMaxMs?: number;
	healthyResetMs?: number;
	shutdownTimeoutMs?: number;
	gatewayShutdownTimeoutMs?: number;
	registerSignalHandlers?: boolean;
	logger?: Pick<Console, 'log' | 'warn' | 'error'>;
}

export interface AuroraServerHandle {
	server: http.Server;
	host: string;
	port: number;
	socketPath: string | false;
	bridge: GatewayBridge;
	shutdown(reason?: 'SIGINT' | 'SIGTERM'): Promise<void>;
}

interface ReadyPayload {
	ready: true;
	admin_url: string;
	listen_addr: string;
}

const MAX_READY_LINE_BYTES = 64 * 1024;
const DEFAULT_GATEWAY_SHUTDOWN_GRACE_SECS = 25;
const MIN_GATEWAY_SHUTDOWN_GRACE_SECS = 1;
const MAX_GATEWAY_SHUTDOWN_GRACE_SECS = 300;
const GATEWAY_SHUTDOWN_KILL_BUFFER_SECS = 6;
const SERVER_DIR = path.dirname(fileURLToPath(import.meta.url));

export const MIN_NODE_VERSION: readonly [number, number, number] = [24, 2, 0];

const GATEWAY_ALLOWED_ENV_KEYS = new Set([
	'AURORA_DATA_DIR',
	'AURORA_INFERENCE_BIND',
	'AURORA_INFERENCE_PORT',
	'AURORA_GATEWAY_BIN',
	'AURORA_METRICS_TOKEN',
	'AURORA_GATEWAY_MODEL_PREFIX',
	'AURORA_GATEWAY_MAX_BODY_BYTES',
	'AURORA_GATEWAY_REQUEST_RETENTION_DAYS',
	'CHALDEA_GATEWAY_USAGE_RETENTION_DAYS',
	'UPLINK_INFERENCE_URL',
	'UPLINK_INFERENCE_KEY',
	'NODE_EXTRA_CA_CERTS',
	'SSL_CERT_FILE',
	'SSL_CERT_DIR',
	'RUST_LOG',
	'RUST_BACKTRACE',
	'PATH',
	'HOME',
	'USER',
	'TMPDIR',
	'TZ',
	'LANG',
	'LC_ALL',
	'XDG_RUNTIME_DIR'
]);

export function validateGatewayCredentials(env: NodeJS.ProcessEnv): void {
	const inferenceKey = env.UPLINK_INFERENCE_KEY?.trim() ?? '';
	const apiKey = env.UPLINK_API_KEY?.trim() ?? '';
	if (inferenceKey && apiKey && inferenceKey === apiKey) {
		throw new Error(
			'UPLINK_INFERENCE_KEY must not match UPLINK_API_KEY (inference and control credentials must stay separate)'
		);
	}
}

export function isSupportedNodeVersion(version: string): boolean {
	const match = /^v?(\d+)\.(\d+)\.(\d+)/.exec(version.trim());
	if (!match) return false;
	const major = Number.parseInt(match[1], 10);
	const minor = Number.parseInt(match[2], 10);
	const patch = Number.parseInt(match[3], 10);
	const [minMajor, minMinor, minPatch] = MIN_NODE_VERSION;
	if (major !== minMajor) return major > minMajor;
	if (minor !== minMinor) return minor > minMinor;
	return patch >= minPatch;
}

export function isDirectExecution(
	opts: {
		metaMain?: boolean;
		argv1?: string;
		metaUrl?: string;
	} = {}
): boolean {
	const metaMain = 'metaMain' in opts ? opts.metaMain : import.meta.main;
	const argv1 = 'argv1' in opts ? opts.argv1 : process.argv[1];
	const metaUrl = 'metaUrl' in opts ? opts.metaUrl : import.meta.url;
	if (typeof metaMain === 'boolean') return metaMain;
	if (!argv1 || !metaUrl) return false;
	try {
		return fs.realpathSync(path.resolve(argv1)) === fs.realpathSync(fileURLToPath(metaUrl));
	} catch {
		return path.resolve(argv1) === fileURLToPath(metaUrl);
	}
}

function isTruthyEnv(value: string | undefined): boolean {
	const v = (value ?? '').trim().toLowerCase();
	return v === '1' || v === 'true' || v === 'yes';
}

export function parsePositiveSeconds(value: string | undefined): number | undefined {
	const trimmed = value?.trim();
	if (!trimmed || !/^[1-9]\d*$/.test(trimmed)) return undefined;
	const parsed = Number.parseInt(trimmed, 10);
	return Number.isSafeInteger(parsed) && parsed >= 1 ? parsed : undefined;
}

function parseOptionalPositiveSeconds(
	name: string,
	value: string | undefined,
	logger: Pick<Console, 'warn'>
): number | undefined {
	const trimmed = value?.trim();
	if (!trimmed) return undefined;
	const parsed = parsePositiveSeconds(trimmed);
	if (parsed === undefined) {
		logger.warn(`[aurora] ignoring invalid ${name}="${value}" (expected positive integer seconds)`);
	}
	return parsed;
}

export function parsePort(value: string | undefined, fallback = 3000): number {
	const trimmed = value?.trim();
	if (!trimmed) return fallback;
	if (!/^(?:0|[1-9]\d*)$/.test(trimmed)) {
		throw new Error(`Invalid PORT value "${value}" (expected integer 0..65535)`);
	}
	const parsed = Number.parseInt(trimmed, 10);
	if (!Number.isSafeInteger(parsed) || parsed < 0 || parsed > 65535) {
		throw new Error(`Invalid PORT value "${value}" (expected integer 0..65535)`);
	}
	return parsed;
}

export function resolveGatewayDataDir(env: NodeJS.ProcessEnv): string {
	return (
		env.CHALDEA_GATEWAY_DATA_DIR?.trim() ||
		env.AURORA_DATA_DIR?.trim() ||
		path.resolve(process.cwd(), '.data')
	);
}

export function resolveGatewayShutdownGraceSecs(
	env: NodeJS.ProcessEnv,
	logger?: Pick<Console, 'warn'>
): number {
	const raw = env.CHALDEA_GATEWAY_SHUTDOWN_GRACE_SECS?.trim();
	let graceSecs = DEFAULT_GATEWAY_SHUTDOWN_GRACE_SECS;
	if (raw) {
		const parsed = parsePositiveSeconds(raw);
		if (parsed === undefined) {
			logger?.warn(
				`[aurora] ignoring invalid CHALDEA_GATEWAY_SHUTDOWN_GRACE_SECS="${env.CHALDEA_GATEWAY_SHUTDOWN_GRACE_SECS}" (expected positive integer seconds); using default ${DEFAULT_GATEWAY_SHUTDOWN_GRACE_SECS}s`
			);
		} else {
			graceSecs = Math.min(
				MAX_GATEWAY_SHUTDOWN_GRACE_SECS,
				Math.max(MIN_GATEWAY_SHUTDOWN_GRACE_SECS, parsed)
			);
		}
	}
	return graceSecs;
}

export function resolveGatewayShutdownTimeoutMs(
	env: NodeJS.ProcessEnv,
	logger?: Pick<Console, 'warn'>
): number {
	const graceSecs = resolveGatewayShutdownGraceSecs(env, logger);
	return (graceSecs + GATEWAY_SHUTDOWN_KILL_BUFFER_SECS) * 1000;
}

export function buildGatewayChildEnv(
	env: NodeJS.ProcessEnv,
	adminToken: string,
	graceSecs?: number
): NodeJS.ProcessEnv {
	const childEnv: NodeJS.ProcessEnv = {};
	for (const [key, value] of Object.entries(env)) {
		if (value === undefined) continue;
		if (key.startsWith('CHALDEA_GATEWAY_') || GATEWAY_ALLOWED_ENV_KEYS.has(key)) {
			childEnv[key] = value;
		}
	}
	const normalizedGraceSecs =
		graceSecs !== undefined ? graceSecs : resolveGatewayShutdownGraceSecs(env);
	childEnv.CHALDEA_GATEWAY_DATA_DIR = resolveGatewayDataDir(env);
	childEnv.CHALDEA_GATEWAY_ADMIN_TOKEN = adminToken;
	childEnv.CHALDEA_GATEWAY_SHUTDOWN_GRACE_SECS = String(normalizedGraceSecs);
	return childEnv;
}

function isExecutableFile(filePath: string): boolean {
	try {
		fs.accessSync(filePath, fs.constants.X_OK);
		return fs.statSync(filePath).isFile();
	} catch {
		return false;
	}
}

export function resolveGatewayBin(env: NodeJS.ProcessEnv, explicitBin?: string): string {
	const direct =
		explicitBin?.trim() || env.CHALDEA_GATEWAY_BIN?.trim() || env.AURORA_GATEWAY_BIN?.trim();
	if (direct) return direct;

	const pathEnv = env.PATH ?? '';
	for (const entry of pathEnv.split(path.delimiter)) {
		if (!entry) continue;
		const candidate = path.join(entry, 'chaldea-gateway');
		if (isExecutableFile(candidate)) return candidate;
	}

	const repoCandidates = [
		path.resolve(SERVER_DIR, '../target/release/chaldea-gateway'),
		path.resolve(SERVER_DIR, '../target/debug/chaldea-gateway')
	];
	for (const candidate of repoCandidates) {
		if (isExecutableFile(candidate)) return candidate;
	}

	return 'chaldea-gateway';
}

export function isLoopbackAdminUrl(raw: string): boolean {
	if (raw.includes('?') || raw.includes('#')) return false;
	try {
		const url = new URL(raw);
		if (url.protocol !== 'http:') return false;
		if (url.username || url.password) return false;
		if (url.pathname !== '/' || url.search || url.hash) return false;
		const host = url.hostname.toLowerCase();
		return host === '127.0.0.1' || host === '::1' || host === '[::1]' || host === 'localhost';
	} catch {
		return false;
	}
}

function parseReadyLine(line: string): ReadyPayload {
	let parsed: unknown;
	try {
		parsed = JSON.parse(line);
	} catch {
		throw new Error('chaldea-gateway emitted invalid readiness JSON on fd 3');
	}
	if (!parsed || typeof parsed !== 'object' || Array.isArray(parsed)) {
		throw new Error('chaldea-gateway readiness payload must be a JSON object');
	}
	const rec = parsed as Record<string, unknown>;
	if (rec.ready !== true) {
		throw new Error('chaldea-gateway readiness payload did not set ready: true');
	}
	if (typeof rec.admin_url !== 'string' || !isLoopbackAdminUrl(rec.admin_url)) {
		throw new Error('chaldea-gateway readiness payload has invalid loopback admin_url');
	}
	if (typeof rec.listen_addr !== 'string' || rec.listen_addr.trim().length === 0) {
		throw new Error('chaldea-gateway readiness payload has invalid listen_addr');
	}
	return {
		ready: true,
		admin_url: rec.admin_url.replace(/\/+$/, ''),
		listen_addr: rec.listen_addr
	};
}

function terminateChild(child: ChildProcess, graceMs = 2_000): Promise<void> {
	return new Promise((resolve) => {
		if (child.pid === undefined || child.exitCode !== null || child.signalCode !== null) {
			resolve();
			return;
		}
		let settled = false;
		let killTimer: ReturnType<typeof setTimeout> | undefined;
		let reapTimer: ReturnType<typeof setTimeout> | undefined;
		const finish = () => {
			if (settled) return;
			settled = true;
			if (killTimer) clearTimeout(killTimer);
			if (reapTimer) clearTimeout(reapTimer);
			child.off('exit', finish);
			child.off('error', finish);
			resolve();
		};
		child.once('exit', finish);
		child.once('error', finish);
		try {
			child.stdin?.end();
		} catch {
			// Ignore already-closed stdin pipe.
		}
		try {
			if (!child.kill('SIGTERM')) {
				finish();
				return;
			}
		} catch {
			finish();
			return;
		}
		killTimer = setTimeout(() => {
			if (child.exitCode === null && child.signalCode === null) {
				try {
					child.kill('SIGKILL');
				} catch {
					finish();
					return;
				}
				reapTimer = setTimeout(finish, 500);
				reapTimer.unref?.();
				return;
			}
			finish();
		}, graceMs);
		killTimer.unref?.();
	});
}

function spawnGatewayOnce(
	bin: string,
	env: NodeJS.ProcessEnv,
	readyTimeoutMs: number,
	graceSecs: number,
	onSpawn?: (child: ChildProcess) => void
): Promise<{ child: ChildProcess; ready: ReadyPayload; adminToken: string }> {
	return new Promise((resolve, reject) => {
		const adminToken = crypto.randomBytes(32).toString('base64url');
		const childEnv = buildGatewayChildEnv(env, adminToken, graceSecs);

		const child = spawn(bin, ['serve', '--ready-fd', '3', '--lifecycle-stdin'], {
			shell: false,
			stdio: ['pipe', 'inherit', 'inherit', 'pipe'],
			env: childEnv
		});
		onSpawn?.(child);

		// Keep stdin open as the EOF lifeline; swallow EPIPE if the child exits abruptly.
		child.stdin?.on('error', () => {});

		const readyStream = child.stdio[3] as Readable | null;
		if (!readyStream) {
			void terminateChild(child, 500);
			reject(new Error('chaldea-gateway readiness pipe (fd 3) was not created'));
			return;
		}

		let settled = false;
		let buffered = '';
		let bufferedBytes = 0;
		let exited = false;
		let exitCode: number | null = null;
		let exitSignal: NodeJS.Signals | null = null;

		const cleanupListeners = () => {
			clearTimeout(timer);
			readyStream.off('data', onData);
			readyStream.off('end', onEnd);
			readyStream.off('error', onStreamError);
			child.off('exit', onChildExit);
			child.off('close', onChildClose);
			child.off('error', onSpawnError);
		};

		const fail = (err: Error) => {
			if (settled) return;
			settled = true;
			cleanupListeners();
			readyStream.destroy();
			void terminateChild(child, 1_000).finally(() => reject(err));
		};

		const succeed = (ready: ReadyPayload) => {
			if (settled) return;
			settled = true;
			cleanupListeners();
			readyStream.destroy();
			resolve({ child, ready, adminToken });
		};

		const onData = (chunk: Buffer | string) => {
			const buf = typeof chunk === 'string' ? Buffer.from(chunk, 'utf8') : chunk;
			bufferedBytes += buf.length;
			if (bufferedBytes > MAX_READY_LINE_BYTES) {
				fail(new Error('chaldea-gateway readiness output exceeded 64 KiB limit'));
				return;
			}
			buffered += buf.toString('utf8');
			const nl = buffered.indexOf('\n');
			if (nl !== -1) {
				const line = buffered.slice(0, nl).trim();
				try {
					const payload = parseReadyLine(line);
					succeed(payload);
				} catch (err) {
					fail(err instanceof Error ? err : new Error(String(err)));
				}
			}
		};

		const formatExitDetail = (
			code: number | null = exitCode ?? child.exitCode,
			signal: NodeJS.Signals | null = exitSignal ?? child.signalCode
		): string | null => {
			if (signal !== null) return `signal ${signal}`;
			if (code !== null) return `code ${code}`;
			return exited ? 'code unknown' : null;
		};

		const finalizeEof = (code?: number | null, signal?: NodeJS.Signals | null) => {
			const trimmed = buffered.trim();
			if (trimmed.length > 0) {
				try {
					const payload = parseReadyLine(trimmed);
					succeed(payload);
					return;
				} catch (err) {
					fail(err instanceof Error ? err : new Error(String(err)));
					return;
				}
			}
			const detail = formatExitDetail(
				code !== undefined ? code : (exitCode ?? child.exitCode),
				signal !== undefined ? signal : (exitSignal ?? child.signalCode)
			);
			if (detail !== null) {
				fail(new Error(`chaldea-gateway exited before signaling ready (${detail})`));
			} else {
				fail(new Error('chaldea-gateway closed fd 3 before signaling ready'));
			}
		};

		const onEnd = () => {
			finalizeEof();
		};

		const onStreamError = (err: Error) => {
			fail(new Error(`chaldea-gateway readiness pipe error: ${err.message}`));
		};

		// Node emits 'exit' before stdio pipes are guaranteed drained; record exit metadata
		// only to enrich the error if fd 3 ends without a valid ready payload.
		const onChildExit = (code: number | null, signal: NodeJS.Signals | null) => {
			exited = true;
			exitCode = code;
			exitSignal = signal;
		};

		// Safety fallback: 'close' fires only after all child stdio pipes have closed.
		const onChildClose = (code: number | null, signal: NodeJS.Signals | null) => {
			if (!exited) {
				exited = true;
				exitCode = code;
				exitSignal = signal;
			}
			finalizeEof(code, signal);
		};

		const onSpawnError = (err: Error) => {
			fail(new Error(`failed to spawn chaldea-gateway (${bin}): ${err.message}`));
		};

		const timer = setTimeout(() => {
			fail(new Error(`chaldea-gateway did not signal readiness within ${readyTimeoutMs}ms`));
		}, readyTimeoutMs);
		timer.unref?.();

		readyStream.on('data', onData);
		readyStream.on('end', onEnd);
		readyStream.on('error', onStreamError);
		child.once('exit', onChildExit);
		child.once('close', onChildClose);
		child.once('error', onSpawnError);
	});
}

async function loadDefaultHandler(modulePath: string): Promise<HttpRequestHandler> {
	const resolved = modulePath.startsWith('.')
		? new URL(modulePath, import.meta.url).href
		: modulePath;
	const mod = (await import(resolved)) as { handler?: HttpRequestHandler };
	if (typeof mod.handler !== 'function') {
		throw new Error(`Expected SvelteKit adapter-node handler export from ${modulePath}`);
	}
	return mod.handler;
}

export async function startAuroraServer(
	options: StartAuroraServerOptions = {}
): Promise<AuroraServerHandle> {
	const env = options.env ?? process.env;
	const logger = options.logger ?? console;
	const readyTimeoutMs = options.readyTimeoutMs ?? 30_000;
	const backoffBaseMs = options.backoffBaseMs ?? 1_000;
	const backoffMaxMs = options.backoffMaxMs ?? 30_000;
	const healthyResetMs = options.healthyResetMs ?? 60_000;
	const envShutdownSecs = parseOptionalPositiveSeconds(
		'SHUTDOWN_TIMEOUT',
		env.SHUTDOWN_TIMEOUT,
		logger
	);
	const shutdownTimeoutMs =
		options.shutdownTimeoutMs ?? (envShutdownSecs !== undefined ? envShutdownSecs * 1000 : 30_000);
	const gatewayShutdownGraceSecs = resolveGatewayShutdownGraceSecs(env, logger);
	const gatewayShutdownTimeoutMs =
		options.gatewayShutdownTimeoutMs ??
		(gatewayShutdownGraceSecs + GATEWAY_SHUTDOWN_KILL_BUFFER_SECS) * 1000;

	if (env.LISTEN_FDS?.trim()) {
		logger.warn(
			'[aurora] LISTEN_FDS is set, but Aurora server.ts does not support systemd socket activation; ignoring LISTEN_FDS'
		);
	}
	if (env.IDLE_TIMEOUT?.trim()) {
		logger.warn(
			'[aurora] IDLE_TIMEOUT is set, but Aurora server.ts does not support idle shutdown timeout; ignoring IDLE_TIMEOUT'
		);
	}

	const socketPath = options.socketPath ?? (env.SOCKET_PATH?.trim() || false);
	const host = options.host ?? (env.HOST?.trim() || '0.0.0.0');
	const requestedPort = options.port ?? (socketPath ? 0 : parsePort(env.PORT, 3000));

	const mockMode = isTruthyEnv(env.AURORA_MOCK);
	const externalAdminUrl = env.CHALDEA_GATEWAY_ADMIN_URL?.trim() || '';
	const inferenceUrl = env.UPLINK_INFERENCE_URL?.trim() || '';

	const bridgeState: GatewayBridgeState = {
		mode: 'standby',
		adminUrl: null,
		adminToken: null,
		listenAddr: null,
		lastError: null,
		restartCount: 0,
		nextRetryAt: null
	};

	const bridge: GatewayBridge = {
		getState(): GatewayBridgeState {
			return { ...bridgeState };
		}
	};

	(globalThis as Record<PropertyKey, unknown>)[GATEWAY_BRIDGE_SYMBOL] = bridge;

	let activeChild: ChildProcess | null = null;
	let inFlightChild: ChildProcess | null = null;
	let respawnTimer: ReturnType<typeof setTimeout> | null = null;
	let healthyResetTimer: ReturnType<typeof setTimeout> | null = null;
	let consecutiveFailures = 0;
	let childGeneration = 0;
	let shuttingDown = false;
	let shutdownPromise: Promise<void> | null = null;
	let httpServer: http.Server | null = null;
	let httpListening = false;
	let httpDraining = false;
	let bootSignal: 'SIGINT' | 'SIGTERM' | null = null;
	let bootCleanupPromise: Promise<void> | null = null;
	let shutdownImpl: ((reason?: 'SIGINT' | 'SIGTERM') => Promise<void>) | null = null;
	let signalHandlersRegistered = false;

	const resetBridgeState = (
		mode: 'standby' | 'degraded' | 'shutting_down',
		lastError: string | null
	) => {
		bridgeState.mode = mode;
		bridgeState.adminUrl = null;
		bridgeState.adminToken = null;
		bridgeState.listenAddr = null;
		bridgeState.lastError = lastError;
		if (mode !== 'degraded') {
			bridgeState.nextRetryAt = null;
		}
	};

	const clearSupervisionTimers = () => {
		if (respawnTimer) {
			clearTimeout(respawnTimer);
			respawnTimer = null;
		}
		bridgeState.nextRetryAt = null;
		if (healthyResetTimer) {
			clearTimeout(healthyResetTimer);
			healthyResetTimer = null;
		}
	};

	const stopAllGatewayChildren = (graceMs: number): Promise<void> => {
		const childrenToStop: ChildProcess[] = [];
		if (activeChild) {
			childrenToStop.push(activeChild);
			activeChild = null;
		}
		if (inFlightChild && !childrenToStop.includes(inFlightChild)) {
			childrenToStop.push(inFlightChild);
			inFlightChild = null;
		}
		return Promise.all(childrenToStop.map((c) => terminateChild(c, graceMs))).then(() => {});
	};

	const handleSignal = (reason: 'SIGINT' | 'SIGTERM') => {
		if (shutdownImpl) {
			if (shutdownPromise) {
				logger.warn(
					`[aurora] received ${reason} while shutdown is already in progress; waiting for drain`
				);
				return;
			}
			void shutdownImpl(reason);
			return;
		}
		if (bootSignal) {
			logger.warn(`[aurora] received ${reason} while startup abort is already in progress`);
			return;
		}
		bootSignal = reason;
		shuttingDown = true;
		clearSupervisionTimers();
		resetBridgeState('shutting_down', `Aurora startup interrupted by ${reason}`);
		logger.warn(`[aurora] received ${reason} during startup; aborting boot`);
		bootCleanupPromise = stopAllGatewayChildren(2_000);
		if (httpServer && httpListening) {
			httpDraining = true;
			httpServer.closeIdleConnections();
			httpServer.close();
		}
	};

	const onSigTerm = () => {
		handleSignal('SIGTERM');
	};
	const onSigInt = () => {
		handleSignal('SIGINT');
	};

	const removeSignalHandlers = () => {
		if (!signalHandlersRegistered) return;
		signalHandlersRegistered = false;
		process.off('SIGTERM', onSigTerm);
		process.off('SIGINT', onSigInt);
	};

	// Register signal handlers before spawning chaldea-gateway so SIGTERM/SIGINT arriving
	// during startup triggers clean child termination and server rollback.
	if (options.registerSignalHandlers) {
		signalHandlersRegistered = true;
		process.on('SIGTERM', onSigTerm);
		process.on('SIGINT', onSigInt);
	}

	const gatewayBin = resolveGatewayBin(env, options.gatewayBin);

	const attachPostBootWatcher = (child: ChildProcess, generation: number) => {
		const handleUnexpectedExit = (code: number | null, signal: NodeJS.Signals | null) => {
			if (activeChild === child) {
				activeChild = null;
			}
			if (healthyResetTimer) {
				clearTimeout(healthyResetTimer);
				healthyResetTimer = null;
			}
			if (shuttingDown) return;

			const detail = signal ? `signal ${signal}` : `exit code ${code ?? 'unknown'}`;
			const errorMsg = `chaldea-gateway exited unexpectedly (${detail})`;
			resetBridgeState('degraded', errorMsg);
			logger.warn(`[aurora] ${errorMsg}; scheduling respawn`);
			scheduleRespawn();
		};

		if (child.exitCode !== null || child.signalCode !== null) {
			handleUnexpectedExit(child.exitCode, child.signalCode);
			return;
		}

		if (healthyResetTimer) clearTimeout(healthyResetTimer);
		healthyResetTimer = setTimeout(() => {
			if (!shuttingDown && childGeneration === generation && activeChild === child) {
				consecutiveFailures = 0;
			}
		}, healthyResetMs);
		healthyResetTimer.unref?.();

		child.once('exit', handleUnexpectedExit);
	};

	const scheduleRespawn = () => {
		if (shuttingDown || respawnTimer) return;
		const exponent = Math.min(consecutiveFailures, 10);
		const delayMs = Math.min(backoffMaxMs, backoffBaseMs * 2 ** exponent);
		consecutiveFailures += 1;
		bridgeState.nextRetryAt = Date.now() + delayMs;

		respawnTimer = setTimeout(() => {
			respawnTimer = null;
			bridgeState.nextRetryAt = null;
			if (shuttingDown) return;

			const generation = ++childGeneration;
			let spawnedChild: ChildProcess | null = null;
			void spawnGatewayOnce(gatewayBin, env, readyTimeoutMs, gatewayShutdownGraceSecs, (child) => {
				spawnedChild = child;
				inFlightChild = child;
				if (shuttingDown) {
					void terminateChild(child, 2_000);
				}
			})
				.then(({ child, ready, adminToken }) => {
					if (inFlightChild === child) {
						inFlightChild = null;
					}
					if (shuttingDown) {
						void terminateChild(child, 2_000);
						return;
					}
					activeChild = child;
					bridgeState.mode = 'running';
					bridgeState.adminUrl = ready.admin_url;
					bridgeState.adminToken = adminToken;
					bridgeState.listenAddr = ready.listen_addr;
					bridgeState.lastError = null;
					bridgeState.restartCount += 1;
					bridgeState.nextRetryAt = null;
					logger.log(
						`[aurora] chaldea-gateway respawned (#${bridgeState.restartCount}) on ${ready.listen_addr}`
					);
					attachPostBootWatcher(child, generation);
				})
				.catch((err) => {
					if (spawnedChild && inFlightChild === spawnedChild) {
						inFlightChild = null;
					}
					if (shuttingDown) return;
					const message = err instanceof Error ? err.message : String(err);
					resetBridgeState('degraded', message);
					logger.warn(`[aurora] chaldea-gateway respawn failed: ${message}`);
					scheduleRespawn();
				});
		}, delayMs);
		respawnTimer.unref?.();
	};

	const abortBoot = async (err: unknown): Promise<never> => {
		shuttingDown = true;
		clearSupervisionTimers();
		const abortErr = bootSignal ? new Error(`Aurora startup aborted by ${bootSignal}`) : err;
		const message = abortErr instanceof Error ? abortErr.message : String(abortErr);
		resetBridgeState(bootSignal ? 'shutting_down' : 'degraded', message);
		if (bootCleanupPromise) {
			await bootCleanupPromise;
		}
		await stopAllGatewayChildren(2_000);
		if (httpServer && httpListening) {
			await new Promise<void>((resolve) => {
				httpServer!.closeIdleConnections();
				httpServer!.closeAllConnections();
				httpServer!.close(() => resolve());
			});
			httpListening = false;
		}
		removeSignalHandlers();
		throw abortErr;
	};

	let boundServer: http.Server;
	try {
		if (mockMode) {
			bridgeState.mode = 'standby';
		} else if (externalAdminUrl) {
			if (!isLoopbackAdminUrl(externalAdminUrl)) {
				throw new Error('CHALDEA_GATEWAY_ADMIN_URL must be a loopback http:// URL');
			}
			const externalAdminToken = env.CHALDEA_GATEWAY_ADMIN_TOKEN?.trim() || null;
			bridgeState.mode = 'external';
			bridgeState.adminUrl = externalAdminUrl.replace(/\/+$/, '');
			bridgeState.adminToken = externalAdminToken;
			bridgeState.lastError = externalAdminToken
				? null
				: 'CHALDEA_GATEWAY_ADMIN_TOKEN is not configured for CHALDEA_GATEWAY_ADMIN_URL';
		} else if (!inferenceUrl) {
			bridgeState.mode = 'standby';
		} else {
			validateGatewayCredentials(env);
			const generation = ++childGeneration;
			let initialSpawnedChild: ChildProcess | null = null;
			let spawned: { child: ChildProcess; ready: ReadyPayload; adminToken: string };
			try {
				spawned = await spawnGatewayOnce(
					gatewayBin,
					env,
					readyTimeoutMs,
					gatewayShutdownGraceSecs,
					(child) => {
						initialSpawnedChild = child;
						inFlightChild = child;
						if (shuttingDown) {
							void terminateChild(child, 2_000);
						}
					}
				);
			} finally {
				if (initialSpawnedChild && inFlightChild === initialSpawnedChild) {
					inFlightChild = null;
				}
			}
			const { child, ready, adminToken } = spawned;
			activeChild = child;
			if (bootSignal) {
				throw new Error(`Aurora startup aborted by ${bootSignal}`);
			}
			bridgeState.mode = 'running';
			bridgeState.adminUrl = ready.admin_url;
			bridgeState.adminToken = adminToken;
			bridgeState.listenAddr = ready.listen_addr;
			bridgeState.lastError = null;
			bridgeState.nextRetryAt = null;
			attachPostBootWatcher(child, generation);
			logger.log(`[aurora] chaldea-gateway ready on ${ready.listen_addr}`);
		}

		if (bootSignal) {
			throw new Error(`Aurora startup aborted by ${bootSignal}`);
		}

		const handler =
			options.handler ??
			(await loadDefaultHandler(options.handlerModulePath ?? './build/handler.js'));

		if (bootSignal) {
			throw new Error(`Aurora startup aborted by ${bootSignal}`);
		}

		boundServer = http.createServer();
		httpServer = boundServer;
		const keepAliveSeconds = parseOptionalPositiveSeconds(
			'KEEP_ALIVE_TIMEOUT',
			env.KEEP_ALIVE_TIMEOUT,
			logger
		);
		if (keepAliveSeconds !== undefined) {
			boundServer.keepAliveTimeout = keepAliveSeconds * 1000;
		}
		const headersSeconds = parseOptionalPositiveSeconds(
			'HEADERS_TIMEOUT',
			env.HEADERS_TIMEOUT,
			logger
		);
		if (headersSeconds !== undefined) {
			boundServer.headersTimeout = headersSeconds * 1000;
		} else {
			boundServer.headersTimeout = Math.max(
				boundServer.headersTimeout,
				boundServer.keepAliveTimeout + 1000
			);
		}

		boundServer.on('request', (req, res) => {
			req.on('close', () => {
				if (httpDraining) {
					boundServer.closeIdleConnections();
				}
			});
			handler(req, res, () => {
				res.statusCode = 404;
				res.end();
			});
		});

		if (socketPath) {
			try {
				if (fs.lstatSync(socketPath).isSocket()) {
					await rm(socketPath);
				}
			} catch {
				// Socket path does not exist yet.
			}
		}

		if (bootSignal) {
			throw new Error(`Aurora startup aborted by ${bootSignal}`);
		}

		await new Promise<void>((resolve, reject) => {
			const onError = (err: Error) => {
				boundServer.off('listening', onListening);
				reject(err);
			};
			const onListening = () => {
				boundServer.off('error', onError);
				resolve();
			};
			boundServer.once('error', onError);
			boundServer.once('listening', onListening);
			if (socketPath) {
				boundServer.listen({ path: socketPath });
			} else {
				boundServer.listen({ host, port: requestedPort });
			}
		});
		httpListening = true;

		if (bootSignal) {
			throw new Error(`Aurora startup aborted by ${bootSignal}`);
		}
	} catch (err) {
		return await abortBoot(err);
	}

	const addr = boundServer.address();
	const boundPort = addr && typeof addr === 'object' ? (addr as AddressInfo).port : requestedPort;

	if (socketPath) {
		logger.log(`Listening on ${socketPath}`);
	} else {
		logger.log(`Listening on http://${host}:${boundPort}`);
	}

	const shutdown = (reason: 'SIGINT' | 'SIGTERM' = 'SIGTERM'): Promise<void> => {
		if (shutdownPromise) return shutdownPromise;
		shuttingDown = true;
		httpDraining = true;
		clearSupervisionTimers();
		resetBridgeState('shutting_down', 'Aurora is shutting down');

		const shutdownHttp = new Promise<void>((resolve) => {
			boundServer.closeIdleConnections();
			const forceTimer = setTimeout(() => {
				boundServer.closeAllConnections();
			}, shutdownTimeoutMs);
			forceTimer.unref?.();

			boundServer.close(() => {
				clearTimeout(forceTimer);
				httpListening = false;
				(process as NodeJS.EventEmitter).emit('sveltekit:shutdown', reason);
				resolve();
			});
		});

		const shutdownGateway = stopAllGatewayChildren(gatewayShutdownTimeoutMs);

		// Drain HTTP and stop chaldea-gateway in parallel so open SSE connections
		// never stall chaldea-gateway's graceful SQLite WAL truncation.
		// Keep signal handlers attached and idempotent until drain completes.
		shutdownPromise = Promise.all([shutdownHttp, shutdownGateway]).then(() => {
			removeSignalHandlers();
		});
		return shutdownPromise;
	};
	shutdownImpl = shutdown;

	return {
		server: boundServer,
		host,
		port: boundPort,
		socketPath,
		bridge,
		shutdown
	};
}

if (isDirectExecution()) {
	if (!isSupportedNodeVersion(process.versions.node)) {
		console.error(
			`[aurora] Node.js >= ${MIN_NODE_VERSION.join('.')} is required (found v${process.versions.node}). Upgrade Node.js to start Aurora.`
		);
		process.exit(1);
	}
	void startAuroraServer({ registerSignalHandlers: true }).catch((err) => {
		const message = err instanceof Error ? err.message : String(err);
		console.error(`[aurora] startup failed: ${message}`);
		process.exit(1);
	});
}
