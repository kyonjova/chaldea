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

export type GatewayBridgeMode = 'running' | 'degraded' | 'standby' | 'external';

export interface GatewayBridgeState {
	mode: GatewayBridgeMode;
	adminUrl: string | null;
	adminToken: string | null;
	listenAddr: string | null;
	lastError: string | null;
	restartCount: number;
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
const SERVER_DIR = path.dirname(fileURLToPath(import.meta.url));

function isTruthyEnv(value: string | undefined): boolean {
	const v = (value ?? '').trim().toLowerCase();
	return v === '1' || v === 'true' || v === 'yes';
}

function parsePositiveSeconds(value: string | undefined): number | undefined {
	const trimmed = value?.trim();
	if (!trimmed || !/^\d+$/.test(trimmed)) return undefined;
	const parsed = Number.parseInt(trimmed, 10);
	return Number.isFinite(parsed) && parsed >= 0 ? parsed : undefined;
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
	const direct = explicitBin?.trim() || env.CHALDEA_GATEWAY_BIN?.trim();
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
		const finish = () => {
			if (settled) return;
			settled = true;
			if (killTimer) clearTimeout(killTimer);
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
					// Ignore already-exited child.
				}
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
	onSpawn?: (child: ChildProcess) => void
): Promise<{ child: ChildProcess; ready: ReadyPayload; adminToken: string }> {
	return new Promise((resolve, reject) => {
		const adminToken = crypto.randomBytes(32).toString('base64url');
		const childEnv: NodeJS.ProcessEnv = {
			...env,
			CHALDEA_GATEWAY_ADMIN_TOKEN: adminToken
		};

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

		const cleanupListeners = () => {
			clearTimeout(timer);
			readyStream.off('data', onData);
			readyStream.off('end', onEnd);
			readyStream.off('error', onStreamError);
			child.off('exit', onExitBeforeReady);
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

		const onEnd = () => {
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
			const exitDetail =
				child.signalCode !== null
					? ` (signal ${child.signalCode})`
					: child.exitCode !== null
						? ` (exit code ${child.exitCode})`
						: '';
			fail(new Error(`chaldea-gateway closed fd 3 before signaling ready${exitDetail}`));
		};

		const onStreamError = (err: Error) => {
			fail(new Error(`chaldea-gateway readiness pipe error: ${err.message}`));
		};

		const onExitBeforeReady = (code: number | null, signal: NodeJS.Signals | null) => {
			const detail = signal ? `signal ${signal}` : `code ${code ?? 'unknown'}`;
			fail(new Error(`chaldea-gateway exited before signaling ready (${detail})`));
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
		child.once('exit', onExitBeforeReady);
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
	const envShutdownSecs = parsePositiveSeconds(env.SHUTDOWN_TIMEOUT);
	const shutdownTimeoutMs =
		options.shutdownTimeoutMs ?? (envShutdownSecs !== undefined ? envShutdownSecs * 1000 : 30_000);
	const gatewayShutdownTimeoutMs = options.gatewayShutdownTimeoutMs ?? 28_000;

	const socketPath = options.socketPath ?? (env.SOCKET_PATH?.trim() || false);
	const host = options.host ?? (env.HOST?.trim() || '0.0.0.0');
	const parsedEnvPort = env.PORT !== undefined ? Number.parseInt(env.PORT, 10) : 3000;
	const requestedPort =
		options.port ?? (socketPath ? 0 : Number.isFinite(parsedEnvPort) ? parsedEnvPort : 3000);

	const mockMode = isTruthyEnv(env.AURORA_MOCK);
	const externalAdminUrl = env.CHALDEA_GATEWAY_ADMIN_URL?.trim() || '';
	const inferenceUrl = env.UPLINK_INFERENCE_URL?.trim() || '';

	const bridgeState: GatewayBridgeState = {
		mode: 'standby',
		adminUrl: null,
		adminToken: null,
		listenAddr: null,
		lastError: null,
		restartCount: 0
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

	const clearSupervisionTimers = () => {
		if (respawnTimer) {
			clearTimeout(respawnTimer);
			respawnTimer = null;
		}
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
			bridgeState.mode = 'degraded';
			bridgeState.adminUrl = null;
			bridgeState.adminToken = null;
			bridgeState.listenAddr = null;
			bridgeState.lastError = errorMsg;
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

		respawnTimer = setTimeout(() => {
			respawnTimer = null;
			if (shuttingDown) return;

			const generation = ++childGeneration;
			let spawnedChild: ChildProcess | null = null;
			void spawnGatewayOnce(gatewayBin, env, readyTimeoutMs, (child) => {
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
					bridgeState.mode = 'degraded';
					bridgeState.adminUrl = null;
					bridgeState.adminToken = null;
					bridgeState.listenAddr = null;
					bridgeState.lastError = message;
					logger.warn(`[aurora] chaldea-gateway respawn failed: ${message}`);
					scheduleRespawn();
				});
		}, delayMs);
		respawnTimer.unref?.();
	};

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
		const generation = ++childGeneration;
		const { child, ready, adminToken } = await spawnGatewayOnce(gatewayBin, env, readyTimeoutMs);
		activeChild = child;
		bridgeState.mode = 'running';
		bridgeState.adminUrl = ready.admin_url;
		bridgeState.adminToken = adminToken;
		bridgeState.listenAddr = ready.listen_addr;
		bridgeState.lastError = null;
		attachPostBootWatcher(child, generation);
		logger.log(`[aurora] chaldea-gateway ready on ${ready.listen_addr}`);
	}

	let handler: HttpRequestHandler;
	try {
		handler =
			options.handler ??
			(await loadDefaultHandler(options.handlerModulePath ?? './build/handler.js'));
	} catch (err) {
		shuttingDown = true;
		clearSupervisionTimers();
		await stopAllGatewayChildren(2_000);
		throw err;
	}

	const httpServer = http.createServer();
	const keepAliveSeconds = parsePositiveSeconds(env.KEEP_ALIVE_TIMEOUT);
	if (keepAliveSeconds !== undefined) {
		httpServer.keepAliveTimeout = keepAliveSeconds * 1000;
	}
	const headersSeconds = parsePositiveSeconds(env.HEADERS_TIMEOUT);
	if (headersSeconds !== undefined) {
		httpServer.headersTimeout = headersSeconds * 1000;
	} else {
		httpServer.headersTimeout = Math.max(
			httpServer.headersTimeout,
			httpServer.keepAliveTimeout + 1000
		);
	}

	let httpDraining = false;
	httpServer.on('request', (req, res) => {
		req.on('close', () => {
			if (httpDraining) {
				httpServer.closeIdleConnections();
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

	try {
		await new Promise<void>((resolve, reject) => {
			const onError = (err: Error) => {
				httpServer.off('listening', onListening);
				reject(err);
			};
			const onListening = () => {
				httpServer.off('error', onError);
				resolve();
			};
			httpServer.once('error', onError);
			httpServer.once('listening', onListening);
			if (socketPath) {
				httpServer.listen({ path: socketPath });
			} else {
				httpServer.listen({ host, port: requestedPort });
			}
		});
	} catch (err) {
		shuttingDown = true;
		clearSupervisionTimers();
		await stopAllGatewayChildren(2_000);
		throw err;
	}

	const addr = httpServer.address();
	const boundPort = addr && typeof addr === 'object' ? (addr as AddressInfo).port : requestedPort;

	if (socketPath) {
		logger.log(`Listening on ${socketPath}`);
	} else {
		logger.log(`Listening on http://${host}:${boundPort}`);
	}

	const onSigTerm = () => {
		void shutdown('SIGTERM');
	};
	const onSigInt = () => {
		void shutdown('SIGINT');
	};

	const shutdown = (reason: 'SIGINT' | 'SIGTERM' = 'SIGTERM'): Promise<void> => {
		if (shutdownPromise) return shutdownPromise;
		shuttingDown = true;
		httpDraining = true;
		clearSupervisionTimers();
		if (options.registerSignalHandlers) {
			process.off('SIGTERM', onSigTerm);
			process.off('SIGINT', onSigInt);
		}

		const shutdownHttp = new Promise<void>((resolve) => {
			httpServer.closeIdleConnections();
			const forceTimer = setTimeout(() => {
				httpServer.closeAllConnections();
			}, shutdownTimeoutMs);
			forceTimer.unref?.();

			httpServer.close(() => {
				clearTimeout(forceTimer);
				(process as NodeJS.EventEmitter).emit('sveltekit:shutdown', reason);
				resolve();
			});
		});

		const shutdownGateway = stopAllGatewayChildren(gatewayShutdownTimeoutMs);

		// Drain HTTP and stop chaldea-gateway in parallel so open SSE connections
		// never stall chaldea-gateway's graceful SQLite WAL truncation.
		shutdownPromise = Promise.all([shutdownHttp, shutdownGateway]).then(() => {});
		return shutdownPromise;
	};

	if (options.registerSignalHandlers) {
		process.on('SIGTERM', onSigTerm);
		process.on('SIGINT', onSigInt);
	}

	return {
		server: httpServer,
		host,
		port: boundPort,
		socketPath,
		bridge,
		shutdown
	};
}

if (import.meta.main) {
	void startAuroraServer({ registerSignalHandlers: true }).catch((err) => {
		const message = err instanceof Error ? err.message : String(err);
		console.error(`[aurora] startup failed: ${message}`);
		process.exit(1);
	});
}
