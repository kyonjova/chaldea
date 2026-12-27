import assert from 'node:assert/strict';
import fs from 'node:fs';
import http from 'node:http';
import os from 'node:os';
import path from 'node:path';
import test from 'node:test';
import {
	GATEWAY_BRIDGE_SYMBOL,
	isLoopbackAdminUrl,
	startAuroraServer,
	type GatewayBridge,
	type HttpRequestHandler
} from './server.ts';

function readGlobalBridge(): GatewayBridge | undefined {
	return (globalThis as Record<PropertyKey, unknown>)[GATEWAY_BRIDGE_SYMBOL] as
		GatewayBridge | undefined;
}

function writeFakeGatewayScript(dir: string, name: string, body: string): string {
	const file = path.join(dir, name);
	const content = `#!${process.execPath}\n${body}\n`;
	fs.writeFileSync(file, content, { mode: 0o755 });
	fs.chmodSync(file, 0o755);
	return file;
}

async function waitForCondition(
	predicate: () => boolean,
	timeoutMs = 5_000,
	intervalMs = 20
): Promise<void> {
	const deadline = Date.now() + timeoutMs;
	while (Date.now() < deadline) {
		if (predicate()) return;
		await new Promise((resolve) => setTimeout(resolve, intervalMs));
	}
	throw new Error(`Condition not met within ${timeoutMs}ms`);
}

function makeTestHandler(): HttpRequestHandler {
	return (req, res, next) => {
		if (req.url === '/api/aurora/health') {
			res.statusCode = 200;
			res.setHeader('Content-Type', 'application/json');
			res.end(JSON.stringify({ ok: true }));
			return;
		}
		if (req.url === '/api/metrics/stream') {
			res.statusCode = 200;
			res.setHeader('Content-Type', 'text/event-stream');
			res.flushHeaders();
			res.write('event: ping\ndata: {}\n\n');
			// Keep open until client closes or server force-closes connections.
			return;
		}
		next();
	};
}

test('standby mode boots HTTP server without spawning gateway when UPLINK_INFERENCE_URL is unset', async () => {
	const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'aurora-server-standby-'));
	const marker = path.join(tmpDir, 'spawned');
	const bin = writeFakeGatewayScript(
		tmpDir,
		'fake-gw.mjs',
		`import fs from 'node:fs'; fs.writeFileSync(${JSON.stringify(marker)}, 'spawned');`
	);

	const instance = await startAuroraServer({
		env: {
			HOST: '127.0.0.1',
			PORT: '0',
			CHALDEA_GATEWAY_BIN: bin
		},
		handler: makeTestHandler(),
		registerSignalHandlers: false
	});

	try {
		assert.equal(fs.existsSync(marker), false, 'gateway must not spawn in standby mode');
		const bridge = readGlobalBridge();
		assert.ok(bridge, 'globalThis gateway bridge must be registered');
		const state = bridge.getState();
		assert.equal(state.mode, 'standby');
		assert.equal(state.adminUrl, null);
		assert.equal(state.adminToken, null);
		assert.equal(state.restartCount, 0);

		const healthRes = await fetch(`http://127.0.0.1:${instance.port}/api/aurora/health`);
		assert.equal(healthRes.status, 200);
		assert.deepEqual(await healthRes.json(), { ok: true });

		// Fallback `next()` handler returns 404 matching @sveltejs/adapter-node.
		const notFoundRes = await fetch(`http://127.0.0.1:${instance.port}/missing`);
		assert.equal(notFoundRes.status, 404);
	} finally {
		await instance.shutdown('SIGTERM');
		fs.rmSync(tmpDir, { recursive: true, force: true });
	}
});

test('external admin URL mode and AURORA_MOCK=1 skip spawning gateway', async () => {
	const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'aurora-server-ext-'));
	const marker = path.join(tmpDir, 'spawned');
	const bin = writeFakeGatewayScript(
		tmpDir,
		'fake-gw.mjs',
		`import fs from 'node:fs'; fs.writeFileSync(${JSON.stringify(marker)}, 'spawned');`
	);

	const extInstance = await startAuroraServer({
		env: {
			HOST: '127.0.0.1',
			PORT: '0',
			UPLINK_INFERENCE_URL: 'http://192.0.2.10:7979',
			UPLINK_INFERENCE_KEY: 'inf-key',
			CHALDEA_GATEWAY_ADMIN_URL: 'http://127.0.0.1:41234',
			CHALDEA_GATEWAY_ADMIN_TOKEN: 'ext-token-123',
			CHALDEA_GATEWAY_BIN: bin
		},
		handler: makeTestHandler(),
		registerSignalHandlers: false
	});
	try {
		assert.equal(fs.existsSync(marker), false);
		const state = readGlobalBridge()?.getState();
		assert.equal(state?.mode, 'external');
		assert.equal(state?.adminUrl, 'http://127.0.0.1:41234');
		assert.equal(state?.adminToken, 'ext-token-123');
	} finally {
		await extInstance.shutdown('SIGTERM');
	}

	const mockInstance = await startAuroraServer({
		env: {
			HOST: '127.0.0.1',
			PORT: '0',
			AURORA_MOCK: '1',
			UPLINK_INFERENCE_URL: 'http://192.0.2.10:7979',
			UPLINK_INFERENCE_KEY: 'inf-key',
			CHALDEA_GATEWAY_BIN: bin
		},
		handler: makeTestHandler(),
		registerSignalHandlers: false
	});
	try {
		assert.equal(fs.existsSync(marker), false);
		const state = readGlobalBridge()?.getState();
		assert.equal(state?.mode, 'standby');
	} finally {
		await mockInstance.shutdown('SIGTERM');
		fs.rmSync(tmpDir, { recursive: true, force: true });
	}
});

test('startup fails closed if child exits non-zero or emits invalid JSON before ready: true', async () => {
	const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'aurora-server-failclosed-'));
	const exitBin = writeFakeGatewayScript(tmpDir, 'fail-gw.mjs', `process.exit(42);`);
	const badJsonBin = writeFakeGatewayScript(
		tmpDir,
		'bad-json-gw.mjs',
		`import fs from 'node:fs'; fs.createWriteStream(null, { fd: 3 }).end('not-json\\n');`
	);

	try {
		await assert.rejects(
			() =>
				startAuroraServer({
					env: {
						HOST: '127.0.0.1',
						PORT: '0',
						UPLINK_INFERENCE_URL: 'http://192.0.2.10:7979',
						UPLINK_INFERENCE_KEY: 'inf-key',
						CHALDEA_GATEWAY_BIN: exitBin
					},
					handler: makeTestHandler(),
					readyTimeoutMs: 2_000,
					registerSignalHandlers: false
				}),
			/exited|ready/i
		);

		await assert.rejects(
			() =>
				startAuroraServer({
					env: {
						HOST: '127.0.0.1',
						PORT: '0',
						UPLINK_INFERENCE_URL: 'http://192.0.2.10:7979',
						UPLINK_INFERENCE_KEY: 'inf-key',
						CHALDEA_GATEWAY_BIN: badJsonBin
					},
					handler: makeTestHandler(),
					readyTimeoutMs: 2_000,
					registerSignalHandlers: false
				}),
			/invalid readiness JSON/i
		);
	} finally {
		fs.rmSync(tmpDir, { recursive: true, force: true });
	}
});

test('happy path: passes admin token via env only, reads fd 3 ready JSON, populates bridge, and serves HTTP', async () => {
	const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'aurora-server-happy-'));
	const inspectFile = path.join(tmpDir, 'inspect.json');
	const bin = writeFakeGatewayScript(
		tmpDir,
		'happy-gw.mjs',
		`
import fs from 'node:fs';
import http from 'node:http';

const token = process.env.CHALDEA_GATEWAY_ADMIN_TOKEN || '';
fs.writeFileSync(${JSON.stringify(inspectFile)}, JSON.stringify({
	argv: process.argv.slice(2),
	hasTokenInEnv: token.length >= 40,
	tokenInArgv: process.argv.some((a) => token && a.includes(token))
}));

const adminServer = http.createServer((req, res) => {
	if (req.headers['x-chaldea-admin-token'] !== token) {
		res.statusCode = 401;
		res.end(JSON.stringify({ error: 'unauthorized' }));
		return;
	}
	res.statusCode = 200;
	res.setHeader('Content-Type', 'application/json');
	res.end(JSON.stringify({ state: 'running' }));
});

adminServer.listen(0, '127.0.0.1', () => {
	const addr = adminServer.address();
	const payload = JSON.stringify({
		ready: true,
		admin_url: 'http://127.0.0.1:' + addr.port,
		listen_addr: '0.0.0.0:3001'
	}) + '\\n';
	const fd3 = fs.createWriteStream(null, { fd: 3 });
	fd3.end(payload);
});

process.on('SIGTERM', () => {
	adminServer.close(() => process.exit(0));
});
process.stdin.resume();
process.stdin.on('end', () => {
	adminServer.close(() => process.exit(0));
});
`
	);

	const instance = await startAuroraServer({
		env: {
			HOST: '127.0.0.1',
			PORT: '0',
			UPLINK_INFERENCE_URL: 'http://192.0.2.10:7979',
			UPLINK_INFERENCE_KEY: 'inf-key',
			CHALDEA_GATEWAY_BIN: bin
		},
		handler: makeTestHandler(),
		registerSignalHandlers: false
	});

	try {
		const inspected = JSON.parse(fs.readFileSync(inspectFile, 'utf8')) as {
			argv: string[];
			hasTokenInEnv: boolean;
			tokenInArgv: boolean;
		};
		assert.deepEqual(inspected.argv, ['serve', '--ready-fd', '3', '--lifecycle-stdin']);
		assert.equal(inspected.hasTokenInEnv, true);
		assert.equal(inspected.tokenInArgv, false, 'admin token must never appear in argv');

		const state = readGlobalBridge()?.getState();
		assert.ok(state);
		assert.equal(state.mode, 'running');
		assert.match(state.adminUrl ?? '', /^http:\/\/127\.0\.0\.1:\d+$/);
		assert.ok((state.adminToken ?? '').length >= 40);
		assert.equal(state.listenAddr, '0.0.0.0:3001');
		assert.equal(state.restartCount, 0);

		const adminRes = await fetch(`${state.adminUrl}/admin/status`, {
			headers: { 'X-Chaldea-Admin-Token': state.adminToken! }
		});
		assert.equal(adminRes.status, 200);
		assert.deepEqual(await adminRes.json(), { state: 'running' });

		const httpRes = await fetch(`http://127.0.0.1:${instance.port}/api/aurora/health`);
		assert.equal(httpRes.status, 200);
	} finally {
		await instance.shutdown('SIGTERM');
		fs.rmSync(tmpDir, { recursive: true, force: true });
	}
});

test('post-boot crash keeps :3000 alive, marks degraded, respawns with new ephemeral adminUrl and fresh token', async () => {
	const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'aurora-server-respawn-'));
	const countFile = path.join(tmpDir, 'starts.txt');
	const bin = writeFakeGatewayScript(
		tmpDir,
		'crash-once-gw.mjs',
		`
import fs from 'node:fs';
import http from 'node:http';

const prev = fs.existsSync(${JSON.stringify(countFile)})
	? Number(fs.readFileSync(${JSON.stringify(countFile)}, 'utf8'))
	: 0;
const attempt = prev + 1;
fs.writeFileSync(${JSON.stringify(countFile)}, String(attempt));

const adminServer = http.createServer((_req, res) => {
	res.statusCode = 200;
	res.end(JSON.stringify({ attempt }));
});

adminServer.listen(0, '127.0.0.1', () => {
	const addr = adminServer.address();
	const payload = JSON.stringify({
		ready: true,
		admin_url: 'http://127.0.0.1:' + addr.port,
		listen_addr: '0.0.0.0:3001'
	}) + '\\n';
	const fd3 = fs.createWriteStream(null, { fd: 3 });
	fd3.end(payload);
	if (attempt === 1) {
		setTimeout(() => {
			adminServer.close();
			process.exit(17);
		}, 80);
	}
});

process.on('SIGTERM', () => adminServer.close(() => process.exit(0)));
process.stdin.resume();
process.stdin.on('end', () => adminServer.close(() => process.exit(0)));
`
	);

	const instance = await startAuroraServer({
		env: {
			HOST: '127.0.0.1',
			PORT: '0',
			UPLINK_INFERENCE_URL: 'http://192.0.2.10:7979',
			UPLINK_INFERENCE_KEY: 'inf-key',
			CHALDEA_GATEWAY_BIN: bin
		},
		handler: makeTestHandler(),
		backoffBaseMs: 80,
		backoffMaxMs: 300,
		registerSignalHandlers: false
	});

	try {
		const bridge = readGlobalBridge()!;
		const initial = bridge.getState();
		assert.equal(initial.mode, 'running');
		assert.ok(initial.adminUrl);
		assert.ok(initial.adminToken);

		// Wait until child #1 crashes and bridge transitions to degraded.
		await waitForCondition(() => bridge.getState().mode === 'degraded', 3_000, 10);
		const degraded = bridge.getState();
		assert.equal(degraded.mode, 'degraded');
		assert.equal(degraded.adminUrl, null);
		assert.ok(degraded.lastError);

		// :3000 MUST remain alive while gateway is degraded.
		const midHealth = await fetch(`http://127.0.0.1:${instance.port}/api/aurora/health`);
		assert.equal(midHealth.status, 200);

		// Wait for respawn to reach running with a NEW ephemeral port and fresh admin token.
		await waitForCondition(
			() => bridge.getState().mode === 'running' && bridge.getState().restartCount >= 1,
			4_000,
			15
		);
		const recovered = bridge.getState();
		assert.equal(recovered.mode, 'running');
		assert.ok(recovered.adminUrl);
		assert.notEqual(
			recovered.adminUrl,
			initial.adminUrl,
			'respawn must publish new ephemeral port'
		);
		assert.notEqual(recovered.adminToken, initial.adminToken, 'respawn must mint fresh token');
		assert.equal(recovered.restartCount, 1);

		const checkRespawn = await fetch(`${recovered.adminUrl}/admin/status`);
		assert.deepEqual(await checkRespawn.json(), { attempt: 2 });
	} finally {
		await instance.shutdown('SIGTERM');
		fs.rmSync(tmpDir, { recursive: true, force: true });
	}
});

test('--lifecycle-stdin lifeline stays open while running and delivers EOF when closed', async () => {
	const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'aurora-server-lifeline-'));
	const eofMarker = path.join(tmpDir, 'stdin-eof.txt');
	const bin = writeFakeGatewayScript(
		tmpDir,
		'lifeline-gw.mjs',
		`
import fs from 'node:fs';
import http from 'node:http';

const adminServer = http.createServer((_req, res) => {
	res.statusCode = 200;
	res.end('{}');
});
adminServer.listen(0, '127.0.0.1', () => {
	const addr = adminServer.address();
	const fd3 = fs.createWriteStream(null, { fd: 3 });
	fd3.end(JSON.stringify({
		ready: true,
		admin_url: 'http://127.0.0.1:' + addr.port,
		listen_addr: '0.0.0.0:3001'
	}) + '\\n');
});

// Deliberately ignore SIGTERM so we verify stdin EOF triggers exit.
process.on('SIGTERM', () => {});
process.stdin.resume();
process.stdin.on('end', () => {
	fs.writeFileSync(${JSON.stringify(eofMarker)}, 'eof-received');
	adminServer.close(() => process.exit(0));
});
`
	);

	const instance = await startAuroraServer({
		env: {
			HOST: '127.0.0.1',
			PORT: '0',
			UPLINK_INFERENCE_URL: 'http://192.0.2.10:7979',
			UPLINK_INFERENCE_KEY: 'inf-key',
			CHALDEA_GATEWAY_BIN: bin
		},
		handler: makeTestHandler(),
		registerSignalHandlers: false
	});

	try {
		await new Promise((resolve) => setTimeout(resolve, 100));
		assert.equal(fs.existsSync(eofMarker), false, 'stdin must stay open while healthy');
		await instance.shutdown('SIGTERM');
		assert.equal(fs.existsSync(eofMarker), true, 'child must receive stdin EOF on shutdown');
	} finally {
		fs.rmSync(tmpDir, { recursive: true, force: true });
	}
});

test('parallel SIGTERM shutdown signals gateway immediately even with open SSE stream on :3000', async () => {
	const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'aurora-server-parallel-'));
	const sigtermTimeFile = path.join(tmpDir, 'gw-sigterm-ms.txt');
	const bin = writeFakeGatewayScript(
		tmpDir,
		'sigterm-gw.mjs',
		`
import fs from 'node:fs';
import http from 'node:http';

const adminServer = http.createServer((_req, res) => {
	res.statusCode = 200;
	res.end('{}');
});
adminServer.listen(0, '127.0.0.1', () => {
	const addr = adminServer.address();
	const fd3 = fs.createWriteStream(null, { fd: 3 });
	fd3.end(JSON.stringify({
		ready: true,
		admin_url: 'http://127.0.0.1:' + addr.port,
		listen_addr: '0.0.0.0:3001'
	}) + '\\n');
});

process.on('SIGTERM', () => {
	fs.writeFileSync(${JSON.stringify(sigtermTimeFile)}, String(Date.now()));
	adminServer.close(() => process.exit(0));
});
process.stdin.resume();
`
	);

	const instance = await startAuroraServer({
		env: {
			HOST: '127.0.0.1',
			PORT: '0',
			UPLINK_INFERENCE_URL: 'http://192.0.2.10:7979',
			UPLINK_INFERENCE_KEY: 'inf-key',
			CHALDEA_GATEWAY_BIN: bin
		},
		handler: makeTestHandler(),
		// Intentionally long HTTP drain timeout so sequential shutdown would take >= 4s.
		shutdownTimeoutMs: 4_000,
		registerSignalHandlers: false
	});

	let openSseReq: http.ClientRequest | undefined;
	let shutdownEventReason: string | null = null;
	const onSvelteKitShutdown = (reason: string) => {
		shutdownEventReason = reason;
	};
	(process as NodeJS.EventEmitter).on('sveltekit:shutdown', onSvelteKitShutdown);

	try {
		// Open a hanging SSE stream on :3000.
		openSseReq = await new Promise<http.ClientRequest>((resolve, reject) => {
			const req = http.get(`http://127.0.0.1:${instance.port}/api/metrics/stream`, (res) => {
				res.once('data', () => resolve(req));
				res.resume();
			});
			req.on('error', () => {});
			req.on('timeout', () => reject(new Error('SSE open timeout')));
		});

		const shutdownStartMs = Date.now();
		const shutdownPromise = instance.shutdown('SIGTERM');

		// Gateway MUST receive SIGTERM immediately (< 1s), long before the 4s HTTP shutdown timeout!
		await waitForCondition(() => fs.existsSync(sigtermTimeFile), 1_000, 15);
		const gwSigtermMs = Number(fs.readFileSync(sigtermTimeFile, 'utf8'));
		assert.ok(
			gwSigtermMs - shutdownStartMs < 1_000,
			`expected immediate parallel SIGTERM to gateway, delta=${gwSigtermMs - shutdownStartMs}ms`
		);

		// Close SSE client so HTTP server finishes closing promptly without waiting full 4s.
		openSseReq?.destroy();
		await shutdownPromise;
		assert.equal(shutdownEventReason, 'SIGTERM');
	} finally {
		(process as NodeJS.EventEmitter).off('sveltekit:shutdown', onSvelteKitShutdown);
		openSseReq?.destroy();
		fs.rmSync(tmpDir, { recursive: true, force: true });
	}
});

test('immediate exit right after fd 3 ready line is detected and respawns cleanly', async () => {
	const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'aurora-server-imm-exit-'));
	const countFile = path.join(tmpDir, 'starts.txt');
	const bin = writeFakeGatewayScript(
		tmpDir,
		'immediate-exit-gw.mjs',
		`
import fs from 'node:fs';
import http from 'node:http';

const prev = fs.existsSync(${JSON.stringify(countFile)})
	? Number(fs.readFileSync(${JSON.stringify(countFile)}, 'utf8'))
	: 0;
const attempt = prev + 1;
fs.writeFileSync(${JSON.stringify(countFile)}, String(attempt));

if (attempt === 1) {
	// Write ready line synchronously and exit immediately to exercise the ready-to-watcher gap.
	fs.writeSync(
		3,
		JSON.stringify({
			ready: true,
			admin_url: 'http://127.0.0.1:49999',
			listen_addr: '0.0.0.0:3001'
		}) + '\\n'
	);
	process.exit(19);
}

const adminServer = http.createServer((_req, res) => {
	res.statusCode = 200;
	res.end(JSON.stringify({ attempt }));
});
adminServer.listen(0, '127.0.0.1', () => {
	const addr = adminServer.address();
	const fd3 = fs.createWriteStream(null, { fd: 3 });
	fd3.end(
		JSON.stringify({
			ready: true,
			admin_url: 'http://127.0.0.1:' + addr.port,
			listen_addr: '0.0.0.0:3001'
		}) + '\\n'
	);
});
process.on('SIGTERM', () => adminServer.close(() => process.exit(0)));
process.stdin.resume();
process.stdin.on('end', () => adminServer.close(() => process.exit(0)));
`
	);

	const instance = await startAuroraServer({
		env: {
			HOST: '127.0.0.1',
			PORT: '0',
			UPLINK_INFERENCE_URL: 'http://192.0.2.10:7979',
			UPLINK_INFERENCE_KEY: 'inf-key',
			CHALDEA_GATEWAY_BIN: bin
		},
		handler: makeTestHandler(),
		backoffBaseMs: 50,
		backoffMaxMs: 200,
		registerSignalHandlers: false
	});

	try {
		const bridge = readGlobalBridge()!;
		await waitForCondition(
			() => bridge.getState().mode === 'running' && bridge.getState().restartCount >= 1,
			4_000,
			15
		);
		const recovered = bridge.getState();
		assert.equal(recovered.mode, 'running');
		assert.equal(recovered.restartCount, 1);
		assert.ok(recovered.adminUrl && recovered.adminUrl !== 'http://127.0.0.1:49999');
	} finally {
		await instance.shutdown('SIGTERM');
		fs.rmSync(tmpDir, { recursive: true, force: true });
	}
});

test('shutdown terminates and awaits an in-flight booting respawn child promptly', async () => {
	const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'aurora-server-inflight-'));
	const countFile = path.join(tmpDir, 'starts.txt');
	const respawnPidFile = path.join(tmpDir, 'respawn-pid.txt');
	const respawnTerminatedFile = path.join(tmpDir, 'respawn-terminated.txt');
	const bin = writeFakeGatewayScript(
		tmpDir,
		'inflight-respawn-gw.mjs',
		`
import fs from 'node:fs';
import http from 'node:http';

const prev = fs.existsSync(${JSON.stringify(countFile)})
	? Number(fs.readFileSync(${JSON.stringify(countFile)}, 'utf8'))
	: 0;
const attempt = prev + 1;
fs.writeFileSync(${JSON.stringify(countFile)}, String(attempt));

if (attempt === 1) {
	const adminServer = http.createServer((_req, res) => {
		res.statusCode = 200;
		res.end('{}');
	});
	adminServer.listen(0, '127.0.0.1', () => {
		const addr = adminServer.address();
		const fd3 = fs.createWriteStream(null, { fd: 3 });
		fd3.end(
			JSON.stringify({
				ready: true,
				admin_url: 'http://127.0.0.1:' + addr.port,
				listen_addr: '0.0.0.0:3001'
			}) + '\\n'
		);
		setTimeout(() => {
			adminServer.close();
			process.exit(17);
		}, 60);
	});
	process.stdin.resume();
} else {
	// Respawn attempt #2 intentionally stalls before writing to fd 3.
	fs.writeFileSync(${JSON.stringify(respawnPidFile)}, String(process.pid));
	const exitClean = () => {
		fs.writeFileSync(${JSON.stringify(respawnTerminatedFile)}, 'terminated');
		process.exit(0);
	};
	process.on('SIGTERM', exitClean);
	process.stdin.resume();
	process.stdin.on('end', exitClean);
	setInterval(() => {}, 10_000);
}
`
	);

	const instance = await startAuroraServer({
		env: {
			HOST: '127.0.0.1',
			PORT: '0',
			UPLINK_INFERENCE_URL: 'http://192.0.2.10:7979',
			UPLINK_INFERENCE_KEY: 'inf-key',
			CHALDEA_GATEWAY_BIN: bin
		},
		handler: makeTestHandler(),
		readyTimeoutMs: 15_000,
		backoffBaseMs: 50,
		backoffMaxMs: 200,
		registerSignalHandlers: false
	});

	try {
		// Wait until attempt #2 has spawned and is actively booting (before fd 3 ready).
		await waitForCondition(() => fs.existsSync(respawnPidFile), 4_000, 15);
		const respawnPid = Number(fs.readFileSync(respawnPidFile, 'utf8'));
		assert.ok(Number.isInteger(respawnPid) && respawnPid > 0);

		const shutdownStart = Date.now();
		await instance.shutdown('SIGTERM');
		const elapsedMs = Date.now() - shutdownStart;

		assert.ok(
			elapsedMs < 3_000,
			`shutdown must terminate in-flight respawn promptly, took ${elapsedMs}ms`
		);
		assert.equal(
			fs.existsSync(respawnTerminatedFile),
			true,
			'in-flight booting respawn child must be terminated during shutdown'
		);
		assert.throws(
			() => process.kill(respawnPid, 0),
			'in-flight respawn process must not remain alive after shutdown'
		);
	} finally {
		await instance.shutdown('SIGTERM');
		fs.rmSync(tmpDir, { recursive: true, force: true });
	}
});

test('missing gateway binary (ENOENT) fails fast without waiting for terminateChild grace timeout', async () => {
	const startedAt = Date.now();
	await assert.rejects(
		() =>
			startAuroraServer({
				env: {
					HOST: '127.0.0.1',
					PORT: '0',
					UPLINK_INFERENCE_URL: 'http://192.0.2.10:7979',
					UPLINK_INFERENCE_KEY: 'inf-key',
					CHALDEA_GATEWAY_BIN: '/nonexistent-chaldea-gateway-bin-enoent'
				},
				handler: makeTestHandler(),
				readyTimeoutMs: 5_000,
				registerSignalHandlers: false
			}),
		/failed to spawn chaldea-gateway/i
	);
	const elapsedMs = Date.now() - startedAt;
	assert.ok(elapsedMs < 800, `ENOENT spawn failure must reject fast, took ${elapsedMs}ms`);
});

test('isLoopbackAdminUrl rejects credentials, query, hash, and non-root paths', async () => {
	assert.equal(isLoopbackAdminUrl('http://127.0.0.1:41000'), true);
	assert.equal(isLoopbackAdminUrl('http://127.0.0.1:41000/'), true);
	assert.equal(isLoopbackAdminUrl('http://[::1]:41000'), true);
	assert.equal(isLoopbackAdminUrl('http://localhost:41000'), true);

	for (const bad of [
		'https://127.0.0.1:41000',
		'http://user:pass@127.0.0.1:41000',
		'http://user@127.0.0.1:41000',
		'http://127.0.0.1:41000/admin',
		'http://127.0.0.1:41000?x=1',
		'http://127.0.0.1:41000#frag',
		'http://127.0.0.1:41000?',
		'http://192.0.2.10:41000'
	]) {
		assert.equal(isLoopbackAdminUrl(bad), false, `expected rejection for '${bad}'`);
	}

	await assert.rejects(
		() =>
			startAuroraServer({
				env: {
					HOST: '127.0.0.1',
					PORT: '0',
					CHALDEA_GATEWAY_ADMIN_URL: 'http://user:pass@127.0.0.1:41234'
				},
				handler: makeTestHandler(),
				registerSignalHandlers: false
			}),
		/loopback http:\/\/ URL/i
	);
});

test('KEEP_ALIVE_TIMEOUT clamps headersTimeout when HEADERS_TIMEOUT is unset', async () => {
	const instance = await startAuroraServer({
		env: {
			HOST: '127.0.0.1',
			PORT: '0',
			KEEP_ALIVE_TIMEOUT: '90'
		},
		handler: makeTestHandler(),
		registerSignalHandlers: false
	});
	try {
		assert.equal(instance.server.keepAliveTimeout, 90_000);
		assert.ok(
			instance.server.headersTimeout >= 91_000,
			`expected headersTimeout >= 91000, got ${instance.server.headersTimeout}`
		);
	} finally {
		await instance.shutdown('SIGTERM');
	}
});

test('SOCKET_PATH does not unlink symlinks or zero-byte regular files', async () => {
	const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'aurora-server-sock-'));
	const regularFile = path.join(tmpDir, 'keep-me');
	const symlinkPath = path.join(tmpDir, 'sock-link');
	fs.writeFileSync(regularFile, '');
	fs.symlinkSync(regularFile, symlinkPath);

	try {
		await assert.rejects(
			() =>
				startAuroraServer({
					env: {
						SOCKET_PATH: symlinkPath
					},
					handler: makeTestHandler(),
					registerSignalHandlers: false
				}),
			/EADDRINUSE/
		);
		assert.equal(fs.lstatSync(symlinkPath).isSymbolicLink(), true, 'symlink must not be unlinked');
		assert.equal(fs.existsSync(regularFile), true, 'target regular file must remain intact');
	} finally {
		fs.rmSync(tmpDir, { recursive: true, force: true });
	}
});
