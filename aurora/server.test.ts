import assert from 'node:assert/strict';
import fs from 'node:fs';
import http from 'node:http';
import os from 'node:os';
import path from 'node:path';
import test from 'node:test';
import { fileURLToPath } from 'node:url';
import {
	buildGatewayChildEnv,
	GATEWAY_BRIDGE_SYMBOL,
	isDirectExecution,
	isLoopbackAdminUrl,
	isSupportedNodeVersion,
	parsePort,
	parsePositiveSeconds,
	resolveGatewayDataDir,
	resolveGatewayShutdownGraceSecs,
	resolveGatewayShutdownTimeoutMs,
	startAuroraServer,
	validateGatewayCredentials,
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

test('external admin URL mode skips spawning gateway and publishes external bridge state', async () => {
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
		fs.rmSync(tmpDir, { recursive: true, force: true });
	}
});

test('AURORA_MOCK=1 skips spawning gateway and stays in standby mode', async () => {
	const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'aurora-server-mock-'));
	const marker = path.join(tmpDir, 'spawned');
	const bin = writeFakeGatewayScript(
		tmpDir,
		'fake-gw.mjs',
		`import fs from 'node:fs'; fs.writeFileSync(${JSON.stringify(marker)}, 'spawned');`
	);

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
		assert.ok(
			typeof degraded.nextRetryAt === 'number' && degraded.nextRetryAt >= Date.now() - 1_000,
			`expected numeric nextRetryAt while degraded, got ${String(degraded.nextRetryAt)}`
		);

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
		assert.equal(recovered.nextRetryAt, null, 'nextRetryAt must clear on respawn adopt');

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

test('immediate exit right after fd 3 ready payload (both with and without trailing newline) succeeds and respawns deterministically', async () => {
	for (const trailingNewline of [true, false]) {
		const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'aurora-server-imm-exit-'));
		const countFile = path.join(tmpDir, 'starts.txt');
		const suffix = trailingNewline ? '\\n' : '';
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
	// Write ready payload synchronously and exit immediately; Node may emit child 'exit'
	// before draining fd 3, and without a trailing newline parsing happens on fd 3 EOF.
	fs.writeSync(
		3,
		JSON.stringify({
			ready: true,
			admin_url: 'http://127.0.0.1:49999',
			listen_addr: '0.0.0.0:3001'
		}) + '${suffix}'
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
	}
});

test('startup rejects on ready timeout and terminates the stalled gateway child', async () => {
	const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'aurora-server-ready-timeout-'));
	const pidFile = path.join(tmpDir, 'pid.txt');
	const bin = writeFakeGatewayScript(
		tmpDir,
		'stalled-gw.mjs',
		`
import fs from 'node:fs';
fs.writeFileSync(${JSON.stringify(pidFile)}, String(process.pid));
process.on('SIGTERM', () => process.exit(0));
process.stdin.resume();
setInterval(() => {}, 10_000);
`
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
						CHALDEA_GATEWAY_BIN: bin
					},
					handler: makeTestHandler(),
					readyTimeoutMs: 180,
					registerSignalHandlers: false
				}),
			/did not signal readiness within 180ms/
		);

		assert.equal(fs.existsSync(pidFile), true, 'child should have started before timing out');
		const childPid = Number(fs.readFileSync(pidFile, 'utf8'));
		assert.throws(
			() => process.kill(childPid, 0),
			'stalled child must be terminated after readiness timeout'
		);
	} finally {
		fs.rmSync(tmpDir, { recursive: true, force: true });
	}
});

test('bare-metal startup with UPLINK_INFERENCE_URL and no AURORA_DATA_DIR injects default CHALDEA_GATEWAY_DATA_DIR and strips unrelated secrets', async () => {
	const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'aurora-server-env-allowlist-'));
	const envDumpFile = path.join(tmpDir, 'child-env.json');
	const bin = writeFakeGatewayScript(
		tmpDir,
		'env-check-gw.mjs',
		`
import fs from 'node:fs';
import http from 'node:http';

if (!process.env.CHALDEA_GATEWAY_DATA_DIR) {
	process.stderr.write('Missing CHALDEA_GATEWAY_DATA_DIR\\n');
	process.exit(2);
}
fs.writeFileSync(${JSON.stringify(envDumpFile)}, JSON.stringify(process.env));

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
			UPLINK_INFERENCE_KEY: 'inf-key-only',
			UPLINK_API_KEY: 'api-key-sep-check',
			CHALDEA_GATEWAY_BIN: bin,
			CHALDEA_GATEWAY_MODEL_PREFIX: 'spark/',
			CHALDEA_GATEWAY_USAGE_RETENTION_DAYS: '180',
			CHALDEA_GATEWAY_CA_CERT: '/certs/ca.pem',
			NODE_EXTRA_CA_CERTS: '/certs/node-ca.pem',
			RUST_LOG: 'info',
			// Secrets that MUST NOT leak into chaldea-gateway child env:
			AURORA_NUT_USER: 'nut-secret-user',
			AURORA_NUT_PASSWORD: 'nut-secret-password',
			AURORA_SESSION_SECRET: '0123456789abcdef0123456789abcdef',
			AURORA_ADMIN_PASSWORD: 'operator-admin-password',
			AURORA_ADMIN_EMAIL: 'ops@chaldea.local',
			UNRELATED_THIRD_PARTY_TOKEN: 'must-not-leak'
		},
		handler: makeTestHandler(),
		registerSignalHandlers: false
	});

	try {
		const childEnv = JSON.parse(fs.readFileSync(envDumpFile, 'utf8')) as Record<string, string>;
		assert.equal(childEnv.CHALDEA_GATEWAY_DATA_DIR, path.resolve(process.cwd(), '.data'));
		assert.equal(childEnv.UPLINK_INFERENCE_URL, 'http://192.0.2.10:7979');
		assert.equal(childEnv.UPLINK_INFERENCE_KEY, 'inf-key-only');
		assert.equal(childEnv.UPLINK_API_KEY, undefined);
		assert.equal(childEnv.CHALDEA_GATEWAY_MODEL_PREFIX, 'spark/');
		assert.equal(childEnv.CHALDEA_GATEWAY_USAGE_RETENTION_DAYS, '180');
		assert.equal(childEnv.CHALDEA_GATEWAY_CA_CERT, '/certs/ca.pem');
		assert.equal(childEnv.NODE_EXTRA_CA_CERTS, '/certs/node-ca.pem');
		assert.equal(childEnv.RUST_LOG, 'info');
		assert.ok((childEnv.CHALDEA_GATEWAY_ADMIN_TOKEN ?? '').length >= 40);

		for (const forbidden of [
			'UPLINK_API_KEY',
			'AURORA_NUT_USER',
			'AURORA_NUT_PASSWORD',
			'AURORA_SESSION_SECRET',
			'AURORA_ADMIN_PASSWORD',
			'AURORA_ADMIN_EMAIL',
			'UNRELATED_THIRD_PARTY_TOKEN'
		]) {
			assert.equal(
				forbidden in childEnv,
				false,
				`gateway child env must not inherit '${forbidden}'`
			);
		}
	} finally {
		await instance.shutdown('SIGTERM');
		fs.rmSync(tmpDir, { recursive: true, force: true });
	}
});

test('CHALDEA_GATEWAY_SHUTDOWN_GRACE_SECS governs parent SIGKILL timeout and defaults/clamps safely', async () => {
	assert.equal(resolveGatewayShutdownGraceSecs({}), 25);
	assert.equal(resolveGatewayShutdownGraceSecs({ CHALDEA_GATEWAY_SHUTDOWN_GRACE_SECS: '0' }), 25);
	assert.equal(resolveGatewayShutdownGraceSecs({ CHALDEA_GATEWAY_SHUTDOWN_GRACE_SECS: 'abc' }), 25);
	assert.equal(
		resolveGatewayShutdownGraceSecs({ CHALDEA_GATEWAY_SHUTDOWN_GRACE_SECS: '999' }),
		300
	);

	assert.equal(resolveGatewayShutdownTimeoutMs({}), 31_000);
	assert.equal(
		resolveGatewayShutdownTimeoutMs({ CHALDEA_GATEWAY_SHUTDOWN_GRACE_SECS: '1' }),
		7_000
	);
	assert.equal(
		resolveGatewayShutdownTimeoutMs({ CHALDEA_GATEWAY_SHUTDOWN_GRACE_SECS: '10' }),
		16_000
	);
	assert.equal(
		resolveGatewayShutdownTimeoutMs({ CHALDEA_GATEWAY_SHUTDOWN_GRACE_SECS: '999' }),
		306_000
	);

	// buildGatewayChildEnv always writes normalized clamped grace seconds so child and parent agree.
	assert.equal(buildGatewayChildEnv({}, 'tok').CHALDEA_GATEWAY_SHUTDOWN_GRACE_SECS, '25');
	assert.equal(
		buildGatewayChildEnv({ CHALDEA_GATEWAY_SHUTDOWN_GRACE_SECS: '0' }, 'tok')
			.CHALDEA_GATEWAY_SHUTDOWN_GRACE_SECS,
		'25'
	);
	assert.equal(
		buildGatewayChildEnv({ CHALDEA_GATEWAY_SHUTDOWN_GRACE_SECS: 'abc' }, 'tok')
			.CHALDEA_GATEWAY_SHUTDOWN_GRACE_SECS,
		'25'
	);
	assert.equal(
		buildGatewayChildEnv({ CHALDEA_GATEWAY_SHUTDOWN_GRACE_SECS: '999' }, 'tok')
			.CHALDEA_GATEWAY_SHUTDOWN_GRACE_SECS,
		'300'
	);
	assert.equal(
		buildGatewayChildEnv({ CHALDEA_GATEWAY_SHUTDOWN_GRACE_SECS: '45' }, 'tok')
			.CHALDEA_GATEWAY_SHUTDOWN_GRACE_SECS,
		'45'
	);

	const warnings: string[] = [];
	const logger = {
		log: () => {},
		warn: (msg: string) => warnings.push(msg),
		error: () => {}
	};
	assert.equal(
		resolveGatewayShutdownTimeoutMs({ CHALDEA_GATEWAY_SHUTDOWN_GRACE_SECS: '0' }, logger),
		31_000
	);
	assert.equal(
		resolveGatewayShutdownTimeoutMs({ CHALDEA_GATEWAY_SHUTDOWN_GRACE_SECS: '15s' }, logger),
		31_000
	);
	assert.equal(warnings.length, 2);

	// End-to-end: gateway ignores SIGTERM & stdin EOF; parent SIGKILLs after (1 + 6)s = 7s.
	const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'aurora-server-grace-'));
	const pidFile = path.join(tmpDir, 'pid.txt');
	const bin = writeFakeGatewayScript(
		tmpDir,
		'stubborn-gw.mjs',
		`
import fs from 'node:fs';
import http from 'node:http';

fs.writeFileSync(${JSON.stringify(pidFile)}, String(process.pid));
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
});
// Ignore SIGTERM and stdin EOF so only parent SIGKILL terminates the process.
process.on('SIGTERM', () => {});
process.stdin.resume();
setInterval(() => {}, 10_000);
`
	);

	const instance = await startAuroraServer({
		env: {
			HOST: '127.0.0.1',
			PORT: '0',
			UPLINK_INFERENCE_URL: 'http://192.0.2.10:7979',
			UPLINK_INFERENCE_KEY: 'inf-key',
			CHALDEA_GATEWAY_BIN: bin,
			CHALDEA_GATEWAY_SHUTDOWN_GRACE_SECS: '1'
		},
		handler: makeTestHandler(),
		shutdownTimeoutMs: 500,
		registerSignalHandlers: false
	});

	try {
		const childPid = Number(fs.readFileSync(pidFile, 'utf8'));
		const startedAt = Date.now();
		await instance.shutdown('SIGTERM');
		const elapsedMs = Date.now() - startedAt;

		assert.ok(
			elapsedMs >= 6_500 && elapsedMs < 11_000,
			`expected SIGKILL around 7000ms (1s grace + 6s buffer), took ${elapsedMs}ms`
		);
		assert.throws(() => process.kill(childPid, 0), 'stubborn child must be SIGKILLed');
	} finally {
		fs.rmSync(tmpDir, { recursive: true, force: true });
	}
});

test('respawn backoff grows exponentially and resets after healthyResetMs', async () => {
	const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'aurora-server-backoff-'));
	const logFile = path.join(tmpDir, 'spawns.log');
	const bin = writeFakeGatewayScript(
		tmpDir,
		'backoff-gw.mjs',
		`
import fs from 'node:fs';
import http from 'node:http';

const lines = fs.existsSync(${JSON.stringify(logFile)})
	? fs.readFileSync(${JSON.stringify(logFile)}, 'utf8').trim().split('\\n').filter(Boolean)
	: [];
const attempt = lines.length + 1;
fs.appendFileSync(${JSON.stringify(logFile)}, attempt + ':' + Date.now() + '\\n');

if (attempt === 1) {
	// Initial boot succeeds, then crashes immediately.
	fs.writeSync(
		3,
		JSON.stringify({
			ready: true,
			admin_url: 'http://127.0.0.1:49991',
			listen_addr: '0.0.0.0:3001'
		}) + '\\n'
	);
	process.exit(11);
}

if (attempt === 2 || attempt === 3) {
	// Respawn failures grow backoff: failure #1 -> 80ms, #2 -> 160ms, #3 -> 320ms.
	process.exit(12);
}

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
	if (attempt === 4) {
		// Stay healthy past healthyResetMs (250ms), then crash so backoff resets to 80ms.
		setTimeout(() => {
			adminServer.close();
			process.exit(13);
		}, 360);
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
		backoffMaxMs: 400,
		healthyResetMs: 250,
		registerSignalHandlers: false
	});

	try {
		const bridge = readGlobalBridge()!;
		await waitForCondition(
			() => bridge.getState().mode === 'running' && bridge.getState().restartCount >= 2,
			5_000,
			15
		);

		const timestamps = fs
			.readFileSync(logFile, 'utf8')
			.trim()
			.split('\n')
			.map((line) => Number(line.split(':')[1]));
		assert.equal(timestamps.length, 5);

		const gap2To3 = timestamps[2] - timestamps[1];
		const gap3To4 = timestamps[3] - timestamps[2];
		// Attempt 4 exited 360ms after spawn; attempt 5 should spawn ~80ms after that exit (~440ms after attempt 4 spawn).
		const postResetDelay = timestamps[4] - (timestamps[3] + 360);

		assert.ok(
			gap3To4 >= 220,
			`expected exponential backoff before attempt 4 (>=220ms), got ${gap3To4}ms (gap2To3=${gap2To3}ms)`
		);
		assert.ok(
			gap3To4 > gap2To3,
			`expected backoff growth (gap3To4=${gap3To4}ms > gap2To3=${gap2To3}ms)`
		);
		assert.ok(
			postResetDelay < 220,
			`expected backoff reset back toward 80ms after healthyResetMs, got ~${postResetDelay}ms`
		);
	} finally {
		await instance.shutdown('SIGTERM');
		fs.rmSync(tmpDir, { recursive: true, force: true });
	}
});

test('startup rollback stops spawned gateway and clears bridgeState when handler import or HTTP listen fails', async () => {
	const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'aurora-server-rollback-'));
	const makeRunningGateway = (pidFile: string) =>
		writeFakeGatewayScript(
			tmpDir,
			path.basename(pidFile) + '-gw.mjs',
			`
import fs from 'node:fs';
import http from 'node:http';
fs.writeFileSync(${JSON.stringify(pidFile)}, String(process.pid));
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
});
process.on('SIGTERM', () => adminServer.close(() => process.exit(0)));
process.stdin.resume();
process.stdin.on('end', () => adminServer.close(() => process.exit(0)));
`
		);

	// Case 1: handler module import fails after gateway spawned.
	const importPidFile = path.join(tmpDir, 'import-fail.pid');
	const importBin = makeRunningGateway(importPidFile);
	try {
		await assert.rejects(() =>
			startAuroraServer({
				env: {
					HOST: '127.0.0.1',
					PORT: '0',
					UPLINK_INFERENCE_URL: 'http://192.0.2.10:7979',
					UPLINK_INFERENCE_KEY: 'inf-key',
					CHALDEA_GATEWAY_BIN: importBin
				},
				handlerModulePath: path.join(tmpDir, 'does-not-exist-handler.mjs'),
				registerSignalHandlers: false
			})
		);
		const importPid = Number(fs.readFileSync(importPidFile, 'utf8'));
		assert.throws(
			() => process.kill(importPid, 0),
			'gateway child must stop on handler load failure'
		);
		const afterImportFail = readGlobalBridge()?.getState();
		assert.equal(afterImportFail?.mode, 'degraded');
		assert.equal(afterImportFail?.adminUrl, null);
		assert.equal(afterImportFail?.adminToken, null);

		// Case 2: HTTP server listen fails (EADDRINUSE) after gateway spawned.
		const blocker = http.createServer();
		await new Promise<void>((resolve) => blocker.listen(0, '127.0.0.1', resolve));
		const busyPort = (blocker.address() as { port: number }).port;
		const listenPidFile = path.join(tmpDir, 'listen-fail.pid');
		const listenBin = makeRunningGateway(listenPidFile);

		try {
			await assert.rejects(
				() =>
					startAuroraServer({
						env: {
							HOST: '127.0.0.1',
							PORT: String(busyPort),
							UPLINK_INFERENCE_URL: 'http://192.0.2.10:7979',
							UPLINK_INFERENCE_KEY: 'inf-key',
							CHALDEA_GATEWAY_BIN: listenBin
						},
						handler: makeTestHandler(),
						registerSignalHandlers: false
					}),
				/EADDRINUSE/
			);
			const listenPid = Number(fs.readFileSync(listenPidFile, 'utf8'));
			assert.throws(() => process.kill(listenPid, 0), 'gateway child must stop on listen failure');
			const afterListenFail = readGlobalBridge()?.getState();
			assert.equal(afterListenFail?.mode, 'degraded');
			assert.equal(afterListenFail?.adminUrl, null);
			assert.equal(afterListenFail?.adminToken, null);
		} finally {
			await new Promise<void>((resolve) => blocker.close(() => resolve()));
		}
	} finally {
		fs.rmSync(tmpDir, { recursive: true, force: true });
	}
});

test('shutdown synchronously clears bridgeState (mode, adminUrl, adminToken, listenAddr)', async () => {
	const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'aurora-server-clear-bridge-'));
	const bin = writeFakeGatewayScript(
		tmpDir,
		'clear-bridge-gw.mjs',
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
		registerSignalHandlers: false
	});

	try {
		assert.equal(instance.bridge.getState().mode, 'running');
		assert.ok(instance.bridge.getState().adminUrl);
		assert.ok(instance.bridge.getState().adminToken);

		const shutdownPromise = instance.shutdown('SIGTERM');
		// Synchronously transitioned to shutting_down with credentials cleared before awaiting completion:
		const duringShutdown = instance.bridge.getState();
		assert.equal(duringShutdown.mode, 'shutting_down');
		assert.equal(duringShutdown.adminUrl, null);
		assert.equal(duringShutdown.adminToken, null);
		assert.equal(duringShutdown.listenAddr, null);
		assert.equal(duringShutdown.nextRetryAt, null);
		assert.equal(duringShutdown.lastError, 'Aurora is shutting down');

		await shutdownPromise;
		assert.equal(readGlobalBridge()?.getState().mode, 'shutting_down');
		assert.equal(readGlobalBridge()?.getState().adminToken, null);
	} finally {
		fs.rmSync(tmpDir, { recursive: true, force: true });
	}
});

test('parsePositiveSeconds, parsePort, LISTEN_FDS, IDLE_TIMEOUT, and buildGatewayChildEnv enforce strict validation', async () => {
	assert.equal(parsePositiveSeconds('1'), 1);
	assert.equal(parsePositiveSeconds('45'), 45);
	for (const bad of [undefined, '', '   ', '0', '00', '05', '-1', '30s', '12.5', 'abc']) {
		assert.equal(parsePositiveSeconds(bad), undefined, `expected undefined for '${bad}'`);
	}

	assert.equal(parsePort(undefined), 3000);
	assert.equal(parsePort(''), 3000);
	assert.equal(parsePort('0'), 0);
	assert.equal(parsePort('3000'), 3000);
	assert.equal(parsePort('65535'), 65535);
	for (const bad of ['3000oops', '-1', '65536', '080', 'abc', '3000.0']) {
		assert.throws(() => parsePort(bad), /Invalid PORT value/, `expected throw for PORT='${bad}'`);
	}

	// Data dir resolution priority: CHALDEA_GATEWAY_DATA_DIR > AURORA_DATA_DIR > cwd/.data
	assert.equal(
		resolveGatewayDataDir({
			CHALDEA_GATEWAY_DATA_DIR: '/gw/data',
			AURORA_DATA_DIR: '/aurora/data'
		}),
		'/gw/data'
	);
	assert.equal(resolveGatewayDataDir({ AURORA_DATA_DIR: '/aurora/data' }), '/aurora/data');
	assert.equal(resolveGatewayDataDir({}), path.resolve(process.cwd(), '.data'));

	// buildGatewayChildEnv allowlist check
	const childEnv = buildGatewayChildEnv(
		{
			CHALDEA_GATEWAY_BIND: '127.0.0.1',
			AURORA_SESSION_SECRET: 'secret',
			AURORA_NUT_PASSWORD: 'secret'
		},
		'fresh-token'
	);
	assert.equal(childEnv.CHALDEA_GATEWAY_BIND, '127.0.0.1');
	assert.equal(childEnv.CHALDEA_GATEWAY_ADMIN_TOKEN, 'fresh-token');
	assert.equal(childEnv.AURORA_SESSION_SECRET, undefined);
	assert.equal(childEnv.AURORA_NUT_PASSWORD, undefined);

	// Malformed PORT rejects startup
	await assert.rejects(
		() =>
			startAuroraServer({
				env: { HOST: '127.0.0.1', PORT: '3000oops' },
				handler: makeTestHandler(),
				registerSignalHandlers: false
			}),
		/Invalid PORT value/
	);

	// LISTEN_FDS, IDLE_TIMEOUT, and invalid 0-second timeout knobs log warnings cleanly.
	const warnings: string[] = [];
	const instance = await startAuroraServer({
		env: {
			HOST: '127.0.0.1',
			PORT: '0',
			LISTEN_FDS: '1',
			IDLE_TIMEOUT: '60',
			SHUTDOWN_TIMEOUT: '0',
			KEEP_ALIVE_TIMEOUT: '0'
		},
		handler: makeTestHandler(),
		registerSignalHandlers: false,
		logger: {
			log: () => {},
			warn: (msg: string) => warnings.push(msg),
			error: () => {}
		}
	});
	try {
		assert.ok(warnings.some((w) => w.includes('LISTEN_FDS')));
		assert.ok(warnings.some((w) => w.includes('IDLE_TIMEOUT')));
		assert.ok(warnings.some((w) => w.includes('SHUTDOWN_TIMEOUT')));
		assert.ok(warnings.some((w) => w.includes('KEEP_ALIVE_TIMEOUT')));
		assert.ok(instance.server.keepAliveTimeout > 0, 'invalid KEEP_ALIVE_TIMEOUT=0 must be ignored');
	} finally {
		await instance.shutdown('SIGTERM');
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

test('every CHALDEA_GATEWAY_* variable in .env.example is wired into docker-compose.yml', () => {
	const auroraDir = path.dirname(fileURLToPath(import.meta.url));
	const envExample = fs.readFileSync(path.join(auroraDir, '.env.example'), 'utf8');
	const composeYml = fs.readFileSync(path.join(auroraDir, 'docker-compose.yml'), 'utf8');

	const devEscapeHatches = new Set([
		'CHALDEA_GATEWAY_BIN',
		'CHALDEA_GATEWAY_ADMIN_URL',
		'CHALDEA_GATEWAY_ADMIN_TOKEN'
	]);
	const documentedVars = [...envExample.matchAll(/^(CHALDEA_GATEWAY_[A-Z0-9_]+)=/gm)]
		.map((m) => m[1])
		.filter((name) => !devEscapeHatches.has(name));

	assert.ok(documentedVars.length >= 6, 'expected CHALDEA_GATEWAY_* variables in .env.example');
	for (const varName of documentedVars) {
		assert.match(
			composeYml,
			new RegExp(`^\\s+${varName}:\\s+"\\$\\{${varName}:-[^}]*\\}"`, 'm'),
			`${varName} from .env.example must be mapped in docker-compose.yml`
		);
	}

	// Ensure buffered body cap and connection cap keep empty defaults in Compose so
	// raising CHALDEA_GATEWAY_MAX_BODY_BYTES never conflicts with a hardcoded 256 MiB ceiling.
	assert.match(
		composeYml,
		/CHALDEA_GATEWAY_MAX_BUFFERED_BODY_BYTES:\s*"\$\{CHALDEA_GATEWAY_MAX_BUFFERED_BODY_BYTES:-\}"/
	);
	assert.match(
		composeYml,
		/CHALDEA_GATEWAY_MAX_CONNECTIONS:\s*"\$\{CHALDEA_GATEWAY_MAX_CONNECTIONS:-\}"/
	);

	// Compose pulls the published GHCR image with configurable tag and forwards auth bootstrap/session vars.
	assert.match(
		composeYml,
		/image:\s+ghcr\.io\/kyonjova\/chaldea-aurora:\$\{CHALDEA_AURORA_TAG:-latest\}/
	);
	for (const authVar of ['AURORA_SESSION_SECRET', 'AURORA_ADMIN_EMAIL', 'AURORA_ADMIN_PASSWORD']) {
		assert.match(
			envExample,
			new RegExp(`^${authVar}=`, 'm'),
			`${authVar} must be documented in .env.example`
		);
		assert.match(
			composeYml,
			new RegExp(`^\\s+${authVar}:\\s+"\\$\\{${authVar}:-\\}"`, 'm'),
			`${authVar} must be passed in docker-compose.yml`
		);
	}
	assert.match(envExample, /^CHALDEA_AURORA_TAG=/m);
	assert.match(envExample, /^CHALDEA_GATEWAY_USAGE_RETENTION_DAYS=365$/m);
	assert.match(envExample, /stop_grace_period[\s\S]*CHALDEA_GATEWAY_SHUTDOWN_GRACE_SECS/);
});

test('startup rejects equal UPLINK_INFERENCE_KEY and UPLINK_API_KEY before spawning gateway and marks bridge degraded', async () => {
	const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'aurora-server-cred-sep-'));
	const spawnedMarker = path.join(tmpDir, 'spawned');
	const bin = writeFakeGatewayScript(
		tmpDir,
		'never-spawn-gw.mjs',
		`import fs from 'node:fs'; fs.writeFileSync(${JSON.stringify(spawnedMarker)}, 'spawned');`
	);

	try {
		assert.throws(
			() =>
				validateGatewayCredentials({
					UPLINK_INFERENCE_KEY: '  shared-secret  ',
					UPLINK_API_KEY: 'shared-secret'
				}),
			/UPLINK_INFERENCE_KEY must not match UPLINK_API_KEY/
		);
		assert.doesNotThrow(() =>
			validateGatewayCredentials({
				UPLINK_INFERENCE_KEY: 'inf-secret',
				UPLINK_API_KEY: 'ctrl-secret'
			})
		);

		await assert.rejects(
			() =>
				startAuroraServer({
					env: {
						HOST: '127.0.0.1',
						PORT: '0',
						UPLINK_INFERENCE_URL: 'http://192.0.2.10:7979',
						UPLINK_INFERENCE_KEY: 'same-key-value',
						UPLINK_API_KEY: ' same-key-value ',
						CHALDEA_GATEWAY_BIN: bin
					},
					handler: makeTestHandler(),
					registerSignalHandlers: false
				}),
			/UPLINK_INFERENCE_KEY must not match UPLINK_API_KEY/
		);

		assert.equal(
			fs.existsSync(spawnedMarker),
			false,
			'gateway binary must not be spawned when credentials match'
		);
		const bridgeState = readGlobalBridge()?.getState();
		assert.equal(bridgeState?.mode, 'degraded');
		assert.match(
			bridgeState?.lastError ?? '',
			/UPLINK_INFERENCE_KEY must not match UPLINK_API_KEY/
		);
	} finally {
		fs.rmSync(tmpDir, { recursive: true, force: true });
	}
});

test('SIGTERM during gateway boot aborts cleanly and duplicate SIGTERM during drain stays idempotent', async () => {
	const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'aurora-server-signals-'));
	const bootPidFile = path.join(tmpDir, 'boot-pid.txt');
	const slowBootBin = writeFakeGatewayScript(
		tmpDir,
		'slow-boot-gw.mjs',
		`
import fs from 'node:fs';
fs.writeFileSync(${JSON.stringify(bootPidFile)}, String(process.pid));
process.on('SIGTERM', () => process.exit(0));
process.stdin.resume();
process.stdin.on('end', () => process.exit(0));
setInterval(() => {}, 10_000);
`
	);

	const slowDrainBin = writeFakeGatewayScript(
		tmpDir,
		'slow-drain-gw.mjs',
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
	fd3.end(
		JSON.stringify({
			ready: true,
			admin_url: 'http://127.0.0.1:' + addr.port,
			listen_addr: '0.0.0.0:3001'
		}) + '\\n'
	);
});
let stopping = false;
const stopSoon = () => {
	if (stopping) return;
	stopping = true;
	setTimeout(() => adminServer.close(() => process.exit(0)), 180);
};
process.on('SIGTERM', stopSoon);
process.stdin.resume();
process.stdin.on('end', stopSoon);
`
	);

	const baseSigTermCount = process.listenerCount('SIGTERM');
	const baseSigIntCount = process.listenerCount('SIGINT');
	const warnings: string[] = [];
	const logger = {
		log: () => {},
		warn: (msg: string) => warnings.push(msg),
		error: () => {}
	};

	try {
		// 1. Signal arriving while gateway is still booting aborts startup and cleans up child + listeners.
		const bootPromise = startAuroraServer({
			env: {
				HOST: '127.0.0.1',
				PORT: '0',
				UPLINK_INFERENCE_URL: 'http://192.0.2.10:7979',
				UPLINK_INFERENCE_KEY: 'inf-key',
				CHALDEA_GATEWAY_BIN: slowBootBin
			},
			handler: makeTestHandler(),
			readyTimeoutMs: 10_000,
			registerSignalHandlers: true,
			logger
		});

		await waitForCondition(() => fs.existsSync(bootPidFile), 3_000, 15);
		const bootPid = Number(fs.readFileSync(bootPidFile, 'utf8'));
		assert.equal(process.listenerCount('SIGTERM'), baseSigTermCount + 1);
		assert.equal(process.listenerCount('SIGINT'), baseSigIntCount + 1);

		process.emit('SIGTERM');
		await assert.rejects(() => bootPromise, /aborted by SIGTERM/i);
		assert.equal(readGlobalBridge()?.getState().mode, 'shutting_down');
		assert.throws(() => process.kill(bootPid, 0), 'booting gateway child must be terminated');
		assert.equal(process.listenerCount('SIGTERM'), baseSigTermCount);
		assert.equal(process.listenerCount('SIGINT'), baseSigIntCount);

		// 2. Duplicate SIGTERM during active drain stays attached & idempotent until drain completes.
		const instance = await startAuroraServer({
			env: {
				HOST: '127.0.0.1',
				PORT: '0',
				UPLINK_INFERENCE_URL: 'http://192.0.2.10:7979',
				UPLINK_INFERENCE_KEY: 'inf-key',
				CHALDEA_GATEWAY_BIN: slowDrainBin
			},
			handler: makeTestHandler(),
			registerSignalHandlers: true,
			logger
		});

		assert.equal(process.listenerCount('SIGTERM'), baseSigTermCount + 1);
		process.emit('SIGTERM');
		// Handlers remain attached while drain is in flight.
		assert.equal(process.listenerCount('SIGTERM'), baseSigTermCount + 1);
		assert.equal(instance.bridge.getState().mode, 'shutting_down');

		// Second SIGTERM while draining is absorbed idempotently.
		process.emit('SIGTERM');
		assert.ok(
			warnings.some((w) => w.includes('shutdown is already in progress')),
			'duplicate signal during drain should log a warning'
		);

		await instance.shutdown('SIGTERM');
		assert.equal(process.listenerCount('SIGTERM'), baseSigTermCount);
		assert.equal(process.listenerCount('SIGINT'), baseSigIntCount);
	} finally {
		fs.rmSync(tmpDir, { recursive: true, force: true });
	}
});

test('isSupportedNodeVersion and isDirectExecution guard older Node versions safely', () => {
	assert.equal(isSupportedNodeVersion('24.2.0'), true);
	assert.equal(isSupportedNodeVersion('v24.11.1'), true);
	assert.equal(isSupportedNodeVersion('25.0.0'), true);
	assert.equal(isSupportedNodeVersion('24.1.9'), false);
	assert.equal(isSupportedNodeVersion('24.0.0'), false);
	assert.equal(isSupportedNodeVersion('22.14.0'), false);
	assert.equal(isSupportedNodeVersion('not-a-version'), false);

	const serverFile = path.resolve(path.dirname(fileURLToPath(import.meta.url)), 'server.ts');
	const serverUrl = new URL('./server.ts', import.meta.url).href;
	assert.equal(
		isDirectExecution({ metaMain: true, argv1: '/tmp/other.ts', metaUrl: serverUrl }),
		true
	);
	assert.equal(
		isDirectExecution({ metaMain: false, argv1: serverFile, metaUrl: serverUrl }),
		false
	);
	assert.equal(
		isDirectExecution({ metaMain: undefined, argv1: serverFile, metaUrl: serverUrl }),
		true
	);
	assert.equal(
		isDirectExecution({ metaMain: undefined, argv1: '/tmp/other.ts', metaUrl: serverUrl }),
		false
	);
	assert.equal(
		isDirectExecution({ metaMain: undefined, argv1: undefined, metaUrl: serverUrl }),
		false
	);
});
