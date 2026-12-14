import assert from 'node:assert/strict';
import net from 'node:net';
import test from 'node:test';
import { nutListVars, nutRunInstCmd, parseNutVars } from './nut.ts';
import { PowerController } from './power.ts';

function startMockNutServer(handler: (line: string, socket: net.Socket) => void): Promise<{
	port: number;
	close: () => Promise<void>;
}> {
	return new Promise((resolve) => {
		const server = net.createServer((socket) => {
			let buf = '';
			socket.on('data', (chunk) => {
				buf += chunk.toString('utf8');
				let idx = buf.indexOf('\n');
				while (idx !== -1) {
					const line = buf.slice(0, idx).replace(/\r$/, '');
					buf = buf.slice(idx + 1);
					handler(line, socket);
					idx = buf.indexOf('\n');
				}
			});
		});
		server.listen(0, '127.0.0.1', () => {
			const addr = server.address();
			const port = typeof addr === 'object' && addr ? addr.port : 0;
			resolve({
				port,
				close: () => new Promise((done) => server.close(() => done()))
			});
		});
	});
}

test('NUT client parses OL vars, handles ERR DATA-STALE safely, and executes authenticated INSTCMD', async () => {
	let mode: 'ol' | 'stale' = 'ol';
	const received: string[] = [];

	const srv = await startMockNutServer((line, socket) => {
		received.push(line);
		if (line === 'LIST VAR cyberpower') {
			if (mode === 'stale') {
				socket.write('ERR DATA-STALE\n');
				return;
			}
			socket.write(
				[
					'BEGIN LIST VAR cyberpower',
					'VAR cyberpower ups.status "OL"',
					'VAR cyberpower battery.charge "100"',
					'VAR cyberpower battery.runtime "11425"',
					'VAR cyberpower ups.load "35"',
					'VAR cyberpower ups.realpower.nominal "1000"',
					'VAR cyberpower ups.model "CP1500PFCLCDa"',
					'END LIST VAR cyberpower',
					''
				].join('\n')
			);
		} else if (
			line === 'USERNAME chaldea' ||
			line === 'PASSWORD secretpass' ||
			line === 'INSTCMD cyberpower shutdown.return'
		) {
			socket.write('OK\n');
		} else if (line === 'LOGOUT') {
			socket.end('OK Goodbye\n');
		} else {
			socket.write('ERR ACCESS-DENIED\n');
		}
	});

	try {
		const ol = await nutListVars('127.0.0.1', srv.port, 'cyberpower');
		assert.equal(ol.connection_state, 'ok');
		assert.equal(ol.on_line, true);
		assert.equal(ol.on_battery, false);
		assert.equal(ol.battery_charge, 100);
		assert.equal(ol.estimated_load_w, 350);
		assert.equal(ol.model, 'CP1500PFCLCDa');

		mode = 'stale';
		const stale = await nutListVars('127.0.0.1', srv.port, 'cyberpower');
		assert.equal(stale.connection_state, 'stale');
		assert.equal(stale.on_line, false);
		assert.equal(stale.on_battery, false);

		await nutRunInstCmd('127.0.0.1', srv.port, 'cyberpower', 'chaldea', 'secretpass', 'shutdown.return');
		assert.ok(received.includes('INSTCMD cyberpower shutdown.return'));

		// Rejects CR/LF injection in credentials or UPS name before opening a socket.
		await assert.rejects(() =>
			nutRunInstCmd('127.0.0.1', srv.port, 'cyberpower', 'chaldea\nINSTCMD', 'pw', 'shutdown.return')
		);
		await assert.rejects(() =>
			nutRunInstCmd('127.0.0.1', srv.port, 'bad ups', 'chaldea', 'pw', 'shutdown.return')
		);

		const obLb = parseNutVars({ 'ups.status': 'OB LB', 'battery.charge': '15' });
		assert.equal(obLb.on_battery, true);
		assert.equal(obLb.low_battery, true);
		assert.equal(obLb.status_label, 'Low Battery (OB LB)');
	} finally {
		await srv.close();
	}
});

test('runNutDialog advances on OK <text> replies and PowerController blocks concurrent preflight starts', async () => {
	const received: string[] = [];
	const srv = await startMockNutServer((line, socket) => {
		received.push(line);
		if (line.startsWith('USERNAME ')) socket.write('OK user accepted\n');
		else if (line.startsWith('PASSWORD ')) socket.write('OK pass accepted\n');
		else if (line.startsWith('INSTCMD ')) socket.write('OK cmd queued\n');
		else if (line === 'LOGOUT') socket.end('OK Goodbye\n');
		else socket.write('ERR UNKNOWN\n');
	});

	const origFetch = globalThis.fetch;
	const origMock = process.env.AURORA_MOCK;
	const origHost = process.env.AURORA_NUT_HOST;
	const origPort = process.env.AURORA_NUT_PORT;
	const origUser = process.env.AURORA_NUT_USER;
	const origPass = process.env.AURORA_NUT_PASSWORD;
	const origUps = process.env.AURORA_NUT_UPS;
	try {
		await nutRunInstCmd('127.0.0.1', srv.port, 'cyberpower', 'chaldea', 'secret', 'shutdown.return');
		assert.ok(received.includes('INSTCMD cyberpower shutdown.return'));

		// Simulate slow Uplink preflight probe so two concurrent startWake calls overlap in-flight.
		delete process.env.AURORA_MOCK;
		process.env.AURORA_NUT_HOST = '127.0.0.1';
		process.env.AURORA_NUT_PORT = String(srv.port);
		process.env.AURORA_NUT_UPS = 'cyberpower';
		process.env.AURORA_NUT_USER = 'chaldea';
		process.env.AURORA_NUT_PASSWORD = 'secret';

		let releaseProbe!: () => void;
		const probeGate = new Promise<void>((r) => {
			releaseProbe = r;
		});
		globalThis.fetch = (async () => {
			await probeGate;
			return new Response(JSON.stringify({ ok: true }), { status: 200 });
		}) as unknown as typeof fetch;

		const ctrl = new PowerController();
		const first = ctrl.startWake({});
		const second = await ctrl.startWake({});
		assert.equal(second.status, 409);
		assert.match(String(second.body.error), /already running/);
		releaseProbe();
		const firstRes = await first;
		assert.equal(firstRes.status, 409);
		assert.equal(firstRes.body.code, 'uplink_online');

		// A 409 preflight rejection must NOT burn the 30s wake cooldown.
		const third = await ctrl.startWake({});
		assert.equal(third.status, 409);
		assert.equal(third.body.code, 'uplink_online');
		assert.doesNotMatch(String(third.body.error), /30 seconds/);
	} finally {
		globalThis.fetch = origFetch;
		if (origMock === undefined) delete process.env.AURORA_MOCK;
		else process.env.AURORA_MOCK = origMock;
		if (origHost === undefined) delete process.env.AURORA_NUT_HOST;
		else process.env.AURORA_NUT_HOST = origHost;
		if (origPort === undefined) delete process.env.AURORA_NUT_PORT;
		else process.env.AURORA_NUT_PORT = origPort;
		if (origUser === undefined) delete process.env.AURORA_NUT_USER;
		else process.env.AURORA_NUT_USER = origUser;
		if (origPass === undefined) delete process.env.AURORA_NUT_PASSWORD;
		else process.env.AURORA_NUT_PASSWORD = origPass;
		if (origUps === undefined) delete process.env.AURORA_NUT_UPS;
		else process.env.AURORA_NUT_UPS = origUps;
		await srv.close();
	}
});

test('startGracefulCycle unloadFirst uses fleet/down and non-forced maintenance shutdown', async () => {
	const srv = await startMockNutServer((line, socket) => {
		if (line === 'LIST VAR cyberpower') {
			socket.write(
				[
					'BEGIN LIST VAR cyberpower',
					'VAR cyberpower ups.status "OL"',
					'VAR cyberpower battery.charge "100"',
					'END LIST VAR cyberpower',
					''
				].join('\n')
			);
		} else if (line.startsWith('USERNAME ') || line.startsWith('PASSWORD ') || line.startsWith('INSTCMD ')) {
			socket.write('OK\n');
		} else if (line === 'LOGOUT') {
			socket.end('OK Goodbye\n');
		} else {
			socket.write('ERR UNKNOWN\n');
		}
	});

	const origFetch = globalThis.fetch;
	const origMock = process.env.AURORA_MOCK;
	const origHost = process.env.AURORA_NUT_HOST;
	const origPort = process.env.AURORA_NUT_PORT;
	const origUser = process.env.AURORA_NUT_USER;
	const origPass = process.env.AURORA_NUT_PASSWORD;
	const origUps = process.env.AURORA_NUT_UPS;
	try {
		delete process.env.AURORA_MOCK;
		process.env.AURORA_NUT_HOST = '127.0.0.1';
		process.env.AURORA_NUT_PORT = String(srv.port);
		process.env.AURORA_NUT_UPS = 'cyberpower';
		process.env.AURORA_NUT_USER = 'chaldea';
		process.env.AURORA_NUT_PASSWORD = 'secret';

		const calls: Array<{ url: string; method: string; body: string | null }> = [];
		let shutdownDispatched = false;
		globalThis.fetch = (async (input: RequestInfo | URL, init?: RequestInit) => {
			const url = String(input);
			const method = init?.method ?? 'GET';
			const body = typeof init?.body === 'string' ? init.body : null;
			calls.push({ url, method, body });

			if (url.endsWith('/api/health')) {
				if (shutdownDispatched) {
					throw new Error('ECONNREFUSED');
				}
				return new Response(JSON.stringify({ ok: true }), { status: 200 });
			}
			if (url.endsWith('/api/groups')) {
				return new Response(JSON.stringify({ groups: [] }), { status: 200 });
			}
			if (url.endsWith('/api/services')) {
				return new Response(
					JSON.stringify({
						services: [
							{
								id: 'orca-server',
								name: 'Orca Server',
								kind: 'tcp',
								driver: 'systemd',
								stop_on_quiet_hours: false,
								state: 'ready'
							}
						]
					}),
					{ status: 200 }
				);
			}
			if (url.endsWith('/api/fleet/down')) {
				return new Response(
					JSON.stringify({ operation: { id: 42, state: 'running' }, stopping_services: ['orca-server'] }),
					{ status: 202 }
				);
			}
			if (url.endsWith('/api/operation')) {
				return new Response(
					JSON.stringify({ operation: { id: 42, state: 'succeeded', error: null } }),
					{ status: 200 }
				);
			}
			if (url.endsWith('/api/maintenance/shutdown')) {
				shutdownDispatched = true;
				// Stop the background power-cycle task right after capturing the shutdown payload so
				// no timers remain active after the test exits.
				return new Response(JSON.stringify({ error: 'test-stop-after-verify' }), { status: 500 });
			}
			return new Response(JSON.stringify({ error: `unexpected ${url}` }), { status: 404 });
		}) as unknown as typeof fetch;

		const ctrl = new PowerController();
		const res = await ctrl.startGracefulCycle({ unloadFirst: true, settleSeconds: 5 });
		assert.equal(res.status, 202);

		const job = res.body.job as { phase?: string } | undefined;
		// Wait until the background job finishes after dispatching maintenance/shutdown.
		const deadline = Date.now() + 5000;
		while (Date.now() < deadline) {
			if (shutdownDispatched && job?.phase === 'failed') break;
			await new Promise((r) => setTimeout(r, 50));
		}
		assert.ok(shutdownDispatched, 'expected maintenance/shutdown to be called after fleet/down');
		assert.ok(
			calls.some((c) => c.url.endsWith('/api/fleet/down') && c.method === 'POST'),
			'expected unloadFirst to call POST /api/fleet/down'
		);
		assert.ok(
			!calls.some((c) => c.url.includes('quiet-hours/run-now')),
			'unloadFirst must never call quiet-hours/run-now'
		);
		const sdCall = calls.find((c) => c.url.endsWith('/api/maintenance/shutdown'));
		assert.ok(sdCall, 'expected maintenance/shutdown call');
		assert.deepEqual(JSON.parse(sdCall.body ?? '{}'), { force: false });
	} finally {
		globalThis.fetch = origFetch;
		if (origMock === undefined) delete process.env.AURORA_MOCK;
		else process.env.AURORA_MOCK = origMock;
		if (origHost === undefined) delete process.env.AURORA_NUT_HOST;
		else process.env.AURORA_NUT_HOST = origHost;
		if (origPort === undefined) delete process.env.AURORA_NUT_PORT;
		else process.env.AURORA_NUT_PORT = origPort;
		if (origUser === undefined) delete process.env.AURORA_NUT_USER;
		else process.env.AURORA_NUT_USER = origUser;
		if (origPass === undefined) delete process.env.AURORA_NUT_PASSWORD;
		else process.env.AURORA_NUT_PASSWORD = origPass;
		if (origUps === undefined) delete process.env.AURORA_NUT_UPS;
		else process.env.AURORA_NUT_UPS = origUps;
		await srv.close();
	}
});

test('startGracefulCycle rejects node-scoped targets and fails closed when workload probe fails', async () => {
	const fs = await import('node:fs');
	const os = await import('node:os');
	const path = await import('node:path');
	const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'aurora-power-test-'));
	const cfgPath = path.join(tmpDir, 'power.json');
	fs.writeFileSync(
		cfgPath,
		JSON.stringify({
			targets: [
				{
					id: 'node-2',
					name: 'spark-2 plug',
					scope: 'node',
					node: 'spark-2',
					driver: 'webhook',
					wake_url: 'http://192.0.2.50/wake',
					method: 'POST'
				},
				{
					id: 'fleet-plug',
					name: 'Fleet plug',
					scope: 'fleet',
					driver: 'webhook',
					wake_url: 'http://192.0.2.51/wake',
					method: 'POST'
				}
			]
		})
	);

	const origFetch = globalThis.fetch;
	const origMock = process.env.AURORA_MOCK;
	const origDataDir = process.env.AURORA_DATA_DIR;
	try {
		delete process.env.AURORA_MOCK;
		process.env.AURORA_DATA_DIR = tmpDir;
		globalThis.fetch = (async (input: RequestInfo | URL) => {
			const url = String(input);
			if (url.endsWith('/api/health')) {
				return new Response(JSON.stringify({ ok: true }), { status: 200 });
			}
			if (url.endsWith('/api/groups')) {
				return new Response(JSON.stringify({ error: 'internal error' }), { status: 500 });
			}
			return new Response(JSON.stringify({ services: [] }), { status: 200 });
		}) as unknown as typeof fetch;

		const ctrl = new PowerController();
		// Node-scoped target must never trigger a fleet-wide graceful power cycle.
		const nodeRes = await ctrl.startGracefulCycle({ targetId: 'node-2', unloadFirst: false });
		assert.equal(nodeRes.status, 400);
		assert.equal(nodeRes.body.code, 'invalid_target_scope');

		// Fleet-scoped target fails closed when /api/groups probe returns 500 (unless forceShutdown).
		const probeFailRes = await ctrl.startGracefulCycle({ targetId: 'fleet-plug', unloadFirst: false });
		assert.equal(probeFailRes.status, 502);
		assert.equal(probeFailRes.body.code, 'workload_probe_failed');
	} finally {
		globalThis.fetch = origFetch;
		if (origMock === undefined) delete process.env.AURORA_MOCK;
		else process.env.AURORA_MOCK = origMock;
		if (origDataDir === undefined) delete process.env.AURORA_DATA_DIR;
		else process.env.AURORA_DATA_DIR = origDataDir;
		fs.rmSync(tmpDir, { recursive: true, force: true });
	}
});
