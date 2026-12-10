import assert from 'node:assert/strict';
import net from 'node:net';
import test from 'node:test';
import { nutListVars, nutRunInstCmd, parseNutVars } from './power.ts';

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
