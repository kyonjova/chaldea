import net from 'node:net';
import type { UpsReadingInfo } from '../types';

const NUT_TIMEOUT_MS = 3500;
const MAX_NUT_BYTES = 64 * 1024;
export const SAFE_TOKEN_RE = /^[a-zA-Z0-9._-]{1,64}$/;

function hasControlChars(s: string): boolean {
	return /[\r\n\0]/.test(s);
}

export function parseNutVars(vars: Record<string, string>): UpsReadingInfo {
	const rawStatus = (vars['ups.status'] ?? '').trim();
	const tokens = rawStatus ? rawStatus.split(/\s+/) : [];
	const has = (t: string) => tokens.includes(t);
	const onLine = has('OL');
	const onBattery = has('OB');
	const lowBattery = has('LB');
	const charging = has('CHRG');
	const forcedShutdown = has('FSD');

	let statusLabel = rawStatus || 'Unknown';
	if (forcedShutdown) statusLabel = `Forced Shutdown (${rawStatus})`;
	else if (onBattery && lowBattery) statusLabel = `Low Battery (${rawStatus})`;
	else if (onBattery) statusLabel = `On Battery (${rawStatus})`;
	else if (onLine && charging) statusLabel = `On Mains · Charging (${rawStatus})`;
	else if (onLine) statusLabel = `On Mains (${rawStatus})`;

	const num = (k: string): number | null => {
		const v = vars[k];
		if (v === undefined) return null;
		const parsed = Number(v);
		return Number.isFinite(parsed) ? parsed : null;
	};
	const batteryCharge = num('battery.charge');
	const batteryRuntime = num('battery.runtime');
	const loadPct = num('ups.load');
	const nominalW = num('ups.realpower.nominal');
	const estimatedW =
		loadPct !== null && nominalW !== null && nominalW > 0
			? Math.round((loadPct * nominalW) / 100)
			: null;

	return {
		connection_state: 'ok',
		raw_status: rawStatus,
		status_label: statusLabel,
		on_line: onLine,
		on_battery: onBattery,
		low_battery: lowBattery,
		battery_charge: batteryCharge !== null ? Math.round(batteryCharge) : null,
		battery_runtime_secs: batteryRuntime !== null ? Math.round(batteryRuntime) : null,
		load_pct: loadPct !== null ? Math.round(loadPct) : null,
		realpower_nominal_w: nominalW !== null ? Math.round(nominalW) : null,
		estimated_load_w: estimatedW,
		input_voltage: num('input.voltage'),
		output_voltage: num('output.voltage'),
		model: vars['ups.model'] || vars['device.model'] || null,
		error: null
	};
}

function unescapeNutQuoted(raw: string): string {
	const trimmed = raw.trim();
	const inner =
		trimmed.startsWith('"') && trimmed.endsWith('"') && trimmed.length >= 2
			? trimmed.slice(1, -1)
			: trimmed;
	return inner.replace(/\\(.)/g, '$1');
}

async function runNutDialog(
	host: string,
	port: number,
	commands: string[],
	isComplete: (lines: string[]) => boolean
): Promise<string[]> {
	for (const cmd of commands) {
		if (hasControlChars(cmd)) {
			throw new Error('NUT command contains illegal control characters');
		}
	}
	return new Promise((resolve, reject) => {
		const socket = net.createConnection({ host, port });
		let settled = false;
		let buffer = '';
		let totalBytes = 0;
		const lines: string[] = [];

		const finish = (err?: Error) => {
			if (settled) return;
			settled = true;
			clearTimeout(timer);
			try {
				socket.write('LOGOUT\n');
			} catch {
				// ignore
			}
			socket.destroy();
			if (err) reject(err);
			else resolve(lines);
		};

		const timer = setTimeout(() => {
			finish(new Error(`NUT connection to ${host}:${port} timed out`));
		}, NUT_TIMEOUT_MS);

		let cmdIndex = 0;
		const sendNext = () => {
			if (cmdIndex < commands.length) {
				socket.write(`${commands[cmdIndex++]}\n`);
			}
		};

		socket.on('connect', () => {
			sendNext();
		});

		socket.on('data', (chunk) => {
			totalBytes += chunk.length;
			if (totalBytes > MAX_NUT_BYTES) {
				finish(new Error('NUT response exceeded size cap'));
				return;
			}
			buffer += chunk.toString('utf8');
			let nl = buffer.indexOf('\n');
			while (nl !== -1) {
				const line = buffer.slice(0, nl).replace(/\r$/, '');
				buffer = buffer.slice(nl + 1);
				lines.push(line);
				if (line.startsWith('ERR ')) {
					finish();
					return;
				}
				if (isComplete(lines)) {
					finish();
					return;
				}
				// For sequential auth + INSTCMD dialogs, advance after each OK line.
				if ((line === 'OK' || line.startsWith('OK ')) && cmdIndex < commands.length) {
					sendNext();
				}
				nl = buffer.indexOf('\n');
			}
		});

		socket.on('error', (err) => finish(err));
		socket.on('end', () => finish());
	});
}

export async function nutListVars(host: string, port: number, upsName: string): Promise<UpsReadingInfo> {
	if (!SAFE_TOKEN_RE.test(upsName)) {
		return {
			connection_state: 'unreachable',
			raw_status: '',
			status_label: 'Invalid UPS Name',
			on_line: false,
			on_battery: false,
			low_battery: false,
			battery_charge: null,
			battery_runtime_secs: null,
			load_pct: null,
			realpower_nominal_w: null,
			estimated_load_w: null,
			input_voltage: null,
			output_voltage: null,
			model: null,
			error: `invalid UPS name '${upsName}'`
		};
	}
	try {
		const lines = await runNutDialog(
			host,
			port,
			[`LIST VAR ${upsName}`],
			(ls) => ls.some((l) => l.startsWith('END LIST VAR '))
		);
		const errLine = lines.find((l) => l.startsWith('ERR '));
		if (errLine) {
			const code = errLine.slice(4).trim();
			if (code.toUpperCase() === 'DATA-STALE') {
				return {
					connection_state: 'stale',
					raw_status: '',
					status_label: 'Reconnecting (Data Stale)',
					on_line: false,
					on_battery: false,
					low_battery: false,
					battery_charge: null,
					battery_runtime_secs: null,
					load_pct: null,
					realpower_nominal_w: null,
					estimated_load_w: null,
					input_voltage: null,
					output_voltage: null,
					model: null,
					error: 'NUT reported DATA-STALE (USB HID reconnecting)'
				};
			}
			throw new Error(`NUT error: ${code}`);
		}
		const vars: Record<string, string> = {};
		let inList = false;
		for (const line of lines) {
			if (line.startsWith('BEGIN LIST VAR ')) {
				inList = true;
				continue;
			}
			if (line.startsWith('END LIST VAR ')) break;
			if (!inList || !line.startsWith('VAR ')) continue;
			const rest = line.slice(4);
			const sp1 = rest.indexOf(' ');
			if (sp1 === -1) continue;
			const rest2 = rest.slice(sp1 + 1);
			const sp2 = rest2.indexOf(' ');
			if (sp2 === -1) continue;
			const key = rest2.slice(0, sp2);
			const val = unescapeNutQuoted(rest2.slice(sp2 + 1));
			if (key) vars[key] = val;
		}
		if (Object.keys(vars).length === 0) {
			throw new Error('empty NUT LIST VAR response');
		}
		return parseNutVars(vars);
	} catch (err) {
		return {
			connection_state: 'unreachable',
			raw_status: '',
			status_label: 'Unreachable',
			on_line: false,
			on_battery: false,
			low_battery: false,
			battery_charge: null,
			battery_runtime_secs: null,
			load_pct: null,
			realpower_nominal_w: null,
			estimated_load_w: null,
			input_voltage: null,
			output_voltage: null,
			model: null,
			error: err instanceof Error ? err.message : String(err)
		};
	}
}

export async function nutRunInstCmd(
	host: string,
	port: number,
	upsName: string,
	user: string,
	password: string,
	cmd: string
): Promise<void> {
	if (!SAFE_TOKEN_RE.test(upsName)) throw new Error(`invalid UPS name '${upsName}'`);
	if (!SAFE_TOKEN_RE.test(cmd)) throw new Error(`invalid NUT command '${cmd}'`);
	if (!user || hasControlChars(user) || hasControlChars(password)) {
		throw new Error('NUT username/password missing or contains illegal characters');
	}
	const commands = [`USERNAME ${user}`, `PASSWORD ${password}`, `INSTCMD ${upsName} ${cmd}`];
	const lines = await runNutDialog(host, port, commands, (ls) => {
		const okCount = ls.filter((l) => l === 'OK' || l.startsWith('OK ')).length;
		return okCount >= 3;
	});
	const errLine = lines.find((l) => l.startsWith('ERR '));
	if (errLine) {
		throw new Error(`NUT INSTCMD ${cmd} rejected: ${errLine.slice(4).trim()}`);
	}
	const okCount = lines.filter((l) => l === 'OK' || l.startsWith('OK ')).length;
	if (okCount < 3) {
		throw new Error(`NUT INSTCMD ${cmd} did not receive full OK acknowledgement`);
	}
}
