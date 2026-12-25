import { DatabaseSync, backup } from 'node:sqlite';

export const MIN_NODE_MAJOR = 24;

export interface GatewayRuntimeInfo {
	nodeVersion: string;
	nodeMajor: number;
	sqlite: boolean;
	sqliteBackup: boolean;
}

/** Parse the leading major version number from a Node.js version string (e.g. `24.1.0` or `v24.1.0`). */
export function parseNodeMajor(version: string): number {
	const match = /^v?(\d+)(?:\.\d+)*$/.exec(version.trim());
	if (!match) {
		throw new Error(`Invalid Node.js version string: ${JSON.stringify(version)}`);
	}
	return Number(match[1]);
}

/** Inspect Node.js version and built-in `node:sqlite` availability for the Aurora gateway runtime. */
export function inspectGatewayRuntime(version = process.versions.node): GatewayRuntimeInfo {
	const nodeMajor = parseNodeMajor(version);
	let sqlite = false;
	if (typeof DatabaseSync === 'function') {
		const db = new DatabaseSync(':memory:');
		try {
			const row = db.prepare('SELECT 1 AS ok').get() as { ok?: number } | undefined;
			sqlite = row?.ok === 1;
		} finally {
			db.close();
		}
	}
	const sqliteBackup = typeof backup === 'function';
	return {
		nodeVersion: version,
		nodeMajor,
		sqlite,
		sqliteBackup
	};
}

/** Assert that the current runtime meets the Node.js 24+ and `node:sqlite` requirements. */
export function assertGatewayRuntime(version = process.versions.node): GatewayRuntimeInfo {
	const info = inspectGatewayRuntime(version);
	if (info.nodeMajor < MIN_NODE_MAJOR) {
		throw new Error(
			`Aurora gateway requires Node.js ${MIN_NODE_MAJOR}+ (running ${info.nodeVersion})`
		);
	}
	if (!info.sqlite || !info.sqliteBackup) {
		throw new Error(
			`Aurora gateway requires built-in node:sqlite DatabaseSync and backup support (running Node.js ${info.nodeVersion})`
		);
	}
	return info;
}
