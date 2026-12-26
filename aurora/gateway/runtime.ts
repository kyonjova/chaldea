import { createRequire } from 'node:module';

export const MIN_NODE_MAJOR = 24;

export interface GatewayRuntimeInfo {
	nodeVersion: string;
	nodeMajor: number;
	sqlite: boolean;
	sqliteBackup: boolean;
}

export interface GatewayRuntimeProbeOptions {
	loadSqlite?: () => Record<string, unknown> | null;
}

interface SqliteModuleLike {
	DatabaseSync?: new (location: string) => {
		prepare: (sql: string) => { get: () => unknown };
		close: () => void;
	};
	backup?: unknown;
}

const requireFromHere = createRequire(import.meta.url);

function defaultLoadSqlite(): Record<string, unknown> | null {
	try {
		return requireFromHere('node:sqlite') as Record<string, unknown>;
	} catch {
		return null;
	}
}

/** Parse the leading major version number from a Node.js version string (e.g. `24.1.0`, `v24.0.0-rc.1`). */
export function parseNodeMajor(version: string): number {
	const match = /^v?(\d+)(?:\.\d+)*(?:[-+][0-9A-Za-z.-]+)?$/.exec(version.trim());
	if (!match) {
		throw new Error(`Invalid Node.js version string: ${JSON.stringify(version)}`);
	}
	return Number(match[1]);
}

/** Inspect Node.js version and built-in `node:sqlite` availability for the Aurora gateway runtime. */
export function inspectGatewayRuntime(
	version = process.versions.node,
	options?: GatewayRuntimeProbeOptions
): GatewayRuntimeInfo {
	const nodeMajor = parseNodeMajor(version);
	let sqlite = false;
	let sqliteBackup = false;
	try {
		const mod = (options?.loadSqlite ?? defaultLoadSqlite)() as SqliteModuleLike | null;
		if (mod && typeof mod.DatabaseSync === 'function') {
			const db = new mod.DatabaseSync(':memory:');
			try {
				const row = db.prepare('SELECT 1 AS ok').get() as { ok?: number } | undefined;
				sqlite = row?.ok === 1;
			} finally {
				db.close();
			}
		}
		sqliteBackup = Boolean(mod && typeof mod.backup === 'function');
	} catch {
		sqlite = false;
		sqliteBackup = false;
	}
	return {
		nodeVersion: version,
		nodeMajor,
		sqlite,
		sqliteBackup
	};
}

/** Assert that the current runtime meets the Node.js 24+ and `node:sqlite` requirements. */
export function assertGatewayRuntime(
	version = process.versions.node,
	options?: GatewayRuntimeProbeOptions
): GatewayRuntimeInfo {
	const nodeMajor = parseNodeMajor(version);
	if (nodeMajor < MIN_NODE_MAJOR) {
		throw new Error(`Aurora gateway requires Node.js ${MIN_NODE_MAJOR}+ (running ${version})`);
	}
	const info = inspectGatewayRuntime(version, options);
	if (!info.sqlite || !info.sqliteBackup) {
		throw new Error(
			`Aurora gateway requires built-in node:sqlite DatabaseSync and backup support (running Node.js ${info.nodeVersion})`
		);
	}
	return info;
}
