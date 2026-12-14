import fs from 'node:fs/promises';
import path from 'node:path';
import type { AuroraPowerJob, AuroraPowerStatus, AuroraPowerTargetInfo } from '../types';
import { getDataDir, isMockMode } from './auth.ts';
import { SAFE_TOKEN_RE, nutListVars, nutRunInstCmd } from './nut.ts';
import { uplinkApiKey, uplinkBaseUrl } from './uplink.ts';

const WAKE_COOLDOWN_MS = 30_000;

interface NutTargetConfig {
	id: string;
	name: string;
	scope: 'fleet' | 'node';
	node?: string;
	driver: 'nut';
	host: string;
	port: number;
	upsName: string;
	user?: string;
	password?: string;
	/** e.g. "shutdown.return" (single fire-and-forget) or "cycle_load_off_on" (load.off -> delay -> load.on) */
	wakeCmd: string;
	cycleDelaySeconds: number;
}

interface WebhookTargetConfig {
	id: string;
	name: string;
	scope: 'fleet' | 'node';
	node?: string;
	driver: 'webhook';
	wakeUrl: string;
	method: string;
	headers?: Record<string, string>;
	body?: string;
}

type PowerTargetConfig = NutTargetConfig | WebhookTargetConfig;

interface LoadedPowerConfig {
	targets: PowerTargetConfig[];
	settleSeconds: number;
	bootTimeoutSeconds: number;
}

function clampInt(raw: string | undefined, fallback: number, min: number, max: number): number {
	const n = Number(raw);
	if (!Number.isFinite(n)) return fallback;
	return Math.min(max, Math.max(min, Math.round(n)));
}

async function loadPowerConfig(): Promise<LoadedPowerConfig> {
	const settleSeconds = clampInt(process.env.AURORA_POWER_SETTLE_SECONDS, 30, 5, 300);
	const bootTimeoutSeconds = clampInt(process.env.AURORA_POWER_BOOT_TIMEOUT_SECONDS, 300, 30, 900);
	const targets: PowerTargetConfig[] = [];

	const envHost = process.env.AURORA_NUT_HOST?.trim();
	if (envHost) {
		targets.push({
			id: 'fleet-nut',
			name: process.env.AURORA_NUT_LABEL?.trim() || 'Spark Fleet UPS (NUT)',
			scope: 'fleet',
			driver: 'nut',
			host: envHost,
			port: clampInt(process.env.AURORA_NUT_PORT, 3493, 1, 65535),
			upsName: process.env.AURORA_NUT_UPS?.trim() || 'cyberpower',
			user: process.env.AURORA_NUT_USER?.trim() || undefined,
			password: process.env.AURORA_NUT_PASSWORD?.trim() || undefined,
			wakeCmd: process.env.AURORA_NUT_WAKE_CMD?.trim() || 'shutdown.return',
			cycleDelaySeconds: clampInt(process.env.AURORA_NUT_CYCLE_DELAY_SECONDS, 12, 3, 120)
		});
	}

	// Optional `/data/power.json` for additional smart plugs / switched PDUs / webhooks.
	const powerPath = path.join(getDataDir(), 'power.json');
	try {
		const raw = await fs.readFile(powerPath, 'utf8');
		const parsed = JSON.parse(raw) as { targets?: unknown[] };
		const beforeCount = targets.length;
		if (Array.isArray(parsed.targets)) {
			for (const entry of parsed.targets) {
				if (!entry || typeof entry !== 'object') continue;
				const rec = entry as Record<string, unknown>;
				const id = String(rec.id ?? '').trim();
				const name = String(rec.name ?? id).trim();
				const scope = rec.scope === 'node' ? 'node' : 'fleet';
				const node = rec.node ? String(rec.node).trim() : undefined;
				if (!SAFE_TOKEN_RE.test(id)) continue;
				if (scope === 'node' && !node) continue;
				if (rec.driver === 'nut' && typeof rec.host === 'string' && rec.host.trim()) {
					targets.push({
						id,
						name,
						scope,
						node,
						driver: 'nut',
						host: rec.host.trim(),
						port: clampInt(String(rec.port ?? 3493), 3493, 1, 65535),
						upsName: String(rec.ups_name ?? rec.upsName ?? 'cyberpower').trim(),
						user: rec.user ? String(rec.user).trim() : undefined,
						password: rec.password ? String(rec.password) : undefined,
						wakeCmd: String(rec.wake_cmd ?? rec.wakeCmd ?? 'shutdown.return').trim(),
						cycleDelaySeconds: clampInt(String(rec.cycle_delay_seconds ?? 12), 12, 3, 120)
					});
				} else if (rec.driver === 'webhook' && typeof rec.wake_url === 'string') {
					const url = rec.wake_url.trim();
					const rawMethod = String(rec.method ?? 'POST').trim().toUpperCase();
					const method =
						rawMethod === 'POST' || rawMethod === 'PUT' || rawMethod === 'GET' ? rawMethod : null;
					let headers: Record<string, string> | undefined;
					let headersOk = true;
					if (rec.headers !== undefined) {
						if (!rec.headers || typeof rec.headers !== 'object' || Array.isArray(rec.headers)) {
							headersOk = false;
						} else {
							const clean: Record<string, string> = {};
							for (const [k, v] of Object.entries(rec.headers as Record<string, unknown>)) {
								if (typeof v !== 'string') {
									headersOk = false;
									break;
								}
								clean[k] = v;
							}
							if (headersOk) headers = clean;
						}
					}
					if (/^https?:\/\//i.test(url) && method && headersOk) {
						targets.push({
							id,
							name,
							scope,
							node,
							driver: 'webhook',
							wakeUrl: url,
							method,
							headers,
							body: method !== 'GET' && typeof rec.body === 'string' ? rec.body : undefined
						});
					}
				}
			}
		}
		if (targets.length === beforeCount) {
			console.warn(
				`[aurora] ${powerPath} was read but yielded zero valid targets (expected {"targets":[...]})`
			);
		}
	} catch (err) {
		const code = (err as NodeJS.ErrnoException | null)?.code;
		if (code && code !== 'ENOENT') {
			console.warn(
				`[aurora] failed to load ${powerPath}: ${err instanceof Error ? err.message : String(err)}`
			);
		} else if (!code) {
			console.warn(
				`[aurora] failed to parse ${powerPath}: ${err instanceof Error ? err.message : String(err)}`
			);
		}
	}

	return { targets, settleSeconds, bootTimeoutSeconds };
}

async function uplinkFetch(subpath: string, init: RequestInit = {}, timeoutMs = 4000): Promise<Response> {
	const controller = new AbortController();
	const timer = setTimeout(() => controller.abort(), timeoutMs);
	const headers = new Headers(init.headers ?? {});
	const key = uplinkApiKey();
	if (key) headers.set('Authorization', `Bearer ${key}`);
	try {
		return await fetch(`${uplinkBaseUrl()}/api/${subpath}`, {
			...init,
			headers,
			signal: controller.signal
		});
	} finally {
		clearTimeout(timer);
	}
}

async function probeUplink(): Promise<{
	online: boolean;
	activeGroups: string[];
	activeServices: string[];
	workloadProbeError: string | null;
}> {
	if (isMockMode()) {
		return { online: true, activeGroups: ['ds41f'], activeServices: [], workloadProbeError: null };
	}
	try {
		const health = await uplinkFetch('health', { method: 'GET' }, 2500);
		if (!health.ok) {
			return { online: false, activeGroups: [], activeServices: [], workloadProbeError: null };
		}
	} catch {
		return { online: false, activeGroups: [], activeServices: [], workloadProbeError: null };
	}

	const activeGroups: string[] = [];
	const activeServices: string[] = [];
	const probeErrors: string[] = [];
	try {
		const gRes = await uplinkFetch('groups', { method: 'GET' }, 3000);
		if (!gRes.ok) {
			probeErrors.push(`/api/groups returned HTTP ${gRes.status}`);
		} else {
			const data = (await gRes.json()) as { groups?: { name: string; state: string }[] };
			for (const g of data.groups ?? []) {
				if (g.state && g.state !== 'stopped') {
					activeGroups.push(g.name);
				}
			}
		}
	} catch (err) {
		probeErrors.push(`/api/groups probe failed (${err instanceof Error ? err.message : String(err)})`);
	}
	try {
		const sRes = await uplinkFetch('services', { method: 'GET' }, 3000);
		if (!sRes.ok) {
			probeErrors.push(`/api/services returned HTTP ${sRes.status}`);
		} else {
			const data = (await sRes.json()) as {
				services?: { id: string; driver: string; state: string }[];
			};
			for (const s of data.services ?? []) {
				if (s.driver !== 'monitor' && s.state !== 'stopped') {
					activeServices.push(s.id);
				}
			}
		}
	} catch (err) {
		probeErrors.push(
			`/api/services probe failed (${err instanceof Error ? err.message : String(err)})`
		);
	}
	return {
		online: true,
		activeGroups,
		activeServices,
		workloadProbeError: probeErrors.length > 0 ? probeErrors.join('; ') : null
	};
}

export class PowerController {
	private jobSeq = 1;
	private currentJob: AuroraPowerJob | null = null;
	private startingJob = false;
	private lastWakeAt = 0;

	private isJobActive(): boolean {
		return Boolean(
			this.currentJob &&
				![
					'succeeded',
					'failed'
				].includes(this.currentJob.phase)
		);
	}

	private log(job: AuroraPowerJob, msg: string) {
		const ts = new Date().toISOString().slice(11, 19);
		job.log = [...job.log.slice(-80), `[${ts}] ${msg}`];
	}

	async getStatus(): Promise<AuroraPowerStatus> {
		if (isMockMode()) {
			return {
				configured: true,
				uplink_online: true,
				active_groups: ['ds41f'],
				active_services: [],
				settle_seconds: 30,
				boot_timeout_seconds: 300,
				targets: [
					{
						id: 'fleet-nut',
						name: 'CyberPower CP1500PFCLCDa (Demo)',
						scope: 'fleet',
						driver: 'nut',
						can_wake: true,
						host: '192.0.2.50',
						port: 3493,
						ups_name: 'cyberpower',
						wake_cmd: 'shutdown.return',
						ups: {
							connection_state: 'ok',
							raw_status: 'OL',
							status_label: 'On Mains (OL)',
							on_line: true,
							on_battery: false,
							low_battery: false,
							battery_charge: 100,
							battery_runtime_secs: 11425,
							load_pct: 42,
							realpower_nominal_w: 1000,
							estimated_load_w: 420,
							input_voltage: 122.0,
							output_voltage: 122.0,
							model: 'CP1500PFCLCDa',
							error: null
						}
					}
				],
				job: this.currentJob
			};
		}

		const cfg = await loadPowerConfig();
		const [uplink, targets] = await Promise.all([
			probeUplink(),
			Promise.all(
				cfg.targets.map(async (t): Promise<AuroraPowerTargetInfo> => {
					if (t.driver === 'nut') {
						const ups = await nutListVars(t.host, t.port, t.upsName);
						return {
							id: t.id,
							name: t.name,
							scope: t.scope,
							node: t.node,
							driver: 'nut',
							can_wake: Boolean(t.user && t.password),
							host: t.host,
							port: t.port,
							ups_name: t.upsName,
							wake_cmd: t.wakeCmd,
							ups
						};
					}
					return {
						id: t.id,
						name: t.name,
						scope: t.scope,
						node: t.node,
						driver: 'webhook',
						can_wake: true,
						ups: null
					};
				})
			)
		]);

		return {
			configured: targets.length > 0,
			uplink_online: uplink.online,
			active_groups: uplink.activeGroups,
			active_services: uplink.activeServices,
			settle_seconds: cfg.settleSeconds,
			boot_timeout_seconds: cfg.bootTimeoutSeconds,
			targets,
			job: this.currentJob
		};
	}

	private async executeTargetWake(
		job: AuroraPowerJob,
		target: PowerTargetConfig,
		timeoutMs = 30_000
	): Promise<void> {
		this.lastWakeAt = Date.now();
		try {
			if (target.driver === 'webhook') {
				const ctrl = new AbortController();
				const timer = setTimeout(() => ctrl.abort(), timeoutMs);
				try {
					const res = await fetch(target.wakeUrl, {
						method: target.method,
						headers: target.headers,
						body: target.body,
						redirect: 'error',
						signal: ctrl.signal
					});
					if (!res.ok) {
						throw new Error(`wake webhook returned HTTP ${res.status}`);
					}
				} catch (err) {
					if (err instanceof Error && err.name === 'AbortError') {
						throw new Error(`wake webhook timed out after ${Math.round(timeoutMs / 1000)}s`);
					}
					throw err;
				} finally {
					clearTimeout(timer);
				}
				return;
			}
			if (!target.user || !target.password) {
				throw new Error(
					'AURORA_NUT_USER and AURORA_NUT_PASSWORD are required to send UPS wake commands'
				);
			}
			if (target.wakeCmd === 'cycle_load_off_on') {
				this.log(job, `Sending NUT load.off to ${target.upsName}@${target.host}:${target.port}…`);
				await nutRunInstCmd(
					target.host,
					target.port,
					target.upsName,
					target.user,
					target.password,
					'load.off'
				);
				this.log(job, `Waiting ${target.cycleDelaySeconds}s for PSU capacitors to discharge…`);
				await new Promise((r) => setTimeout(r, target.cycleDelaySeconds * 1000));
				this.log(job, `Sending NUT load.on to ${target.upsName}@${target.host}:${target.port}…`);
				await nutRunInstCmd(
					target.host,
					target.port,
					target.upsName,
					target.user,
					target.password,
					'load.on'
				);
				return;
			}
			this.log(
				job,
				`Sending NUT ${target.wakeCmd} to ${target.upsName}@${target.host}:${target.port}…`
			);
			await nutRunInstCmd(
				target.host,
				target.port,
				target.upsName,
				target.user,
				target.password,
				target.wakeCmd
			);
		} finally {
			this.lastWakeAt = Date.now();
		}
	}

	private async waitForNodeReachable(nodeName: string, timeoutSeconds: number): Promise<boolean> {
		const deadline = Date.now() + timeoutSeconds * 1000;
		while (Date.now() < deadline) {
			await new Promise((r) => setTimeout(r, 5000));
			try {
				const res = await uplinkFetch('cluster', { method: 'GET' }, 3000);
				if (res.ok) {
					const data = (await res.json()) as {
						nodes?: Record<string, { reachable?: boolean }>;
					};
					if (data.nodes?.[nodeName]?.reachable === true) return true;
				}
			} catch {
				// keep waiting
			}
		}
		return false;
	}

	private async ensureNutSafeForCycle(target: PowerTargetConfig): Promise<string | null> {
		if (target.driver !== 'nut') return null;
		const ups = await nutListVars(target.host, target.port, target.upsName);
		if (ups.connection_state === 'stale') {
			return 'UPS is reporting DATA-STALE (USB HID reconnecting); wait for OL status before cycling';
		}
		if (ups.connection_state !== 'ok') {
			return `UPS is unreachable (${ups.error || 'no response'}); refusing to power-cycle`;
		}
		if (ups.on_battery || !ups.on_line) {
			return `UPS is not on healthy mains power (${ups.status_label}); refusing to power-cycle while on battery`;
		}
		return null;
	}

	private async waitForUplinkOnline(timeoutSeconds: number): Promise<boolean> {
		const deadline = Date.now() + timeoutSeconds * 1000;
		while (Date.now() < deadline) {
			await new Promise((r) => setTimeout(r, 5000));
			const p = await probeUplink();
			if (p.online) return true;
		}
		return false;
	}

	private async withStartLock(
		cooldownError: string,
		fn: () => Promise<{ status: number; body: Record<string, unknown> }>
	): Promise<{ status: number; body: Record<string, unknown> }> {
		if (this.startingJob || this.isJobActive()) {
			return {
				status: 409,
				body: { error: 'a power wake/cycle job is already running', job: this.currentJob }
			};
		}
		if (Date.now() - this.lastWakeAt < WAKE_COOLDOWN_MS) {
			return { status: 409, body: { error: cooldownError } };
		}
		this.startingJob = true;
		try {
			return await fn();
		} finally {
			this.startingJob = false;
		}
	}

	async startWake(opts: {
		targetId?: string;
		forceWhileOnline?: boolean;
	}): Promise<{ status: number; body: Record<string, unknown> }> {
		return this.withStartLock('wait 30 seconds between UPS wake commands', () =>
			this.startWakeUnlocked(opts)
		);
	}

	private async startWakeUnlocked(opts: {
		targetId?: string;
		forceWhileOnline?: boolean;
	}): Promise<{ status: number; body: Record<string, unknown> }> {
		if (isMockMode()) {
			const job: AuroraPowerJob = {
				id: this.jobSeq++,
				kind: 'wake',
				target_id: 'fleet-nut',
				phase: 'cycling_ups',
				started_at: Date.now(),
				finished_at: null,
				error: null,
				log: ['[demo] Sending NUT shutdown.return to cyberpower@192.0.2.50…']
			};
			this.currentJob = job;
			this.lastWakeAt = Date.now();
			void (async () => {
				await new Promise((r) => setTimeout(r, 1500));
				job.phase = 'waiting_for_uplink';
				this.log(job, 'Waiting for Uplink /api/health to come online…');
				await new Promise((r) => setTimeout(r, 1500));
				job.phase = 'succeeded';
				job.finished_at = Date.now();
				this.log(job, 'Uplink is back online — fleet awake!');
			})();
			return { status: 202, body: { job } };
		}

		const cfg = await loadPowerConfig();
		const target = opts.targetId
			? cfg.targets.find((t) => t.id === opts.targetId)
			: cfg.targets[0];
		if (!target) {
			return { status: 400, body: { error: 'no Aurora UPS/power wake target configured (set AURORA_NUT_HOST in aurora/.env)' } };
		}
		if (target.driver === 'nut' && (!target.user || !target.password)) {
			return { status: 400, body: { error: 'set AURORA_NUT_USER and AURORA_NUT_PASSWORD in aurora/.env to enable Wake Fleet' } };
		}

		const uplink = await probeUplink();
		if (uplink.online && target.scope === 'fleet' && !opts.forceWhileOnline) {
			return {
				status: 409,
				body: {
					code: 'uplink_online',
					error: 'Uplink is still online — use Graceful Power-Cycle (Shutdown → UPS Cycle → Boot) instead of hard-cycling a running fleet'
				}
			};
		}

		const unsafe = await this.ensureNutSafeForCycle(target);
		if (unsafe) {
			return { status: 409, body: { code: 'ups_not_ready', error: unsafe } };
		}

		const job: AuroraPowerJob = {
			id: this.jobSeq++,
			kind: 'wake',
			target_id: target.id,
			phase: 'cycling_ups',
			started_at: Date.now(),
			finished_at: null,
			error: null,
			log: []
		};
		this.currentJob = job;

		void (async () => {
			try {
				await this.executeTargetWake(job, target);
				job.phase = 'waiting_for_uplink';
				if (target.scope === 'node' && target.node) {
					this.log(
						job,
						`Wake dispatched — waiting up to ${cfg.bootTimeoutSeconds}s for node '${target.node}' to become reachable…`
					);
					const up = await this.waitForNodeReachable(target.node, cfg.bootTimeoutSeconds);
					if (up) {
						job.phase = 'succeeded';
						job.finished_at = Date.now();
						this.log(job, `Node '${target.node}' is reachable!`);
					} else {
						job.phase = 'failed';
						job.finished_at = Date.now();
						job.error = `Node '${target.node}' did not become reachable within ${cfg.bootTimeoutSeconds}s after wake`;
						this.log(job, job.error);
					}
				} else {
					this.log(
						job,
						`UPS cycle dispatched — waiting up to ${cfg.bootTimeoutSeconds}s for Uplink to boot…`
					);
					const up = await this.waitForUplinkOnline(cfg.bootTimeoutSeconds);
					if (up) {
						job.phase = 'succeeded';
						job.finished_at = Date.now();
						this.log(job, 'Uplink is back online!');
					} else {
						job.phase = 'failed';
						job.finished_at = Date.now();
						job.error = `Uplink did not respond within ${cfg.bootTimeoutSeconds}s after wake`;
						this.log(job, job.error);
					}
				}
			} catch (err) {
				job.phase = 'failed';
				job.finished_at = Date.now();
				job.error = err instanceof Error ? err.message : String(err);
				this.log(job, `Wake failed: ${job.error}`);
			}
		})();

		return { status: 202, body: { job } };
	}

	async startGracefulCycle(opts: {
		targetId?: string;
		unloadFirst?: boolean;
		forceShutdown?: boolean;
		settleSeconds?: number;
	}): Promise<{ status: number; body: Record<string, unknown> }> {
		return this.withStartLock('wait 30 seconds between UPS power-cycle commands', () =>
			this.startGracefulCycleUnlocked(opts)
		);
	}

	private async startGracefulCycleUnlocked(opts: {
		targetId?: string;
		unloadFirst?: boolean;
		forceShutdown?: boolean;
		settleSeconds?: number;
	}): Promise<{ status: number; body: Record<string, unknown> }> {
		if (isMockMode()) {
			if (!opts.unloadFirst && !opts.forceShutdown) {
				return {
					status: 409,
					body: {
						code: 'active_workloads',
						error: 'Models are currently running (ds41f). Choose Unload First or Force Fleet Shutdown to power-cycle.',
						active_groups: ['ds41f'],
						active_services: []
					}
				};
			}
			const job: AuroraPowerJob = {
				id: this.jobSeq++,
				kind: 'graceful_cycle',
				target_id: 'fleet-nut',
				phase: opts.unloadFirst ? 'unloading' : 'shutting_down',
				started_at: Date.now(),
				finished_at: null,
				error: null,
				log: [opts.unloadFirst ? '[demo] Unloading running models…' : '[demo] Dispatching forced fleet shutdown…']
			};
			this.currentJob = job;
			this.lastWakeAt = Date.now();
			void (async () => {
				if (opts.unloadFirst) {
					await new Promise((r) => setTimeout(r, 1200));
					job.phase = 'shutting_down';
					this.log(job, 'Shutting down Spark fleet (peers first, controller last)…');
				}
				await new Promise((r) => setTimeout(r, 1200));
				job.phase = 'waiting_offline';
				this.log(job, 'Waiting for Uplink to go offline…');
				await new Promise((r) => setTimeout(r, 1000));
				job.phase = 'settling';
				this.log(job, 'Uplink offline — settling for clean kernel halt…');
				await new Promise((r) => setTimeout(r, 1000));
				job.phase = 'cycling_ups';
				this.log(job, 'Sending NUT shutdown.return to cyberpower@192.0.2.50…');
				await new Promise((r) => setTimeout(r, 1200));
				job.phase = 'waiting_for_uplink';
				this.log(job, 'Waiting for Uplink /api/health to return…');
				await new Promise((r) => setTimeout(r, 1200));
				job.phase = 'succeeded';
				job.finished_at = Date.now();
				this.log(job, 'Full power-cycle complete — Uplink is back online!');
			})();
			return { status: 202, body: { job } };
		}

		const cfg = await loadPowerConfig();
		const target = opts.targetId
			? cfg.targets.find((t) => t.id === opts.targetId)
			: (cfg.targets.find((t) => t.scope === 'fleet') ?? cfg.targets[0]);
		if (!target) {
			return { status: 400, body: { error: 'no Aurora UPS/power target configured (set AURORA_NUT_HOST in aurora/.env)' } };
		}
		if (target.scope !== 'fleet') {
			return {
				status: 400,
				body: {
					code: 'invalid_target_scope',
					error: `target '${target.id}' is node-scoped; fleet Graceful Power-Cycle requires a scope="fleet" target`
				}
			};
		}
		if (target.driver === 'nut' && (!target.user || !target.password)) {
			return { status: 400, body: { error: 'set AURORA_NUT_USER and AURORA_NUT_PASSWORD in aurora/.env to enable Power-Cycle' } };
		}

		const unsafe = await this.ensureNutSafeForCycle(target);
		if (unsafe) {
			return { status: 409, body: { code: 'ups_not_ready', error: unsafe } };
		}

		const uplink = await probeUplink();
		if (!uplink.online) {
			return await this.startWakeUnlocked({ targetId: target.id });
		}
		if (uplink.workloadProbeError && !opts.forceShutdown) {
			return {
				status: 502,
				body: {
					code: 'workload_probe_failed',
					error: `Unable to verify running workloads before power-cycle (${uplink.workloadProbeError}). Resolve Uplink connectivity/auth or pass force_shutdown=true.`
				}
			};
		}

		const hasActive = uplink.activeGroups.length > 0 || uplink.activeServices.length > 0;
		if (hasActive && !opts.unloadFirst && !opts.forceShutdown) {
			const parts: string[] = [];
			if (uplink.activeGroups.length > 0) parts.push(`models: ${uplink.activeGroups.join(', ')}`);
			if (uplink.activeServices.length > 0) parts.push(`services: ${uplink.activeServices.join(', ')}`);
			return {
				status: 409,
				body: {
					code: 'active_workloads',
					error: `Active workloads detected (${parts.join('; ')}). Choose Unload First or Force Fleet Shutdown before power-cycling.`,
					active_groups: uplink.activeGroups,
					active_services: uplink.activeServices
				}
			};
		}

		const settleSecs = clampInt(
			opts.settleSeconds !== undefined ? String(opts.settleSeconds) : undefined,
			cfg.settleSeconds,
			5,
			300
		);
		const job: AuroraPowerJob = {
			id: this.jobSeq++,
			kind: 'graceful_cycle',
			target_id: target.id,
			phase: opts.unloadFirst ? 'unloading' : 'shutting_down',
			started_at: Date.now(),
			finished_at: null,
			error: null,
			log: []
		};
		this.currentJob = job;

		void (async () => {
			try {
				if (opts.unloadFirst && hasActive) {
					this.log(job, 'Unloading all running models & services via Uplink (fleet/down)…');
					const unloadRes = await uplinkFetch(
						'fleet/down',
						{
							method: 'POST',
							headers: { 'Content-Type': 'application/json' },
							body: '{}'
						},
						10_000
					);
					if (!unloadRes.ok) {
						const errBody = (await unloadRes.json().catch(() => ({}))) as { error?: string };
						throw new Error(errBody.error || `Uplink fleet unload refused (HTTP ${unloadRes.status})`);
					}
					const unloadBody = (await unloadRes.json().catch(() => ({}))) as {
						already_idle?: boolean;
						operation?: { id?: number };
					};
					if (unloadRes.status === 200 && unloadBody.already_idle) {
						this.log(job, 'Fleet is already idle.');
					} else {
						const expectedOpId = unloadBody.operation?.id;
						const unloadDeadline = Date.now() + 180_000;
						let unloaded = false;
						while (Date.now() < unloadDeadline) {
							await new Promise((r) => setTimeout(r, 1500));
							let opRes: Response;
							try {
								opRes = await uplinkFetch('operation', { method: 'GET' }, 3000);
							} catch {
								continue;
							}
							if (!opRes.ok) {
								continue;
							}
							const opPayload = (await opRes.json().catch(() => null)) as {
								operation?: { id?: number; state?: string; error?: string | null } | null;
							} | null;
							if (!opPayload) {
								continue;
							}
							const op = opPayload.operation;
							if (!op) {
								throw new Error(
									'Uplink reported no active or completed fleet/down operation; aborting graceful power-cycle for safety'
								);
							}
							if (expectedOpId !== undefined && op.id !== expectedOpId) {
								throw new Error(
									`Fleet unload operation #${expectedOpId} was superseded by operation #${op.id ?? 'unknown'}; aborting graceful power-cycle for safety`
								);
							}
							if (op.state !== 'running') {
								if (op.state !== 'succeeded') {
									throw new Error(
										op.error || `Fleet unload ended in state '${op.state ?? 'unknown'}'`
									);
								}
								unloaded = true;
								break;
							}
						}
						if (!unloaded) {
							throw new Error('Fleet unload did not finish within 180s; aborting graceful power-cycle for safety');
						}
						this.log(job, 'Fleet unload complete.');
					}
				}

				job.phase = 'shutting_down';
				this.log(job, 'Dispatching fleet shutdown to Uplink (peers first, controller last)…');
				const sdRes = await uplinkFetch(
					'maintenance/shutdown',
					{
						method: 'POST',
						headers: { 'Content-Type': 'application/json' },
						body: JSON.stringify({ force: Boolean(opts.forceShutdown) })
					},
					8000
				);
				if (!sdRes.ok) {
					const errBody = (await sdRes.json().catch(() => ({}))) as { error?: string };
					throw new Error(errBody.error || `Uplink shutdown refused (HTTP ${sdRes.status})`);
				}

				job.phase = 'waiting_offline';
				this.log(job, 'Waiting for Uplink controller to power off (go unreachable)…');
				const offlineDeadline = Date.now() + 180_000;
				let wentOffline = false;
				while (Date.now() < offlineDeadline) {
					await new Promise((r) => setTimeout(r, 3000));
					const p = await probeUplink();
					if (!p.online) {
						wentOffline = true;
						break;
					}
				}
				if (!wentOffline) {
					throw new Error('Uplink stayed reachable for 180s after shutdown; aborting UPS power-cycle for safety');
				}

				job.phase = 'settling';
				this.log(job, `Uplink is offline — waiting ${settleSecs}s for all Sparks to finish halting…`);
				await new Promise((r) => setTimeout(r, settleSecs * 1000));

				const recheckUnsafe = await this.ensureNutSafeForCycle(target);
				if (recheckUnsafe) {
					throw new Error(recheckUnsafe);
				}

				job.phase = 'cycling_ups';
				await this.executeTargetWake(job, target);

				job.phase = 'waiting_for_uplink';
				this.log(job, `UPS power-cycle dispatched — waiting up to ${cfg.bootTimeoutSeconds}s for Uplink to boot…`);
				const backUp = await this.waitForUplinkOnline(cfg.bootTimeoutSeconds);
				if (backUp) {
					job.phase = 'succeeded';
					job.finished_at = Date.now();
					this.log(job, 'Full power-cycle complete — Uplink is back online!');
				} else {
					job.phase = 'failed';
					job.finished_at = Date.now();
					job.error = `Uplink did not respond within ${cfg.bootTimeoutSeconds}s after UPS power-cycle`;
					this.log(job, job.error);
				}
			} catch (err) {
				job.phase = 'failed';
				job.finished_at = Date.now();
				job.error = err instanceof Error ? err.message : String(err);
				this.log(job, `Graceful power-cycle stopped: ${job.error}`);
			}
		})();

		return { status: 202, body: { job } };
	}
}

let singleton: PowerController | null = null;
export function getPowerController(): PowerController {
	if (!singleton) singleton = new PowerController();
	return singleton;
}
