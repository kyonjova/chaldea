import net from 'node:net';
import type { RequestEvent } from '@sveltejs/kit';
import type {
	AuditEntry,
	BenchmarkRun,
	DownloadJob,
	FlareNodeParity,
	FlareParityReport,
	FlareUpdateChannel,
	FlareUpdateJob,
	FlareUpdateSettings,
	GatewayHookSettingRow,
	GroupCrash,
	GroupMetricsLive,
	GroupPoint,
	IgnitionJob,
	IgnitionNodeCandidate,
	LiveSample,
	MaintenanceJob,
	NodeLive,
	Operation,
	OrbitRunSpec,
	QuietHoursConfig,
	QuietHoursStatus,
	QuietHoursWeekday,
	RecipeCatalogItem,
	SavedGroup,
	ServiceStatus
} from '$lib/types';
import {
	BENCH_CATALOG,
	GIB,
	GROUP_DEFS,
	MOCK_HUB_SEARCH_CATALOG,
	MOCK_TETRIS_HTML,
	NODE_NAMES,
	buildMockCatalogCores,
	buildMockCatalogInventory,
	buildMockCatalogRecipes,
	buildMockRequestMetrics,
	createInitialMockFlareUpdateConfig,
	createInitialMockQuietHours,
	createInitialMockBenchHistory,
	createInitialMockServices,
	createMockNodeAgent,
	type MockGroupDef
} from './mock-fixtures.ts';
import {
	applyGatewayHooksUpdate,
	buildSettingsView,
	createInitialSettingsValues,
	getSettingsField,
	initialConfiguredSettingKeys,
	redactSecretUrl
} from './mock-settings.ts';
import {
	BEARER_PREFIX_ERROR,
	hasBearerPrefix,
	normalizeSettingValue,
	validateNtfyTopicUrl,
	type GatewayHookWriteRow
} from '../settingsForm.ts';
import auroraPackage from '../../../package.json' with { type: 'json' };
import { buildCommandPreview, buildPlanPreview } from './mock-command.ts';
import { simulateMockJob, sleepCancelable } from './mock-simulation.ts';
import { jsonRes, sseRes } from './mock-http.ts';
import { buildMockIgnitionNodes, buildMockIgnitionPlacements } from './mock-ignition.ts';
import { buildQuietHoursStatus } from './mock-quiet-hours.ts';
import { resetMockGatewayForTests } from './mock-gateway.ts';

function buildMockDoctorReport(fabricMode?: string) {
	const checks = [
		{
			name: 'config',
			status: 'pass',
			detail: 'uplink.toml loaded (listen=0.0.0.0:7575, backend=auto, topology=ring)'
		},
		{ name: 'api_keys', status: 'pass', detail: '2 key(s) in keys.toml (mode 0600)' },
		{ name: 'tls', status: 'pass', detail: 'TLS enabled (cert.pem, key mode 0600)' },
		{ name: 'flare', status: 'pass', detail: '~/.local/bin/flare (flare 0.0.0)' },
		{
			name: 'orbit',
			status: 'pass',
			detail: 'orbit.toml (1 cluster, 4 paired nodes); controller.key mode 0600'
		},
		{ name: 'rdma', status: 'pass', detail: 'all 4 port(s) ACTIVE @ 200 Gb/sec (ConnectX-7)' },
		{
			name: 'ssh_peers',
			status: 'pass',
			detail: 'passwordless SSH OK to spark-1, spark-2, spark-3'
		},
		{ name: 'models_dir', status: 'pass', detail: '/mnt/models (network/NFS, 15750.1 GiB free)' },
		{
			name: 'cores_dir',
			status: 'pass',
			detail: '/home/operator/hyperflare/flare-cores (local NVMe, 2116.1 GiB free)'
		},
		{
			name: 'path_migration',
			status: 'pass',
			detail: 'HyperFlare, FLARE-core, and ComfyUI default paths are current'
		},
		{
			name: 'helpers',
			status: 'pass',
			detail: 'all 3 installed helper script(s) match this chaldea binary'
		}
	];
	if (fabricMode !== undefined) {
		const parts = fabricMode
			.split(',')
			.map((part) => part.trim())
			.filter(Boolean);
		const validParts = new Set(['ring', 'chain', 'proxy', 'switch-only']);
		const valid =
			parts.length > 0 &&
			parts.every((part) => validParts.has(part)) &&
			!(parts.includes('ring') && parts.includes('chain')) &&
			(parts.includes('ring') || parts.includes('chain'));
		if (!valid) {
			checks.push({
				name: 'fabric',
				status: 'warn',
				detail: `invalid fabric mode '${fabricMode}': use ring or chain, optionally with proxy and/or switch-only`
			});
		} else {
			checks.push({
				name: 'fabric-discover',
				status: 'pass',
				detail: `orbit discover (${fabricMode}): 4 paired agents, controller reachable`
			});
			checks.push({
				name: 'fabric-check',
				status: 'pass',
				detail: `${fabricMode}: all 4 rails present and readable (read-only; no --write)`
			});
		}
	}
	return {
		ok: !checks.some((check) => check.status === 'fail'),
		host: 'spark-0',
		config_dir: '/home/operator/.config/chaldea',
		state_dir: '/home/operator/.local/state/chaldea',
		checks
	};
}

interface RunningLaunch {
	group: string;
	def: MockGroupDef;
	id: string;
	startedAt: number;
	serving: boolean;
	sleeping: boolean;
	sleepLevel: number | null;
	completed: number;
	peakPrefill: { value: number; at: number } | null;
	peakGen: { value: number; at: number } | null;
	peakC1Gen: { value: number; at: number } | null;
	logLines: string[];
	forcedBusy: number;
}

class MockCluster {
	private tick = 0;
	private startedAt = Date.now();
	private instanceSeq = 1;
	private instanceId = 'mock-uplink-1';
	private running = new Map<string, RunningLaunch>();
	private lastCrash: GroupCrash | null = null;
	private historyNode = new Map<
		string,
		{ at: number[]; memory_free: number[]; utilization: number[]; temperature: number[] }
	>();
	private historyGroup = new Map<string, GroupPoint[]>();
	private historyUps: {
		at: number[];
		load_w: (number | null)[];
		load_pct: (number | null)[];
		battery_charge: (number | null)[];
		on_battery: boolean[];
	} = { at: [], load_w: [], load_pct: [], battery_charge: [], on_battery: [] };
	private opSeq = 1;
	private currentOp: Operation | null = null;
	private opCancelRequested = false;
	private opSubscribers = new Set<(ev: { event: 'state' | 'line'; data: unknown }) => void>();
	private sampleSubscribers = new Set<(sample: LiveSample) => void>();
	private logSubscribers = new Map<
		string,
		Set<{ push: (line: string) => void; close: () => void }>
	>();
	private quietHours: QuietHoursConfig = createInitialMockQuietHours();
	private settingsValues: Record<string, unknown> = createInitialSettingsValues();
	private configuredSettings = initialConfiguredSettingKeys();
	private runtimeNotifyUrl: string | null =
		typeof this.settingsValues['notify.ntfy_url'] === 'string'
			? this.settingsValues['notify.ntfy_url']
			: null;
	private runtimeNotifyToken: string | null =
		typeof this.settingsValues['notify.token'] === 'string'
			? this.settingsValues['notify.token']
			: null;
	private mockArtifacts = new Map<string, string>([['tetris-ds41f.html', MOCK_TETRIS_HTML]]);
	private quietHoursSnoozedWindow: string | null = null;
	private quietHoursLastUnloadedAt: number | null = null;
	private quietHoursLastUnloadedGroups: string[] = [];
	private quietHoursLastUnloadedServices: string[] = [];
	private quietHoursLastResumedAt: number | null = null;
	private quietHoursLastEvent: string | null = null;
	private quietHoursLastError: string | null = null;
	private flareUpdateSeq = 1;
	private flareReleaseVersion = '0.8.0';
	private flareUpdateConfig: FlareUpdateSettings = createInitialMockFlareUpdateConfig();
	private currentFlareUpdate: FlareUpdateJob | null = null;
	private lastFlareParity: FlareParityReport | null = null;
	private flareUpdateCancelRequested = false;
	private flareUpdateSubscribers = new Set<
		(ev: { event: 'state' | 'line' | 'cleared'; data: unknown }) => void
	>();
	private idleUnloadConfig = 30;
	private idleUnloadOverride: number | null = null;
	private wakeSleepingGroups = false;
	private services: ServiceStatus[] = createInitialMockServices();
	private serviceLogs = new Map<string, string[]>();
	private benchSeq = 2;
	private currentBench: BenchmarkRun | null = null;
	private benchHistory: BenchmarkRun[] = createInitialMockBenchHistory();
	private benchCancelRequested = false;
	private benchSubscribers = new Set<(ev: { event: 'state' | 'line'; data: unknown }) => void>();
	private dlSeq = 1;
	private currentDl: DownloadJob | null = null;
	private dlHistory: DownloadJob[] = [];
	private dlCancelRequested = false;
	private dlSubscribers = new Set<(ev: { event: 'state' | 'line'; data: unknown }) => void>();
	private ignSeq = 1;
	private activeIgns = new Map<number, IgnitionJob>();
	private ignHistory: IgnitionJob[] = [];
	private ignCancelIds = new Set<number>();
	private ignSubscribers = new Set<(ev: { event: 'state' | 'line'; data: unknown }) => void>();
	private maintSeq = 1;
	private currentMaint: MaintenanceJob | null = null;
	private maintCancelRequested = false;
	private maintSubscribers = new Set<
		(ev: { event: 'state' | 'line' | 'cleared'; data: unknown }) => void
	>();
	private orcaVersion = '0.1.8';
	private readonly orcaLatestVersion = '0.1.9';
	private hfVersion = '2.3.0';
	private readonly hfLatestVersion = '2.6.0';
	private astrolabeVersion = '0.1.6';
	private readonly astrolabeLatestVersion = '0.1.7';
	private auditEntries: AuditEntry[] = [];
	private auditSubscribers = new Set<(entry: AuditEntry) => void>();
	private customGroups: MockGroupDef[] = [...GROUP_DEFS];
	private timer: ReturnType<typeof setInterval> | null = null;

	constructor() {
		const now = Date.now();
		// Boot with ds41f serving and 300s of realistic history so uPlot looks alive immediately
		const launchId = 'ds41f-20261208T231000Z-a7f2';
		this.running.set('ds41f', {
			group: 'ds41f',
			def: GROUP_DEFS[0],
			id: launchId,
			startedAt: now - 420_000,
			serving: true,
			sleeping: false,
			sleepLevel: null,
			completed: 48,
			peakPrefill: { value: 2418.4, at: now - 140_000 },
			peakGen: { value: 162.4, at: now - 110_000 },
			peakC1Gen: { value: 84.7, at: now - 95_000 },
			forcedBusy: 0,
			logLines: [
				`[rank 0 spark-0] Flare Orbit launch ${launchId} (tp=4, --roce-ring)`,
				`[rank 0 spark-0] ConnectX-7 RoCE v2 ring established across spark-0..spark-3 (400 Gbps bi-dir)`,
				`[rank 0 spark-0] Engram table attached: storage=disk, cache=32G, resident_scales=true`,
				`[rank 0 spark-0] Lossless KV codec enabled: placement=gpu (CUDA rANS GKV1)`,
				`[rank 0 spark-0] KV pool allocated: 1,572,864 tokens across 4 unified-memory GB10 ranks`,
				`[rank 0 spark-0] HTTP OpenAI server listening on http://192.0.2.10:7777`
			]
		});

		for (const n of NODE_NAMES) {
			this.historyNode.set(n, { at: [], memory_free: [], utilization: [], temperature: [] });
		}
		this.historyGroup.set('ds41f', []);

		// Backfill 300 seconds of smooth telemetry history
		const backfillStart = now - 300_000;
		for (let i = 0; i < 300; i++) {
			this.advanceStep(backfillStart + i * 1000, i);
		}
		this.tick = 300;
		this.auditEntries = [
			{
				at: now - 420_000,
				category: 'control',
				event: 'finished',
				kind: 'start',
				group: 'ds41f',
				key: 'operator',
				state: 'succeeded'
			},
			{
				at: now - 882_000,
				category: 'benchmarks',
				event: 'benchmark_finished',
				group: 'ds41f',
				key: 'operator',
				state: 'succeeded'
			},
			{
				at: now - 1_400_000,
				category: 'control',
				event: 'finished',
				kind: 'purge',
				key: 'operator',
				state: 'succeeded'
			}
		];

		this.timer = setInterval(() => {
			this.tick++;
			const sample = this.advanceStep(Date.now(), this.tick);
			for (const sub of this.sampleSubscribers) {
				sub(sample);
			}
		}, 1000);
		this.timer.unref?.();
	}

	dispose() {
		if (this.timer) {
			clearInterval(this.timer);
			this.timer = null;
		}
	}

	private isBurst(step: number): boolean {
		const mod = step % 28;
		return mod >= 4 && mod <= 17;
	}

	private findGroupDef(name: string): MockGroupDef | undefined {
		return (
			this.running.get(name)?.def ??
			this.customGroups.find((g) => g.name === name) ??
			GROUP_DEFS.find((g) => g.name === name)
		);
	}

	private advanceStep(at: number, step: number): LiveSample {
		const busyWave = this.isBurst(step);
		const prefillSpike = step % 28 === 4 || step % 28 === 5;
		const wave = Math.sin(step * 0.27) * 0.5 + 0.5;
		const jitter = (seed: number) => Math.sin(step * 0.61 + seed * 1.7) * 0.5;

		// Update per-group points
		for (const [name, launch] of this.running) {
			const def = launch.def ?? this.findGroupDef(name);
			if (!def) continue;
			const awake = launch.serving && !launch.sleeping;
			const active = awake ? (launch.forcedBusy > 0 ? launch.forcedBusy : busyWave ? 1 : 0) : 0;
			const pending = awake ? (launch.forcedBusy > 1 ? launch.forcedBusy - 1 : 0) : 0;
			const singleStreamGenTps = def.baseGenTps + wave * 11.4 + jitter(1) * 4.2;
			const genTps =
				active > 1
					? singleStreamGenTps * (1 + 0.52 * Math.min(active - 1, 7))
					: active === 1
						? singleStreamGenTps
						: 0;
			const prefillTps =
				active > 0 && prefillSpike
					? def.basePrefillTps + wave * 420
					: active > 0
						? 180 + wave * 90
						: 0;
			const reusedTps = active > 0 ? prefillTps * 0.62 : 0;
			const verifyPerSec = active > 0 ? genTps / 2.58 : 0;
			const cachedTokens = Math.round(def.kvTotalTokens * (0.24 + wave * 0.08));
			const activeTokens = active > 0 ? Math.round(def.kvTotalTokens * (0.11 + wave * 0.06)) : 0;
			const freeTokens = Math.max(0, def.kvTotalTokens - cachedTokens - activeTokens);

			if (prefillTps > (launch.peakPrefill?.value ?? 0)) {
				launch.peakPrefill = { value: prefillTps, at };
			}
			if (genTps > (launch.peakGen?.value ?? 0)) {
				launch.peakGen = { value: Number(genTps.toFixed(1)), at };
			}
			if (active === 1 && pending === 0 && genTps > (launch.peakC1Gen?.value ?? 0)) {
				launch.peakC1Gen = { value: Number(genTps.toFixed(1)), at };
			}
			if (step % 28 === 18 && launch.serving && !launch.sleeping) {
				launch.completed += 1;
			}

			const acceptedPerRound = active > 0 ? Number((1.48 + wave * 0.24).toFixed(3)) : null;
			const plannedDepth = active > 0 ? Number((2.48 + wave * 0.34).toFixed(2)) : null;
			const pt: GroupPoint = {
				at,
				prefill_tps: Number(prefillTps.toFixed(1)),
				generation_tps: Number(genTps.toFixed(1)),
				verify_per_second: Number(verifyPerSec.toFixed(1)),
				reused_tps: Number(reusedTps.toFixed(1)),
				acceptance: acceptedPerRound,
				mean_toks_per_step:
					acceptedPerRound != null ? Number((1 + acceptedPerRound).toFixed(3)) : null,
				accept_rate:
					acceptedPerRound != null && plannedDepth != null && plannedDepth > 0
						? Number(Math.min(1, acceptedPerRound / plannedDepth).toFixed(3))
						: null,
				depth: plannedDepth,
				active,
				pending,
				completed: launch.completed,
				failed: 0,
				kv_total_tokens: def.kvTotalTokens,
				kv_free_tokens: freeTokens,
				kv_cached_tokens: cachedTokens,
				first_response_median_seconds: 0.29
			};

			const arr = this.historyGroup.get(name) ?? [];
			arr.push(pt);
			if (arr.length > 3600) arr.shift();
			this.historyGroup.set(name, arr);
		}

		// Update per-node history
		for (let i = 0; i < NODE_NAMES.length; i++) {
			const node = NODE_NAMES[i];
			const holder = this.groupHoldingNode(node);
			const active = holder
				? (this.historyGroup.get(holder.group)?.at(-1)?.active ?? 0) > 0
				: false;
			const def = holder ? (holder.def ?? this.findGroupDef(holder.group) ?? null) : null;
			const memTotal = Math.round(122 * GIB);
			const usedGib = def
				? def.memUsedGib + (i === 0 ? 1.8 : 0.4) + jitter(i) * 0.3
				: 8.4 + i * 0.4;
			const memFree = Math.max(2 * GIB, Math.round((122 - usedGib) * GIB));
			const util = holder
				? active
					? Math.min(99, Math.round(92 + jitter(i) * 8))
					: Math.round(2 + Math.abs(jitter(i)) * 3)
				: 0;
			const temp = holder
				? Math.round((active ? 64 : 45) + (i === 0 ? 4 : i === 1 ? 3 : 0) + jitter(i) * 3)
				: Math.round(41 + i + jitter(i) * 2);

			const h = this.historyNode.get(node)!;
			h.at.push(at);
			h.memory_free.push(memFree);
			h.utilization.push(util);
			h.temperature.push(temp);
			if (h.at.length > 3600) {
				h.at.shift();
				h.memory_free.shift();
				h.utilization.shift();
				h.temperature.shift();
			}
		}

		// Record realistic 4-Spark UPS wall draw (idle ~90 W -> active TP4 inference ~420 W on 1000 W UPS)
		const anyActive = [...this.running.keys()].some(
			(name) => (this.historyGroup.get(name)?.at(-1)?.active ?? 0) > 0
		);
		const anyLoaded = this.running.size > 0;
		const loadPct = anyActive
			? Math.min(85, Math.max(36, Math.round(42 + Math.sin(step / 9) * 3)))
			: anyLoaded
				? 15
				: 9;
		const loadW = loadPct * 10;
		this.historyUps.at.push(at);
		this.historyUps.load_w.push(loadW);
		this.historyUps.load_pct.push(loadPct);
		this.historyUps.battery_charge.push(100);
		this.historyUps.on_battery.push(false);
		if (this.historyUps.at.length > 3600) {
			this.historyUps.at.shift();
			this.historyUps.load_w.shift();
			this.historyUps.load_pct.shift();
			this.historyUps.battery_charge.shift();
			this.historyUps.on_battery.shift();
		}

		return this.buildLiveSample(at);
	}

	private groupHoldingNode(node: string): RunningLaunch | null {
		for (const [name, launch] of this.running) {
			const def = launch.def ?? this.findGroupDef(name);
			if (def?.nodes.includes(node)) return launch;
		}
		return null;
	}

	buildLiveSample(at = Date.now()): LiveSample {
		const groups: Record<string, GroupMetricsLive> = {};
		for (const [name, launch] of this.running) {
			const def = launch.def ?? this.findGroupDef(name);
			if (!def) continue;
			const pts = this.historyGroup.get(name) ?? [];
			const latest = pts.at(-1) ?? null;
			const active = (latest?.active ?? 0) > 0;
			groups[name] = {
				launch: launch.id,
				model: def.model,
				running: true,
				serving: launch.serving,
				sleeping: launch.sleeping,
				sleep_level: launch.sleepLevel,
				uptime_seconds: Math.max(1, Math.floor((at - launch.startedAt) / 1000)),
				ranks: def.nodes.map((node, rank) => ({ rank, node })),
				latest,
				peaks: {
					prefill_tps: launch.peakPrefill,
					generation_tps: launch.peakGen,
					c1_generation_tps: launch.peakC1Gen
				},
				detail: launch.serving
					? {
							url: `http://192.0.2.10:${def.port}`,
							model: {
								id: def.model,
								max_model_len: def.maxModelLen,
								max_concurrency: 16,
								prefill_chunk_size: 4096,
								...(def.modality ? { modality: def.modality } : {}),
								...(def.inputModalities ? { input_modalities: def.inputModalities } : {}),
								...(def.outputModalities ? { output_modalities: def.outputModalities } : {})
							},
							max_concurrency: 16,
							cancelled: 0,
							tps_1m: active ? Number((def.baseGenTps * 0.72).toFixed(1)) : 18.4,
							step_ms: active
								? Number((1000 / Math.max(1, latest?.verify_per_second ?? 28)).toFixed(1))
								: null,
							cache_hit_rate: 0.78,
							checkpoints: 4,
							host_cache_mem_bytes: 18 * GIB,
							host_cache_disk_bytes: 0,
							mtp_depths: [
								{ depth: 1, rate: 0.78, live: active },
								{ depth: 2, rate: 0.56, live: active },
								{ depth: 3, rate: 0.37, live: active },
								{ depth: 4, rate: 0.21, live: active }
							],
							mtp_accept_rate: latest?.accept_rate ?? 0.62,
							mean_toks_per_step: latest?.mean_toks_per_step ?? 2.54,
							draft_rounds: Math.max(120, launch.completed * 42 + this.tick * 4),
							speculative_draft_tokens: 4,
							swapped_requests: 0,
							finish_reasons: {
								stop: Math.max(1, (latest?.completed ?? 42) - 6),
								tool_calls: 5,
								length: 1
							},
							sampling_clamps: {},
							engram: def.hasEngram
								? {
										storage: 'disk',
										resident_scales: true,
										gathers_total: 14_820 + this.tick * 12,
										gathers_per_sec: active ? 29.4 : 0,
										avg_gather_ms: active ? 0.64 : null,
										row_cache_resident_rows: 1_842_000,
										row_cache_capacity_rows: 2_097_152,
										row_cache_bytes: Math.round(28.2 * GIB),
										resident_scale_bytes: Math.round(2.4 * GIB),
										row_cache_hit_rate: 0.914,
										row_cache_live_hit_rate: active ? 0.942 : null,
										disk_read_iops: active ? 680 : 0,
										disk_read_bps: active ? 185 * 1024 * 1024 : 0
									}
								: null,
							kv_codec: def.hasKvCodec
								? {
										placement: 'gpu',
										original_bytes: Math.round(14.8 * GIB),
										stored_bytes: Math.round(6.3 * GIB),
										compression_ratio: 2.35
									}
								: null,
							request_metrics: buildMockRequestMetrics(launch.completed, active)
						}
					: null
			};
		}

		const nodes: Record<string, NodeLive> = {};
		const memTotal = Math.round(122 * GIB);
		for (let i = 0; i < NODE_NAMES.length; i++) {
			const name = NODE_NAMES[i];
			const h = this.historyNode.get(name)!;
			const memFree = h.memory_free.at(-1) ?? Math.round(112 * GIB);
			const util = h.utilization.at(-1) ?? 0;
			const temp = h.temperature.at(-1) ?? 43;
			const holder = this.groupHoldingNode(name);
			const active = util >= 15;
			const powerW = active
				? Number((30.5 + (i % 2) * 2.1).toFixed(1))
				: Number((4.1 + i * 0.2).toFixed(1));
			const cpuPct = active
				? Number((19.5 + (i % 2) * 3.2).toFixed(1))
				: Number((2.8 + i * 0.4).toFixed(1));
			const cpuTemp = active ? 76 + (i === 0 ? 11 : i === 1 ? 6 : 1) : 48 + i;

			nodes[name] = {
				reachable: true,
				error: null,
				memory_kind: 'unified',
				memory_total: memTotal,
				memory_free: memFree,
				utilization: util,
				temperature: temp,
				disk_free: Math.round((2100 + i * 320) * GIB),
				agent: createMockNodeAgent(name, this.flareReleaseVersion),
				host: {
					cpu_pct: cpuPct,
					mem_used_bytes: memTotal - memFree,
					mem_total_bytes: memTotal,
					cpu_temp_c: cpuTemp,
					host_power_w: null,
					net_rx_bps: active ? 42 * 1024 * 1024 : 180 * 1024,
					net_tx_bps: active ? 38 * 1024 * 1024 : 120 * 1024,
					rdma_rx_bps: active ? 11.4 * 1024 * 1024 * 1024 : 0,
					rdma_tx_bps: active ? 11.2 * 1024 * 1024 * 1024 : 0,
					disk_read_bps: active ? 165 * 1024 * 1024 : 0,
					disk_write_bps: 4 * 1024 * 1024,
					rdma_links: ['roceP2p1s0f0:1', 'roceP2p1s0f1:1', 'rocep1s0f0:1', 'rocep1s0f1:1'].map(
						(port) => {
							const zeroCounters = {
								port_rcv_errors: 0,
								port_xmit_discards: 0,
								link_downed: 0,
								symbol_error: 0,
								local_link_integrity_errors: 0,
								out_of_sequence: 0,
								packet_seq_err: 0,
								roce_adp_retrans: 0
							};
							return {
								port,
								state: 'ACTIVE',
								active: true,
								rate: '200 Gb/sec (4X NDR)',
								rate_gbps: 200,
								errors: { ...zeroCounters },
								errors_delta: { ...zeroCounters }
							};
						}
					)
				},
				gpus: [
					{
						index: 0,
						name: 'NVIDIA GB10',
						revision: 'gb10',
						integrated: true,
						memory_total: memTotal,
						memory_free: memFree,
						utilization: util,
						temperature: temp,
						clock_mhz: active ? 2340 - i * 8 : 310,
						sm_max_mhz: 3003,
						power_w: powerW,
						power_limit_w: 85,
						pstate: active ? 'P0' : 'P8',
						throttle: [],
						group: holder?.id ?? null,
						procs: holder
							? [
									{
										pid: 1635790 + i * 107,
										name: 'flare',
										used_bytes: Math.round((memTotal - memFree) * 0.78)
									}
								]
							: []
					}
				]
			};
		}

		const latestUpsW = this.historyUps.load_w.at(-1) ?? 420;
		const latestUpsPct = this.historyUps.load_pct.at(-1) ?? 42;
		const upsLive = {
			connection_state: 'ok',
			status_label: 'On Mains (OL)',
			model: 'CP1500PFCLCDa',
			on_battery: false,
			low_battery: false,
			load_pct: latestUpsPct,
			realpower_nominal_w: 1000,
			estimated_load_w: latestUpsW,
			battery_charge: 100,
			last_poll_at: at
		};

		return {
			cluster: 'sparks-demo',
			at,
			groups,
			nodes,
			comfy: {
				state: this.services[0].state,
				busy: false,
				running: 0,
				pending: 0,
				url: this.services[0].url
			},
			services: this.services,
			ups: { live: upsLive }
		};
	}

	buildHistory(windowSec: number, groupFilter: string | null) {
		const live = this.buildLiveSample();
		const since = live.at - windowSec * 1000;

		const groups: Record<string, GroupMetricsLive> = {};
		for (const [name, g] of Object.entries(live.groups)) {
			if (groupFilter && groupFilter !== name) continue;
			const pts = (this.historyGroup.get(name) ?? []).filter((p) => p.at >= since);
			groups[name] = {
				...g,
				series: {
					at: pts.map((p) => p.at),
					prefill_tps: pts.map((p) => p.prefill_tps),
					generation_tps: pts.map((p) => p.generation_tps),
					verify_per_second: pts.map((p) => p.verify_per_second),
					reused_tps: pts.map((p) => p.reused_tps),
					acceptance: pts.map((p) => p.acceptance ?? null),
					mean_toks_per_step: pts.map((p) => p.mean_toks_per_step ?? null),
					accept_rate: pts.map((p) => p.accept_rate ?? null),
					depth: pts.map((p) => p.depth ?? null),
					active: pts.map((p) => p.active),
					pending: pts.map((p) => p.pending),
					kv_free_tokens: pts.map((p) => p.kv_free_tokens),
					kv_cached_tokens: pts.map((p) => p.kv_cached_tokens),
					first_response_median_seconds: pts.map((p) => p.first_response_median_seconds ?? null)
				}
			};
		}

		const nodes: Record<string, NodeLive> = {};
		for (const [name, n] of Object.entries(live.nodes)) {
			const h = this.historyNode.get(name)!;
			let start = 0;
			while (start < h.at.length && h.at[start] < since) start++;
			nodes[name] = {
				...n,
				series: {
					at: h.at.slice(start),
					memory_free: h.memory_free.slice(start),
					utilization: h.utilization.slice(start),
					temperature: h.temperature.slice(start)
				}
			};
		}

		let upsStart = 0;
		while (upsStart < this.historyUps.at.length && this.historyUps.at[upsStart] < since) {
			upsStart++;
		}

		return {
			cluster: live.cluster,
			at: live.at,
			window_seconds: windowSec,
			groups,
			nodes,
			comfy: live.comfy,
			services: live.services,
			ups: {
				live: live.ups?.live ?? null,
				series: {
					at: this.historyUps.at.slice(upsStart),
					load_w: this.historyUps.load_w.slice(upsStart),
					load_pct: this.historyUps.load_pct.slice(upsStart),
					battery_charge: this.historyUps.battery_charge.slice(upsStart),
					on_battery: this.historyUps.on_battery.slice(upsStart)
				}
			}
		};
	}

	getGroupsPayload() {
		const now = Date.now();
		const groups: SavedGroup[] = this.customGroups.map((def) => {
			const launch = this.running.get(def.name);
			const latest = this.historyGroup.get(def.name)?.at(-1);
			const active = launch ? (latest?.active ?? 0) : 0;
			const pending = launch ? (latest?.pending ?? 0) : 0;
			return {
				name: def.name,
				saved: true,
				state: launch ? 'running' : 'stopped',
				model: def.model,
				core: def.core,
				url: `http://192.0.2.10:${def.port}`,
				nodes: def.nodes,
				command: `flare orbit run ${def.core} --nodes ${def.nodes.join(',')} --name ${def.name} --persistent --port ${def.port}`,
				active,
				pending,
				launch: launch
					? {
							id: launch.id,
							running: true,
							uptime_seconds: Math.max(1, Math.floor((now - launch.startedAt) / 1000)),
							serving: launch.serving,
							sleeping: launch.sleeping,
							sleep_level: launch.sleepLevel,
							active,
							pending,
							ranks: def.nodes.map((node, rank) => ({ rank, node }))
						}
					: null
			};
		});

		return {
			cluster: 'sparks-demo',
			groups,
			retained: [],
			unreachable: [],
			operation: this.currentOp,
			last_crash: this.lastCrash
		};
	}

	setLastCrash(crash: GroupCrash | null) {
		this.lastCrash = crash;
	}

	private buildHealthDocument() {
		return {
			status: 'ok',
			healthy: true,
			degraded_reasons: [],
			version: auroraPackage.version,
			instance_id: this.instanceId,
			tls: false,
			flare: {
				version: '0.0.0-mock',
				orbit_backend: 'wire',
				orbit_wire_available: true
			},
			metrics_stream: {
				alive: true,
				last_sample_at: Date.now(),
				samples: this.tick,
				restarts: 0
			}
		};
	}

	private emitOp(event: 'state' | 'line', data: unknown) {
		for (const sub of this.opSubscribers) sub({ event, data });
	}

	private appendOpLog(line: string) {
		if (!this.currentOp) return;
		this.currentOp.log = [...(this.currentOp.log ?? []), line];
		this.currentOp.log_seq += 1;
		this.emitOp('line', { id: this.currentOp.id, line, seq: this.currentOp.log_seq });
		if (this.currentOp.group) {
			const launch = this.running.get(this.currentOp.group);
			if (launch) launch.logLines.push(line);
			const subs = this.logSubscribers.get(this.currentOp.group);
			if (subs) {
				for (const s of [...subs]) s.push(line);
			}
		}
	}

	private checkBusy(groupName: string, force: boolean, drain: boolean): Response | null {
		const launch = this.running.get(groupName);
		if (!launch) return null;
		const latest = this.historyGroup.get(groupName)?.at(-1);
		const active = latest?.active ?? 0;
		const pending = latest?.pending ?? 0;
		if ((active > 0 || pending > 0) && !force && !drain) {
			return jsonRes(
				{
					error: `group '${groupName}' is serving ${active} active and ${pending} queued request(s); pass force=true or drain=true`,
					busy: { group: groupName, active, pending }
				},
				409
			);
		}
		return null;
	}

	private ignitionOverlapError(targetName: string): Response | null {
		const target = this.customGroups.find((g) => g.name === targetName);
		if (!target) return null;
		for (const job of this.activeIgns.values()) {
			if (job.state !== 'running') continue;
			const jobNodes = job.nodes?.length ? job.nodes : [job.node];
			const hit = jobNodes.find((n) => target.nodes.includes(n));
			if (hit) {
				return jsonRes(
					{ error: `Spark '${hit}' is busy running Ignition core build #${job.id}` },
					409
				);
			}
		}
		return null;
	}

	private overlappingHolders(targetName: string): string[] {
		const target = this.findGroupDef(targetName);
		if (!target) return [];
		const holders: string[] = [];
		for (const [name, launch] of this.running) {
			if (name === targetName) continue;
			const def = launch.def ?? this.findGroupDef(name);
			if (def && def.nodes.some((n) => target.nodes.includes(n))) {
				holders.push(name);
			}
		}
		return holders;
	}

	private startAsyncOp(
		kind: string,
		group: string | null,
		runner: (op: Operation) => Promise<void>,
		extraPayload?: Record<string, unknown>
	): Response {
		if (this.currentOp?.state === 'running') {
			return jsonRes({ error: 'another operation is running', operation: this.currentOp }, 409);
		}
		const op: Operation = {
			id: this.opSeq++,
			kind,
			group,
			state: 'running',
			phase: 'starting',
			started_at: Date.now(),
			log: [],
			log_seq: 0
		};
		this.currentOp = op;
		this.opCancelRequested = false;
		this.emitOp('state', op);

		void runner(op)
			.then(() => {
				if (this.opCancelRequested) {
					op.state = 'cancelled';
					op.phase = 'cancelled';
				} else if (op.state === 'running') {
					op.state = 'succeeded';
					op.phase = 'ready';
				}
				op.finished_at = Date.now();
				this.emitOp('state', op);
			})
			.catch((err) => {
				op.state = 'failed';
				op.error = err instanceof Error ? err.message : String(err);
				op.finished_at = Date.now();
				this.emitOp('state', op);
			});

		return jsonRes({ operation: op, ...extraPayload }, 202);
	}

	async handle(
		event: RequestEvent,
		subpath: string,
		rawReqBody: Record<string, unknown> | null = null
	): Promise<Response> {
		const reqBody = rawReqBody ?? {};
		const method = event.request.method;

		if (subpath === 'health' && method === 'GET') {
			return jsonRes(this.buildHealthDocument());
		}

		if (subpath === 'groups' && method === 'GET') {
			return jsonRes(this.getGroupsPayload());
		}

		if (subpath === 'groups/crash/dismiss' && method === 'POST') {
			const cleared = this.lastCrash !== null;
			this.lastCrash = null;
			return jsonRes({ cleared });
		}

		if (subpath === 'cluster' && method === 'GET') {
			const live = this.buildLiveSample();
			return jsonRes({
				cluster: live.cluster,
				nodes: Object.entries(live.nodes).map(([name, n]) => ({ name, ...n })),
				comfy: live.comfy,
				services: live.services
			});
		}

		if (subpath === 'metrics' && method === 'GET') {
			const win = Math.min(
				3600,
				Math.max(30, Number(event.url.searchParams.get('window') ?? '300') || 300)
			);
			const group = event.url.searchParams.get('group');
			return jsonRes(this.buildHistory(win, group));
		}

		if (subpath === 'metrics/stream' && method === 'GET') {
			const encoder = new TextEncoder();
			let onSample: ((s: LiveSample) => void) | null = null;
			const stream = new ReadableStream({
				start: (controller) => {
					const push = (sample: LiveSample) => {
						try {
							controller.enqueue(
								encoder.encode(`event: sample\ndata: ${JSON.stringify(sample)}\n\n`)
							);
						} catch {
							if (onSample) this.sampleSubscribers.delete(onSample);
						}
					};
					push(this.buildLiveSample());
					onSample = push;
					this.sampleSubscribers.add(push);
				},
				cancel: () => {
					if (onSample) this.sampleSubscribers.delete(onSample);
				}
			});
			return sseRes(stream);
		}

		if (subpath === 'operation' && method === 'GET') {
			return jsonRes({ operation: this.currentOp });
		}

		if (subpath === 'operation/stream' && method === 'GET') {
			const encoder = new TextEncoder();
			let listener: ((ev: { event: 'state' | 'line'; data: unknown }) => void) | null = null;
			const stream = new ReadableStream({
				start: (controller) => {
					const send = (eventName: string, data: unknown) => {
						try {
							controller.enqueue(
								encoder.encode(`event: ${eventName}\ndata: ${JSON.stringify(data)}\n\n`)
							);
						} catch {
							if (listener) this.opSubscribers.delete(listener);
						}
					};
					if (this.currentOp) send('state', this.currentOp);
					listener = (ev) => send(ev.event, ev.data);
					this.opSubscribers.add(listener);
				},
				cancel: () => {
					if (listener) this.opSubscribers.delete(listener);
				}
			});
			return sseRes(stream);
		}

		if (subpath === 'operation/cancel' && method === 'POST') {
			if (!this.currentOp || this.currentOp.state !== 'running') {
				return jsonRes({ error: 'no operation is currently running' }, 409);
			}
			this.opCancelRequested = true;
			this.appendOpLog('[chaldea] cancellation requested by operator');
			return jsonRes({ operation: this.currentOp }, 202);
		}

		if (subpath === 'cluster/purge' && method === 'POST') {
			return this.startAsyncOp('purge', null, async (op) => {
				op.phase = 'purging';
				this.emitOp('state', op);
				for (const node of NODE_NAMES) {
					this.appendOpLog(`[purge] dropping page caches on ${node}...`);
					if (await sleepCancelable(350, () => this.opCancelRequested)) return;
				}
				this.appendOpLog('[purge] reclaimed 4.2 GiB across 4 nodes');
			});
		}

		// Demo helper endpoint (mock mode only): pin an active request on the running group so
		// operators can test the 409 busy -> Drain / Force flow on demand
		if (subpath === 'mock/busy' && method === 'POST') {
			const body = reqBody as { group?: string; count?: number };
			const target = body.group ? this.running.get(body.group) : [...this.running.values()][0];
			if (target) {
				target.forcedBusy = Math.max(0, Number(body.count ?? 0));
			}
			return jsonRes({ ok: true, group: target?.group ?? null, busy: target?.forcedBusy ?? 0 });
		}

		// Demo helper endpoint (mock mode only): close active group-log SSE streams so a reconnect
		// exercises retained-output replay without restarting the mock server.
		if (subpath === 'mock/logs/disconnect' && method === 'POST') {
			const body = reqBody as { group?: string };
			let disconnected = 0;
			for (const [group, subscribers] of [...this.logSubscribers.entries()]) {
				if (body.group && body.group !== group) continue;
				for (const subscriber of [...subscribers]) {
					subscriber.close();
					disconnected += 1;
				}
			}
			return jsonRes({ disconnected });
		}

		// Demo helper endpoint (mock mode only): append a fresh group-log line so the browser
		// smoke test can prove live output becomes visible after a reconnect replay.
		if (subpath === 'mock/logs/append' && method === 'POST') {
			const body = reqBody as { group?: string; line?: string };
			if (typeof body.group !== 'string' || typeof body.line !== 'string') {
				return jsonRes({ error: 'group and line are required' }, 400);
			}
			const launch = this.running.get(body.group);
			if (!launch) return jsonRes({ error: `group '${body.group}' is not running` }, 404);
			launch.logLines.push(body.line);
			for (const subscriber of [...(this.logSubscribers.get(body.group) ?? [])]) {
				subscriber.push(body.line);
			}
			return jsonRes({ ok: true, lines: launch.logLines.length });
		}

		if (subpath === 'switch' && method === 'POST') {
			const body = reqBody as {
				to?: string;
				force?: boolean;
				drain?: boolean;
			};
			const targetName = body.to ?? '';
			const def = this.findGroupDef(targetName);
			if (!def) return jsonRes({ error: `unknown group '${targetName}'` }, 404);
			const ignErr = this.ignitionOverlapError(targetName);
			if (ignErr) return ignErr;

			const holders = this.overlappingHolders(targetName);
			for (const h of holders) {
				const refused = this.checkBusy(h, Boolean(body.force), Boolean(body.drain));
				if (refused) return refused;
			}

			return this.startAsyncOp('switch', targetName, async (op) => {
				if (holders.length > 0 && body.drain) {
					op.phase = 'draining';
					this.emitOp('state', op);
					this.appendOpLog(`[chaldea] draining active requests on ${holders.join(', ')}...`);
					if (await sleepCancelable(1800, () => this.opCancelRequested)) return;
					for (const h of holders) {
						const l = this.running.get(h);
						if (l) l.forcedBusy = 0;
					}
				}
				for (const h of holders) {
					op.phase = 'stopping';
					this.emitOp('state', op);
					this.appendOpLog(`[flare] flare orbit stop ${h}`);
					if (await sleepCancelable(700, () => this.opCancelRequested)) return;
					this.running.delete(h);
					this.appendOpLog(`[flare] group ${h} stopped`);
				}
				op.phase = 'purging';
				this.emitOp('state', op);
				this.appendOpLog('[pre_start] chaldea-purge-all across spark-0..spark-3');
				if (await sleepCancelable(600, () => this.opCancelRequested)) return;

				await this.runStartSequence(op, def);
			});
		}

		const groupMatch = subpath.match(/^groups\/([^/]+)\/(start|stop|ping|logs|sleep|wake)$/);
		if (groupMatch) {
			const [, groupName, action] = groupMatch;
			const def = this.findGroupDef(groupName);
			if (!def) return jsonRes({ error: `unknown group '${groupName}'` }, 404);

			if (action === 'start' && method === 'POST') {
				if (this.running.has(groupName)) {
					return jsonRes({ error: `group '${groupName}' is already running` }, 409);
				}
				const ignErr = this.ignitionOverlapError(groupName);
				if (ignErr) return ignErr;
				const holders = this.overlappingHolders(groupName);
				if (holders.length > 0) {
					return jsonRes(
						{
							error: `nodes required by '${groupName}' are held by ${holders.join(', ')}`,
							holders
						},
						409
					);
				}
				return this.startAsyncOp('start', groupName, async (op) => {
					op.phase = 'purging';
					this.emitOp('state', op);
					this.appendOpLog('[pre_start] chaldea-purge-all across target nodes');
					if (await sleepCancelable(600, () => this.opCancelRequested)) return;
					await this.runStartSequence(op, def);
				});
			}

			if (action === 'stop' && method === 'POST') {
				if (!this.running.has(groupName)) {
					return jsonRes({ error: `group '${groupName}' is not running` }, 409);
				}
				const body = reqBody as { force?: boolean; drain?: boolean };
				const refused = this.checkBusy(groupName, Boolean(body.force), Boolean(body.drain));
				if (refused) return refused;

				return this.startAsyncOp('stop', groupName, async (op) => {
					if (body.drain) {
						op.phase = 'draining';
						this.emitOp('state', op);
						this.appendOpLog(
							`[chaldea] waiting for in-flight requests on ${groupName} to finish...`
						);
						if (await sleepCancelable(1600, () => this.opCancelRequested)) return;
					}
					op.phase = 'stopping';
					this.emitOp('state', op);
					this.appendOpLog(`[flare] flare orbit stop ${groupName}`);
					if (await sleepCancelable(700, () => this.opCancelRequested)) return;
					this.running.delete(groupName);
					this.appendOpLog(`[flare] group ${groupName} stopped`);
				});
			}

			if (action === 'sleep' && method === 'POST') {
				const launch = this.running.get(groupName);
				if (!launch) {
					return jsonRes({ error: `group '${groupName}' is not running` }, 409);
				}
				if (launch.sleeping) {
					return jsonRes({ error: `group '${groupName}' is already sleeping` }, 409);
				}
				const body = reqBody as {
					level?: string | number | null;
					timeout_seconds?: number;
				};
				let timeoutSeconds = 30;
				if (body.timeout_seconds !== undefined) {
					if (
						typeof body.timeout_seconds !== 'number' ||
						!Number.isInteger(body.timeout_seconds) ||
						body.timeout_seconds < 1 ||
						body.timeout_seconds > 3600
					) {
						return jsonRes({ error: 'timeout_seconds must be an integer between 1 and 3600' }, 400);
					}
					timeoutSeconds = body.timeout_seconds;
				}
				let level = 2;
				if (body.level !== undefined && body.level !== null && body.level !== 'auto') {
					const parsed = Number(body.level);
					if (parsed !== 1 && parsed !== 2) {
						return jsonRes({ error: 'level must be auto, 1, or 2' }, 400);
					}
					if (parsed === 1) {
						return jsonRes(
							{
								error: 'level-1 sleep is unsupported on unified-memory nodes; use auto or level 2'
							},
							400
						);
					}
					level = parsed;
				}
				return this.startAsyncOp('sleep', groupName, async (op) => {
					op.phase = 'sleeping';
					this.emitOp('state', op);
					this.appendOpLog(
						`[flare] flare orbit sleep --level ${level} --timeout ${timeoutSeconds} ${groupName}`
					);
					if (await sleepCancelable(700, () => this.opCancelRequested)) return;
					launch.sleeping = true;
					launch.sleepLevel = level;
					this.appendOpLog(
						`[flare] group ${launch.id} sleeping (level ${level}): reclaimed 42.0 GiB (120 ms)`
					);
					op.phase = 'sleeping';
					op.state = 'succeeded';
				});
			}

			if (action === 'wake' && method === 'POST') {
				const launch = this.running.get(groupName);
				if (!launch) {
					return jsonRes({ error: `group '${groupName}' is not running` }, 409);
				}
				if (!launch.sleeping) {
					return jsonRes({ error: `group '${groupName}' is not sleeping` }, 409);
				}
				return this.startAsyncOp('wake', groupName, async (op) => {
					op.phase = 'waking';
					this.emitOp('state', op);
					this.appendOpLog(`[flare] flare orbit wake ${groupName}`);
					if (await sleepCancelable(700, () => this.opCancelRequested)) return;
					launch.sleeping = false;
					launch.sleepLevel = null;
					this.appendOpLog(`[flare] group ${launch.id} awake: restored 42.0 GiB (90 ms)`);
					op.phase = 'serving';
					op.state = 'succeeded';
				});
			}

			if (action === 'ping' && method === 'POST') {
				const launch = this.running.get(groupName);
				if (!launch?.serving) {
					return jsonRes(
						{
							ok: false,
							group: groupName,
							error: `group '${groupName}' is not serving`
						},
						409
					);
				}
				await new Promise((r) => setTimeout(r, 140));
				return jsonRes({
					ok: true,
					group: groupName,
					url: `http://192.0.2.10:${def.port}`,
					model: def.model,
					status: 200,
					latency_ms: 142,
					reply: 'OK',
					error: null
				});
			}

			if (action === 'logs' && method === 'GET') {
				const encoder = new TextEncoder();
				let closed = false;
				let subscriber: { push: (line: string) => void; close: () => void } | null = null;
				const unregister = () => {
					closed = true;
					if (!subscriber) return;
					const set = this.logSubscribers.get(groupName);
					if (set) {
						set.delete(subscriber);
						if (set.size === 0) this.logSubscribers.delete(groupName);
					}
					subscriber = null;
				};
				const stream = new ReadableStream({
					start: (controller) => {
						const push = (line: string) => {
							if (closed) return;
							try {
								controller.enqueue(encoder.encode(`event: line\ndata: ${line}\n\n`));
							} catch {
								unregister();
							}
						};
						const launch = this.running.get(groupName);
						for (const line of (launch?.logLines ?? [`[chaldea] ${groupName} is stopped`]).slice(
							-200
						)) {
							push(line);
						}
						if (closed) return;
						subscriber = {
							push,
							close: () => {
								unregister();
								try {
									controller.close();
								} catch {
									// Already closed.
								}
							}
						};
						let set = this.logSubscribers.get(groupName);
						if (!set) {
							set = new Set();
							this.logSubscribers.set(groupName, set);
						}
						set.add(subscriber);
					},
					cancel: () => {
						unregister();
					}
				});
				return sseRes(stream);
			}
		}

		if (subpath === 'services' && method === 'GET') {
			return jsonRes({ services: this.services });
		}

		if (subpath === 'services' && method === 'POST') {
			const body = reqBody;
			const id = String(body.id ?? '').trim();
			const name = String(body.name ?? '').trim();
			const driver = String(body.driver ?? '').trim();
			const url = String(body.url ?? '').trim();
			const kind = String(body.kind ?? 'http')
				.trim()
				.toLowerCase();
			const node = body.node ? String(body.node).trim() : 'spark-0';
			const healthPath = body.health_path ? String(body.health_path).trim() : '';
			const stopOnQuietHours =
				body.stop_on_quiet_hours === undefined ? true : Boolean(body.stop_on_quiet_hours);
			const warnOnOverlap =
				body.warn_on_flare_overlap === undefined ? false : Boolean(body.warn_on_flare_overlap);
			if (!id || !/^[a-zA-Z0-9][a-zA-Z0-9._-]{0,63}$/.test(id)) {
				return jsonRes({ error: 'invalid service id (alphanumeric, -, _, .)' }, 400);
			}
			if (!['http', 'comfy', 'tcp'].includes(kind)) {
				return jsonRes(
					{ error: `invalid service kind '${kind}' (expected http, comfy, or tcp)` },
					400
				);
			}
			if (!['monitor', 'docker', 'systemd'].includes(driver)) {
				return jsonRes(
					{
						error: `driver '${driver}' is not allowed over HTTP (use monitor, docker, or systemd)`
					},
					400
				);
			}
			if (driver === 'systemd' && body.systemd_user === false) {
				return jsonRes(
					{
						error:
							'system-level systemd services (systemd_user = false) must be declared in uplink.toml'
					},
					400
				);
			}
			for (const field of ['log', 'start', 'stop', 'pid_file']) {
				const value = body[field];
				const nonEmpty =
					value !== undefined &&
					value !== null &&
					(typeof value === 'string'
						? value.trim().length > 0
						: Array.isArray(value)
							? value.length > 0
							: true);
				if (nonEmpty) {
					return jsonRes(
						{
							error: `${field} cannot be set when registering a service over HTTP; configure it in uplink.toml or via \`chaldea service add\``
						},
						400
					);
				}
			}
			if (kind === 'tcp') {
				const tcpMatch = /^tcp:\/\/(\[[A-Fa-f0-9:]+\]|[A-Za-z0-9._-]+|\*):(\d+)$/.exec(url);
				const rawHost = tcpMatch ? tcpMatch[1] : '';
				const port = tcpMatch ? Number(tcpMatch[2]) : 0;
				const bracketOk = !rawHost.startsWith('[') || net.isIPv6(rawHost.slice(1, -1));
				if (!tcpMatch || !bracketOk || !Number.isInteger(port) || port < 1 || port > 65535) {
					return jsonRes(
						{
							error: `invalid service url '${url}' (kind 'tcp' requires a valid tcp://<host>:<port> URL with explicit port)`
						},
						400
					);
				}
				if (healthPath.length > 0) {
					return jsonRes({ error: "health_path is not supported for kind 'tcp' services" }, 400);
				}
			} else if (!/^https?:\/\/[^/\s]+/i.test(url)) {
				return jsonRes({ error: 'url must start with http:// or https://' }, 400);
			}
			if (this.services.some((s) => s.id === id)) {
				return jsonRes({ error: `service '${id}' already exists` }, 409);
			}
			const created: ServiceStatus = {
				id,
				name: name || id,
				kind,
				category: body.category ? String(body.category) : 'custom',
				driver,
				node,
				url,
				source: 'dynamic',
				warn_on_flare_overlap: warnOnOverlap,
				stop_on_quiet_hours: stopOnQuietHours,
				state: driver === 'monitor' ? 'ready' : 'stopped',
				busy: false,
				running: 0,
				pending: 0,
				latency_ms: driver === 'monitor' ? 6 : null,
				http_status: driver === 'monitor' && kind !== 'tcp' ? 200 : null,
				models: []
			};
			this.services = [...this.services, created];
			return jsonRes({ service: created, source: 'dynamic' }, 201);
		}

		const svcIdMatch = subpath.match(/^services\/([^/]+)$/);
		if (svcIdMatch && method === 'DELETE') {
			const id = decodeURIComponent(svcIdMatch[1]);
			const existing = this.services.find((s) => s.id === id);
			if (!existing) return jsonRes({ error: `unknown service '${id}'` }, 404);
			if (existing.source !== 'dynamic') {
				return jsonRes(
					{ error: `service '${id}' is defined in uplink.toml and cannot be deleted via API` },
					409
				);
			}
			this.services = this.services.filter((s) => s.id !== id);
			return jsonRes({ removed: id });
		}

		const svcActMatch = subpath.match(/^services\/([^/]+)\/(start|stop|logs)$/);
		if (svcActMatch) {
			const id = decodeURIComponent(svcActMatch[1]);
			const action = svcActMatch[2];
			const svc = this.services.find((s) => s.id === id);
			if (!svc) return jsonRes({ error: `unknown service '${id}'` }, 404);

			if (action === 'start' && method === 'POST') {
				if (svc.driver === 'monitor') {
					return jsonRes({ error: `service '${id}' is a read-only monitor` }, 400);
				}
				return this.startAsyncOp('service_start', id, async (op) => {
					op.phase = 'starting';
					this.emitOp('state', op);
					this.appendOpLog(`[service] starting ${svc.name} on ${svc.node ?? 'spark-0'}…`);
					if (await sleepCancelable(900, () => this.opCancelRequested)) return;
					svc.state = 'ready';
					svc.latency_ms = 5;
					svc.http_status = svc.kind === 'tcp' ? null : 200;
					this.serviceLogs.set(id, [
						`[${svc.node ?? 'spark-0'}] Starting ${svc.name} (${svc.driver})`,
						`[${svc.node ?? 'spark-0'}] Listening on ${svc.url}`,
						`[${svc.node ?? 'spark-0'}] ${svc.kind === 'tcp' ? 'TCP connect ready' : 'Health check ready (HTTP 200)'}`
					]);
					this.appendOpLog(`[service] ${svc.name} is ready`);
				});
			}

			if (action === 'stop' && method === 'POST') {
				if (svc.driver === 'monitor') {
					return jsonRes({ error: `service '${id}' is a read-only monitor` }, 400);
				}
				return this.startAsyncOp('service_stop', id, async (op) => {
					op.phase = 'stopping';
					this.emitOp('state', op);
					this.appendOpLog(`[service] stopping ${svc.name} on ${svc.node ?? 'spark-0'}…`);
					if (await sleepCancelable(700, () => this.opCancelRequested)) return;
					svc.state = 'stopped';
					svc.latency_ms = null;
					svc.http_status = null;
					this.appendOpLog(`[service] ${svc.name} stopped`);
				});
			}

			if (action === 'logs' && method === 'GET') {
				const encoder = new TextEncoder();
				const lines = this.serviceLogs.get(id) ?? [
					`[${svc.node ?? 'spark-0'}] ${svc.name} (${svc.state})`,
					`[${svc.node ?? 'spark-0'}] Endpoint: ${svc.url ?? 'n/a'}`
				];
				const stream = new ReadableStream({
					start: (controller) => {
						for (const line of lines) {
							controller.enqueue(encoder.encode(`event: line\ndata: ${line}\n\n`));
						}
					}
				});
				return sseRes(stream);
			}
		}

		if (subpath === 'comfy' && method === 'GET') {
			const c = this.services[0];
			return jsonRes({
				state: c.state,
				busy: Boolean(c.busy),
				running: c.running ?? 0,
				pending: c.pending ?? 0,
				url: c.url
			});
		}

		if (subpath === 'comfy/start' && method === 'POST') {
			return this.handle(event, 'services/comfy/start', reqBody);
		}
		if (subpath === 'comfy/stop' && method === 'POST') {
			return this.handle(event, 'services/comfy/stop', reqBody);
		}
		if (subpath === 'comfy/logs' && method === 'GET') {
			return this.handle(event, 'services/comfy/logs', reqBody);
		}

		if (subpath.startsWith('full/') && method === 'POST') {
			const act = subpath.slice('full/'.length);
			const body = reqBody as {
				group?: string;
				force?: boolean;
				drain?: boolean;
			};
			const targetGroup = body.group || [...this.running.keys()][0] || GROUP_DEFS[0].name;
			const def = this.findGroupDef(targetGroup) ?? GROUP_DEFS[0];
			const comfy = this.services[0];

			if (act === 'start') {
				return this.startAsyncOp('full_start', def.name, async (op) => {
					if (!this.running.has(def.name)) {
						for (const h of this.overlappingHolders(def.name)) this.running.delete(h);
						await this.runStartSequence(op, def);
						if (this.opCancelRequested) return;
					}
					op.phase = 'starting_comfy';
					this.emitOp('state', op);
					this.appendOpLog('[full] starting ComfyUI after Flare KV pool allocation…');
					if (await sleepCancelable(700, () => this.opCancelRequested)) return;
					comfy.state = 'ready';
					comfy.latency_ms = 5;
					comfy.http_status = 200;
					this.appendOpLog('[full] stack ready (Flare + ComfyUI)');
				});
			}

			if (act === 'stop') {
				return this.startAsyncOp('full_stop', def.name, async (op) => {
					op.phase = 'stopping_comfy';
					this.emitOp('state', op);
					this.appendOpLog('[full] stopping ComfyUI first…');
					if (await sleepCancelable(600, () => this.opCancelRequested)) return;
					comfy.state = 'stopped';
					comfy.latency_ms = null;
					comfy.http_status = null;
					op.phase = 'stopping_flare';
					this.emitOp('state', op);
					for (const name of [...this.running.keys()]) {
						this.appendOpLog(`[full] stopping Flare group ${name}…`);
						if (await sleepCancelable(600, () => this.opCancelRequested)) return;
						this.running.delete(name);
					}
					this.appendOpLog('[full] stack stopped');
				});
			}

			if (act === 'restart') {
				return this.startAsyncOp('full_restart', def.name, async (op) => {
					op.phase = 'stopping';
					this.emitOp('state', op);
					this.appendOpLog('[full] stopping ComfyUI + Flare…');
					if (await sleepCancelable(700, () => this.opCancelRequested)) return;
					comfy.state = 'stopped';
					for (const name of [...this.running.keys()]) this.running.delete(name);
					await this.runStartSequence(op, def);
					if (this.opCancelRequested) return;
					op.phase = 'starting_comfy';
					this.emitOp('state', op);
					this.appendOpLog('[full] starting ComfyUI…');
					if (await sleepCancelable(700, () => this.opCancelRequested)) return;
					comfy.state = 'ready';
					comfy.latency_ms = 5;
					comfy.http_status = 200;
					this.appendOpLog('[full] full stack restart succeeded');
				});
			}
		}

		if (subpath === 'benchmark' && method === 'GET') {
			return jsonRes({
				available: true,
				version: 'astrolabe 0.1.6',
				program: 'astrolabe',
				catalog: BENCH_CATALOG,
				current: this.currentBench,
				history: this.benchHistory
			});
		}

		if (subpath === 'benchmark' && method === 'POST') {
			if (this.currentBench?.state === 'running') {
				return jsonRes({ error: 'a benchmark is already running' }, 409);
			}
			const body = reqBody as {
				group?: string;
				profile?: string;
				suites?: string[];
				thinking?: string;
				speed_bench_categories?: string[];
				speed_bench_per_category?: number;
			};
			const servingGroups = [...this.running.values()].filter((r) => r.serving);
			const target = body.group ? this.running.get(body.group) : servingGroups[0];
			if (!target || !target.serving) {
				return jsonRes({ error: 'no serving Flare group is available to benchmark' }, 409);
			}
			const def = target.def ?? this.findGroupDef(target.group) ?? GROUP_DEFS[0];
			const suites = Array.isArray(body.suites) && body.suites.length > 0 ? body.suites : ['smoke'];
			const profile = body.profile || 'quick';
			const run: BenchmarkRun = {
				id: this.benchSeq++,
				state: 'running',
				group: target.group,
				launch: target.id,
				model: def.model,
				url: `http://192.0.2.10:${def.port}`,
				profile,
				suites,
				thinking: body.thinking ?? 'auto64',
				requested_by: 'operator',
				started_at: Date.now(),
				log: []
			};
			this.currentBench = run;
			this.benchCancelRequested = false;
			this.emitBench('state', run);

			void this.simulateBenchmark(run, def, body.speed_bench_categories);
			return jsonRes({ benchmark: run }, 202);
		}

		if (subpath === 'benchmark/cancel' && method === 'POST') {
			if (!this.currentBench || this.currentBench.state !== 'running') {
				return jsonRes({ error: 'no benchmark is currently running' }, 409);
			}
			this.benchCancelRequested = true;
			this.appendBenchLog('[astrolabe] cancellation requested…');
			return jsonRes({ benchmark: this.currentBench }, 202);
		}

		if (subpath.startsWith('benchmark/artifacts/') && method === 'GET') {
			const rawTail = subpath.slice('benchmark/artifacts/'.length);
			if (!rawTail || rawTail.includes('/') || rawTail.includes('\\')) {
				return jsonRes({ error: 'invalid artifact filename' }, 400);
			}
			let name: string;
			try {
				name = decodeURIComponent(rawTail);
			} catch {
				return jsonRes({ error: 'invalid artifact filename encoding' }, 400);
			}
			if (
				!name ||
				name.length > 128 ||
				name === '.' ||
				name === '..' ||
				!/^[A-Za-z0-9._-]+$/.test(name)
			) {
				return jsonRes({ error: `invalid artifact filename '${name}'` }, 400);
			}
			const content = this.mockArtifacts.get(name);
			if (content === undefined) {
				return jsonRes({ error: `artifact '${name}' not found` }, 404);
			}
			return new Response(content, {
				status: 200,
				headers: {
					'Content-Type': 'application/octet-stream',
					'Content-Disposition': `attachment; filename="${name}"`,
					'X-Content-Type-Options': 'nosniff',
					'Content-Security-Policy': 'sandbox'
				}
			});
		}

		if (subpath === 'benchmark/stream' && method === 'GET') {
			const encoder = new TextEncoder();
			let listener: ((ev: { event: 'state' | 'line'; data: unknown }) => void) | null = null;
			const stream = new ReadableStream({
				start: (controller) => {
					const send = (evName: string, data: unknown) => {
						try {
							controller.enqueue(
								encoder.encode(`event: ${evName}\ndata: ${JSON.stringify(data)}\n\n`)
							);
						} catch {
							if (listener) this.benchSubscribers.delete(listener);
						}
					};
					if (this.currentBench) send('state', this.currentBench);
					listener = (ev) => send(ev.event, ev.data);
					this.benchSubscribers.add(listener);
				},
				cancel: () => {
					if (listener) this.benchSubscribers.delete(listener);
				}
			});
			return sseRes(stream);
		}

		if (subpath === 'audit' && method === 'GET') {
			const cat = event.url.searchParams.get('category');
			const filtered = cat
				? this.auditEntries.filter((e) => e.category === cat)
				: this.auditEntries;
			return jsonRes({ entries: filtered.slice(0, 100) });
		}

		if (subpath === 'audit/stream' && method === 'GET') {
			const encoder = new TextEncoder();
			let listener: ((entry: AuditEntry) => void) | null = null;
			const stream = new ReadableStream({
				start: (controller) => {
					listener = (entry) => {
						try {
							controller.enqueue(
								encoder.encode(`event: entry\ndata: ${JSON.stringify(entry)}\n\n`)
							);
						} catch {
							if (listener) this.auditSubscribers.delete(listener);
						}
					};
					this.auditSubscribers.add(listener);
				},
				cancel: () => {
					if (listener) this.auditSubscribers.delete(listener);
				}
			});
			return sseRes(stream);
		}

		if (subpath === 'doctor' && method === 'GET') {
			return jsonRes(buildMockDoctorReport());
		}

		if (subpath === 'doctor/fabric' && method === 'POST') {
			const body = reqBody as { mode?: unknown };
			if (body.mode !== undefined && typeof body.mode !== 'string') {
				return jsonRes({ error: 'mode must be a string' }, 400);
			}
			const mode = typeof body.mode === 'string' ? body.mode : 'ring';
			return jsonRes(buildMockDoctorReport(mode));
		}

		if (subpath === 'tools' && method === 'GET') {
			const check = event.url.searchParams.get('check_updates') === '1';
			const orcaUpdateAvailable = this.orcaVersion !== this.orcaLatestVersion;
			return jsonRes({
				check_updates: check,
				tools: [
					{
						name: 'flare',
						description: 'HyperFlare distributed inference engine & Orbit CLI',
						program: 'flare',
						installed: true,
						resolved_path: '/home/operator/.local/bin/flare',
						version: 'flare 0.0.0',
						check: 'none',
						repo: 'NVIDIA/hyperflare-inference',
						upgradeable: false
					},
					{
						name: 'astrolabe',
						description: 'HyperFlare benchmark & SPEED-Bench runner',
						program: 'astrolabe',
						installed: true,
						resolved_path: '/home/operator/.local/bin/astrolabe',
						version: `astrolabe ${this.astrolabeVersion}`,
						check: 'github_release',
						repo: 'original-el8/astrolabe',
						...(check
							? {
									latest: `v${this.astrolabeLatestVersion}`,
									update_available: this.astrolabeVersion !== this.astrolabeLatestVersion
								}
							: {}),
						upgradeable: true
					},
					{
						name: 'hf',
						description: 'Hugging Face Hub CLI for model & core downloads',
						program: 'hf',
						installed: true,
						resolved_path: '/home/operator/.local/bin/hf',
						version: `version: ${this.hfVersion}`,
						check: 'pypi',
						repo: 'huggingface/huggingface_hub',
						...(check
							? {
									latest: this.hfLatestVersion,
									update_available: this.hfVersion !== this.hfLatestVersion
								}
							: {}),
						upgradeable: true
					},
					{
						name: 'corona',
						description: 'Standalone NVIDIA Spark GPU & Flare TUI',
						program: 'corona',
						installed: true,
						resolved_path: '/home/operator/.local/bin/corona',
						version: 'corona 0.1.1',
						check: 'github_release',
						repo: 'original-el8/corona',
						...(check ? { latest: 'v0.1.1', update_available: false } : {}),
						upgradeable: false
					},
					{
						name: 'orca-server',
						description: 'On-demand Orca remote workspace server (managed via systemd user unit)',
						program: 'orca-ide',
						installed: true,
						resolved_path: '/home/operator/.local/bin/orca-ide',
						version: this.orcaVersion,
						check: 'github_release',
						repo: 'stablyai/orca',
						...(check
							? {
									latest: `v${this.orcaLatestVersion}`,
									update_available: orcaUpdateAvailable
								}
							: {}),
						upgradeable: true
					}
				]
			});
		}

		if (subpath === 'tools/orca-server/upgrade' && method === 'POST') {
			const prev = this.orcaVersion;
			const next = this.orcaLatestVersion;
			this.orcaVersion = next;
			this.pushAudit({
				category: 'maintenance',
				event: 'tool_upgraded',
				tool: 'orca-server',
				key: 'operator',
				previous_version: prev,
				new_version: next
			});
			return jsonRes({
				tool: 'orca-server',
				previous_version: prev,
				new_version: next,
				output:
					prev === next
						? `:: orca-server (${next}) is already up to date — nothing to do.`
						: `:: Fetching orca-server ${next} (linux-arm64)...\n:: Updated orca-server to ${next}; orca-server.service left stopped (on-demand mode).`
			});
		}

		const toolUpgradeMatch = subpath.match(/^tools\/(hf|astrolabe)\/upgrade$/);
		if (toolUpgradeMatch && method === 'POST') {
			const toolName = toolUpgradeMatch[1];
			if (
				toolName === 'hf' &&
				this.currentDl?.state === 'running' &&
				this.currentDl.mode === 'hf'
			) {
				return jsonRes(
					{ error: 'cannot upgrade hf while an hf download is running; wait or cancel it first' },
					409
				);
			}
			const prev = toolName === 'astrolabe' ? this.astrolabeVersion : this.hfVersion;
			const next = toolName === 'astrolabe' ? this.astrolabeLatestVersion : this.hfLatestVersion;
			if (toolName === 'astrolabe') this.astrolabeVersion = next;
			else this.hfVersion = next;
			const versionPrefix = toolName === 'hf' ? 'version: ' : 'astrolabe ';
			const prevVersion = `${versionPrefix}${prev}`;
			const nextVersion = `${versionPrefix}${next}`;
			this.pushAudit({
				category: 'maintenance',
				event: 'tool_upgraded',
				tool: toolName,
				key: 'operator',
				previous_version: prevVersion,
				new_version: nextVersion
			});
			return jsonRes({
				tool: toolName,
				previous_version: prevVersion,
				new_version: nextVersion,
				output:
					toolName === 'astrolabe'
						? prev === next
							? `✓ Astrolabe v${prev} is already up to date (latest: v${next}).`
							: `✓ Updated Astrolabe v${prev} -> v${next} (/home/operator/.local/bin/astrolabe)`
						: prev === next
							? `Resolved ${next} packages; nothing to upgrade.`
							: `Resolved ${next} packages\nInstalled ${next}`
			});
		}

		if (subpath === 'ups' && method === 'GET') {
			return jsonRes({
				enabled: true,
				host: '192.0.2.50',
				port: 3493,
				ups_name: 'cyberpower',
				connection_state: 'ok',
				status_label: 'On Mains (OL)',
				raw_status: 'OL',
				on_line: true,
				on_battery: false,
				low_battery: false,
				charging: false,
				discharging: false,
				battery_charge: 100,
				battery_runtime_secs: 11425,
				load_pct: this.running.size > 0 ? 42 : 7,
				realpower_nominal_w: 1000,
				estimated_load_w: this.running.size > 0 ? 420 : 70,
				input_voltage: 122.0,
				output_voltage: 122.0,
				model: 'CP1500PFCLCDa',
				on_battery_since: null,
				on_battery_seconds: null,
				shutdown_in_seconds: null,
				shutdown_retry_in_seconds: null,
				restore_in_seconds: null,
				unload_in_flight: false,
				unloaded_for_outage: false,
				shutdown_triggered: false,
				unloaded_groups: [],
				unloaded_services: [],
				last_poll_at: Date.now(),
				last_event: null,
				last_error: null,
				policy: {
					poll_interval_seconds: 5,
					debounce_seconds: 10,
					unload_on_battery: true,
					shutdown_after_seconds: 300,
					low_battery_pct: 20,
					on_restore: 'stay_idle',
					restore_settle_seconds: 60
				}
			});
		}

		if (subpath === 'quiet-hours' && method === 'GET') {
			return jsonRes(
				buildQuietHoursStatus({
					quietHours: this.quietHours,
					snoozedWindow: this.quietHoursSnoozedWindow,
					lastUnloadedAt: this.quietHoursLastUnloadedAt,
					lastUnloadedGroups: this.quietHoursLastUnloadedGroups,
					lastUnloadedServices: this.quietHoursLastUnloadedServices,
					lastResumedAt: this.quietHoursLastResumedAt,
					lastEvent: this.quietHoursLastEvent,
					lastError: this.quietHoursLastError
				})
			);
		}

		if (subpath === 'quiet-hours' && method === 'POST') {
			if (!rawReqBody) {
				return jsonRes({ error: 'request body is required' }, 400);
			}
			const body = reqBody as Partial<QuietHoursConfig>;
			const startTime = String(body.start_time ?? this.quietHours.start_time);
			const endTime = String(body.end_time ?? this.quietHours.end_time);
			const hhmmRe = /^([01]\d|2[0-3]):[0-5]\d$/;
			if (!hhmmRe.test(startTime) || !hhmmRe.test(endTime)) {
				return jsonRes({ error: 'start_time and end_time must be valid HH:MM (24-hour)' }, 400);
			}
			if (startTime === endTime) {
				return jsonRes({ error: 'start_time and end_time must differ' }, 400);
			}
			const enabled = Boolean(body.enabled ?? this.quietHours.enabled);
			const allowedDays: QuietHoursWeekday[] = ['mon', 'tue', 'wed', 'thu', 'fri', 'sat', 'sun'];
			const rawDays = Array.isArray(body.days) ? body.days : this.quietHours.days;
			const days = allowedDays.filter((d) => rawDays.includes(d));
			if (enabled && days.length === 0) {
				return jsonRes({ error: 'select at least one day when Quiet Hours are enabled' }, 400);
			}
			const resumeMode =
				body.resume_mode === 'last_running' || body.resume_mode === 'saved_groups'
					? body.resume_mode
					: 'none';
			const resumeGroups = Array.isArray(body.resume_groups)
				? [...new Set(body.resume_groups.map((g) => String(g).trim()).filter(Boolean))]
				: [];
			if (enabled && resumeMode === 'saved_groups' && resumeGroups.length === 0) {
				return jsonRes(
					{ error: "select at least one saved group when resume_mode is 'saved_groups'" },
					400
				);
			}
			const rawDrain =
				body.drain_timeout_seconds === undefined
					? this.quietHours.drain_timeout_seconds
					: Number(body.drain_timeout_seconds);
			if (
				!Number.isFinite(rawDrain) ||
				!Number.isInteger(rawDrain) ||
				rawDrain < 5 ||
				rawDrain > 1800
			) {
				return jsonRes({ error: 'drain_timeout_seconds must be between 5 and 1800' }, 400);
			}
			this.quietHours = {
				enabled,
				days,
				start_time: startTime,
				end_time: endTime,
				stop_services: Boolean(body.stop_services ?? this.quietHours.stop_services),
				purge_caches: Boolean(body.purge_caches ?? this.quietHours.purge_caches),
				drain_timeout_seconds: rawDrain,
				force_after_drain: Boolean(body.force_after_drain ?? this.quietHours.force_after_drain),
				resume_mode: resumeMode,
				resume_groups: resumeGroups,
				resume_services: Boolean(body.resume_services ?? this.quietHours.resume_services)
			};
			if (!enabled) this.quietHoursSnoozedWindow = null;
			this.quietHoursLastEvent = enabled
				? `schedule saved (${startTime}–${endTime})`
				: 'Quiet Hours disabled';
			this.pushAudit({
				category: 'schedule',
				event: 'quiet_hours_updated',
				key: 'operator'
			});
			return jsonRes(
				buildQuietHoursStatus({
					quietHours: this.quietHours,
					snoozedWindow: this.quietHoursSnoozedWindow,
					lastUnloadedAt: this.quietHoursLastUnloadedAt,
					lastUnloadedGroups: this.quietHoursLastUnloadedGroups,
					lastUnloadedServices: this.quietHoursLastUnloadedServices,
					lastResumedAt: this.quietHoursLastResumedAt,
					lastEvent: this.quietHoursLastEvent,
					lastError: this.quietHoursLastError
				})
			);
		}

		if (subpath === 'quiet-hours/snooze' && method === 'POST') {
			const body = reqBody as { action?: string };
			const action = body.action ?? 'skip_next';
			if (action === 'clear') {
				this.quietHoursSnoozedWindow = null;
				this.quietHoursLastEvent = 'snooze cleared';
			} else if (action === 'skip_next') {
				if (!this.quietHours.enabled) {
					return jsonRes({ error: 'Quiet Hours are disabled' }, 409);
				}
				const status = buildQuietHoursStatus({
					quietHours: this.quietHours,
					snoozedWindow: this.quietHoursSnoozedWindow,
					lastUnloadedAt: this.quietHoursLastUnloadedAt,
					lastUnloadedGroups: this.quietHoursLastUnloadedGroups,
					lastUnloadedServices: this.quietHoursLastUnloadedServices,
					lastResumedAt: this.quietHoursLastResumedAt,
					lastEvent: this.quietHoursLastEvent,
					lastError: this.quietHoursLastError
				});
				const target = status.active_window_id ?? status.next_window_id;
				if (!target) {
					return jsonRes({ error: 'no upcoming Quiet Hours window configured' }, 409);
				}
				this.quietHoursSnoozedWindow = target;
				this.quietHoursLastEvent = `snoozed window ${target}`;
			} else {
				return jsonRes({ error: "action must be 'skip_next' or 'clear'" }, 400);
			}
			this.pushAudit({
				category: 'schedule',
				event: action === 'clear' ? 'quiet_hours_snooze_cleared' : 'quiet_hours_snoozed',
				key: 'operator'
			});
			return jsonRes(
				buildQuietHoursStatus({
					quietHours: this.quietHours,
					snoozedWindow: this.quietHoursSnoozedWindow,
					lastUnloadedAt: this.quietHoursLastUnloadedAt,
					lastUnloadedGroups: this.quietHoursLastUnloadedGroups,
					lastUnloadedServices: this.quietHoursLastUnloadedServices,
					lastResumedAt: this.quietHoursLastResumedAt,
					lastEvent: this.quietHoursLastEvent,
					lastError: this.quietHoursLastError
				})
			);
		}

		if (subpath === 'fleet/down' && method === 'POST') {
			const runningGroups = [...this.running.keys()].sort();
			const stoppableServices = this.services.filter(
				(svc) => svc.driver !== 'monitor' && svc.state !== 'stopped'
			);
			if (runningGroups.length === 0 && stoppableServices.length === 0) {
				return jsonRes({ already_idle: true, stopping_groups: [], stopping_services: [] }, 200);
			}
			return this.startAsyncOp(
				'full_stop',
				'fleet',
				async (op) => {
					op.phase = 'stopping';
					this.emitOp('state', op);
					this.appendOpLog(
						`[fleet] stopping ${runningGroups.length} group(s), ${stoppableServices.length} service(s)…`
					);
					if (await sleepCancelable(500, () => this.opCancelRequested)) return;
					this.running.clear();
					for (const svc of stoppableServices) {
						svc.state = 'stopped';
						svc.busy = false;
						svc.running = 0;
						svc.pending = 0;
						svc.latency_ms = null;
						svc.http_status = null;
					}
					this.appendOpLog('[fleet] all running models and services stopped');
				},
				{
					already_idle: false,
					stopping_groups: runningGroups,
					stopping_services: stoppableServices.map((s) => s.id)
				}
			);
		}

		if (subpath === 'quiet-hours/run-now' && method === 'POST') {
			const stoppedGroups = [...this.running.keys()].sort();
			this.running.clear();
			const stoppedServices: string[] = [];
			if (this.quietHours.stop_services) {
				for (const svc of this.services) {
					if (
						svc.driver !== 'monitor' &&
						svc.stop_on_quiet_hours !== false &&
						svc.state !== 'stopped'
					) {
						svc.state = 'stopped';
						svc.busy = false;
						svc.running = 0;
						svc.pending = 0;
						svc.latency_ms = null;
						svc.http_status = null;
						stoppedServices.push(svc.id);
					}
				}
			}
			this.quietHoursLastUnloadedAt = Date.now();
			this.quietHoursLastUnloadedGroups = stoppedGroups;
			this.quietHoursLastUnloadedServices = stoppedServices;
			this.quietHoursLastError = null;
			this.quietHoursLastEvent =
				stoppedGroups.length === 0 && stoppedServices.length === 0
					? 'run-now: cluster already idle'
					: `unloaded ${stoppedGroups.length} group(s), ${stoppedServices.length} service(s)${this.quietHours.purge_caches ? ' + dropped caches' : ''}`;
			this.pushAudit({
				category: 'schedule',
				event: 'quiet_hours_unload',
				key: 'operator'
			});
			return jsonRes({ accepted: true }, 202);
		}

		if (subpath === 'config' && method === 'GET') {
			return jsonRes({
				listen: '0.0.0.0:7575',
				cluster: 'sparks-demo',
				orbit_backend: 'auto',
				tls: { enabled: true, cert: '/home/operator/.config/chaldea/tls/cert.pem' },
				topology: {
					kind: 'ring',
					nodes: [...NODE_NAMES],
					shared_models_mount: '/mnt/models'
				},
				catalog: {
					models_dir: '/mnt/models',
					cores_dir: '/home/operator/hyperflare/flare-cores',
					cache_ttl_seconds: 900
				},
				notify: {
					enabled: Boolean(this.runtimeNotifyUrl),
					ntfy_url: this.runtimeNotifyUrl ? redactSecretUrl(this.runtimeNotifyUrl) : null,
					has_token: Boolean(this.runtimeNotifyToken)
				},
				openai: {
					enabled: true,
					listen: '0.0.0.0:7979',
					public_url: 'http://192.0.2.10:7979/v1',
					require_auth: true,
					api_keys_count: 1,
					api_key_env: 'CHALDEA_OPENAI_KEY',
					active_model_alias: 'active',
					include_http_services: false,
					max_body_bytes: 33554432,
					connect_timeout_seconds: 10
				},
				gateway_hooks: [
					{
						name: 'dsh-push',
						enabled: true,
						kind: 'webhook',
						url: 'http://198.51.100.20:7117/sync',
						method: 'POST',
						payload: 'chaldea',
						has_token: true,
						token_env: 'DSH_SYNC_TOKEN',
						header_names: [],
						header_envs: {},
						has_command: false,
						timeout_seconds: 10
					},
					{
						name: 'bifrost-refresh',
						enabled: true,
						kind: 'webhook',
						url: 'http://192.0.2.23:8080/api/llm-providers/refresh-models',
						method: 'POST',
						payload: 'empty',
						has_token: true,
						token_env: null,
						header_names: [],
						header_envs: { Authorization: 'BIFROST_AUTH_HEADER' },
						has_command: false,
						timeout_seconds: 10
					}
				],
				pre_start: 'chaldea-purge-all'
			});
		}

		if (subpath === 'settings' && method === 'GET') {
			return jsonRes(buildSettingsView(this.settingsValues, this.configuredSettings));
		}

		if (subpath === 'settings' && method === 'POST') {
			const body = reqBody as { changes?: Record<string, unknown> };
			if (!body.changes || typeof body.changes !== 'object' || Array.isArray(body.changes)) {
				return jsonRes({ error: 'changes must be an object of setting key to value' }, 400);
			}
			const changes = body.changes;
			const keys = Object.keys(changes);
			if (keys.length === 0) return jsonRes({ error: 'no settings changes supplied' }, 400);
			for (const key of keys) {
				const field = getSettingsField(key);
				if (!field) {
					return jsonRes({ error: `setting '${key}' is not editable through this API` }, 400);
				}
				const liveField = { ...field, value: this.settingsValues[key] };
				const normalized = normalizeSettingValue(liveField, changes[key]);
				if (normalized.error) {
					return jsonRes({ error: normalized.error }, 400);
				}
				changes[key] = normalized.value;
			}
			const changedKeys: string[] = [];
			for (const key of keys) {
				const next = changes[key];
				if (key === 'gateway_hooks') {
					const existingRows = Array.isArray(this.settingsValues.gateway_hooks)
						? (this.settingsValues.gateway_hooks as GatewayHookSettingRow[])
						: [];
					const { rows, secretChanged } = applyGatewayHooksUpdate(
						existingRows,
						next as GatewayHookWriteRow[]
					);
					if (secretChanged || JSON.stringify(rows) !== JSON.stringify(existingRows)) {
						this.settingsValues.gateway_hooks = rows;
						if (rows.length > 0) this.configuredSettings.add('gateway_hooks');
						else this.configuredSettings.delete('gateway_hooks');
						changedKeys.push(key);
					}
					continue;
				}
				if (JSON.stringify(next) !== JSON.stringify(this.settingsValues[key])) {
					this.settingsValues[key] = next;
					if (next === null) this.configuredSettings.delete(key);
					else this.configuredSettings.add(key);
					changedKeys.push(key);
				}
			}
			changedKeys.sort();
			if (changedKeys.length > 0) {
				this.auditEntries = [
					{
						at: Date.now(),
						category: 'settings',
						event: 'settings_updated',
						key: 'admin',
						changed_keys: changedKeys,
						restart_required: true
					},
					...this.auditEntries
				];
			}
			return jsonRes({
				changed_keys: changedKeys,
				settings: buildSettingsView(this.settingsValues, this.configuredSettings),
				restart_required: true
			});
		}

		if (subpath === 'settings/notify/test' && method === 'POST') {
			const rawBody = reqBody;
			const allowedKeys = new Set([
				'source',
				'ntfy_url',
				'token',
				'clear_token',
				'title',
				'message'
			]);
			for (const key of Object.keys(rawBody)) {
				if (!allowedKeys.has(key)) {
					return jsonRes({ error: `unknown field '${key}'` }, 400);
				}
			}
			const rawSource = rawBody.source;
			let source: 'draft' | 'saved' | 'runtime';
			if (rawSource === undefined || rawSource === null) {
				source =
					rawBody.ntfy_url !== undefined ||
					rawBody.token !== undefined ||
					rawBody.clear_token === true
						? 'draft'
						: 'saved';
			} else if (typeof rawSource === 'string') {
				const norm = rawSource.trim().toLowerCase();
				if (norm === 'draft' || norm === 'saved' || norm === 'runtime') {
					source = norm;
				} else {
					return jsonRes(
						{ error: `invalid source '${rawSource}' (expected 'draft', 'saved', or 'runtime')` },
						400
					);
				}
			} else {
				return jsonRes({ error: 'source must be a string' }, 400);
			}

			if (rawBody.clear_token !== undefined && typeof rawBody.clear_token !== 'boolean') {
				return jsonRes({ error: 'clear_token must be a boolean' }, 400);
			}

			let targetUrl: string | null =
				source === 'runtime'
					? this.runtimeNotifyUrl
					: typeof this.settingsValues['notify.ntfy_url'] === 'string'
						? this.settingsValues['notify.ntfy_url']
						: null;

			if (source === 'draft') {
				if (rawBody.ntfy_url !== undefined && rawBody.ntfy_url !== null) {
					if (typeof rawBody.ntfy_url !== 'string') {
						return jsonRes({ error: 'ntfy_url must be a string' }, 400);
					}
					const trimmed = rawBody.ntfy_url.trim();
					targetUrl = trimmed ? trimmed : null;
				}
				if (rawBody.token !== undefined && rawBody.token !== null) {
					if (typeof rawBody.token !== 'string') {
						return jsonRes({ error: 'token must be a string' }, 400);
					}
					const trimmedToken = rawBody.token.trim();
					if (trimmedToken && hasBearerPrefix(trimmedToken)) {
						return jsonRes({ error: BEARER_PREFIX_ERROR }, 400);
					}
				}
			}

			if (!targetUrl || !targetUrl.trim()) {
				return jsonRes(
					{ error: 'notifications are not configured ([notify].ntfy_url is absent)' },
					404
				);
			}
			const trimmedUrl = targetUrl.trim();
			const urlError = validateNtfyTopicUrl(trimmedUrl);
			if (urlError) {
				return jsonRes({ error: urlError }, 400);
			}

			const title =
				typeof rawBody.title === 'string' && rawBody.title.trim()
					? rawBody.title.trim()
					: 'Chaldea: test notification';
			const redacted = redactSecretUrl(trimmedUrl);
			const latencyMs = source === 'draft' ? 24 : source === 'saved' ? 19 : 16;
			this.pushAudit({
				category: 'notify',
				event: 'notify_test_sent',
				key: 'admin',
				source,
				ntfy_url: redacted,
				ok: true,
				latency_ms: latencyMs
			});
			return jsonRes({
				ok: true,
				source,
				ntfy_url: redacted,
				title,
				latency_ms: latencyMs
			});
		}

		if (subpath === 'system/restart' && method === 'POST') {
			const rawBody = reqBody;
			for (const key of Object.keys(rawBody)) {
				if (key !== 'force') {
					return jsonRes({ error: `unknown field '${key}'` }, 400);
				}
			}
			if (rawBody.force !== undefined && typeof rawBody.force !== 'boolean') {
				return jsonRes({ error: 'force must be a boolean' }, 400);
			}
			const force = rawBody.force === true;
			if (!force) {
				let lease: { owner: string; reason: string } | null = null;
				if (this.currentOp?.state === 'running') {
					lease = {
						owner: 'control',
						reason: `${this.currentOp.kind} ${this.currentOp.group ?? ''}`.trim()
					};
				} else if (this.currentBench?.state === 'running') {
					lease = { owner: 'benchmark', reason: `benchmark #${this.currentBench.id}` };
				} else if (
					this.currentMaint &&
					!['succeeded', 'completed_no_reboot', 'failed', 'cancelled', 'awaiting_reboot'].includes(
						this.currentMaint.state
					)
				) {
					lease = { owner: 'maintenance', reason: `maintenance #${this.currentMaint.id}` };
				} else if (
					this.currentFlareUpdate &&
					['resolving', 'building', 'installing', 'verifying'].includes(
						this.currentFlareUpdate.state
					)
				) {
					lease = { owner: 'flare-update', reason: `flare update #${this.currentFlareUpdate.id}` };
				}
				let activeStreams = 0;
				for (const run of this.running.values()) {
					activeStreams += run.forcedBusy;
				}
				if (lease || activeStreams > 0) {
					const reasons: string[] = [];
					if (lease) reasons.push(`fleet lease held by ${lease.owner} (${lease.reason})`);
					if (activeStreams > 0) reasons.push(`${activeStreams} active OpenAI stream(s)`);
					return jsonRes(
						{
							error: `cannot restart Uplink while work is active: ${reasons.join('; ')}; repeat with force to restart anyway`,
							busy: {
								lease,
								active_streams: activeStreams,
								active_video_jobs: 0,
								hotswap_active: false
							}
						},
						409
					);
				}
			}

			const previousInstanceId = this.instanceId;
			this.instanceId = `mock-uplink-${++this.instanceSeq}`;
			this.runtimeNotifyUrl =
				typeof this.settingsValues['notify.ntfy_url'] === 'string'
					? this.settingsValues['notify.ntfy_url']
					: null;
			this.runtimeNotifyToken =
				typeof this.settingsValues['notify.token'] === 'string'
					? this.settingsValues['notify.token']
					: null;
			if (typeof this.settingsValues['openai.hotswap.idle_unload_minutes'] === 'number') {
				this.idleUnloadConfig = this.settingsValues['openai.hotswap.idle_unload_minutes'];
			}
			if (typeof this.settingsValues['openai.hotswap.wake_sleeping_groups'] === 'boolean') {
				this.wakeSleepingGroups = this.settingsValues['openai.hotswap.wake_sleeping_groups'];
			}
			this.pushAudit({
				category: 'system',
				event: 'system_restart_requested',
				key: 'admin',
				mode: 'systemd',
				force
			});
			return jsonRes(
				{
					ok: true,
					mode: 'systemd',
					previous_instance_id: previousInstanceId
				},
				202
			);
		}

		if (subpath === 'gateway' && method === 'GET') {
			const activeEndpoints: {
				group: string;
				launch: string;
				model: string;
				url: string;
				rank0_node: string;
				max_model_len: number;
				active_requests: number;
				pending_requests: number;
			}[] = [];
			for (const [name, run] of this.running.entries()) {
				const def = run.def;
				const rank0 = def.nodes[0] ?? 'spark-0';
				activeEndpoints.push({
					group: name,
					launch: run.id,
					model: def.model ?? name,
					url: `http://${rank0}:${def.port ?? 7777}`,
					rank0_node: rank0,
					max_model_len: def.maxModelLen ?? 131072,
					active_requests: run.forcedBusy,
					pending_requests: 0
				});
			}
			const activeModels = [...new Set(activeEndpoints.map((e) => e.model))].sort();
			const byModel = new Map<string, typeof activeEndpoints>();
			for (const ep of activeEndpoints) {
				const list = byModel.get(ep.model) ?? [];
				list.push(ep);
				byModel.set(ep.model, list);
			}
			return jsonRes({
				active_models: activeModels,
				active_endpoints: activeEndpoints,
				last_sync_at: Date.now() - 45_000,
				last_event: 'models_changed',
				hooks: [
					{
						name: 'dsh-push',
						enabled: true,
						kind: 'webhook',
						url: 'http://198.51.100.20:7117/sync',
						method: 'POST',
						payload: 'chaldea',
						has_token: true,
						header_envs: {},
						timeout_seconds: 10,
						last_event: 'models_changed',
						last_run_at: Date.now() - 45_000,
						last_ok: true,
						last_status_code: 200,
						last_latency_ms: 8,
						last_error: null,
						deliveries: 4,
						failures: 0
					},
					{
						name: 'bifrost-refresh',
						enabled: true,
						kind: 'webhook',
						url: 'http://192.0.2.23:8080/api/llm-providers/refresh-models',
						method: 'POST',
						payload: 'empty',
						has_token: true,
						header_envs: { Authorization: 'BIFROST_AUTH_HEADER' },
						timeout_seconds: 10,
						last_event: 'models_changed',
						last_run_at: Date.now() - 45_000,
						last_ok: true,
						last_status_code: 200,
						last_latency_ms: 14,
						last_error: null,
						deliveries: 4,
						failures: 0
					}
				],
				openai: {
					enabled: true,
					listen: '0.0.0.0:7979',
					public_url: 'http://192.0.2.10:7979/v1',
					require_auth: true,
					configured_keys: 1,
					active_model_alias: 'active',
					include_http_services: false,
					active_streams: activeEndpoints.reduce((s, e) => s + e.active_requests, 0),
					active_video_jobs: 0,
					requests_total: 128,
					errors_total: 0,
					routes: [...byModel.entries()].map(([model, list]) => ({
						model,
						replicas: list.length,
						groups: list.map((e) => e.group),
						endpoints: list.map((e) => e.url),
						max_model_len: list[0]?.max_model_len ?? null
					})),
					hotswap: {
						enabled: true,
						allowed_groups: [],
						include_saved_groups: true,
						exclude_groups: [],
						effective_allowed_groups: this.customGroups.map((g) => g.name).sort(),
						model_map: {},
						min_dwell_seconds: 60,
						drain_timeout_seconds: 30,
						swap_timeout_seconds: 180,
						max_waiters: 16,
						idle_return_group: null,
						idle_return_seconds: 600,
						idle_unload_minutes: this.idleUnloadOverride ?? this.idleUnloadConfig,
						idle_unload_minutes_config: this.idleUnloadConfig,
						idle_unload_minutes_override: this.idleUnloadOverride,
						idle_unload_action: 'stop',
						idle_unload_sleep_level: 'auto',
						wake_sleeping_groups: this.wakeSleepingGroups,
						max_loaded_groups: 0,
						group_idle_seconds: Object.fromEntries(
							[...this.running.entries()]
								.filter(([, r]) => r.serving)
								.map(([name]) => [
									name,
									(activeEndpoints.find((e) => e.group === name)?.active_requests ?? 0) > 0 ? 0 : 95
								])
						),
						persisted_models_count: this.customGroups.length,
						active_swap: null,
						last_swap_group: null,
						last_swap_at: null,
						counters: {
							succeeded: 2,
							failed: 0,
							rejected: 0,
							coalesced: 1,
							timed_out: 0,
							late_succeeded: 0,
							idle_returns: 0,
							idle_unloads: 1,
							lru_evictions: 0,
							wakes_succeeded: 0,
							wakes_failed: 0,
							wakes_coalesced: 0
						}
					}
				}
			});
		}

		if (subpath === 'gateway/idle-unload' && method === 'POST') {
			const body = reqBody;
			const allowedKeys = new Set(['idle_unload_minutes', 'reset']);
			if (Object.keys(body).some((key) => !allowedKeys.has(key))) {
				return jsonRes({ error: 'unknown field' }, 400);
			}
			if (body.reset !== undefined && typeof body.reset !== 'boolean') {
				return jsonRes({ error: 'reset must be a boolean' }, 400);
			}
			const reset = body.reset === true;
			const hasMinutes = body.idle_unload_minutes !== undefined;
			if (reset && hasMinutes) {
				return jsonRes({ error: 'specify either idle_unload_minutes or reset, not both' }, 400);
			}
			if (!reset && !hasMinutes) {
				return jsonRes({ error: 'provide idle_unload_minutes or reset=true' }, 400);
			}
			if (hasMinutes) {
				const minutes = body.idle_unload_minutes;
				if (
					typeof minutes !== 'number' ||
					!Number.isInteger(minutes) ||
					minutes < 0 ||
					minutes > 10080
				) {
					return jsonRes({ error: 'idle_unload_minutes must be between 0 and 10080' }, 400);
				}
				this.idleUnloadOverride = minutes;
			} else {
				this.idleUnloadOverride = null;
			}
			const effective = this.idleUnloadOverride ?? this.idleUnloadConfig;
			this.pushAudit({
				category: 'gateway',
				event: 'openai_idle_unload_updated',
				key: 'operator',
				idle_unload_minutes: effective,
				idle_unload_minutes_config: this.idleUnloadConfig,
				idle_unload_minutes_override: this.idleUnloadOverride
			});
			return jsonRes({
				idle_unload_minutes: effective,
				idle_unload_minutes_config: this.idleUnloadConfig,
				idle_unload_minutes_override: this.idleUnloadOverride
			});
		}

		if (subpath === 'gateway/sync' && method === 'POST') {
			const activeModels = [
				...new Set([...this.running.entries()].map(([name, run]) => run.def.model ?? name))
			].sort();
			this.pushAudit({
				category: 'gateway',
				event: 'manual_sync',
				key: 'aurora-mock',
				active_models: activeModels,
				ok_count: 2,
				fail_count: 0
			});
			return jsonRes({
				event: 'manual_sync',
				at: Date.now(),
				active_models: activeModels,
				added: [],
				removed: [],
				results: [
					{ name: 'dsh-push', kind: 'webhook', ok: true, status_code: 200, latency_ms: 7 },
					{ name: 'bifrost-refresh', kind: 'webhook', ok: true, status_code: 200, latency_ms: 12 }
				]
			});
		}

		if (subpath === 'cluster/placements' && method === 'GET') {
			const tp = Math.max(1, Math.min(4, Number(event.url.searchParams.get('tp') ?? '2') || 2));
			const busyNodes = new Set<string>();
			for (const run of this.running.values()) {
				run.def.nodes.forEach((n) => busyNodes.add(n));
			}
			const freeNodes: string[] = NODE_NAMES.filter((n) => !busyNodes.has(n));
			const placements: {
				nodes: string[];
				roce_flag: string | null;
				transport: string;
				port_suggestion: number;
			}[] = [];
			const ring = [...NODE_NAMES];
			if (tp === 4 && freeNodes.length === 4) {
				placements.push({
					nodes: ring,
					roce_flag: '--roce-ring',
					transport: 'roce-ring',
					port_suggestion: 7777
				});
			} else if (tp < 4) {
				for (let i = 0; i < ring.length; i++) {
					const slice: string[] = [];
					for (let k = 0; k < tp; k++) slice.push(ring[(i + k) % ring.length]);
					if (slice.every((n) => freeNodes.includes(n))) {
						placements.push({
							nodes: slice,
							roce_flag: tp === 3 ? '--roce-chain' : null,
							transport: tp === 3 ? 'roce-chain' : tp === 2 ? 'direct' : 'single',
							port_suggestion: 7777 + i
						});
					}
				}
			}
			return jsonRes({
				topology: { kind: 'ring', nodes: ring, shared_models_mount: '/mnt/models' },
				tp,
				free_nodes: freeNodes,
				busy_nodes: [...busyNodes],
				unreachable_nodes: [],
				rdma_degraded_nodes: [],
				used_ports: [...this.running.values()].map((r) => r.def.port ?? 7777),
				placements
			});
		}

		if (subpath === 'groups/build-command' && method === 'POST') {
			const spec = reqBody as unknown as OrbitRunSpec;
			const built = buildCommandPreview(spec);
			if ('error' in built) return jsonRes(built, 400);
			return jsonRes(built);
		}

		if (subpath === 'groups/plan' && method === 'POST') {
			if (!rawReqBody) return jsonRes({ error: 'request body is required' }, 400);
			const plan = buildPlanPreview(reqBody as unknown as import('$lib/types').GroupPlanRequest);
			if ('error' in plan) {
				return jsonRes({ error: plan.error }, plan.status ?? 400);
			}
			return jsonRes(plan);
		}

		if (subpath === 'groups/launch' && method === 'POST') {
			const spec = reqBody as unknown as OrbitRunSpec;
			const built = buildCommandPreview(spec);
			if ('error' in built) return jsonRes(built, 400);
			if (spec.dry_run) {
				return jsonRes({
					...built,
					output: `[dry-run] Validated placement on ${built.nodes.join(',')} (${built.transport})`
				});
			}
			const groupName = spec.name?.trim() || 'custom-launch';
			const def: MockGroupDef = {
				name: groupName,
				model: spec.served_model_name?.trim() || groupName,
				core: spec.core,
				nodes: built.nodes,
				port: spec.port ?? 7778,
				memUsedGib: 60,
				hasEngram: Boolean(spec.embedding_table_storage),
				hasKvCodec: Boolean(spec.lossless_kv_compression),
				kvTotalTokens: 1_048_576,
				maxModelLen: 131_072,
				baseGenTps: 88,
				basePrefillTps: 2400
			};
			if (spec.persistent && !this.customGroups.some((g) => g.name === groupName)) {
				this.customGroups = [...this.customGroups, def];
			}
			return this.startAsyncOp('launch', groupName, async (op) => {
				await this.runStartSequence(op, def);
			});
		}

		if (subpath === 'cores/inspect-trust' && method === 'GET') {
			const core = (event.url.searchParams.get('core') ?? '').trim();
			const isThirdParty = /glm|jedi/i.test(core);
			return jsonRes({
				core,
				has_publisher_json: isThirdParty,
				publisher_keys_path: isThirdParty
					? '/home/operator/hyperflare/flare-cores/GLM-5.3-Flash-FLARE/publisher.json'
					: null,
				publisher: isThirdParty ? 'Community Publisher (Demo)' : null,
				namespace: isThirdParty ? 'community-demo' : null,
				fingerprint: isThirdParty
					? 'sha256:9f84b2c7e1a04d2f88c31b5e92a17f6d4c3e2b1a0f9e8d7c6b5a4f3e2d1c0b9a'
					: null,
				official_source: isThirdParty
					? 'https://huggingface.co/JMNI-Labs/GLM-5.3-Flash-FLARE'
					: null,
				license: isThirdParty ? 'mit' : null,
				trusted: !isThirdParty,
				needs_approval: isThirdParty
			});
		}

		if (subpath === 'cores/relocate' && method === 'POST') {
			const body = reqBody as {
				dir_name?: string;
				destination?: string;
				target_node?: string;
				delete_source?: boolean;
				dry_run?: boolean;
			};
			if (!body.dir_name) return jsonRes({ error: 'dir_name is required' }, 400);
			const destination = body.destination === 'node' ? 'node' : 'cold_storage';
			const targetNode = body.target_node || 'spark-2';
			const deleteSource = Boolean(body.delete_source);
			const srcPath = `/home/operator/hyperflare/flare-cores/${body.dir_name}`;
			const dest =
				destination === 'node'
					? `${targetNode}:/home/operator/hyperflare/flare-cores/${body.dir_name}`
					: `/mnt/models/${body.dir_name}`;
			if (body.dry_run) {
				const bytes = Math.round(112 * GIB);
				return jsonRes({
					dry_run: true,
					action: 'cores_relocate',
					dir_name: body.dir_name,
					destination,
					source_path: srcPath,
					dest_path: destination === 'cold_storage' ? dest : null,
					target_node: destination === 'node' ? targetNode : null,
					new_core_ref: dest,
					ssh_candidates: destination === 'node' ? [targetNode] : [],
					transfer_bytes: bytes,
					file_count: 6,
					sample_files: ['config.json', 'model-00001-of-00004.safetensors'],
					delete_source: deleteSource,
					would_free_source_bytes: deleteSource ? bytes : 0,
					dest_free_bytes: Math.round(1800 * GIB),
					commands:
						destination === 'node'
							? [
									`ssh -- ${targetNode} mkdir -p /home/operator/hyperflare/flare-cores`,
									`rsync -a --info=progress2 -- ${srcPath} ${targetNode}:/home/operator/hyperflare/flare-cores/`
								]
							: [`cp -a -- ${srcPath} ${dest}`],
					truncated: false,
					warnings: []
				});
			}
			if (this.currentDl && this.currentDl.state === 'running') {
				return jsonRes({ error: 'another download or relocate job is already running' }, 409);
			}
			const job: DownloadJob = {
				id: this.dlSeq++,
				state: 'running',
				mode: 'relocate',
				target: destination === 'node' ? targetNode : 'cold_storage',
				repository: body.dir_name,
				revision: deleteSource ? 'move' : 'copy',
				dir_name: body.dir_name,
				target_dir: dest,
				target_nodes: destination === 'node' ? [targetNode] : [],
				started_at: Date.now(),
				log: []
			};
			this.currentDl = job;
			this.dlCancelRequested = false;
			this.emitDl('state', job);
			void this.simulateDownload(job);
			this.pushAudit({
				category: 'cores',
				event: 'core_relocated',
				dir_name: body.dir_name,
				destination,
				key: 'operator'
			});
			return jsonRes(
				{
					ok: true,
					job,
					destination,
					target_node: destination === 'node' ? targetNode : null,
					new_core_ref: dest,
					deleted_source: deleteSource
				},
				202
			);
		}

		if (subpath === 'catalog/inventory' && method === 'GET') {
			return jsonRes(buildMockCatalogInventory());
		}

		const delGroupMatch = subpath.match(/^groups\/([^/]+)$/);
		if (delGroupMatch && method === 'DELETE') {
			const name = decodeURIComponent(delGroupMatch[1]);
			if (this.running.has(name)) {
				return jsonRes({ error: `cannot remove running group '${name}'; stop it first` }, 409);
			}
			const exists = this.customGroups.some((g) => g.name === name);
			if (!exists) return jsonRes({ error: `unknown group '${name}'` }, 404);
			this.customGroups = this.customGroups.filter((g) => g.name !== name);
			this.pushAudit({ category: 'control', event: 'group_removed', group: name, key: 'operator' });
			return jsonRes({ removed: name });
		}

		if (subpath === 'catalog/recipes' && method === 'GET') {
			return jsonRes(buildMockCatalogRecipes());
		}

		if (subpath === 'catalog/ignition' && method === 'GET') {
			const active = [...this.activeIgns.values()];
			const nodes = buildMockIgnitionNodes({
				activeJobs: this.activeIgns.values(),
				runningGroups: [...this.running.keys()],
				customGroups: this.customGroups
			});
			const placements = buildMockIgnitionPlacements(nodes);
			return jsonRes({
				active,
				current: active[active.length - 1] ?? this.ignHistory[0] ?? null,
				history: this.ignHistory,
				nodes,
				placements,
				free_idle_nodes: nodes.filter((n) => n.idle).length
			});
		}

		if (subpath === 'catalog/ignition/validate' && method === 'POST') {
			const body = reqBody as { model?: string; revision?: string };
			const query = (body.model ?? '').trim();
			if (!query) return jsonRes({ error: 'model is required' }, 400);
			const catalog = buildMockCatalogRecipes();
			const lower = query.toLowerCase();
			const hit = (catalog.recipes as RecipeCatalogItem[]).find(
				(r) =>
					r.alias.toLowerCase() === lower ||
					r.repository.toLowerCase() === lower.split('@')[0] ||
					lower.includes(r.repository.toLowerCase())
			);
			const nodes = buildMockIgnitionNodes({
				activeJobs: this.activeIgns.values(),
				runningGroups: [...this.running.keys()],
				customGroups: this.customGroups
			});
			if (!hit) {
				return jsonRes({
					query,
					repository: query.includes('/') ? query.split('@')[0] : null,
					requested_revision: body.revision ?? null,
					status: 'unsupported',
					summary: `No recipe in configured sources matches '${query}'.`,
					ignitable: false,
					single_node_managed: false,
					primary_match: null,
					matches: [],
					memory_source: 'unknown',
					per_node_mem_bytes: Math.round(128 * GIB),
					cluster_nodes: nodes.length,
					cluster_platform: 'gb10',
					recommended_tp: null,
					fit_verdict: 'unknown',
					tp_estimates: [],
					local_status: 'not_downloaded',
					nodes,
					warnings: []
				});
			}
			const kind = hit.modality === 'diffusion' || hit.modality === 'omni' ? 'diffusion' : 'llm';
			const treeMatch = query.match(/\/tree\/([^/?#]+)/);
			const reqRev =
				body.revision?.trim() ||
				(query.includes('@') ? query.split('@')[1] : undefined) ||
				(treeMatch ? decodeURIComponent(treeMatch[1]) : undefined);
			const revMatches = !reqRev || reqRev.toLowerCase() === hit.revision.toLowerCase();
			const supportsSingle = hit.tp_sizes.length === 0 || hit.tp_sizes.includes(1);
			const matchObj = {
				recipe: hit.recipe,
				alias: hit.alias,
				served_model_name: hit.served_model_name,
				repository: hit.repository,
				revision: hit.revision,
				source_kind: hit.source_kind,
				source_name: hit.source_name,
				kind,
				modality: hit.modality ?? null,
				architecture: hit.architecture ?? null,
				context: hit.context ?? null,
				stored_bytes: hit.stored_bytes ?? null,
				device_bytes: hit.device_bytes ?? null,
				tp_sizes: hit.tp_sizes,
				has_engram: hit.has_engram,
				revision_matches: revMatches,
				supports_single_node: supportsSingle
			};
			const recTp = supportsSingle ? 1 : (hit.tp_sizes[0] ?? 4);
			const usableNodeMem = Math.round(128 * 0.85 * GIB);
			const roceFlag = recTp === NODE_NAMES.length && recTp > 2 ? ' --roce-ring' : '';
			return jsonRes({
				query,
				repository: hit.repository,
				requested_revision: reqRev ?? null,
				status: revMatches ? 'ready' : 'revision_mismatch',
				summary: revMatches
					? `Matched recipe '${hit.alias}' (${hit.served_model_name}) from ${hit.source_name} at revision ${hit.revision}`
					: `Repository ${hit.repository} matches '${hit.alias}', but pins ${hit.revision} (requested ${reqRev})`,
				ignitable: true,
				single_node_managed: supportsSingle,
				primary_match: matchObj,
				matches: [matchObj],
				memory_source: hit.device_bytes ? 'recipe_device' : 'recipe_stored',
				estimated_device_bytes: hit.device_bytes ?? hit.stored_bytes ?? null,
				estimated_stored_bytes: hit.stored_bytes ?? null,
				per_node_mem_bytes: Math.round(128 * GIB),
				cluster_nodes: nodes.length,
				cluster_platform: 'gb10',
				recommended_tp: recTp,
				fit_verdict: supportsSingle ? 'fits_single_node' : 'fits_multi_node',
				tp_estimates: (hit.tp_sizes.length ? hit.tp_sizes : [1]).map((tp) => {
					const devPerRank = hit.device_bytes ? Math.ceil(hit.device_bytes / tp) : null;
					const peakPerRank = devPerRank ? Math.ceil(devPerRank * 1.15) : null;
					return {
						tp_size: tp,
						device_bytes_per_rank: devPerRank,
						estimated_peak_per_rank: peakPerRank,
						usable_node_mem_bytes: usableNodeMem,
						headroom_bytes_per_rank: peakPerRank != null ? usableNodeMem - peakPerRank : null,
						verdict: tp <= nodes.length ? 'fits' : 'exceeds_cluster',
						supported_by_recipe: true,
						single_node_managed: tp === 1
					};
				}),
				local_checkpoint_dir: hit.local_status === 'up_to_date' ? hit.target_dir : null,
				local_status: hit.local_status,
				installed_revision: hit.installed_revision ?? null,
				models_dir_shared: true,
				default_single_node_command: supportsSingle
					? `${kind === 'diffusion' ? 'ignition-diffusion' : 'ignition'} export ${hit.alias} --gpus 0 --verbose`
					: null,
				multi_node_preview:
					recTp > 1
						? {
								tp_size: recTp,
								rank0_node: NODE_NAMES[0],
								peer_nodes: NODE_NAMES.slice(1, recTp),
								rendezvous: '192.0.2.10:29500',
								rank0_command: `${kind === 'diffusion' ? 'ignition-diffusion' : 'ignition'} export ${hit.alias} --ranks ${recTp} --rendezvous 192.0.2.10:29500 --gpus 0${roceFlag} --verbose`,
								peer_commands: NODE_NAMES.slice(1, recTp).map((n, idx) => ({
									node: n,
									rank: idx + 1,
									command: `${kind === 'diffusion' ? 'ignition-diffusion' : 'ignition'} join --rank ${idx + 1} --ranks ${recTp} 192.0.2.10:29500`
								}))
							}
						: null,
				nodes,
				warnings: revMatches
					? []
					: [
							'Requested revision differs from the recipe pinned SHA; config.json schema may differ.'
						]
			});
		}

		if (subpath === 'catalog/ignition/help' && method === 'GET') {
			const model = (event.url.searchParams.get('model') ?? '').trim();
			const kind = event.url.searchParams.get('kind') === 'diffusion' ? 'diffusion' : 'llm';
			const node = (event.url.searchParams.get('node') ?? NODE_NAMES[0]).trim();
			if (!model) return jsonRes({ error: 'model query param is required' }, 400);
			const bin = kind === 'diffusion' ? 'ignition-diffusion' : 'ignition';
			return jsonRes({
				binary: bin,
				node,
				command: `${bin} export ${model} --help`,
				output:
					`usage: ${bin} export ${model} [options]\n\n` +
					`recipe options:\n` +
					`  --mtp-draft-tokens N            MTP draft depth (default: 7, max: 15)\n` +
					`  --speculative-token-capacity N  speculative token buffer capacity\n` +
					`  --kv-cache-dtype {bf16,fp8}     KV cache storage format\n` +
					`  --max-concurrency N             max concurrent requests\n`,
				truncated: false
			});
		}

		if (subpath === 'catalog/ignition/build' && method === 'POST') {
			const body = reqBody as {
				node?: string;
				nodes?: string[];
				tp_size?: number;
				model?: string;
				kind?: 'llm' | 'diffusion';
				gpus?: string;
				repo_id?: string;
				max_concurrency?: number;
				prefill_chunk_size?: number;
				autotune_effort?: string;
				compile_workers?: number;
				transfer_streams?: number;
				tp?: number[];
				fail_on_divergence?: boolean;
				lock_gpu_clocks?: boolean;
				reuse_weights?: boolean;
				no_weights?: boolean;
				verbose?: boolean;
				extra_args?: string[];
			};
			const model = (body.model ?? '').trim();
			if (!model) return jsonRes({ error: 'model is required' }, 400);

			const nodeCandidates = buildMockIgnitionNodes({
				activeJobs: this.activeIgns.values(),
				runningGroups: [...this.running.keys()],
				customGroups: this.customGroups
			});
			const hasNode = Boolean(body.node?.trim());
			const hasNodes = Array.isArray(body.nodes) && body.nodes.length > 0;
			if (hasNode && hasNodes) {
				return jsonRes({ error: 'specify either node or nodes, not both' }, 400);
			}
			let targetNodes: string[] = [];
			if (hasNodes) {
				targetNodes = body.nodes!.map((n) => n.trim()).filter(Boolean);
			} else if (body.tp_size && body.tp_size > 1) {
				const placements = buildMockIgnitionPlacements(nodeCandidates).filter(
					(p) => p.tp_size === body.tp_size
				);
				if (placements.length === 0) {
					return jsonRes(
						{ error: `no ${body.tp_size} idle contiguous Sparks are currently available` },
						409
					);
				}
				targetNodes = [...placements[0].nodes];
			} else {
				targetNodes = [(body.node ?? NODE_NAMES[0]).trim()];
			}

			if (body.tp_size != null && body.tp_size !== targetNodes.length) {
				return jsonRes(
					{
						error: `tp_size (${body.tp_size}) does not match nodes length (${targetNodes.length})`
					},
					400
				);
			}
			const seenNodes = new Set<string>();
			for (const n of targetNodes) {
				const key = n.toLowerCase();
				if (seenNodes.has(key)) {
					return jsonRes({ error: `duplicate target Spark '${n}' in nodes` }, 400);
				}
				seenNodes.add(key);
				if (!NODE_NAMES.includes(n as (typeof NODE_NAMES)[number])) {
					return jsonRes({ error: `unknown target Spark '${n}'` }, 400);
				}
				const busyGroups = [...this.running.keys()].filter((g) => {
					const def = this.customGroups.find((d) => d.name === g);
					return !def || def.nodes.includes(n);
				});
				if (busyGroups.length > 0) {
					return jsonRes(
						{
							error: `Spark '${n}' is busy running ${busyGroups.join(', ')}; pick an idle Spark or stop groups first`
						},
						409
					);
				}
				for (const activeJob of this.activeIgns.values()) {
					const activeNodes = activeJob.nodes?.length ? activeJob.nodes : [activeJob.node];
					if (activeNodes.includes(n)) {
						return jsonRes(
							{
								error: `Spark '${n}' is already busy with Ignition job #${activeJob.id} (${activeJob.model})`
							},
							409
						);
					}
				}
			}

			const tpSize = targetNodes.length;
			let roceFlag: string | null = null;
			if (tpSize >= 2) {
				for (let k = 0; k + 1 < targetNodes.length; k++) {
					const iA = NODE_NAMES.indexOf(targetNodes[k] as (typeof NODE_NAMES)[number]);
					const iB = NODE_NAMES.indexOf(targetNodes[k + 1] as (typeof NODE_NAMES)[number]);
					const dist = Math.abs(iA - iB);
					if (dist !== 1 && dist !== NODE_NAMES.length - 1) {
						return jsonRes(
							{
								error: `Sparks ${targetNodes[k]} and ${targetNodes[k + 1]} are not ring-adjacent on the 4-Spark ring`
							},
							400
						);
					}
				}
			}
			if (tpSize === NODE_NAMES.length) {
				roceFlag = '--roce-ring';
			} else if (tpSize >= 3) {
				roceFlag = '--roce-chain';
			}

			const distinctTp = Array.isArray(body.tp)
				? [...new Set(body.tp.filter((t) => Number.isInteger(t) && t >= 1 && t <= 64))].sort(
						(a, b) => a - b
					)
				: [];
			if (Array.isArray(body.tp) && distinctTp.length !== new Set(body.tp).size) {
				return jsonRes({ error: 'tp sizes must each be between 1 and 64' }, 400);
			}
			if (body.fail_on_divergence && distinctTp.length < 2) {
				return jsonRes(
					{ error: 'fail_on_divergence requires at least two distinct --tp sizes' },
					400
				);
			}

			const jobId = this.ignSeq++;
			const rdvPort = 29500 + ((jobId - 1) % 100);
			const rank0Node = targetNodes[0];
			const rank0Idx = NODE_NAMES.indexOf(rank0Node as (typeof NODE_NAMES)[number]);
			const rendezvous = tpSize > 1 ? `192.0.2.${10 + Math.max(0, rank0Idx)}:${rdvPort}` : null;

			const kind = body.kind === 'diffusion' ? 'diffusion' : 'llm';
			const bin = kind === 'diffusion' ? 'ignition-diffusion' : 'ignition';
			const args = ['export', model, '--gpus', body.gpus?.trim() || '0'];
			if (body.repo_id?.trim()) args.push('--repo-id', body.repo_id.trim());
			if (body.max_concurrency != null)
				args.push('--max-concurrency', String(body.max_concurrency));
			if (body.prefill_chunk_size != null) {
				args.push('--prefill-chunk-size', String(body.prefill_chunk_size));
			}
			if (body.autotune_effort && body.autotune_effort !== 'default') {
				args.push('--autotune-effort', body.autotune_effort);
			}
			if (body.compile_workers != null)
				args.push('--compile-workers', String(body.compile_workers));
			if (body.lock_gpu_clocks) args.push('--lock-gpu-clocks');
			if (body.reuse_weights) args.push('--reuse-weights');
			if (body.no_weights) args.push('--no-weights');
			if (body.verbose ?? true) args.push('--verbose');
			if (distinctTp.length > 0) {
				args.push('--tp', distinctTp.join(','));
			}
			if (body.fail_on_divergence) args.push('--fail-on-divergence');
			if (body.transfer_streams != null) {
				args.push('--transfer-streams', String(body.transfer_streams));
			}
			if (Array.isArray(body.extra_args)) {
				for (const tok of body.extra_args) {
					if (typeof tok === 'string' && tok.trim()) args.push(tok.trim());
				}
			}
			if (rendezvous) {
				args.push('--ranks', String(tpSize), '--rendezvous', rendezvous);
				if (roceFlag) args.push(roceFlag);
			}
			const command = `${bin} ${args.join(' ')}`;
			const ranks = targetNodes.map((n, idx) => ({
				node: n,
				rank: idx,
				is_controller: n === NODE_NAMES[0],
				state: 'running' as const,
				command:
					idx === 0 ? command : `${bin} join --rank ${idx} --ranks ${tpSize} ${rendezvous ?? ''}`
			}));
			const job: IgnitionJob = {
				id: jobId,
				state: 'running',
				kind,
				binary: bin,
				model,
				node: rank0Node,
				nodes: targetNodes,
				tp_size: tpSize,
				is_controller: rank0Node === NODE_NAMES[0],
				rendezvous,
				roce_flag: roceFlag,
				ranks,
				command,
				args,
				requested_by: 'operator',
				started_at: Date.now(),
				finished_at: null,
				error: null,
				log: [
					`[chaldea] starting Ignition TP${tpSize} build #${jobId} on [${targetNodes.join(', ')}]: ${command}`
				]
			};
			this.activeIgns.set(jobId, job);
			this.ignCancelIds.delete(jobId);
			this.emitIgn('state', job);
			void this.simulateIgnition(job);
			return jsonRes({ job }, 202);
		}

		if (subpath === 'catalog/ignition/cancel' && method === 'POST') {
			const body = reqBody as { job_id?: number };
			if (body.job_id != null) {
				const target = this.activeIgns.get(body.job_id);
				if (!target || target.state !== 'running') {
					return jsonRes({ error: `Ignition build #${body.job_id} is not currently running` }, 409);
				}
				this.ignCancelIds.add(target.id);
				return jsonRes({ job: target, jobs: [target] }, 202);
			}
			const running = [...this.activeIgns.values()].filter((j) => j.state === 'running');
			if (running.length === 0) {
				return jsonRes({ error: 'no Ignition build is currently running' }, 409);
			}
			for (const j of running) this.ignCancelIds.add(j.id);
			return jsonRes({ job: running[0], jobs: running }, 202);
		}

		if (subpath === 'catalog/ignition/stream' && method === 'GET') {
			const encoder = new TextEncoder();
			let listener: ((ev: { event: 'state' | 'line'; data: unknown }) => void) | null = null;
			const stream = new ReadableStream({
				start: (controller) => {
					const send = (evName: string, data: unknown) => {
						try {
							controller.enqueue(
								encoder.encode(`event: ${evName}\ndata: ${JSON.stringify(data)}\n\n`)
							);
						} catch {
							if (listener) this.ignSubscribers.delete(listener);
						}
					};
					if (this.activeIgns.size > 0) {
						for (const j of this.activeIgns.values()) send('state', j);
					} else if (this.ignHistory[0]) {
						send('state', this.ignHistory[0]);
					}
					listener = (ev) => send(ev.event, ev.data);
					this.ignSubscribers.add(listener);
				},
				cancel: () => {
					if (listener) this.ignSubscribers.delete(listener);
				}
			});
			return sseRes(stream);
		}

		if (subpath === 'catalog/cores' && method === 'GET') {
			return jsonRes(buildMockCatalogCores());
		}

		if (subpath === 'catalog/cores/describe' && method === 'POST') {
			if (!rawReqBody) return jsonRes({ error: 'request body is required' }, 400);
			const body = reqBody as {
				core?: unknown;
				node?: unknown;
				deployment?: unknown;
			};
			const rawCore = typeof body.core === 'string' ? body.core.trim() : '';
			if (
				!rawCore ||
				rawCore.startsWith('-') ||
				rawCore.includes('..') ||
				!/^[A-Za-z0-9_./@-]+$/.test(rawCore)
			) {
				return jsonRes({ error: `invalid core reference '${String(body.core ?? '')}'` }, 400);
			}
			if (rawCore.startsWith('/')) {
				const allowedPrefixes = [
					'/home/operator/hyperflare/flare-cores/',
					'/home/operator/.cache/flare/cores/',
					'/mnt/models/'
				];
				if (!allowedPrefixes.some((prefix) => rawCore.startsWith(prefix))) {
					return jsonRes(
						{
							error:
								'absolute core path must reside under configured cores_dir, Flare core cache, or shared_models_mount'
						},
						400
					);
				}
			} else if (!/^[A-Za-z0-9._-]+\/[A-Za-z0-9._-]+(?:@[A-Za-z0-9._/-]+)?$/.test(rawCore)) {
				return jsonRes(
					{
						error: `invalid core reference '${rawCore}' (expected ORG/MODEL[@REV] or contained absolute path)`
					},
					400
				);
			}

			const targetNode =
				typeof body.node === 'string' && body.node.trim() ? body.node.trim() : NODE_NAMES[0];
			if (!(NODE_NAMES as readonly string[]).includes(targetNode)) {
				return jsonRes({ error: `unknown cluster node '${targetNode}'` }, 400);
			}

			const reqDeployment =
				typeof body.deployment === 'string' && body.deployment.trim()
					? body.deployment.trim()
					: null;
			if (reqDeployment && !/^[A-Za-z0-9_.-]+$/.test(reqDeployment)) {
				return jsonRes({ error: `invalid deployment '${reqDeployment}'` }, 400);
			}

			const lower = rawCore.toLowerCase();
			const isTts = lower.includes('tts') || lower.includes('speech');
			const isReasoning =
				!isTts &&
				(lower.includes('deepseek') || lower.includes('qwen3.8') || lower.includes('qwen'));
			const deployments = isTts
				? ['gb10-tp1']
				: lower.includes('deepseek')
					? ['gb10-tp4-engram', 'gb10-tp4-resident']
					: ['gb10-tp4'];
			const deployment = reqDeployment ?? deployments[0];
			const reasoningEffort = isReasoning
				? {
						values: ['low', 'high', 'xhigh', 'max'],
						default_value: 'high'
					}
				: null;
			const reasoning = isReasoning
				? {
						parser: lower.includes('deepseek') ? 'deepseek_r1' : 'qwen3',
						start_token: '<think>',
						end_token: '</think>'
					}
				: null;
			const speech = isTts
				? {
						sample_rate: 24000,
						voices: ['alloy', 'nova', 'shimmer'],
						formats: ['wav', 'mp3', 'opus']
					}
				: null;
			const capturedDraftDepths = !isTts
				? [
						{ draft_tokens: 7, batch_capacities: [1, 2] },
						{ draft_tokens: 3, batch_capacities: [4, 8, 16] }
					]
				: [];
			const raw = {
				core: rawCore,
				deployment,
				deployments,
				frontend: {
					reasoning,
					reasoning_effort: reasoningEffort,
					speech
				},
				speculation: {
					captured_draft_depths: capturedDraftDepths
				}
			};
			return jsonRes({
				core: rawCore,
				node: targetNode,
				deployment,
				deployments,
				reasoning,
				reasoning_effort: reasoningEffort,
				speech,
				...(capturedDraftDepths.length > 0 ? { captured_draft_depths: capturedDraftDepths } : {}),
				raw
			});
		}

		if (subpath === 'catalog/models/search' && method === 'GET') {
			const rawQ = event.url.searchParams.get('q');
			let qTrimmed = '';
			if (rawQ !== null) {
				if (/[\x00-\x1f\x7f]/.test(rawQ)) {
					return jsonRes({ error: 'search query must not contain control characters' }, 400);
				}
				qTrimmed = rawQ.trim();
				if ([...qTrimmed].length > 128) {
					return jsonRes({ error: 'search query must be at most 128 characters' }, 400);
				}
			}

			const rawPlatform = (event.url.searchParams.get('platform') ?? '').trim();
			let explicitPlatform: string | null = null;
			if (rawPlatform) {
				if (
					rawPlatform.length > 32 ||
					rawPlatform.startsWith('-') ||
					!/^[A-Za-z0-9._-]+$/.test(rawPlatform)
				) {
					return jsonRes(
						{
							error: `invalid platform '${rawPlatform}' (expected 1..=32 chars matching [A-Za-z0-9._-])`
						},
						400
					);
				}
				explicitPlatform = rawPlatform;
			}

			const rawTp = (event.url.searchParams.get('tp') ?? '').trim();
			let explicitTp: number | null = null;
			if (rawTp) {
				if (!/^\d+$/.test(rawTp)) {
					return jsonRes({ error: `invalid tp '${rawTp}' (expected integer 1..=64)` }, 400);
				}
				const parsedTp = Number(rawTp);
				if (!Number.isInteger(parsedTp) || parsedTp < 1 || parsedTp > 64) {
					return jsonRes({ error: 'tp must be between 1 and 64' }, 400);
				}
				explicitTp = parsedTp;
			}

			const rawTopology = (event.url.searchParams.get('topology') ?? '').trim();
			let explicitTopology: 'single-host' | 'multi-host' | null = null;
			if (rawTopology) {
				if (rawTopology === 'single-host' || rawTopology === 'multi-host') {
					explicitTopology = rawTopology;
				} else {
					return jsonRes(
						{
							error: `invalid topology '${rawTopology}' (expected 'single-host' or 'multi-host')`
						},
						400
					);
				}
			}

			const rawAll = (event.url.searchParams.get('all') ?? '').trim();
			let showAll = false;
			if (rawAll) {
				const lowerAll = rawAll.toLowerCase();
				if (lowerAll === 'true' || lowerAll === '1' || lowerAll === 'yes') {
					showAll = true;
				} else if (lowerAll === 'false' || lowerAll === '0' || lowerAll === 'no') {
					showAll = false;
				} else {
					return jsonRes({ error: `invalid all '${rawAll}' (expected boolean true/false)` }, 400);
				}
			}

			const effectivePlatform = explicitPlatform ?? 'gb10';
			const effectiveTp = explicitTp ?? NODE_NAMES.length;
			if (effectiveTp === 1 && explicitTopology === 'multi-host') {
				return jsonRes({ error: "topology 'multi-host' is invalid when effective tp is 1" }, 400);
			}
			const effectiveTopology =
				explicitTopology ?? (effectiveTp > 1 ? 'multi-host' : 'single-host');

			const qLower = qTrimmed.toLowerCase();
			const queryMatched = MOCK_HUB_SEARCH_CATALOG.filter((item) => {
				if (!qLower) return true;
				return (
					item.id.toLowerCase().includes(qLower) ||
					(item.title ?? '').toLowerCase().includes(qLower) ||
					(item.publisher ?? '').toLowerCase().includes(qLower) ||
					(item.description ?? '').toLowerCase().includes(qLower)
				);
			});

			let hidden = 0;
			const filteredModels = queryMatched.filter((item) => {
				if (showAll) return true;
				const platformOk = item.platforms.some(
					(p) => p.toLowerCase() === effectivePlatform.toLowerCase()
				);
				const deployOk = item.deployments.some((d) => {
					if (effectiveTopology === 'single-host') {
						return d.topology === 'single-host' && d.tp <= effectiveTp;
					}
					return d.tp <= effectiveTp;
				});
				if (!platformOk || !deployOk) {
					hidden += 1;
					return false;
				}
				return true;
			});

			return jsonRes({
				supported: true,
				...(qTrimmed ? { query: qTrimmed } : {}),
				platform: effectivePlatform,
				single_gpu_only: effectiveTp === 1,
				tensor_parallel: effectiveTp,
				topology: effectiveTopology,
				filtered: !showAll,
				metadata: { source: 'mock-flare', matched: filteredModels.length },
				hidden,
				models: filteredModels
			});
		}

		if (subpath === 'catalog/cores/inspect' && method === 'GET') {
			const rawUrl = (event.url.searchParams.get('url') ?? '').trim();
			if (!rawUrl) return jsonRes({ error: 'url query param is required' }, 400);
			const cleaned = rawUrl.replace(/^https?:\/\/huggingface\.co\//i, '').replace(/\/+$/, '');
			const [repoName, revPart] = cleaned.split('@');
			const isLarge = /deepseek|v4|405b|235b|480/i.test(repoName);
			const tp = isLarge ? 4 : 2;
			const nodes = tp === 4 ? [...NODE_NAMES] : ['spark-2', 'spark-3'];
			return jsonRes({
				cluster_platform: 'gb10',
				cluster_gpus: 4,
				cores_dir: '/home/operator/hyperflare/flare-cores',
				disk_free_bytes: Math.round(2116 * GIB),
				repo: {
					repository: repoName || 'local-inference-lab/DeepSeek-V4.1-Flash-1017-FLARE',
					source_name: 'inspect',
					base_model: repoName,
					license: 'mit',
					likes: 84,
					gated: false,
					platforms: ['gb10', 'gb202'],
					variants: [
						{
							revision: revPart || (tp === 4 ? 'gb10' : 'gb10-tp2'),
							platform: 'gb10',
							tp_size: tp,
							matches_cluster: true,
							total_bytes: Math.round((isLarge ? 483 : 112) * GIB),
							file_count: isLarge ? 14 : 6,
							has_engram: isLarge,
							dir_name: `${repoName.split('/').pop() || 'model'}--gb10`,
							flare_command: `flare download ${repoName} --revision ${revPart || 'gb10'}`,
							hf_command: `hf download ${repoName} --revision ${revPart || 'gb10'}`,
							local_status: 'not_downloaded',
							local_status_verified: false,
							cached_on_nodes: isLarge ? [...NODE_NAMES] : []
						}
					]
				},
				report: {
					requires_confirmation: true,
					recommended_revision: revPart || (tp === 4 ? 'gb10' : 'gb10-tp2'),
					fits_disk: true,
					storage_warning: null,
					suggested_tp: tp,
					suggested_nodes: nodes,
					suggested_roce_flag: tp === 4 ? '--roce-ring' : null,
					suggested_port: tp === 4 ? 7777 : 7778,
					free_nodes: nodes,
					recommended_flags: isLarge
						? {
								embedding_table_storage: 'disk',
								embedding_table_cache_size: '32G',
								embedding_table_resident_scales: true,
								lossless_kv_compression: 'gpu'
							}
						: { lossless_kv_compression: 'gpu' },
					publisher_profile: /jedi|glm/i.test(repoName)
						? {
								name: 'Community Publisher',
								namespace: repoName.split('/')[0] || 'community',
								fingerprint: 'sha256:9f84b2c7e1a04d2f88c31b5e92a17f6d4c3e2b1a',
								license: 'mit',
								branch: 'main'
							}
						: null,
					publisher_warning: /jedi|glm/i.test(repoName)
						? "Branch 'gb10' has no publisher.json, but 'main' does. Chaldea keeps 'gb10' for hardware safety (avoiding non-GB10 cores on 'main') and will fetch publisher.json from 'main' alongside 'gb10' during download."
						: null
				}
			});
		}

		if (subpath === 'downloads' && method === 'GET') {
			return jsonRes({
				models_dir: '/mnt/models',
				current: this.currentDl,
				history: this.dlHistory
			});
		}

		if (subpath === 'downloads' && method === 'POST') {
			if (this.currentDl?.state === 'running') {
				return jsonRes({ error: 'a download is already in progress' }, 409);
			}
			const body = reqBody as {
				repository?: string;
				revision?: string;
				mode?: string;
				target?: string;
				dir_name?: string;
				nodes?: string[];
			};
			const repo = String(body.repository ?? '').trim();
			if (!repo || !repo.includes('/')) {
				return jsonRes({ error: 'invalid repository (expected owner/name)' }, 400);
			}
			const job: DownloadJob = {
				id: this.dlSeq++,
				state: 'running',
				mode: body.nodes && body.nodes.length > 0 ? 'orbit_push' : body.mode || 'hf',
				target: body.target || 'cores',
				repository: repo,
				revision: body.revision || 'main',
				dir_name: body.dir_name || repo.split('/').pop() || 'download',
				target_dir: `/home/operator/hyperflare/flare-cores/${body.dir_name || repo.split('/').pop()}`,
				target_nodes: body.nodes ?? [],
				started_at: Date.now(),
				log: []
			};
			this.currentDl = job;
			this.dlCancelRequested = false;
			this.emitDl('state', job);
			void this.simulateDownload(job);
			return jsonRes({ job }, 202);
		}

		if (subpath === 'downloads/cancel' && method === 'POST') {
			if (!this.currentDl || this.currentDl.state !== 'running') {
				return jsonRes({ error: 'no active download' }, 409);
			}
			this.dlCancelRequested = true;
			return jsonRes({ job: this.currentDl }, 202);
		}

		if (subpath === 'downloads/stream' && method === 'GET') {
			const encoder = new TextEncoder();
			let listener: ((ev: { event: 'state' | 'line'; data: unknown }) => void) | null = null;
			const stream = new ReadableStream({
				start: (controller) => {
					const send = (evName: string, data: unknown) => {
						try {
							controller.enqueue(
								encoder.encode(`event: ${evName}\ndata: ${JSON.stringify(data)}\n\n`)
							);
						} catch {
							if (listener) this.dlSubscribers.delete(listener);
						}
					};
					if (this.currentDl) send('state', this.currentDl);
					listener = (ev) => send(ev.event, ev.data);
					this.dlSubscribers.add(listener);
				},
				cancel: () => {
					if (listener) this.dlSubscribers.delete(listener);
				}
			});
			return sseRes(stream);
		}

		if (subpath === 'models/delete' && method === 'POST') {
			const body = reqBody as {
				dir_name?: string;
				target?: string;
				confirm?: boolean;
				dry_run?: boolean;
			};
			const dirName = String(body.dir_name ?? '').trim();
			const target = body.target === 'cores' ? 'cores' : 'models';
			if (!dirName) {
				return jsonRes({ error: 'dir_name is required' }, 400);
			}
			const root = target === 'cores' ? '/home/operator/hyperflare/flare-cores' : '/mnt/models';
			if (body.dry_run) {
				return jsonRes({
					dry_run: true,
					action: 'models_delete',
					target,
					dir_name: dirName,
					path: `${root}/${dirName}`,
					would_free_bytes: Math.round(14.6 * GIB),
					file_count: 18,
					weight_files: 12,
					sample_files: ['config.json', 'model-00001-of-00012.safetensors', 'tokenizer.json'],
					fingerprint: 'a1b2c3d4e5f67890a1b2c3d4e5f67890',
					truncated: false,
					warnings: []
				});
			}
			if (!body.confirm) {
				return jsonRes({ error: `pass confirm=true to delete '${dirName}'` }, 400);
			}
			this.pushAudit({
				category: 'downloads',
				event: 'model_deleted',
				dir_name: dirName,
				target,
				key: 'operator'
			});
			return jsonRes({
				deleted: dirName,
				target,
				path: `${root}/${dirName}`,
				freed_bytes: Math.round(14.6 * GIB)
			});
		}

		if (subpath === 'maintenance' && method === 'GET') {
			return jsonRes({ job: this.currentMaint });
		}

		if (subpath === 'maintenance/update' && method === 'POST') {
			if (
				this.currentMaint &&
				[
					'upgrading_peers',
					'upgrading_controller',
					'rebooting_peers',
					'rebooting_controller',
					'verifying_reboot',
					'shutting_down_peers',
					'shutting_down_controller'
				].includes(this.currentMaint.state)
			) {
				return jsonRes({ error: 'a maintenance job is already running' }, 409);
			}
			if (this.currentMaint?.state === 'awaiting_reboot') {
				return jsonRes(
					{
						error:
							'a maintenance job is awaiting reboot; confirm reboot, shutdown, or dismiss it first'
					},
					409
				);
			}
			const body = reqBody as { force?: boolean };
			if (this.running.size > 0 && !body.force) {
				return jsonRes(
					{ error: 'stop serving Flare models before upgrading, or pass force=true' },
					409
				);
			}
			const order = ['spark-3', 'spark-2', 'spark-1', 'spark-0'];
			const nodes: MaintenanceJob['nodes'] = {};
			order.forEach((n, idx) => {
				nodes[n] = {
					name: n,
					role: n === 'spark-0' ? 'controller' : 'peer',
					order: idx,
					status: 'pending',
					needs_reboot: false,
					log: []
				};
			});
			const job: MaintenanceJob = {
				id: this.maintSeq++,
				kind: 'upgrade',
				state: 'upgrading_peers',
				requested_by: 'operator',
				started_at: Date.now(),
				any_needs_reboot: false,
				any_failed: false,
				order,
				nodes
			};
			this.currentMaint = job;
			this.maintCancelRequested = false;
			this.emitMaint('state', job);
			void this.simulateMaintenance(job);
			return jsonRes({ job }, 202);
		}

		if (subpath === 'maintenance/dismiss' && method === 'POST') {
			if (!this.currentMaint || this.currentMaint.state !== 'awaiting_reboot') {
				return jsonRes({ error: 'no maintenance job awaiting reboot' }, 409);
			}
			this.currentMaint.state = 'completed_no_reboot';
			this.currentMaint.finished_at = Date.now();
			this.emitMaint('state', this.currentMaint);
			this.pushAudit({
				category: 'maintenance',
				event: 'maintenance_reboot_dismissed',
				key: 'operator'
			});
			return jsonRes({ job: this.currentMaint });
		}

		if (subpath === 'maintenance/clear' && method === 'POST') {
			const activeStates = [
				'upgrading_peers',
				'upgrading_controller',
				'rebooting_peers',
				'rebooting_controller',
				'verifying_reboot',
				'shutting_down_peers',
				'shutting_down_controller',
				'awaiting_reboot'
			];
			if (this.currentMaint && activeStates.includes(this.currentMaint.state)) {
				return jsonRes(
					{ error: `cannot clear maintenance job while ${this.currentMaint.state}` },
					409
				);
			}
			const cleared = this.currentMaint !== null;
			this.currentMaint = null;
			if (cleared) {
				this.emitMaint('cleared', { job: null });
				this.pushAudit({ category: 'maintenance', event: 'maintenance_cleared', key: 'operator' });
			}
			return jsonRes({ cleared, job: null });
		}

		if (
			(subpath === 'maintenance/reboot' || subpath === 'maintenance/shutdown') &&
			method === 'POST'
		) {
			const action = subpath === 'maintenance/shutdown' ? 'shutdown' : 'reboot';
			const activeStates = [
				'upgrading_peers',
				'upgrading_controller',
				'rebooting_peers',
				'rebooting_controller',
				'verifying_reboot',
				'shutting_down_peers',
				'shutting_down_controller'
			];
			if (this.currentMaint && activeStates.includes(this.currentMaint.state)) {
				return jsonRes(
					{ error: `maintenance job ${this.currentMaint.id} is already running` },
					409
				);
			}
			const body = reqBody as { nodes?: string[]; force?: boolean };
			if (this.running.size > 0 && !body.force) {
				return jsonRes(
					{ error: `stop serving Flare models before ${action}, or pass force=true` },
					409
				);
			}
			const allOrdered = ['spark-3', 'spark-2', 'spark-1', 'spark-0'];
			let targetOrder: string[];
			if (Array.isArray(body.nodes) && body.nodes.length > 0) {
				for (const n of body.nodes) {
					if (!allOrdered.includes(n)) {
						return jsonRes({ error: `unknown cluster node '${n}'` }, 400);
					}
				}
				targetOrder = allOrdered.filter((n) => body.nodes!.includes(n));
			} else {
				targetOrder = [...allOrdered];
			}
			const peers = targetOrder.filter((n) => n !== 'spark-0');
			const hasController = targetOrder.includes('spark-0');
			const peersState = action === 'shutdown' ? 'shutting_down_peers' : 'rebooting_peers';
			const ctrlState = action === 'shutdown' ? 'shutting_down_controller' : 'rebooting_controller';
			const activeNodeStatus = action === 'shutdown' ? 'shutting_down' : 'rebooting';
			const doneNodeStatus = action === 'shutdown' ? 'shutdown' : 'rebooted';

			let job: MaintenanceJob;
			if (this.currentMaint?.state === 'awaiting_reboot') {
				job = this.currentMaint;
				job.kind = action;
				job.state = peers.length > 0 ? peersState : ctrlState;
				this.pushAudit({
					category: 'maintenance',
					event:
						action === 'shutdown'
							? 'maintenance_shutdown_confirmed'
							: 'maintenance_reboot_confirmed',
					key: 'operator'
				});
			} else {
				const nodes: MaintenanceJob['nodes'] = {};
				targetOrder.forEach((n, idx) => {
					nodes[n] = {
						name: n,
						role: n === 'spark-0' ? 'controller' : 'peer',
						order: idx,
						status: 'pending',
						needs_reboot: false,
						log: []
					};
				});
				job = {
					id: this.maintSeq++,
					kind: action,
					state: peers.length > 0 ? peersState : ctrlState,
					requested_by: 'operator',
					started_at: Date.now(),
					any_needs_reboot: false,
					any_failed: false,
					order: targetOrder,
					nodes
				};
				this.currentMaint = job;
				this.pushAudit({
					category: 'maintenance',
					event:
						action === 'shutdown'
							? 'maintenance_shutdown_requested'
							: 'maintenance_reboot_requested',
					key: 'operator'
				});
			}
			this.maintCancelRequested = false;
			this.emitMaint('state', job);

			void (async () => {
				if (peers.length > 0) {
					for (const peer of peers) {
						job.nodes[peer].status = activeNodeStatus;
						this.appendMaintLog(peer, `[spark-update] scheduling ${action} on ${peer}…`);
					}
					this.emitMaint('state', job);
					await new Promise((r) => setTimeout(r, 1200));
					for (const peer of peers) {
						job.nodes[peer].status = doneNodeStatus;
						this.appendMaintLog(
							peer,
							action === 'shutdown'
								? `[spark-update] ${peer} shutdown dispatched`
								: `[spark-update] ${peer} back online`
						);
					}
				}
				if (hasController) {
					job.state = ctrlState;
					job.nodes['spark-0'].status = activeNodeStatus;
					this.appendMaintLog(
						'spark-0',
						`[spark-update] scheduling ${action} on controller spark-0…`
					);
					this.emitMaint('state', job);
					await new Promise((r) => setTimeout(r, 1200));
					job.nodes['spark-0'].status = doneNodeStatus;
					this.appendMaintLog(
						'spark-0',
						action === 'shutdown'
							? '[spark-update] spark-0 shutdown dispatched'
							: '[spark-update] spark-0 back online · Uplink reconnected'
					);
				}
				if (action === 'reboot') {
					job.state = 'verifying_reboot';
					for (const n of targetOrder) {
						job.nodes[n].status = 'verifying';
					}
					this.emitMaint('state', job);
					await new Promise((r) => setTimeout(r, 900));
					for (const n of targetOrder) {
						job.nodes[n].status = 'verified';
						job.nodes[n].needs_reboot = false;
						job.nodes[n].verified_boot_id = `mock-boot-${Date.now().toString(16)}`;
						this.appendMaintLog(
							n,
							`[chaldea] node back online after reboot (boot_id=${job.nodes[n].verified_boot_id}, uptime=14s)`
						);
					}
					job.any_needs_reboot = Object.values(job.nodes).some((ns) => ns.needs_reboot);
				}
				job.state = 'succeeded';
				job.finished_at = Date.now();
				this.emitMaint('state', job);
				this.pushAudit({
					category: 'maintenance',
					event:
						action === 'shutdown'
							? 'maintenance_shutdown_dispatched'
							: 'maintenance_reboot_verified',
					key: 'operator'
				});
			})();
			return jsonRes({ job }, 202);
		}

		if (subpath === 'maintenance/cancel' && method === 'POST') {
			const cancellable = [
				'upgrading_peers',
				'upgrading_controller',
				'rebooting_peers',
				'rebooting_controller',
				'verifying_reboot',
				'shutting_down_peers',
				'shutting_down_controller'
			];
			if (!this.currentMaint || !cancellable.includes(this.currentMaint.state)) {
				return jsonRes({ error: 'no active maintenance job to cancel' }, 409);
			}
			this.maintCancelRequested = true;
			return jsonRes({ job: this.currentMaint }, 202);
		}

		if (subpath === 'maintenance/stream' && method === 'GET') {
			const encoder = new TextEncoder();
			let listener: ((ev: { event: 'state' | 'line' | 'cleared'; data: unknown }) => void) | null =
				null;
			const stream = new ReadableStream({
				start: (controller) => {
					const send = (evName: string, data: unknown) => {
						try {
							controller.enqueue(
								encoder.encode(`event: ${evName}\ndata: ${JSON.stringify(data)}\n\n`)
							);
						} catch {
							if (listener) this.maintSubscribers.delete(listener);
						}
					};
					if (this.currentMaint) send('state', this.currentMaint);
					listener = (ev) => send(ev.event, ev.data);
					this.maintSubscribers.add(listener);
				},
				cancel: () => {
					if (listener) this.maintSubscribers.delete(listener);
				}
			});
			return sseRes(stream);
		}

		if (subpath === 'flare-update' && method === 'GET') {
			return jsonRes({
				config: this.flareUpdateConfig,
				helper_installed: true,
				job: this.currentFlareUpdate,
				parity: this.lastFlareParity
			});
		}

		if (subpath === 'flare-update/config' && method === 'POST') {
			if (!rawReqBody) {
				return jsonRes({ error: 'request body is required' }, 400);
			}
			const body = reqBody as Partial<FlareUpdateSettings>;
			const rawChannel = body.channel ?? this.flareUpdateConfig.channel ?? 'source';
			if (rawChannel !== 'source' && rawChannel !== 'release') {
				return jsonRes(
					{ error: `invalid channel '${String(rawChannel)}' (expected 'source' or 'release')` },
					400
				);
			}
			const rawTarget =
				body.target_version !== undefined
					? body.target_version
					: (this.flareUpdateConfig.target_version ?? null);
			const targetCheck = this.validateMockTargetVersion(rawTarget);
			if (!targetCheck.ok) {
				return jsonRes({ error: targetCheck.error }, 400);
			}
			const next: FlareUpdateSettings = {
				enabled: Boolean(body.enabled ?? this.flareUpdateConfig.enabled),
				channel: rawChannel,
				target_version: targetCheck.value,
				core_dir: String(body.core_dir ?? this.flareUpdateConfig.core_dir).trim(),
				core_repo_url: String(body.core_repo_url ?? this.flareUpdateConfig.core_repo_url).trim(),
				core_branch: String(body.core_branch ?? this.flareUpdateConfig.core_branch).trim(),
				build_selene: Boolean(body.build_selene ?? this.flareUpdateConfig.build_selene),
				install_agent: Boolean(body.install_agent ?? this.flareUpdateConfig.install_agent),
				update_recipes: Boolean(body.update_recipes ?? this.flareUpdateConfig.update_recipes),
				recipes_nodes: body.recipes_nodes === 'controller' ? 'controller' : 'all',
				recipes_dir: String(body.recipes_dir ?? this.flareUpdateConfig.recipes_dir).trim(),
				recipes_repo_url: String(
					body.recipes_repo_url ?? this.flareUpdateConfig.recipes_repo_url
				).trim(),
				recipes_branch: String(body.recipes_branch ?? this.flareUpdateConfig.recipes_branch).trim(),
				update_diffusion_recipes: Boolean(
					body.update_diffusion_recipes ?? this.flareUpdateConfig.update_diffusion_recipes
				),
				diffusion_recipes_dir: String(
					body.diffusion_recipes_dir ?? this.flareUpdateConfig.diffusion_recipes_dir
				).trim(),
				diffusion_recipes_repo_url: String(
					body.diffusion_recipes_repo_url ?? this.flareUpdateConfig.diffusion_recipes_repo_url
				).trim(),
				diffusion_recipes_branch: String(
					body.diffusion_recipes_branch ?? this.flareUpdateConfig.diffusion_recipes_branch
				).trim(),
				build_timeout_seconds: Math.max(
					60,
					Math.min(
						7200,
						Math.round(
							Number(body.build_timeout_seconds ?? this.flareUpdateConfig.build_timeout_seconds)
						)
					)
				)
			};
			if (!next.core_repo_url.startsWith('https://') && !next.core_repo_url.startsWith('git@')) {
				return jsonRes({ error: 'core_repo_url must start with https:// or git@' }, 400);
			}
			if (!next.core_branch) return jsonRes({ error: 'core_branch is required' }, 400);
			this.flareUpdateConfig = next;
			this.pushAudit({
				category: 'maintenance',
				event: 'flare_update_config_updated',
				key: 'operator',
				channel: next.channel,
				target_version: next.target_version,
				core_repo_url: next.core_repo_url,
				core_branch: next.core_branch
			});
			return jsonRes({ config: this.flareUpdateConfig });
		}

		if (subpath === 'flare-update/verify' && method === 'POST') {
			const body = reqBody as {
				channel?: FlareUpdateChannel | string;
				target_version?: string | null;
				nodes?: string[];
				check_remote?: boolean;
				core_repo_url?: string;
				core_branch?: string;
				recipes_repo_url?: string;
				recipes_branch?: string;
				diffusion_recipes_repo_url?: string;
				diffusion_recipes_branch?: string;
			};
			const effectiveChannel = body.channel ?? this.flareUpdateConfig.channel ?? 'source';
			if (effectiveChannel !== 'source' && effectiveChannel !== 'release') {
				return jsonRes(
					{
						error: `invalid channel '${String(effectiveChannel)}' (expected 'source' or 'release')`
					},
					400
				);
			}
			if (effectiveChannel === 'release' && Array.isArray(body.nodes) && body.nodes.length > 0) {
				return jsonRes(
					{
						error:
							'release channel parity inspects the entire cluster; omit `nodes` (or pass an empty list) instead of selecting a subset'
					},
					400
				);
			}
			const order =
				Array.isArray(body.nodes) && body.nodes.length > 0
					? body.nodes.filter((n): n is string => typeof n === 'string' && n.trim().length > 0)
					: ['spark-3', 'spark-2', 'spark-1', 'spark-0'];
			if (effectiveChannel === 'release') {
				const rawTarget =
					body.target_version !== undefined
						? body.target_version
						: (this.flareUpdateConfig.target_version ?? null);
				const targetCheck = this.validateMockTargetVersion(rawTarget);
				if (!targetCheck.ok) {
					return jsonRes({ error: targetCheck.error }, 400);
				}
				const nodes: Record<string, FlareNodeParity> = {};
				const mismatches: string[] = [];
				const expectedNorm = targetCheck.value ? targetCheck.value.replace(/^v/i, '') : null;
				for (const n of order) {
					nodes[n] = {
						flare_version: this.flareReleaseVersion,
						agent_state: 'active'
					};
					if (
						expectedNorm &&
						expectedNorm.toLowerCase() !== this.flareReleaseVersion.toLowerCase()
					) {
						mismatches.push(
							`${n}: installed flare version '${this.flareReleaseVersion}' does not match target '${expectedNorm}'`
						);
					}
				}
				this.lastFlareParity = {
					checked_at: Date.now(),
					channel: 'release',
					parity_ok: mismatches.length === 0,
					mismatches,
					order,
					nodes,
					remote: null
				};
				return jsonRes({ parity: this.lastFlareParity });
			}
			const nodes: Record<string, FlareNodeParity> = {};
			for (const n of order) {
				const inScope = this.flareUpdateConfig.recipes_nodes === 'all' || n === 'spark-0';
				nodes[n] = {
					core_sha: 'a8f4c21',
					built_core_sha: 'a8f4c21',
					core_branch: this.flareUpdateConfig.core_branch,
					recipes_sha: this.flareUpdateConfig.update_recipes && inScope ? '4b2e91d' : 'skipped',
					diffusion_recipes_sha:
						this.flareUpdateConfig.update_diffusion_recipes && inScope ? '84dc2b0' : 'skipped',
					flare_version: 'flare 0.8.0 (a8f4c21)',
					selene_status: this.flareUpdateConfig.build_selene ? 'builtin' : 'skipped',
					agent_state: 'active'
				};
			}
			const checkRemote = body.check_remote !== false;
			const targetUrl = (body.core_repo_url || this.flareUpdateConfig.core_repo_url).trim();
			const targetBranch = (body.core_branch || this.flareUpdateConfig.core_branch).trim();
			const recipesUrl = (body.recipes_repo_url || this.flareUpdateConfig.recipes_repo_url).trim();
			const recipesBranch = (body.recipes_branch || this.flareUpdateConfig.recipes_branch).trim();
			const diffUrl = (
				body.diffusion_recipes_repo_url || this.flareUpdateConfig.diffusion_recipes_repo_url
			).trim();
			const diffBranch = (
				body.diffusion_recipes_branch || this.flareUpdateConfig.diffusion_recipes_branch
			).trim();
			const upstreamUrl = 'https://github.com/NVIDIA/hyperflare-inference.git';
			const isUpstream = targetUrl === upstreamUrl && targetBranch === 'main';
			const remoteCoreSha = isUpstream ? 'e91b304' : 'a8f4c21';
			const diffEnabled = this.flareUpdateConfig.update_diffusion_recipes;
			this.lastFlareParity = {
				checked_at: Date.now(),
				channel: 'source',
				parity_ok: true,
				mismatches: [],
				order,
				nodes,
				remote: checkRemote
					? {
							core_repo_url: targetUrl,
							core_branch: targetBranch,
							remote_core_sha: remoteCoreSha,
							core_update_available: remoteCoreSha !== 'a8f4c21',
							core_remote_error: null,
							upstream_core_url: upstreamUrl,
							upstream_core_branch: 'main',
							upstream_main_sha: 'e91b304',
							upstream_differs: true,
							upstream_error: null,
							recipes_checked: this.flareUpdateConfig.update_recipes,
							recipes_repo_url: this.flareUpdateConfig.update_recipes ? recipesUrl : null,
							recipes_branch: this.flareUpdateConfig.update_recipes ? recipesBranch : null,
							remote_recipes_sha: this.flareUpdateConfig.update_recipes ? '4b2e91d' : null,
							recipes_update_available: this.flareUpdateConfig.update_recipes ? false : null,
							recipes_remote_error: null,
							diffusion_recipes_checked: diffEnabled,
							diffusion_recipes_repo_url: diffEnabled ? diffUrl : null,
							diffusion_recipes_branch: diffEnabled ? diffBranch : null,
							remote_diffusion_recipes_sha: diffEnabled ? '84dc2b0' : null,
							diffusion_recipes_update_available: diffEnabled ? false : null,
							diffusion_recipes_remote_error: null
						}
					: null
			};
			return jsonRes({ parity: this.lastFlareParity });
		}

		if (subpath === 'flare-update/start' && method === 'POST') {
			const body = reqBody as {
				channel?: FlareUpdateChannel | string;
				target_version?: string | null;
				nodes?: string[];
				core_repo_url?: string;
				core_branch?: string;
				recipes_branch?: string;
				update_diffusion_recipes?: boolean;
				diffusion_recipes_repo_url?: string;
				diffusion_recipes_branch?: string;
				clean_dirty?: boolean;
				force?: boolean;
			};
			if (!this.flareUpdateConfig.enabled) {
				return jsonRes(
					{
						error:
							'fleet HyperFlare update is disabled ([flare_update].enabled = false); enable it in settings or uplink.toml first'
					},
					409
				);
			}
			if (
				this.currentFlareUpdate &&
				['resolving', 'building', 'installing', 'verifying'].includes(this.currentFlareUpdate.state)
			) {
				return jsonRes({ error: 'a fleet HyperFlare update job is already active' }, 409);
			}
			if (!body.force && this.running.size > 0) {
				return jsonRes(
					{
						error: `stop serving model(s) (${[...this.running.keys()].join(', ')}) before fleet HyperFlare update, or pass force=true`
					},
					409
				);
			}
			const effectiveChannel = body.channel ?? this.flareUpdateConfig.channel ?? 'source';
			if (effectiveChannel !== 'source' && effectiveChannel !== 'release') {
				return jsonRes(
					{
						error: `invalid channel '${String(effectiveChannel)}' (expected 'source' or 'release')`
					},
					400
				);
			}
			if (effectiveChannel === 'release' && Array.isArray(body.nodes) && body.nodes.length > 0) {
				return jsonRes(
					{
						error:
							'release channel updates the cluster atomically via `flare orbit update`; omit `nodes` (or pass an empty list) instead of selecting a subset'
					},
					400
				);
			}
			const rawTarget =
				body.target_version !== undefined
					? body.target_version
					: (this.flareUpdateConfig.target_version ?? null);
			const targetCheck = this.validateMockTargetVersion(rawTarget);
			if (!targetCheck.ok) {
				return jsonRes({ error: targetCheck.error }, 400);
			}
			const order =
				effectiveChannel === 'source' && Array.isArray(body.nodes) && body.nodes.length > 0
					? body.nodes.filter((n): n is string => typeof n === 'string' && n.trim().length > 0)
					: ['spark-3', 'spark-2', 'spark-1', 'spark-0'];
			const cfg = this.flareUpdateConfig;
			const coreBranch = (body.core_branch || cfg.core_branch).trim();
			const coreUrl = (body.core_repo_url || cfg.core_repo_url).trim();
			const recipesBranch = (body.recipes_branch || cfg.recipes_branch).trim();
			const nodes: FlareUpdateJob['nodes'] = {};
			order.forEach((n, idx) => {
				nodes[n] = {
					name: n,
					role: n === 'spark-0' ? 'controller' : 'peer',
					order: idx,
					status: 'pending',
					exit_code: null,
					error: null,
					parity: {},
					log: []
				};
			});
			const job: FlareUpdateJob = {
				id: this.flareUpdateSeq++,
				state: 'resolving',
				requested_by: 'operator',
				started_at: Date.now(),
				finished_at: null,
				target: {
					channel: effectiveChannel,
					target_version: targetCheck.value,
					core_dir: cfg.core_dir,
					core_repo_url: coreUrl,
					core_branch: coreBranch,
					pinned_core_sha: null,
					build_selene: cfg.build_selene,
					install_agent: cfg.install_agent,
					update_recipes: cfg.update_recipes,
					recipes_nodes: cfg.recipes_nodes,
					recipes_dir: cfg.recipes_dir,
					recipes_repo_url: cfg.recipes_repo_url,
					recipes_branch: recipesBranch,
					pinned_recipes_sha: null,
					update_diffusion_recipes:
						typeof body.update_diffusion_recipes === 'boolean'
							? body.update_diffusion_recipes
							: cfg.update_diffusion_recipes,
					diffusion_recipes_dir: cfg.diffusion_recipes_dir,
					diffusion_recipes_repo_url:
						typeof body.diffusion_recipes_repo_url === 'string' &&
						body.diffusion_recipes_repo_url.trim()
							? body.diffusion_recipes_repo_url.trim()
							: cfg.diffusion_recipes_repo_url,
					diffusion_recipes_branch:
						typeof body.diffusion_recipes_branch === 'string' &&
						body.diffusion_recipes_branch.trim()
							? body.diffusion_recipes_branch.trim()
							: cfg.diffusion_recipes_branch,
					pinned_diffusion_recipes_sha: null,
					clean_dirty: Boolean(body.clean_dirty)
				},
				agents_untouched: true,
				parity_ok: null,
				parity_mismatches: [],
				any_failed: false,
				error: null,
				order,
				nodes
			};
			this.currentFlareUpdate = job;
			this.flareUpdateCancelRequested = false;
			this.emitFlareUpdate('state', job);
			this.pushAudit({
				category: 'maintenance',
				event: 'flare_update_started',
				key: 'operator',
				channel: effectiveChannel,
				target_version: targetCheck.value,
				core_branch: coreBranch
			});
			void this.runMockFlareUpdate(job);
			return jsonRes({ job }, 202);
		}

		if (subpath === 'flare-update/cancel' && method === 'POST') {
			if (!this.currentFlareUpdate) return jsonRes({ error: 'no fleet Flare update job' }, 409);
			this.flareUpdateCancelRequested = true;
			return jsonRes({ job: this.currentFlareUpdate }, 202);
		}

		if (subpath === 'flare-update/clear' && method === 'POST') {
			if (
				this.currentFlareUpdate &&
				['resolving', 'building', 'installing', 'verifying'].includes(this.currentFlareUpdate.state)
			) {
				return jsonRes(
					{
						error: `fleet Flare update job ${this.currentFlareUpdate.id} is currently running (${this.currentFlareUpdate.state})`
					},
					409
				);
			}
			const cleared = this.currentFlareUpdate !== null;
			this.currentFlareUpdate = null;
			if (cleared) {
				this.emitFlareUpdate('cleared', { job: null });
				this.pushAudit({ category: 'maintenance', event: 'flare_update_cleared', key: 'operator' });
			}
			return jsonRes({ cleared, job: null });
		}

		if (subpath === 'flare-update/stream' && method === 'GET') {
			const encoder = new TextEncoder();
			let listener: ((ev: { event: 'state' | 'line' | 'cleared'; data: unknown }) => void) | null =
				null;
			const stream = new ReadableStream({
				start: (controller) => {
					const send = (evName: string, data: unknown) => {
						try {
							controller.enqueue(
								encoder.encode(`event: ${evName}\ndata: ${JSON.stringify(data)}\n\n`)
							);
						} catch {
							if (listener) this.flareUpdateSubscribers.delete(listener);
						}
					};
					if (this.currentFlareUpdate) send('state', this.currentFlareUpdate);
					listener = (ev) => send(ev.event, ev.data);
					this.flareUpdateSubscribers.add(listener);
				},
				cancel: () => {
					if (listener) this.flareUpdateSubscribers.delete(listener);
				}
			});
			return sseRes(stream);
		}

		if (subpath === 'ready' && method === 'GET') {
			return jsonRes(this.buildHealthDocument());
		}

		const svcGetMatch = subpath.match(/^services\/([^/]+)$/);
		if (svcGetMatch && method === 'GET') {
			const id = decodeURIComponent(svcGetMatch[1]);
			const existing = this.services.find((s) => s.id === id);
			if (!existing) return jsonRes({ error: `unknown service '${id}'` }, 404);
			return jsonRes({
				service: existing,
				config: {
					id: existing.id,
					name: existing.name,
					kind: existing.kind,
					category: existing.category,
					driver: existing.driver,
					node: existing.node,
					url: existing.url,
					public_url: null,
					health_path: existing.kind === 'http' ? '/health' : null,
					container: existing.driver === 'docker' ? existing.id : null,
					unit: existing.driver === 'systemd' ? `${existing.id}.service` : null,
					systemd_user: true,
					has_start: existing.driver === 'command',
					has_stop: existing.driver === 'command',
					has_log: existing.driver === 'command',
					has_pid_file: false,
					warn_on_flare_overlap: existing.warn_on_flare_overlap ?? false,
					stop_on_quiet_hours: existing.stop_on_quiet_hours ?? true,
					start_timeout_seconds: 120,
					stop_timeout_seconds: 30
				},
				source: existing.source ?? 'config'
			});
		}

		if (subpath === 'fleet/lease' && method === 'GET') {
			return jsonRes({ lease: null });
		}
		if (subpath === 'fleet/lease/break' && method === 'POST') {
			return jsonRes({ broken: false, previous: null });
		}

		if (subpath === 'cores' && method === 'GET') {
			return jsonRes({
				nodes: NODE_NAMES.map((name) => ({
					name,
					free_bytes: Math.round(1180 * GIB),
					cores: this.customGroups.map((g) => ({
						model: g.model,
						version: 'gb10-tp4',
						logical_bytes: Math.round(g.memUsedGib * GIB)
					}))
				}))
			});
		}
		if (subpath === 'cores/local' && method === 'GET') {
			return jsonRes({
				node: 'spark-0',
				models: this.customGroups.map((g) => ({
					model: g.model,
					version: 'gb10-tp4',
					logical_bytes: Math.round(g.memUsedGib * GIB)
				}))
			});
		}
		if (subpath === 'cores/push' && method === 'POST') {
			if (!rawReqBody) {
				return jsonRes({ error: 'request body is required' }, 400);
			}
			const body = reqBody as { core?: string; nodes?: string[] };
			const targetCore = String(body.core ?? '').trim();
			if (!targetCore) {
				return jsonRes({ error: 'core is required' }, 400);
			}
			const targetNodes =
				Array.isArray(body.nodes) && body.nodes.length > 0 ? body.nodes : ['spark-0'];
			const job: DownloadJob = {
				id: ++this.dlSeq,
				state: 'succeeded',
				mode: 'core_push',
				target: 'cores',
				repository: targetCore,
				revision: 'main',
				dir_name: targetCore,
				target_dir: `/home/operator/hyperflare/flare-cores/${targetCore}`,
				target_nodes: targetNodes,
				started_at: Date.now(),
				finished_at: Date.now(),
				error: null,
				log: [`[mock] pushed ${targetCore} to ${targetNodes.join(', ')}`]
			};
			return jsonRes({ job }, 202);
		}
		if (subpath === 'cores/remove' && method === 'POST') {
			if (!rawReqBody) {
				return jsonRes({ error: 'request body is required' }, 400);
			}
			const body = reqBody as {
				spec?: string;
				nodes?: string[];
				dry_run?: boolean;
				confirm?: boolean;
			};
			const spec = String(body.spec ?? '').trim();
			if (!spec) {
				return jsonRes({ error: 'spec is required' }, 400);
			}
			const targets = Array.isArray(body.nodes) && body.nodes.length > 0 ? body.nodes : ['spark-0'];
			if (body.dry_run) {
				return jsonRes({
					dry_run: true,
					action: 'cores_remove',
					spec,
					targets,
					would_free_bytes: Math.round(12 * GIB),
					commands: [`flare models rm ${spec}`],
					warnings: []
				});
			}
			if (!body.confirm) return jsonRes({ error: 'pass confirm=true to remove cached core' }, 400);
			return jsonRes({ ok: true, removed: spec, targets });
		}
		if (subpath === 'cores/gc' && method === 'POST') {
			const body = reqBody as {
				nodes?: string[];
				prune?: boolean;
				downloads?: boolean;
				dry_run?: boolean;
			};
			const targets = Array.isArray(body.nodes) && body.nodes.length > 0 ? body.nodes : ['spark-0'];
			if (body.dry_run) {
				return jsonRes({
					dry_run: true,
					action: 'cores_gc',
					targets,
					prune: Boolean(body.prune),
					downloads: Boolean(body.downloads),
					commands: ['flare models gc --json'],
					warnings: []
				});
			}
			return jsonRes({
				ok: true,
				results: targets.map((node) => ({
					node,
					report: { reclaimed_bytes: 0, removed_entries: 0 }
				}))
			});
		}

		if (subpath === 'notify/test' && method === 'POST') {
			this.pushAudit({ category: 'notify', event: 'notify_test_sent', key: 'operator' });
			return jsonRes({ ok: true, delivered: true });
		}

		if (subpath === 'self-metrics' && method === 'GET') {
			const wantJson =
				event.url.searchParams.get('format') === 'json' ||
				(event.request.headers.get('accept') ?? '').includes('application/json');
			if (wantJson) {
				return jsonRes({
					uptime_seconds: Math.max(1, Math.floor((Date.now() - this.startedAt) / 1000)),
					rss_bytes: 14_200_000,
					sse_subscribers: this.sampleSubscribers.size,
					samples: this.tick
				});
			}
			return new Response(
				'# HELP chaldea_mock_up Mock self-metrics endpoint\n# TYPE chaldea_mock_up gauge\nchaldea_mock_up 1\n',
				{ status: 200, headers: { 'Content-Type': 'text/plain; version=0.0.4' } }
			);
		}

		if (subpath === 'metrics/prometheus' && method === 'GET') {
			return new Response(
				'# HELP chaldea_mock_up Mock metrics endpoint\n# TYPE chaldea_mock_up gauge\nchaldea_mock_up 1\n',
				{ status: 200, headers: { 'Content-Type': 'text/plain; version=0.0.4' } }
			);
		}

		return jsonRes({ error: `Mock route /api/${subpath} is not implemented` }, 501);
	}

	private async runStartSequence(op: Operation, def: MockGroupDef) {
		const id = `${def.name}-${new Date().toISOString().replace(/[-:]/g, '').slice(0, 15)}Z-demo`;
		op.phase = 'loading';
		op.launch = id;
		this.emitOp('state', op);

		const launch: RunningLaunch = {
			group: def.name,
			def,
			id,
			startedAt: Date.now(),
			serving: false,
			sleeping: false,
			sleepLevel: null,
			completed: 0,
			peakPrefill: null,
			peakGen: null,
			peakC1Gen: null,
			forcedBusy: 0,
			logLines: []
		};
		this.running.set(def.name, launch);
		this.historyGroup.set(def.name, []);

		const steps = [
			`[rank 0 ${def.nodes[0]}] flare orbit run --name ${def.name} --detach (${def.nodes.join(',')})`,
			`[rank 0 ${def.nodes[0]}] Loading weights from ${def.core}...`,
			`[rank 0 ${def.nodes[0]}] ConnectX-7 RoCE v2 communicator ready (${def.nodes.length} ranks)`,
			`[rank 0 ${def.nodes[0]}] Allocating KV cache pool (${def.kvTotalTokens.toLocaleString()} tokens)`,
			`[rank 0 ${def.nodes[0]}] Capturing CUDA graphs...`,
			`[rank 0 ${def.nodes[0]}] HTTP OpenAI server ready on http://192.0.2.10:${def.port}`
		];
		for (const line of steps) {
			this.appendOpLog(line);
			if (await sleepCancelable(650, () => this.opCancelRequested)) {
				this.running.delete(def.name);
				return;
			}
		}
		launch.serving = true;
		this.advanceStep(Date.now(), ++this.tick);
	}

	private emitBench(event: 'state' | 'line', data: unknown) {
		for (const sub of this.benchSubscribers) sub({ event, data });
	}

	private appendBenchLog(line: string) {
		if (!this.currentBench) return;
		this.currentBench.log = [...(this.currentBench.log ?? []), line];
		this.emitBench('line', { id: this.currentBench.id, line });
	}

	private async sleepBenchCancelable(ms: number): Promise<boolean> {
		const end = Date.now() + ms;
		while (Date.now() < end) {
			if (this.benchCancelRequested) return true;
			await new Promise((r) => setTimeout(r, 150));
		}
		return this.benchCancelRequested;
	}

	private async simulateBenchmark(run: BenchmarkRun, def: MockGroupDef, sbCats?: string[]) {
		const hasSmoke = run.suites.includes('smoke') || run.suites.includes('all');
		const hasPrefill = run.suites.includes('prefill') || run.suites.includes('all');
		const hasDecode = run.suites.includes('decode') || run.suites.includes('all');
		const hasSpeed =
			run.suites.includes('speed-bench') || run.suites.includes('speed-bench-throughput');
		const cats = sbCats && sbCats.length > 0 ? sbCats : ['coding', 'math', 'rag'];

		const lines = [
			`[astrolabe 0.1.6] Target: ${def.model} (${run.group}) · profile=${run.profile} · suites=${run.suites.join(',')}`,
			...(hasSmoke
				? [
						'[smoke] Checking /v1/models, streaming SSE, tool schema & stop tokens…',
						'[smoke] 15/15 checks PASSED'
					]
				: []),
			...(hasPrefill
				? [
						`[prefill] Cold sweep 1K..64K complete · peak ${(def.basePrefillTps * 1.08).toFixed(0)} tok/s · prefix 4.1×`
					]
				: []),
			...(hasDecode
				? [
						`[decode] c1=${def.baseGenTps.toFixed(1)} tok/s · peak agg ${(def.baseGenTps * 3.8).toFixed(0)} tok/s @ c=8`
					]
				: []),
			...(hasSpeed
				? cats.map(
						(c, idx) =>
							`[speed-bench] ${c}: τ=${(2.74 - idx * 0.12).toFixed(2)} · MTP ${(51 - idx * 4.2).toFixed(1)}% · ${(def.baseGenTps + 3 - idx * 2.1).toFixed(1)} tok/s`
					)
				: []),
			'[astrolabe] Generating Discord summary card…'
		];

		for (const line of lines) {
			this.appendBenchLog(line);
			if (await this.sleepBenchCancelable(550)) {
				run.state = 'cancelled';
				run.finished_at = Date.now();
				this.emitBench('state', run);
				this.benchHistory = [run, ...this.benchHistory.slice(0, 9)];
				return;
			}
		}

		const headline: string[] = [];
		const parsed: NonNullable<BenchmarkRun['parsed']> = {
			astrolabe_version: '0.1.6',
			model_id: def.model,
			headline
		};
		if (hasSmoke) {
			parsed.smoke = { ok: true, passed: 15, total: 15 };
			headline.push('smoke: PASS (15/15 checks)');
		}
		if (hasPrefill) {
			parsed.prefill = {
				points_ok: 6,
				points_total: 6,
				peak_prefill_tok_s: Number((def.basePrefillTps * 1.08).toFixed(1)),
				max_context_tokens: 65536,
				prefix_cache_speedup_x: 4.1
			};
			headline.push(`prefill: peak ${parsed.prefill.peak_prefill_tok_s} tok/s (4.1× prefix)`);
		}
		if (hasDecode) {
			parsed.decode = {
				cells_count: 8,
				c1_tok_s: def.baseGenTps,
				peak_agg_tok_s: Number((def.baseGenTps * 3.8).toFixed(1)),
				peak_concurrency: 8,
				mtp_acceptance_rate: 0.48
			};
			headline.push(
				`decode: c1 ${def.baseGenTps.toFixed(1)} tok/s · peak ${parsed.decode.peak_agg_tok_s} tok/s`
			);
		}
		if (hasSpeed) {
			parsed.speed_bench = {
				ok: true,
				dataset_source: 'nvidia/SPEED-Bench',
				learned_drafter: true,
				max_tokens_per_turn: 256,
				wall_s: Number((cats.length * 4.2).toFixed(1)),
				macro_acceptance_len: 2.61,
				macro_mtp_acceptance_rate: 0.472,
				macro_decode_tok_s: def.baseGenTps,
				qualitative: cats.map((c, idx) => ({
					category: c,
					prompts_total: 4,
					prompts_ok: 4,
					prompts_failed: 0,
					turns_completed: 8,
					wall_s: 4.2,
					aggregate_tok_s: Number((def.baseGenTps + 3 - idx * 2.1).toFixed(1)),
					median_decode_tok_s: Number((def.baseGenTps + 3 - idx * 2.1).toFixed(1)),
					median_ttft_ms: 220 + idx * 18,
					mean_acceptance_len: Number((2.74 - idx * 0.12).toFixed(2)),
					mtp_acceptance_rate: Number(((51 - idx * 4.2) / 100).toFixed(3))
				}))
			};
			headline.push(
				`speed-bench: ${cats.length} domains · macro τ=2.61 · MTP 47.2% · ${def.baseGenTps.toFixed(1)} tok/s`
			);
		}
		if (headline.length === 0) {
			headline.push(`${run.suites.join(', ')}: completed`);
		}

		parsed.timings = {
			samples: 8,
			prompt_ms_mean: 42.5,
			prompt_ms_p50: 40.0,
			prompt_ms_p95: 58.0,
			predicted_ms_mean: 312.0,
			predicted_ms_p50: 305.0,
			predicted_ms_p95: 368.0,
			prompt_per_second_mean: Number(def.basePrefillTps.toFixed(1)),
			predicted_per_second_mean: Number(def.baseGenTps.toFixed(1))
		};
		headline.push('timings: prefill p50 40ms · decode p50 305ms (8 req)');
		if (run.suites.includes('tetris')) {
			const artName = `tetris-${run.group}-${run.id}.html`;
			this.mockArtifacts.set(artName, MOCK_TETRIS_HTML);
			run.artifacts = [
				{
					name: artName,
					kind: 'html',
					bytes: Buffer.byteLength(MOCK_TETRIS_HTML, 'utf8')
				}
			];
		}

		run.parsed = parsed;
		run.discord_card =
			`**${def.model}** (\`${run.group}\`, TP${def.nodes.length}) — Astrolabe \`0.1.6\`\n` +
			headline.map((h) => `• ${h}`).join('\n');
		run.state = 'succeeded';
		run.finished_at = Date.now();
		this.emitBench('state', run);
		this.benchHistory = [run, ...this.benchHistory.slice(0, 9)];
	}

	private pushAudit(entry: Omit<AuditEntry, 'at'>) {
		const full: AuditEntry = { at: Date.now(), ...entry };
		this.auditEntries = [full, ...this.auditEntries.slice(0, 199)];
		for (const s of this.auditSubscribers) s(full);
	}

	private emitIgn(event: 'state' | 'line', data: unknown) {
		for (const s of this.ignSubscribers) s({ event, data });
	}

	private async simulateIgnition(job: IgnitionJob) {
		const jobNodes = job.nodes?.length ? job.nodes : [job.node];
		const isMulti = jobNodes.length > 1;
		const r0Prefix = isMulti ? `[r0 · ${job.node}] ` : '';
		const lines = [
			`${r0Prefix}[${job.binary}] Resolving recipe '${job.model}' on ${job.node}…`,
			...(isMulti
				? jobNodes
						.slice(1)
						.map((p, i) => `[r${i + 1} · ${p}] Connected to rendezvous ${job.rendezvous}`)
				: []),
			`${r0Prefix}[${job.binary}] Loading weights & checking tensor hashes…`,
			`${r0Prefix}[${job.binary}] Autotuning FlashInfer / b12x kernels on GB10…`,
			`${r0Prefix}[${job.binary}] Capturing CUDA graphs & compiling forward pass…`,
			`${r0Prefix}[${job.binary}] Writing native core into ~/.cache/flare/cores on ${job.node}…`,
			`[chaldea] Ignition TP${jobNodes.length} build #${job.id} succeeded (core published on ${job.node}) — refreshing core inventory`
		];
		await simulateMockJob({
			job,
			lines,
			delayMs: 650,
			cancelError: 'cancelled by operator',
			isCancelled: () => this.ignCancelIds.has(job.id),
			emit: (ev, data) => this.emitIgn(ev, data),
			recordHistory: (j) => {
				if (j.ranks) {
					j.ranks = j.ranks.map((r) => ({ ...r, state: j.state }));
				}
				this.activeIgns.delete(j.id);
				this.ignCancelIds.delete(j.id);
				this.ignHistory = [j, ...this.ignHistory.slice(0, 19)];
			},
			onSucceeded: () => {
				this.pushAudit({
					category: 'catalog',
					event: 'ignition_succeeded',
					job: job.id,
					node: job.node,
					nodes: jobNodes,
					tp_size: jobNodes.length,
					model: job.model,
					key: 'operator'
				});
			}
		});
	}

	private emitDl(event: 'state' | 'line', data: unknown) {
		for (const s of this.dlSubscribers) s({ event, data });
	}

	private async simulateDownload(job: DownloadJob) {
		await simulateMockJob({
			job,
			lines:
				job.mode === 'flare'
					? [
							`[flare] Resolving ${job.repository}@${job.revision}…`,
							`[flare] Destination: ${job.target_dir}`,
							'Downloading core:  25%|██▌       | 1.21G/4.84G [00:10<00:30, 40.2MB/s]',
							'Downloading core:  60%|██████    | 2.90G/4.84G [00:25<00:16, 41.0MB/s]',
							'Downloading core: 100%|██████████| 4.84G/4.84G [00:42<00:00, 39.8MB/s]',
							'[flare] Download complete.'
						]
					: [
							`[hf] Resolving ${job.repository}@${job.revision}…`,
							`[hf] Destination: ${job.target_dir}`,
							'Fetching 4 files:  25%|██▌       | 1/4 [00:01<00:03,  1.66it/s]',
							'Fetching 4 files:  50%|█████     | 2/4 [00:02<00:02,  1.66it/s]',
							'Fetching 4 files:  75%|███████▌  | 3/4 [00:03<00:01,  1.66it/s]',
							'Fetching 4 files: 100%|██████████| 4/4 [00:04<00:00,  1.66it/s]',
							`[hf] Verifying SHA-256 checksums & writing .chaldea-source.json…`,
							`[hf] Download complete.`
						],
			delayMs: 500,
			isCancelled: () => this.dlCancelRequested,
			emit: (ev, data) => this.emitDl(ev, data),
			recordHistory: (j) => {
				this.dlHistory = [j, ...this.dlHistory.slice(0, 9)];
			},
			onSucceeded: () => {
				this.pushAudit({
					category: 'downloads',
					event: 'download_finished',
					repository: job.repository,
					key: 'operator'
				});
			}
		});
	}

	private emitMaint(event: 'state' | 'line' | 'cleared', data: unknown) {
		for (const s of this.maintSubscribers) s({ event, data });
	}

	private appendMaintLog(node: string, line: string) {
		if (!this.currentMaint) return;
		const st = this.currentMaint.nodes[node];
		if (!st) return;
		st.log = [...st.log, line];
		this.emitMaint('line', { job: this.currentMaint.id, node, line });
	}

	private async simulateMaintenance(job: MaintenanceJob) {
		const peers = ['spark-3', 'spark-2', 'spark-1'];
		const steps = [
			'Hit:1 http://ports.ubuntu.com/ubuntu-ports noble InRelease',
			'Hit:2 https://developer.download.nvidia.com/compute/cuda/repos/ubuntu2404/sbsa InRelease',
			'Reading package lists... Done',
			'Calculating upgrade... Done',
			'0 upgraded, 0 newly installed, 0 to remove and 0 not upgraded.',
			'Updating linux-firmware-dgx (2026.12.01-0ubuntu1)...',
			'Setting up linux-firmware-dgx (2026.12.01-0ubuntu1)...',
			'Processing triggers for initramfs-tools...',
			'[fwupdmgr] Refreshing metadata from LVFS...',
			'[fwupdmgr] ConnectX-7 HCA firmware up to date (28.44.1000)',
			'[fwupdmgr] NVIDIA GB10 UEFI capsule up to date',
			'[spark-update] REBOOT_REQUIRED=1 (kernel/firmware trigger)',
			'[spark-update] Upgrade step complete (awaiting operator reboot confirmation)'
		];

		for (const p of peers) job.nodes[p].status = 'upgrading';
		this.emitMaint('state', job);

		for (let i = 0; i < steps.length; i++) {
			if (this.maintCancelRequested) {
				job.state = 'cancelled';
				job.finished_at = Date.now();
				this.emitMaint('state', job);
				return;
			}
			for (const p of peers) {
				this.appendMaintLog(p, `[${p}] ${steps[i]}`);
			}
			await new Promise((r) => setTimeout(r, 320));
		}

		for (const p of peers) {
			job.nodes[p].status = 'upgraded';
			job.nodes[p].exit_code = 0;
			job.nodes[p].needs_reboot = true;
		}
		job.any_needs_reboot = true;
		job.state = 'upgrading_controller';
		job.nodes['spark-0'].status = 'upgrading';
		this.emitMaint('state', job);

		for (let i = 0; i < steps.length; i++) {
			if (this.maintCancelRequested) {
				job.state = 'cancelled';
				job.finished_at = Date.now();
				this.emitMaint('state', job);
				return;
			}
			this.appendMaintLog('spark-0', `[spark-0] ${steps[i]}`);
			await new Promise((r) => setTimeout(r, 260));
		}

		job.nodes['spark-0'].status = 'upgraded';
		job.nodes['spark-0'].exit_code = 0;
		job.nodes['spark-0'].needs_reboot = true;
		job.state = 'awaiting_reboot';
		this.emitMaint('state', job);
		this.pushAudit({
			category: 'maintenance',
			event: 'maintenance_awaiting_reboot',
			key: 'operator'
		});
	}

	private emitFlareUpdate(event: 'state' | 'line' | 'cleared', data: unknown) {
		for (const fn of this.flareUpdateSubscribers) fn({ event, data });
	}

	private appendFlareUpdateLog(node: string, line: string) {
		const job = this.currentFlareUpdate;
		if (!job || !job.nodes[node]) return;
		job.nodes[node].log.push(line);
		this.emitFlareUpdate('line', { job: job.id, node, stream: 'stdout', line });
	}

	private validateMockTargetVersion(
		raw: unknown
	): { ok: true; value: string | null } | { ok: false; error: string } {
		if (raw === undefined || raw === null) return { ok: true, value: null };
		if (typeof raw !== 'string') {
			return { ok: false, error: 'target_version must be a string' };
		}
		const trimmed = raw.trim();
		if (!trimmed) return { ok: true, value: null };
		if (trimmed.length > 64) {
			return { ok: false, error: 'target_version must be 1..=64 characters' };
		}
		const body = trimmed.startsWith('v') ? trimmed.slice(1) : trimmed;
		const match = /^([0-9]+\.[0-9]+\.[0-9]+)(?:([.-])([0-9A-Za-z.-]+))?$/.exec(body);
		if (!match) {
			return {
				ok: false,
				error: `invalid target_version '${trimmed}' (expected semver tag like v0.8.0)`
			};
		}
		const suffix = match[3];
		if (
			suffix !== undefined &&
			(suffix.startsWith('.') ||
				suffix.startsWith('-') ||
				suffix.endsWith('.') ||
				suffix.endsWith('-') ||
				body.includes('..'))
		) {
			return {
				ok: false,
				error: `invalid target_version '${trimmed}' (expected semver tag like v0.8.0)`
			};
		}
		return { ok: true, value: trimmed };
	}

	private async runMockFlareUpdate(job: FlareUpdateJob) {
		if (job.target.channel === 'release') {
			const tag = job.target.target_version;
			const nextVer = (tag ?? '0.8.0').replace(/^v/i, '');
			await new Promise((r) => setTimeout(r, 150));
			if (this.flareUpdateCancelRequested) {
				job.state = 'cancelled';
				job.finished_at = Date.now();
				this.emitFlareUpdate('state', job);
				return;
			}
			job.state = 'installing';
			job.agents_untouched = false;
			for (const n of job.order) job.nodes[n].status = 'installing';
			this.emitFlareUpdate('state', job);

			const cmdLabel = tag ? `flare orbit update --version ${tag}` : 'flare orbit update';
			const steps = [
				`[flare-update] running \`${cmdLabel}\` via Orbit wire`,
				`[flare-update] checking release ${tag ?? `v${nextVer}`} for linux/aarch64...`,
				`[flare-update] downloading signed binary archive flare-${nextVer}-aarch64-linux.tar.gz`,
				`[flare-update] swapping flare binary and restarting flare-agent (${nextVer})`
			];
			for (const step of steps) {
				if (this.flareUpdateCancelRequested) {
					job.state = 'cancelled';
					job.finished_at = Date.now();
					this.emitFlareUpdate('state', job);
					return;
				}
				for (const n of job.order) {
					this.appendFlareUpdateLog(n, `[${n}] ${step}`);
				}
				await new Promise((r) => setTimeout(r, 140));
			}

			this.flareReleaseVersion = nextVer;
			for (const n of job.order) {
				job.nodes[n].status = 'installed';
				job.nodes[n].exit_code = 0;
			}
			job.state = 'verifying';
			for (const n of job.order) job.nodes[n].status = 'verifying';
			this.emitFlareUpdate('state', job);
			await new Promise((r) => setTimeout(r, 120));

			const parityNodes: Record<string, FlareNodeParity> = {};
			for (const n of job.order) {
				const p: FlareNodeParity = {
					flare_version: nextVer,
					agent_state: 'active'
				};
				job.nodes[n].parity = p;
				job.nodes[n].status = 'verified';
				parityNodes[n] = p;
			}
			this.lastFlareParity = {
				checked_at: Date.now(),
				channel: 'release',
				parity_ok: true,
				mismatches: [],
				order: [...job.order],
				nodes: parityNodes,
				remote: null
			};
			job.parity_ok = true;
			job.parity_mismatches = [];
			job.state = 'succeeded';
			job.finished_at = Date.now();
			this.emitFlareUpdate('state', job);
			this.pushAudit({
				category: 'maintenance',
				event: 'flare_update_finished',
				key: 'operator',
				channel: 'release',
				target_version: tag ?? nextVer,
				parity_ok: true
			});
			return;
		}

		const coreSha = 'b9e31f4';
		const recSha = '7c1d8a2';
		await new Promise((r) => setTimeout(r, 250));
		job.target.pinned_core_sha = coreSha;
		if (job.target.update_recipes) job.target.pinned_recipes_sha = recSha;
		job.state = 'building';
		for (const n of job.order) job.nodes[n].status = 'building';
		this.emitFlareUpdate('state', job);

		const buildSteps = [
			`[flare-update] === Fetching core (${job.target.core_repo_url} @ ${job.target.core_branch}) ===`,
			`[flare-update] checking out pinned core commit ${coreSha}`,
			'[flare-update] === Building flare (helios + flare-cli) ===',
			'   Compiling flare-helios v0.8.0',
			'   Compiling flare-cli v0.8.0',
			'    Finished `release` profile [optimized] target(s) in 1m 42s',
			...(job.target.build_selene
				? ['[flare-update] === Selene built into flare binary (flare selene) ===']
				: []),
			...(job.target.update_recipes
				? ['[flare-update] === Refreshing hyperflare-recipes uv env + heliopause & ignition ===']
				: []),
			`CHALDEA_FLARE_BUILD_CORE_SHA=${coreSha}`,
			`CHALDEA_FLARE_BUILD_RECIPES_SHA=${job.target.update_recipes ? recSha : 'skipped'}`
		];

		for (const step of buildSteps) {
			if (this.flareUpdateCancelRequested) {
				job.state = 'cancelled';
				job.finished_at = Date.now();
				this.emitFlareUpdate('state', job);
				return;
			}
			for (const n of job.order) {
				this.appendFlareUpdateLog(n, `[${n}] ${step}`);
			}
			await new Promise((r) => setTimeout(r, 220));
		}

		for (const n of job.order) {
			job.nodes[n].status = 'built';
			job.nodes[n].exit_code = 0;
		}
		job.state = 'installing';
		job.agents_untouched = false;
		for (const n of job.order) job.nodes[n].status = 'installing';
		this.emitFlareUpdate('state', job);

		for (const n of job.order) {
			this.appendFlareUpdateLog(n, `[${n}] [flare-update] === Installing ~/.local/bin/flare ===`);
			if (job.target.build_selene) {
				this.appendFlareUpdateLog(
					n,
					`[${n}] [flare-update] === Verified built-in flare selene ===`
				);
			}
			if (job.target.install_agent) {
				this.appendFlareUpdateLog(n, `[${n}] [flare-update] === Running flare agent install ===`);
			}
			job.nodes[n].status = 'installed';
		}
		await new Promise((r) => setTimeout(r, 300));

		job.state = 'verifying';
		for (const n of job.order) job.nodes[n].status = 'verifying';
		this.emitFlareUpdate('state', job);

		const diffSha = '84dc2b0';
		const parityNodes: Record<string, FlareNodeParity> = {};
		for (const n of job.order) {
			const inScope = job.target.recipes_nodes === 'all' || job.nodes[n].role === 'controller';
			const p: FlareNodeParity = {
				core_sha: coreSha,
				core_branch: job.target.core_branch,
				recipes_sha: job.target.update_recipes && inScope ? recSha : 'skipped',
				diffusion_recipes_sha: job.target.update_diffusion_recipes && inScope ? diffSha : 'skipped',
				flare_version: `flare 0.8.0 (${coreSha})`,
				selene_status: job.target.build_selene ? 'builtin' : 'skipped',
				agent_state: 'active'
			};
			job.nodes[n].parity = p;
			job.nodes[n].status = 'verified';
			parityNodes[n] = p;
		}
		this.lastFlareParity = {
			checked_at: Date.now(),
			channel: 'source',
			parity_ok: true,
			mismatches: [],
			order: [...job.order],
			nodes: parityNodes
		};
		job.parity_ok = true;
		job.parity_mismatches = [];
		job.state = 'succeeded';
		job.finished_at = Date.now();
		this.emitFlareUpdate('state', job);
		this.pushAudit({
			category: 'maintenance',
			event: 'flare_update_finished',
			key: 'operator',
			core_branch: job.target.core_branch,
			pinned_core_sha: coreSha,
			parity_ok: true
		});
	}
}

let singleton: MockCluster | null = null;
function getMock(): MockCluster {
	if (!singleton) singleton = new MockCluster();
	return singleton;
}

/** Test helper: isolate mock-state mutations between test cases. */
export function resetMockForTests() {
	singleton?.dispose();
	singleton = null;
	resetMockGatewayForTests();
}

/** Test helper: seed or clear `last_crash` on the active mock cluster. */
export function setMockCrashForTests(crash: GroupCrash | null) {
	getMock().setLastCrash(crash);
}

export async function handleMockApi(event: RequestEvent, subpath: string): Promise<Response> {
	let parsedBody: Record<string, unknown> | null = null;
	if (event.request.method !== 'GET' && event.request.method !== 'HEAD') {
		const text = await event.request.text();
		if (text.trim()) {
			try {
				const parsed: unknown = JSON.parse(text);
				if (parsed && typeof parsed === 'object' && !Array.isArray(parsed)) {
					parsedBody = parsed as Record<string, unknown>;
				} else {
					return jsonRes({ error: 'invalid JSON request body' }, 400);
				}
			} catch {
				return jsonRes({ error: 'invalid JSON request body' }, 400);
			}
		}
	}
	return getMock().handle(event, subpath, parsedBody);
}
