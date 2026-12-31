import type {
	BenchmarkCatalog,
	BenchmarkRun,
	CatalogSearchModelItem,
	FlareUpdateSettings,
	NodeAgentInfo,
	QuietHoursConfig,
	RequestMetricsDetail,
	ServiceStatus
} from '$lib/types';

export const BENCH_CATALOG: BenchmarkCatalog = {
	profiles: ['quick', 'c1', 'standard', 'full'],
	thinking_modes: ['auto64', 'uncap', 'no-think'],
	agg_modes: ['overlap', 'sustained'],
	suites: [
		{
			id: 'all',
			category: 'perf',
			description: 'Core performance sweep (smoke, prefill, decode, mixed)',
			aliases: []
		},
		{
			id: 'smoke',
			category: 'perf',
			description: 'Fast endpoint, streaming, hygiene & protocol sanity check (15 checks)',
			aliases: []
		},
		{
			id: 'prefill',
			category: 'perf',
			description: 'Cold-prefill scaling, prefix-cache speedup & deep-context decode',
			aliases: []
		},
		{
			id: 'decode',
			category: 'perf',
			description: 'Multi-domain concurrency decode sweep',
			aliases: []
		},
		{
			id: 'mixed',
			category: 'perf',
			description: 'Deterministic replayable mixed-traffic session benchmark',
			aliases: []
		},
		{
			id: 'speed-bench',
			category: 'specdec',
			description:
				'NVIDIA SPEED-Bench Qualitative (11 domains, multi-turn τ / MTP% / decode tok/s)',
			aliases: ['speedbench']
		},
		{
			id: 'speed-bench-throughput',
			category: 'specdec',
			description: 'NVIDIA SPEED-Bench Throughput (ISL 1K–100K × entropy × concurrency sweep)',
			aliases: ['speed-tp']
		},
		{
			id: 'tetris',
			category: 'coding',
			description: 'One-shot unbounded Tetris HTML/Canvas/Web Audio coding benchmark',
			aliases: []
		},
		{
			id: 'hotel',
			category: 'eval',
			description: '100-room RGB cycling lights reasoning consistency eval (expected: 48)',
			aliases: ['lights']
		},
		{
			id: 'estonia',
			category: 'eval',
			description: 'Long-context (~700K char) Estonia vendor-chain reasoning eval',
			aliases: []
		},
		{
			id: 'estonia-long',
			category: 'eval',
			description: 'Estonia long-context eval with high reasoning effort',
			aliases: []
		},
		{
			id: 'lavd',
			category: 'eval',
			description: '167-row CSV ticket ledger context-consistency & arithmetic eval',
			aliases: []
		},
		{
			id: 'needle-checksum',
			category: 'eval',
			description: '8K-token synthetic needle dataset via tool call (expected: 3332)',
			aliases: ['needle']
		},
		{
			id: 'tool-eval',
			category: 'agentic',
			description: 'Multi-turn tool-calling benchmark (92 scenarios)',
			aliases: ['tool-eval-bench']
		}
	]
};

export const GIB = 1024 ** 3;
export const NODE_NAMES = ['spark-0', 'spark-1', 'spark-2', 'spark-3'] as const;

export interface MockGroupDef {
	name: string;
	model: string;
	core: string;
	nodes: string[];
	port: number;
	memUsedGib: number;
	hasEngram: boolean;
	hasKvCodec: boolean;
	kvTotalTokens: number;
	maxModelLen: number;
	baseGenTps: number;
	basePrefillTps: number;
	modality?: string;
	inputModalities?: string[];
	outputModalities?: string[];
}

export const GROUP_DEFS: MockGroupDef[] = [
	{
		name: 'ds41f',
		model: 'DeepSeek-V4.1-Flash-1017',
		core: '/home/operator/hyperflare/flare-cores/DeepSeek-V4.1-Flash-1017-FLARE',
		nodes: ['spark-0', 'spark-1', 'spark-2', 'spark-3'],
		port: 7777,
		memUsedGib: 98.4,
		hasEngram: true,
		hasKvCodec: true,
		kvTotalTokens: 1_572_864,
		maxModelLen: 131_072,
		baseGenTps: 76.5,
		basePrefillTps: 2150
	},
	{
		name: 'qwen38-tp4',
		model: 'Qwen3.8-235B-A22B-Instruct',
		core: '/home/operator/hyperflare/flare-cores/Qwen3.8-235B-FLARE',
		nodes: ['spark-0', 'spark-1', 'spark-2', 'spark-3'],
		port: 7777,
		memUsedGib: 89.2,
		hasEngram: false,
		hasKvCodec: true,
		kvTotalTokens: 2_097_152,
		maxModelLen: 131_072,
		baseGenTps: 92.4,
		basePrefillTps: 2840,
		modality: 'text+image+video->text',
		inputModalities: ['text', 'image', 'video'],
		outputModalities: ['text']
	},
	{
		name: 'glm53f-tp2',
		model: 'GLM-5.3-Flash',
		core: '/home/operator/hyperflare/flare-cores/GLM-5.3-Flash-FLARE',
		nodes: ['spark-2', 'spark-3'],
		port: 7778,
		memUsedGib: 62.5,
		hasEngram: false,
		hasKvCodec: false,
		kvTotalTokens: 1_048_576,
		maxModelLen: 65_536,
		baseGenTps: 118.2,
		basePrefillTps: 3420
	},
	{
		name: 'qwen-tts',
		model: 'Qwen3-TTS',
		core: '/home/operator/hyperflare/flare-cores/Qwen3-TTS-FLARE',
		nodes: ['spark-0'],
		port: 7779,
		memUsedGib: 22.4,
		hasEngram: false,
		hasKvCodec: false,
		kvTotalTokens: 65_536,
		maxModelLen: 8192,
		baseGenTps: 64,
		basePrefillTps: 900,
		modality: 'text->audio',
		outputModalities: ['audio']
	}
];

export function createInitialMockServices(): ServiceStatus[] {
	return [
		...NODE_NAMES.map((node, idx) => ({
			id: idx === 0 ? 'comfy' : `comfy-${node}`,
			name: idx === 0 ? 'ComfyUI' : `ComfyUI (${node})`,
			kind: 'comfy',
			category: 'image-gen',
			driver: 'command',
			node,
			url: `http://192.0.2.${10 + idx}:8188`,
			source: 'config',
			warn_on_flare_overlap: true,
			stop_on_quiet_hours: true,
			state: 'stopped',
			busy: false,
			running: 0,
			pending: 0,
			latency_ms: null,
			http_status: null,
			models: []
		})),
		{
			id: 'uplink-health',
			name: 'Uplink HTTPS Monitor',
			kind: 'http',
			category: 'monitoring',
			driver: 'monitor',
			node: 'spark-0',
			url: 'https://127.0.0.1:7575',
			source: 'dynamic',
			warn_on_flare_overlap: false,
			stop_on_quiet_hours: true,
			state: 'ready',
			busy: false,
			running: 0,
			pending: 0,
			latency_ms: 4,
			http_status: 200,
			models: []
		}
	];
}

export const MOCK_TETRIS_HTML =
	'<!doctype html>\n<html lang="en"><head><meta charset="utf-8"><title>Mock Astrolabe Tetris</title></head><body><canvas id="tetris" width="320" height="640"></canvas></body></html>\n';

export function createInitialMockBenchHistory(): BenchmarkRun[] {
	return [
		{
			id: 1,
			state: 'succeeded',
			group: 'ds41f',
			launch: 'ds41f-20261208T231000Z-a7f2',
			model: 'DeepSeek-V4.1-Flash-1017',
			url: 'http://192.0.2.10:7777',
			profile: 'quick',
			suites: ['smoke', 'speed-bench'],
			thinking: 'auto64',
			requested_by: 'operator',
			started_at: Date.now() - 900_000,
			finished_at: Date.now() - 882_000,
			log: [
				'[astrolabe 0.1.6] Target: DeepSeek-V4.1-Flash-1017 @ http://192.0.2.10:7777',
				'[smoke] 15/15 protocol, streaming, tool & hygiene checks PASSED',
				'[speed-bench] coding: τ=2.72 · MTP 51.2% · 79.4 tok/s',
				'[speed-bench] math:   τ=2.58 · MTP 46.8% · 76.1 tok/s',
				'[speed-bench] rag:    τ=2.47 · MTP 41.2% · 74.0 tok/s',
				'[astrolabe] Report saved and Discord card generated.'
			],
			parsed: {
				astrolabe_version: '0.1.6',
				model_id: 'DeepSeek-V4.1-Flash-1017',
				smoke: { ok: true, passed: 15, total: 15 },
				speed_bench: {
					ok: true,
					dataset_source: 'nvidia/SPEED-Bench',
					learned_drafter: true,
					max_tokens_per_turn: 256,
					wall_s: 14.2,
					macro_acceptance_len: 2.59,
					macro_mtp_acceptance_rate: 0.464,
					macro_decode_tok_s: 76.5,
					qualitative: [
						{
							category: 'coding',
							prompts_total: 4,
							prompts_ok: 4,
							prompts_failed: 0,
							turns_completed: 8,
							wall_s: 4.9,
							aggregate_tok_s: 79.4,
							median_decode_tok_s: 79.4,
							median_ttft_ms: 215,
							mean_acceptance_len: 2.72,
							mtp_acceptance_rate: 0.512
						},
						{
							category: 'math',
							prompts_total: 4,
							prompts_ok: 4,
							prompts_failed: 0,
							turns_completed: 8,
							wall_s: 4.8,
							aggregate_tok_s: 76.1,
							median_decode_tok_s: 76.1,
							median_ttft_ms: 230,
							mean_acceptance_len: 2.58,
							mtp_acceptance_rate: 0.468
						},
						{
							category: 'rag',
							prompts_total: 4,
							prompts_ok: 4,
							prompts_failed: 0,
							turns_completed: 8,
							wall_s: 4.5,
							aggregate_tok_s: 74.0,
							median_decode_tok_s: 74.0,
							median_ttft_ms: 268,
							mean_acceptance_len: 2.47,
							mtp_acceptance_rate: 0.412
						}
					]
				},
				timings: {
					samples: 12,
					prompt_ms_mean: 44.2,
					prompt_ms_p50: 41.0,
					prompt_ms_p95: 62.5,
					predicted_ms_mean: 318.4,
					predicted_ms_p50: 310.0,
					predicted_ms_p95: 385.0,
					prompt_per_second_mean: 2180.5,
					predicted_per_second_mean: 76.5
				},
				headline: [
					'smoke: PASS (15/15 checks)',
					'speed-bench: 3 domains · macro τ=2.59 · MTP 46.4% · 76.5 tok/s',
					'timings: prefill p50 41ms · decode p50 310ms (12 req)'
				]
			},
			artifacts: [
				{
					name: 'tetris-ds41f.html',
					kind: 'html',
					bytes: Buffer.byteLength(MOCK_TETRIS_HTML, 'utf8')
				}
			],
			discord_card:
				'**DeepSeek-V4.1-Flash-1017** (`ds41f`, TP4 GB10 Ring) — Astrolabe `0.1.6`\n' +
				'• **Smoke:** PASS (15/15 checks)\n' +
				'• **SPEED-Bench (3 domains):** macro τ=`2.59` · MTP `46.4%` · `76.5 tok/s`\n' +
				'  - coding: τ=`2.72` (79.4 tok/s) · math: τ=`2.58` (76.1 tok/s) · rag: τ=`2.47` (74.0 tok/s)'
		}
	];
}

export function buildMockCatalogInventory() {
	return {
		cold_storage: {
			path: '/mnt/models',
			is_network_fs: true,
			disk_total_bytes: Math.round(18000 * GIB),
			disk_free_bytes: Math.round(15750 * GIB),
			items: [
				{
					dir_name: 'GLM-5.3-Flash-FLARE',
					path: '/mnt/models/GLM-5.3-Flash-FLARE',
					bytes: Math.round(112 * GIB),
					kind: 'flare_core',
					repository: 'JMNI-Labs/GLM-5.3-Flash-FLARE',
					revision: 'gb10-tp2',
					promotable_core_path: '/mnt/models/GLM-5.3-Flash-FLARE/model.safetensors'
				}
			]
		},
		local_cores_dir: {
			path: '/home/operator/hyperflare/flare-cores',
			is_network_fs: false,
			disk_total_bytes: Math.round(3700 * GIB),
			disk_free_bytes: Math.round(2116 * GIB),
			items: [
				{
					dir_name: 'DeepSeek-V4.1-Flash-1017-FLARE',
					path: '/home/operator/hyperflare/flare-cores/DeepSeek-V4.1-Flash-1017-FLARE',
					bytes: Math.round(483 * GIB),
					kind: 'flare_core',
					repository: 'local-inference-lab/DeepSeek-V4.1-Flash-1017-FLARE',
					revision: 'gb10',
					promotable_core_path:
						'/home/operator/hyperflare/flare-cores/DeepSeek-V4.1-Flash-1017-FLARE/model.safetensors'
				},
				{
					dir_name: 'Qwen3.8-235B-FLARE',
					path: '/home/operator/hyperflare/flare-cores/Qwen3.8-235B-FLARE',
					bytes: Math.round(218 * GIB),
					kind: 'flare_core',
					repository: 'local-inference-lab/Qwen3.8-235B-FLARE',
					revision: 'gb10-tp4',
					promotable_core_path:
						'/home/operator/hyperflare/flare-cores/Qwen3.8-235B-FLARE/model.safetensors'
				}
			]
		},
		flare_core_cache: '/home/operator/.cache/flare/cores',
		nodes: NODE_NAMES.map((name) => ({
			name,
			reachable: true,
			disk_free: Math.round(2116 * GIB),
			cache_bytes: Math.round(701 * GIB),
			cores: []
		})),
		by_core: [
			{
				name: 'DeepSeek-V4.1-Flash-1017-FLARE',
				display_name: 'DeepSeek-V4.1-Flash-1017-FLARE',
				parent_model: 'DeepSeek-V4.1-Flash-1017-FLARE',
				nodes: ['spark-0', 'spark-1', 'spark-2', 'spark-3'],
				saved_groups: ['ds41f']
			},
			{
				name: 'Qwen3.8-235B-FLARE',
				display_name: 'Qwen3.8-235B-FLARE',
				parent_model: 'Qwen3.8-235B-FLARE',
				nodes: ['spark-0', 'spark-1', 'spark-2', 'spark-3'],
				saved_groups: ['qwen38-tp4']
			}
		],
		diagnostics: {
			cross_node_mismatches: [
				{
					core: 'deepseek-v4-drift',
					display_name: 'deployments/9f2a1c/rank-0/graphs.safetensors',
					parent_model: 'DeepSeek-V4.1-Flash-1017-FLARE',
					nodes: ['spark-0', 'spark-1'],
					reasons: [
						'cached byte size differs across nodes for DeepSeek-V4.1-Flash-1017-FLARE (spark-0: 412.0 MiB, spark-1: 397.7 MiB)'
					]
				}
			],
			duplicates: [],
			incomplete: [],
			reclaimable_bytes: 0,
			summary: {
				cross_node_mismatches: 1,
				redundant_duplicates: 0,
				cold_hot_mirrors: 0,
				incomplete_items: 0,
				reclaimable_bytes: 0
			}
		}
	};
}

export function buildMockCatalogRecipes() {
	return {
		models_dir: '/mnt/models',
		disk_total_bytes: Math.round(18000 * GIB),
		disk_free_bytes: Math.round(15750 * GIB),
		is_network_fs: true,
		fetched_at: Date.now(),
		recipes: [
			{
				recipe: 'deepseek_v4_1_flash',
				alias: 'ds41f',
				served_model_name: 'DeepSeek-V4.1-Flash-1017',
				repository: 'deepseek-ai/DeepSeek-V4.1-Flash',
				revision: 'main',
				architecture: 'DeepseekV4ForCausalLM',
				context: 131072,
				stored_bytes: Math.round(483 * GIB),
				tp_sizes: [4],
				has_engram: true,
				source_kind: 'main',
				source_name: 'hyperflare-recipes/main',
				dir_name: 'DeepSeek-V4.1-Flash',
				hf_command:
					'hf download deepseek-ai/DeepSeek-V4.1-Flash --local-dir /mnt/models/DeepSeek-V4.1-Flash',
				local_status: 'up_to_date'
			},
			{
				recipe: 'qwen3_8_235b_a22b',
				alias: 'qwen38',
				served_model_name: 'Qwen3.8-235B-A22B-Instruct',
				repository: 'Qwen/Qwen3.8-235B-A22B-Instruct',
				revision: 'main',
				architecture: 'Qwen3MoeForCausalLM',
				context: 131072,
				stored_bytes: Math.round(235 * GIB),
				tp_sizes: [2, 4],
				has_engram: false,
				source_kind: 'fork_override',
				source_name: 'custom-fork/sparks',
				dir_name: 'Qwen3.8-235B-A22B-Instruct',
				hf_command:
					'hf download Qwen/Qwen3.8-235B-A22B-Instruct --local-dir /mnt/models/Qwen3.8-235B-A22B-Instruct',
				local_status: 'update_available'
			},
			{
				recipe: 'glm_5_3_flash',
				alias: 'glm53f',
				served_model_name: 'GLM-5.3-Flash',
				repository: 'THUDM/GLM-5.3-Flash',
				revision: 'main',
				architecture: 'Glm5ForCausalLM',
				context: 65536,
				stored_bytes: Math.round(124 * GIB),
				tp_sizes: [2],
				has_engram: false,
				source_kind: 'fork_new',
				source_name: 'custom-fork/sparks',
				dir_name: 'GLM-5.3-Flash',
				hf_command: 'hf download THUDM/GLM-5.3-Flash --local-dir /mnt/models/GLM-5.3-Flash',
				local_status: 'not_downloaded'
			}
		]
	};
}

export function buildMockCatalogCores() {
	return {
		cluster_platform: 'gb10',
		cluster_gpus: 4,
		cores_dir: '/home/operator/hyperflare/flare-cores',
		flare_core_cache: '/home/operator/.cache/flare/cores',
		disk_total_bytes: Math.round(3700 * GIB),
		disk_free_bytes: Math.round(2116 * GIB),
		is_network_fs: false,
		fetched_at: Date.now(),
		repos: [
			{
				repository: 'local-inference-lab/DeepSeek-V4.1-Flash-1017-FLARE',
				source_name: 'local-inference-lab',
				base_model: 'deepseek-ai/DeepSeek-V4.1-Flash',
				license: 'mit',
				likes: 84,
				gated: false,
				platforms: ['gb10', 'gb202', 'gb300'],
				variants: [
					{
						revision: 'gb10',
						platform: 'gb10',
						tp_size: 4,
						matches_cluster: true,
						total_bytes: Math.round(483 * GIB),
						file_count: 14,
						has_engram: true,
						dir_name: 'DeepSeek-V4.1-Flash-1017-FLARE--gb10',
						flare_command:
							'flare download local-inference-lab/DeepSeek-V4.1-Flash-1017-FLARE --revision gb10',
						hf_command:
							'hf download local-inference-lab/DeepSeek-V4.1-Flash-1017-FLARE --revision gb10',
						local_status: 'up_to_date',
						local_status_verified: false,
						cached_on_nodes: ['spark-0', 'spark-1', 'spark-2', 'spark-3']
					}
				]
			},
			{
				repository: 'local-inference-lab/Qwen3.8-235B-FLARE',
				source_name: 'local-inference-lab',
				base_model: 'Qwen/Qwen3.8-235B-A22B-Instruct',
				license: 'apache-2.0',
				likes: 62,
				gated: false,
				platforms: ['gb10'],
				variants: [
					{
						revision: 'gb10-tp4',
						platform: 'gb10',
						tp_size: 4,
						matches_cluster: true,
						total_bytes: Math.round(218 * GIB),
						file_count: 9,
						has_engram: false,
						dir_name: 'Qwen3.8-235B-FLARE--gb10-tp4',
						flare_command:
							'flare download local-inference-lab/Qwen3.8-235B-FLARE --revision gb10-tp4',
						hf_command: 'hf download local-inference-lab/Qwen3.8-235B-FLARE --revision gb10-tp4',
						local_status: 'not_downloaded',
						local_status_verified: false,
						cached_on_nodes: ['spark-0', 'spark-1']
					}
				]
			},
			{
				repository: 'JMNI-Labs/GLM-5.3-Flash-FLARE',
				source_name: 'JMNI-Labs',
				base_model: 'THUDM/GLM-5.3-Flash',
				license: 'mit',
				likes: 31,
				gated: false,
				platforms: ['gb10'],
				variants: [
					{
						revision: 'gb10-tp2',
						platform: 'gb10',
						tp_size: 2,
						matches_cluster: true,
						total_bytes: Math.round(112 * GIB),
						file_count: 6,
						has_engram: false,
						dir_name: 'GLM-5.3-Flash-FLARE--gb10-tp2',
						flare_command: 'flare download JMNI-Labs/GLM-5.3-Flash-FLARE --revision gb10-tp2',
						hf_command: 'hf download JMNI-Labs/GLM-5.3-Flash-FLARE --revision gb10-tp2',
						local_status: 'update_available',
						local_status_verified: true,
						cached_on_nodes: []
					}
				]
			}
		]
	};
}

export function buildMockRequestMetrics(completed: number, active: boolean): RequestMetricsDetail {
	const count = Math.max(1, completed);
	const lookupTokens = count * 3840;
	const reusedTokens = Math.round(lookupTokens * 0.785);
	const hostLookupTokens = count * 960;
	const hostReusedTokens = Math.round(hostLookupTokens * 0.42);
	return {
		queue_seconds: {
			count,
			sum: Number((count * 0.0024).toFixed(4)),
			mean: 0.0024,
			p50: 0.0018,
			p95: 0.0065,
			p99: 0.0112
		},
		prefill_seconds: {
			count,
			sum: Number((count * 0.24).toFixed(3)),
			mean: 0.24,
			p50: 0.21,
			p95: 0.42,
			p99: 0.61
		},
		decode_seconds: {
			count,
			sum: Number((count * 3.15).toFixed(3)),
			mean: 3.15,
			p50: 2.84,
			p95: 6.4,
			p99: 8.9
		},
		inference_seconds: {
			count,
			sum: Number((count * 3.39).toFixed(3)),
			mean: 3.39,
			p50: 3.05,
			p95: 6.82,
			p99: 9.51
		},
		e2e_seconds: {
			count,
			sum: Number((count * 3.41).toFixed(3)),
			mean: 3.41,
			p50: 3.07,
			p95: 6.85,
			p99: 9.54
		},
		ttft_seconds: {
			count,
			sum: Number((count * 0.245).toFixed(3)),
			mean: 0.245,
			p50: 0.215,
			p95: 0.43,
			p99: 0.62
		},
		tpot_seconds: {
			count,
			sum: Number((count * 0.0131).toFixed(4)),
			mean: 0.0131,
			p50: 0.0128,
			p95: 0.0162,
			p99: 0.0195
		},
		itl_seconds: {
			count: count * 240,
			sum: Number((count * 240 * 0.0124).toFixed(3)),
			mean: 0.0124,
			p50: 0.0119,
			p95: 0.0158,
			p99: 0.021
		},
		prompt_tokens: {
			count,
			sum: lookupTokens,
			mean: 3840,
			p50: 3200,
			p95: 8192,
			p99: 12288
		},
		prefill_computed_tokens: {
			count,
			sum: lookupTokens - reusedTokens,
			mean: Math.round((lookupTokens - reusedTokens) / count),
			p50: 680,
			p95: 2048,
			p99: 3584
		},
		generated_tokens: {
			count,
			sum: count * 240,
			mean: 240,
			p50: 224,
			p95: 512,
			p99: 768
		},
		max_tokens: {
			count,
			sum: count * 2048,
			mean: 2048,
			p50: 2048,
			p95: 4096,
			p99: 8192
		},
		preemptions: {
			count,
			sum: 0,
			mean: 0,
			p50: 0,
			p95: 0,
			p99: 0
		},
		choices: {
			count,
			sum: count,
			mean: 1,
			p50: 1,
			p95: 1,
			p99: 1
		},
		max_choice_generated_tokens: {
			count,
			sum: count * 240,
			mean: 240,
			p50: 224,
			p95: 512,
			p99: 768
		},
		output_limited_total: 1,
		cache_lookup_tokens_total: lookupTokens,
		cache_reused_tokens_total: reusedTokens,
		prefix_cache_token_hit_rate: Number((reusedTokens / lookupTokens).toFixed(4)),
		prefix_cache_live_token_hit_rate: active ? 0.812 : null,
		host_cache_lookup_tokens_total: hostLookupTokens,
		host_cache_reused_tokens_total: hostReusedTokens,
		host_cache_token_hit_rate: Number((hostReusedTokens / hostLookupTokens).toFixed(4)),
		host_cache_live_token_hit_rate: active ? 0.465 : null,
		parked_requests: 0,
		admission_rejections: {},
		admission_rejections_total: 0
	};
}

export function createInitialMockQuietHours(): QuietHoursConfig {
	return {
		enabled: false,
		days: ['mon', 'tue', 'wed', 'thu', 'fri', 'sat', 'sun'],
		start_time: '02:00',
		end_time: '08:00',
		stop_services: true,
		purge_caches: false,
		drain_timeout_seconds: 120,
		force_after_drain: false,
		resume_mode: 'none',
		resume_groups: [],
		resume_services: false
	};
}

export function createMockNodeAgent(nodeName: string, cliVersion = '0.8.0'): NodeAgentInfo {
	return {
		cli_version: cliVersion,
		os: 'linux',
		arch: 'aarch64',
		instance_id: `inst-${nodeName}`,
		self_update: true,
		roce_transport: true
	};
}

export interface MockHubSearchDeployment {
	id: string;
	tp: number;
	topology: 'single-host' | 'multi-host';
}

export interface MockHubSearchEntry extends CatalogSearchModelItem {
	platforms: string[];
	deployments: MockHubSearchDeployment[];
}

export const MOCK_HUB_SEARCH_CATALOG: MockHubSearchEntry[] = [
	{
		id: 'NVIDIA/Qwen3.8-Next-FLARE',
		title: 'Qwen3.8-Next',
		publisher: 'NVIDIA',
		downloads: 42_100,
		likes: 215,
		last_modified: '2026-12-20T14:30:00Z',
		tags: ['flare', 'fp4', 'llm'],
		platforms: ['gb10', 'gb202'],
		deployments: [
			{ id: 'gb10-tp2', tp: 2, topology: 'multi-host' },
			{ id: 'gb10-tp4', tp: 4, topology: 'multi-host' }
		],
		verified: true,
		gated: false,
		description: 'FP4 FLARE core for Qwen3.8-Next multi-host GB10 serving.'
	},
	{
		id: 'NVIDIA/Nemotron-3.5-Super-FLARE',
		title: 'Nemotron-3.5-Super',
		publisher: 'NVIDIA',
		downloads: 28_640,
		likes: 164,
		last_modified: '2026-12-18T11:15:00Z',
		tags: ['flare', 'mamba', 'llm'],
		platforms: ['gb10', 'gb300'],
		deployments: [{ id: 'gb10-tp4', tp: 4, topology: 'multi-host' }],
		verified: true,
		gated: false,
		description: 'Hybrid Mamba-Transformer FLARE core optimized for 4-Spark GB10 rings.'
	},
	{
		id: 'NVIDIA/FLUX.2-dev-FLARE',
		title: 'FLUX.2-dev',
		publisher: 'NVIDIA',
		downloads: 31_900,
		likes: 198,
		last_modified: '2026-12-19T09:40:00Z',
		tags: ['flare', 'diffusion', 'image'],
		platforms: ['gb10', 'gb202'],
		deployments: [{ id: 'gb10-tp1', tp: 1, topology: 'single-host' }],
		verified: true,
		gated: true,
		description: 'Single-Spark diffusion FLARE core for FLUX.2-dev image generation.'
	},
	{
		id: 'local-inference-lab/DeepSeek-V4.1-Flash-1017-FLARE',
		title: 'DeepSeek-V4.1-Flash-1017',
		publisher: 'local-inference-lab',
		downloads: 18_420,
		likes: 84,
		last_modified: '2026-12-17T22:05:00Z',
		tags: ['flare', 'engram', 'llm'],
		platforms: ['gb10', 'gb202', 'gb300'],
		deployments: [{ id: 'gb10-tp4', tp: 4, topology: 'multi-host' }],
		verified: true,
		gated: false,
		description: 'TP4 Engram-enabled FLARE core for DeepSeek-V4.1-Flash.'
	},
	{
		id: 'JMNI-Labs/GLM-5.3-Flash-FLARE',
		title: 'GLM-5.3-Flash',
		publisher: 'JMNI-Labs',
		downloads: 12_450,
		likes: 89,
		last_modified: '2026-12-15T18:20:00Z',
		tags: ['flare', 'llm'],
		platforms: ['gb10', 'gb202'],
		deployments: [
			{ id: 'gb10-tp1', tp: 1, topology: 'single-host' },
			{ id: 'gb10-tp2', tp: 2, topology: 'multi-host' }
		],
		verified: false,
		gated: false,
		description: 'Compact FLARE core tuned for 1-Spark and 2-Spark GB10 deployments.'
	},
	{
		id: 'NVIDIA/Llama-4-Behemoth-GB300-FLARE',
		title: 'Llama-4-Behemoth',
		publisher: 'NVIDIA',
		downloads: 9_120,
		likes: 73,
		last_modified: '2026-12-14T16:00:00Z',
		tags: ['flare', 'llm', 'gb300'],
		platforms: ['gb300'],
		deployments: [{ id: 'gb300-tp8', tp: 8, topology: 'multi-host' }],
		verified: true,
		gated: true,
		description: 'GB300-only TP8 FLARE core (filtered out on GB10 unless --all is enabled).'
	}
];

export function createInitialMockFlareUpdateConfig(): FlareUpdateSettings {
	return {
		enabled: true,
		channel: 'source',
		target_version: null,
		core_dir: '~/hyperflare/repos/hyperflare-inference',
		core_repo_url: 'https://github.com/NVIDIA/hyperflare-inference.git',
		core_branch: 'main',
		build_selene: true,
		install_agent: true,
		update_recipes: true,
		recipes_nodes: 'all',
		recipes_dir: '~/hyperflare/repos/hyperflare-recipes',
		recipes_repo_url: 'https://github.com/local-inference-lab/hyperflare-recipes.git',
		recipes_branch: 'main',
		update_diffusion_recipes: false,
		diffusion_recipes_dir: '~/hyperflare/repos/hyperflare-diffusion-recipes',
		diffusion_recipes_repo_url:
			'https://github.com/local-inference-lab/hyperflare-diffusion-recipes.git',
		diffusion_recipes_branch: 'main',
		build_timeout_seconds: 1800
	};
}
