export interface RdmaErrorCounters {
	port_rcv_errors?: number | null;
	port_xmit_discards?: number | null;
	link_downed?: number | null;
	symbol_error?: number | null;
	local_link_integrity_errors?: number | null;
	out_of_sequence?: number | null;
	packet_seq_err?: number | null;
	roce_adp_retrans?: number | null;
}

export interface RdmaLink {
	device?: string;
	port: string | number;
	state: string;
	active?: boolean;
	rate?: string;
	rate_gbps?: number | null;
	rate_raw?: string | null;
	errors?: RdmaErrorCounters | null;
	errors_delta?: RdmaErrorCounters | null;
	last_error_at?: number | null;
}

export interface HostSample {
	cpu_pct: number;
	mem_used_bytes: number;
	mem_total_bytes: number;
	cpu_temp_c?: number | null;
	host_power_w?: number | null;
	net_rx_bps?: number | null;
	net_tx_bps?: number | null;
	rdma_rx_bps?: number | null;
	rdma_tx_bps?: number | null;
	disk_read_bps?: number | null;
	disk_write_bps?: number | null;
	rdma_links?: RdmaLink[];
}

export interface GpuProc {
	pid: number;
	name: string;
	mem_bytes?: number | null;
	used_bytes?: number | null;
}

export interface GpuReading {
	index: number;
	name: string;
	revision?: string;
	integrated?: boolean | null;
	memory_total: number;
	memory_free: number;
	utilization?: number | null;
	temperature?: number | null;
	clock_mhz?: number | null;
	sm_max_mhz?: number | null;
	mem_clk_mhz?: number | null;
	mem_max_mhz?: number | null;
	power_w?: number | null;
	power_limit_w?: number | null;
	pstate?: string | null;
	fan_pct?: number | null;
	throttle?: string[];
	group?: string | null;
	procs?: GpuProc[];
}

export interface NodeSeries {
	at: number[];
	memory_free: number[];
	utilization: (number | null)[];
	temperature: (number | null)[];
}

export interface NodeAgentInfo {
	cli_version?: string;
	os?: string;
	arch?: string;
	instance_id?: string;
	self_update: boolean;
	roce_transport: boolean;
}

export interface NodeLive {
	reachable: boolean;
	error?: string | null;
	memory_kind: 'unified' | 'device' | 'unknown' | string;
	memory_total?: number | null;
	memory_free?: number | null;
	utilization?: number | null;
	temperature?: number | null;
	disk_free?: number | null;
	host?: HostSample | null;
	agent?: NodeAgentInfo | null;
	gpus: GpuReading[];
	series?: NodeSeries;
}

export interface MtpDepthStat {
	depth: number;
	rate: number;
	live: boolean;
}

export interface EngramDetail {
	storage: string;
	resident_scales: boolean;
	gathers_total: number;
	gathers_per_sec: number;
	avg_gather_ms?: number | null;
	row_cache_resident_rows: number;
	row_cache_capacity_rows: number;
	row_cache_bytes: number;
	resident_scale_bytes: number;
	row_cache_hit_rate?: number | null;
	row_cache_live_hit_rate?: number | null;
	disk_read_iops: number;
	disk_read_bps: number;
}

export interface KvCodecDetail {
	placement: string;
	original_bytes: number;
	stored_bytes: number;
	compression_ratio?: number | null;
}

export interface DiffusionSteps {
	default: number;
	min: number;
	max: number;
}

export interface VideoVariant {
	size: string;
	width: number;
	height: number;
	frames: number;
	fps: number;
	seconds: string;
	has_audio?: boolean;
	default?: boolean;
}

export interface DiffusionDetail {
	images_generations_total: number;
	images_edits_total: number;
	videos_total?: number;
	encode_launches: number;
	denoise_launches: number;
	decode_launches: number;
}

export interface EncodeDetail {
	embeddings_total: number;
	rerank_total: number;
	encode_launches: number;
}

export interface HistogramSummary {
	count: number;
	sum: number;
	mean?: number | null;
	p50?: number | null;
	p95?: number | null;
	p99?: number | null;
}

export interface RequestMetricsDetail {
	queue_seconds?: HistogramSummary | null;
	prefill_seconds?: HistogramSummary | null;
	decode_seconds?: HistogramSummary | null;
	inference_seconds?: HistogramSummary | null;
	e2e_seconds?: HistogramSummary | null;
	ttft_seconds?: HistogramSummary | null;
	tpot_seconds?: HistogramSummary | null;
	itl_seconds?: HistogramSummary | null;
	prompt_tokens?: HistogramSummary | null;
	prefill_computed_tokens?: HistogramSummary | null;
	generated_tokens?: HistogramSummary | null;
	max_tokens?: HistogramSummary | null;
	preemptions?: HistogramSummary | null;
	choices?: HistogramSummary | null;
	max_choice_generated_tokens?: HistogramSummary | null;
	output_limited_total: number;
	cache_lookup_tokens_total: number;
	cache_reused_tokens_total: number;
	prefix_cache_token_hit_rate?: number | null;
	prefix_cache_live_token_hit_rate?: number | null;
	host_cache_lookup_tokens_total?: number;
	host_cache_reused_tokens_total?: number;
	host_cache_token_hit_rate?: number | null;
	host_cache_live_token_hit_rate?: number | null;
	parked_requests: number;
	admission_rejections?: Record<string, number>;
	admission_rejections_total: number;
}

export interface FlareDetail {
	url: string;
	model: {
		id: string;
		max_model_len?: number | null;
		max_concurrency?: number | null;
		prefill_chunk_size?: number | null;
		modality?: string | null;
		input_modalities?: string[];
		output_modalities?: string[];
		resolutions?: string[];
		default_resolution?: string | null;
		image_editing?: boolean;
		preview_images?: boolean | null;
		video_variants?: VideoVariant[];
		default_video_size?: string | null;
		default_video_seconds?: string | null;
		video_i2v?: boolean;
		steps?: DiffusionSteps | null;
		embedding_dim?: number | null;
		score_dim?: number | null;
	};
	max_concurrency?: number | null;
	cancelled: number;
	tps_1m: number;
	step_ms?: number | null;
	cache_hit_rate?: number | null;
	checkpoints: number;
	host_cache_mem_bytes: number;
	host_cache_disk_bytes: number;
	sleeping?: boolean;
	request_kv_pages?: number | null;
	request_kv_tokens?: number | null;
	reserved_kv_pages?: number | null;
	kv_cache_usage_ratio?: number | null;
	cached_kv_pages_pinned?: number | null;
	cached_kv_pages_idle?: number | null;
	process_resident_memory_bytes?: number | null;
	process_virtual_memory_bytes?: number | null;
	process_cpu_seconds_total?: number | null;
	process_open_fds?: number | null;
	process_max_fds?: number | null;
	mtp_depths?: MtpDepthStat[];
	mtp_accept_rate?: number | null;
	mean_toks_per_step?: number | null;
	draft_rounds?: number;
	speculative_draft_tokens?: number | null;
	swapped_requests?: number;
	finish_reasons?: Record<string, number>;
	sampling_clamps?: Record<string, number>;
	engram?: EngramDetail | null;
	kv_codec?: KvCodecDetail | null;
	diffusion?: DiffusionDetail | null;
	encode?: EncodeDetail | null;
	request_metrics?: RequestMetricsDetail | null;
}

export interface GroupPoint {
	at: number;
	prefill_tps: number;
	generation_tps: number;
	verify_per_second: number;
	reused_tps: number;
	acceptance?: number | null;
	mean_toks_per_step?: number | null;
	accept_rate?: number | null;
	depth?: number | null;
	active: number;
	pending: number;
	completed: number;
	failed: number;
	kv_total_tokens: number;
	kv_free_tokens: number;
	kv_cached_tokens: number;
	first_response_median_seconds?: number | null;
}

export interface Peak {
	value: number;
	at: number;
}

export interface GroupSeries {
	at: number[];
	prefill_tps: number[];
	generation_tps: number[];
	verify_per_second: number[];
	reused_tps: number[];
	acceptance: (number | null)[];
	mean_toks_per_step?: (number | null)[];
	accept_rate?: (number | null)[];
	depth: (number | null)[];
	active: number[];
	pending: number[];
	kv_free_tokens: number[];
	kv_cached_tokens: number[];
	first_response_median_seconds: (number | null)[];
}

export interface GroupMetricsLive {
	launch: string;
	model?: string | null;
	running: boolean;
	serving: boolean;
	sleeping?: boolean;
	sleep_level?: number | null;
	uptime_seconds: number;
	ranks: { rank: number; node: string }[];
	latest?: GroupPoint | null;
	peaks?: {
		prefill_tps?: Peak | null;
		generation_tps?: Peak | null;
		c1_generation_tps?: Peak | null;
	};
	detail?: FlareDetail | null;
	series?: GroupSeries;
}

export interface ComfyState {
	state: string;
	busy: boolean;
	running: number;
	pending: number;
	pid?: number | null;
	url?: string | null;
	last_error?: string | null;
}

export interface ServiceStatus {
	id: string;
	name: string;
	kind: string;
	category?: string | null;
	driver: string;
	node?: string | null;
	url?: string | null;
	source?: string | null;
	warn_on_flare_overlap?: boolean;
	stop_on_quiet_hours?: boolean;
	state: string;
	busy?: boolean;
	running?: number;
	pending?: number;
	latency_ms?: number | null;
	http_status?: number | null;
	models?: string[];
	last_error?: string | null;
}

export interface UpsLiveSummary {
	connection_state: string;
	status_label: string;
	model?: string | null;
	on_battery?: boolean | null;
	low_battery?: boolean | null;
	load_pct?: number | null;
	realpower_nominal_w?: number | null;
	estimated_load_w?: number | null;
	battery_charge?: number | null;
	last_poll_at?: number | null;
}

export interface UpsSeries {
	at: number[];
	load_w: (number | null)[];
	load_pct: (number | null)[];
	battery_charge: (number | null)[];
	on_battery: boolean[];
}

export interface UpsMetricsEnvelope {
	live?: UpsLiveSummary | null;
	series?: UpsSeries | null;
}

export interface LiveSample {
	cluster: string;
	at: number;
	groups: Record<string, GroupMetricsLive>;
	nodes: Record<string, NodeLive>;
	comfy?: ComfyState | null;
	services?: ServiceStatus[];
	ups?: UpsMetricsEnvelope | null;
}

export interface MetricsHistoryResponse extends LiveSample {
	window_seconds: number;
}

export interface SavedGroupLaunch {
	id: string;
	running: boolean;
	uptime_seconds?: number;
	serving: boolean;
	sleeping?: boolean;
	sleep_level?: number | null;
	active?: number | null;
	pending?: number | null;
	exit?: number | null;
	ranks?: { rank: number; node: string }[];
}

export interface SavedGroup {
	name: string;
	saved?: boolean;
	state: 'running' | 'stopped' | string;
	model?: string | null;
	core?: string | null;
	url?: string | null;
	nodes: string[];
	command?: string | null;
	active?: number;
	pending?: number;
	launch?: SavedGroupLaunch | null;
}

export interface Operation {
	id: number;
	kind: string;
	group?: string | null;
	state: 'running' | 'succeeded' | 'failed' | 'cancelled' | string;
	phase?: string | null;
	launch?: string | null;
	warning?: string | null;
	error?: string | null;
	started_at?: number;
	finished_at?: number | null;
	log?: string[];
	log_seq: number;
}

export interface GroupCrash {
	group: string;
	launch: string;
	model?: string | null;
	exit?: number | null;
	likely_oom: boolean;
	reason: string;
	at: number;
}

export interface RetainedGroupRun {
	id: string;
	name: string;
	node: string;
	rank: number;
	exit?: number | null;
	model?: string | null;
}

export interface UnreachableNodeEntry {
	node: string;
	error?: string | null;
}

export interface GroupsResponse {
	cluster?: string;
	groups: SavedGroup[];
	retained?: RetainedGroupRun[];
	unreachable?: UnreachableNodeEntry[];
	operation?: Operation | null;
	last_crash?: GroupCrash | null;
}

export interface HealthResponse {
	status: string;
	healthy?: boolean;
	degraded_reasons?: string[];
	version: string;
	instance_id?: string;
	tls: boolean;
	flare: {
		version: string | null;
		orbit_backend: string;
		orbit_wire_available: boolean;
	};
	metrics_stream: {
		alive: boolean;
		last_sample_at?: number | null;
		samples: number;
		restarts: number;
	};
}

export interface PingResult {
	ok: boolean;
	group: string;
	url?: string | null;
	model?: string | null;
	status?: number | null;
	latency_ms?: number | null;
	reply?: string | null;
	error?: string | null;
}

export interface GatewayActiveEndpoint {
	group: string;
	launch: string;
	model: string;
	url?: string | null;
	rank0_node?: string | null;
	max_model_len?: number | null;
	active_requests: number;
	pending_requests: number;
}

export interface GatewayHookStatus {
	name: string;
	enabled: boolean;
	kind: 'webhook' | 'command' | string;
	url?: string | null;
	method: string;
	payload: 'chaldea' | 'empty' | string;
	has_token: boolean;
	header_envs?: Record<string, string>;
	timeout_seconds: number;
	last_event?: string | null;
	last_run_at?: number | null;
	last_ok?: boolean | null;
	last_status_code?: number | null;
	last_latency_ms?: number | null;
	last_error?: string | null;
	deliveries: number;
	failures: number;
}

export interface OpenAiModelInfo {
	mode: string;
	supported_endpoints: string[];
	supports_vision: boolean;
	supports_video_input?: boolean;
	supports_audio_input?: boolean;
	preview_images?: boolean;
	embedding_dim?: number;
	score_dim?: number;
	chaldea_status?: string;
	max_input_tokens?: number;
	supported_sizes?: string[];
	default_size?: string;
	supported_video_sizes?: string[];
	default_video_size?: string;
}

export interface OpenAiModelInfoEntry {
	model_name: string;
	model_info: OpenAiModelInfo;
}

export interface OpenAiRouteEntry {
	model: string;
	replicas: number;
	groups: string[];
	endpoints: string[];
	max_model_len?: number | null;
	modality?: string | null;
}

export interface OpenAiHotswapActiveSwap {
	target_group: string;
	started_at: number;
	reason: string;
	waiters: number;
}

export interface HotswapCounters {
	succeeded: number;
	failed: number;
	rejected: number;
	coalesced: number;
	timed_out?: number;
	late_succeeded?: number;
	idle_returns: number;
	idle_unloads?: number;
	lru_evictions?: number;
	wakes_succeeded?: number;
	wakes_failed?: number;
	wakes_coalesced?: number;
}

export interface OpenAiHotswapStatus {
	enabled: boolean;
	allowed_groups: string[];
	include_saved_groups?: boolean;
	exclude_groups?: string[];
	effective_allowed_groups?: string[];
	model_map: Record<string, string>;
	min_dwell_seconds: number;
	drain_timeout_seconds: number;
	swap_timeout_seconds: number;
	max_waiters: number;
	idle_return_group?: string | null;
	idle_return_seconds: number;
	idle_unload_minutes?: number;
	idle_unload_minutes_config?: number;
	idle_unload_minutes_override?: number | null;
	idle_unload_action?: 'stop' | 'sleep' | string;
	idle_unload_sleep_level?: 'auto' | '1' | '2';
	wake_sleeping_groups?: boolean;
	max_loaded_groups?: number;
	group_idle_seconds?: Record<string, number>;
	persisted_models_count?: number;
	active_swap?: OpenAiHotswapActiveSwap | null;
	last_swap_group?: string | null;
	last_swap_at?: number | null;
	counters: HotswapCounters;
}

export interface OpenAiRouterStatus {
	enabled: boolean;
	listen: string;
	public_url?: string | null;
	require_auth: boolean;
	configured_keys: number;
	active_model_alias?: string | null;
	include_http_services: boolean;
	active_streams: number;
	active_video_jobs?: number;
	requests_total: number;
	errors_total: number;
	routes: OpenAiRouteEntry[];
	hotswap: OpenAiHotswapStatus;
}

export interface GatewayStatusResponse {
	active_models: string[];
	active_endpoints: GatewayActiveEndpoint[];
	last_sync_at?: number | null;
	last_event?: string | null;
	hooks: GatewayHookStatus[];
	openai?: OpenAiRouterStatus | null;
}

export interface GatewaySyncReport {
	event: string;
	at: number;
	active_models: string[];
	added: string[];
	removed: string[];
	results: {
		name: string;
		kind: string;
		ok: boolean;
		status_code?: number | null;
		latency_ms: number;
		error?: string | null;
	}[];
}

export interface IdleUnloadSettingsResponse {
	idle_unload_minutes: number;
	idle_unload_minutes_config: number;
	idle_unload_minutes_override: number | null;
}

export type SettingsKind =
	| 'bool'
	| 'int'
	| 'string'
	| 'optional_string'
	| 'string_list'
	| 'string_map'
	| 'enum'
	| 'secret'
	| 'table_list'
	| 'gateway_hooks';

export type SettingsFieldKind = SettingsKind;

export interface GatewayHookSettingRow {
	name: string;
	enabled: boolean;
	kind: 'webhook' | 'command' | string;
	readonly: boolean;
	url?: string | null;
	method?: 'POST' | 'PUT' | string | null;
	payload?: 'chaldea' | 'empty' | string | null;
	timeout_seconds: number;
	has_token: boolean;
	token_env?: string | null;
	header_envs: string[];
	inline_headers: string[];
	command_summary?: string | null;
}

export interface NotifyTestResponse {
	ok: boolean;
	source: 'draft' | 'saved' | 'runtime' | string;
	ntfy_url: string;
	title: string;
	latency_ms: number;
}

export interface SystemRestartBusyInfo {
	lease?: { owner: string; reason: string } | null;
	active_streams: number;
	active_video_jobs: number;
	hotswap_active?: boolean;
}

export interface SystemRestartResponse {
	ok: boolean;
	mode: 'systemd' | 'detached' | string;
	previous_instance_id: string;
	busy?: SystemRestartBusyInfo;
	error?: string;
}

export interface SettingsTableColumn {
	key: string;
	label: string;
	help: string;
	kind: 'text' | 'optional_text' | 'tri_state_bool';
	required: boolean;
	default?: string | null;
}

export type SettingsStringFormat =
	'hhmm' | 'ups_name' | 'url' | 'ntfy_topic_url' | 'bearer_token' | 'absolute_path';

export interface SettingsFieldView {
	key: string;
	label: string;
	help: string;
	kind: SettingsKind;
	value: unknown;
	configured: boolean;
	min?: number;
	max?: number;
	options?: string[];
	format?: SettingsStringFormat;
	columns?: SettingsTableColumn[];
	max_items?: number;
	secret?: boolean;
	write_only?: boolean;
}

export interface SettingsGroup {
	name: string;
	fields: SettingsFieldView[];
}

export interface SettingsView {
	settings_path: string;
	groups: SettingsGroup[];
	warnings?: string[];
	restart_required: boolean;
}

export interface SettingsUpdateResponse {
	changed_keys?: string[];
	settings?: SettingsView;
	error?: string;
}

export interface ServicesResponse {
	services: ServiceStatus[];
}

export interface CreateServiceRequest {
	id: string;
	name: string;
	kind: 'http' | 'comfy' | 'tcp';
	category?: string;
	driver: 'monitor' | 'docker' | 'systemd';
	node?: string;
	url: string;
	health_path?: string;
	container?: string;
	unit?: string;
	warn_on_flare_overlap?: boolean;
	stop_on_quiet_hours?: boolean;
}

export interface SuiteDescriptor {
	id: string;
	category: string;
	description: string;
	aliases: string[];
}

export interface BenchmarkCatalog {
	profiles: string[];
	thinking_modes: string[];
	agg_modes: string[];
	suites: SuiteDescriptor[];
}

export interface ParsedSmoke {
	ok: boolean;
	passed: number;
	total: number;
}

export interface ParsedPrefill {
	points_ok: number;
	points_total: number;
	peak_prefill_tok_s?: number | null;
	max_context_tokens?: number | null;
	prefix_cache_speedup_x?: number | null;
}

export interface ParsedDecode {
	cells_count: number;
	c1_tok_s?: number | null;
	peak_agg_tok_s?: number | null;
	peak_concurrency?: number | null;
	peak_1s_tok_s?: number | null;
	mtp_acceptance_rate?: number | null;
	tokens_per_verify_step?: number | null;
}

export interface ParsedMixed {
	concurrency: number;
	requests_ok: number;
	requests_failed: number;
	aggregate_tok_s: number;
	peak_1s_agg_tok_s?: number | null;
	needle_checks_passed: number;
	needle_checks_total: number;
	hygiene_issues: number;
	wall_s: number;
}

export interface ParsedTetris {
	ok: boolean;
	error?: string | null;
	wall_s: number;
	completion_tokens: number;
	decode_tok_s?: number | null;
	has_html_doc: boolean;
	has_canvas_or_svg: boolean;
	has_web_audio: boolean;
	has_game_loop: boolean;
	hygiene_clean: boolean;
}

export interface ParsedEvalProfile {
	profile_id: string;
	label: string;
	requested_runs: number;
	completed_runs: number;
	correct_count: number;
	pass_rate_pct: number;
	aggregate_tok_s: number;
	median_decode_tok_s?: number | null;
	wall_s: number;
	expected_summary: string;
}

export interface ParsedToolEval {
	ok: boolean;
	status: string;
	error?: string | null;
	final_score?: number | null;
	rating?: string | null;
	scenarios_total: number;
	pass_count: number;
	partial_count: number;
	fail_count: number;
	pass_rate_pct?: number | null;
	wall_s: number;
}

export interface ParsedSpeedBenchCategory {
	category: string;
	prompts_total: number;
	prompts_ok: number;
	prompts_failed: number;
	turns_completed: number;
	wall_s: number;
	aggregate_tok_s: number;
	median_decode_tok_s?: number | null;
	median_ttft_ms?: number | null;
	mean_acceptance_len?: number | null;
	mtp_acceptance_rate?: number | null;
}

export interface ParsedSpeedBenchThroughputCell {
	isl_label: string;
	entropy_tier: string;
	concurrency: number;
	prompts_ok: number;
	prompts_total: number;
	aggregate_tok_s: number;
	sustained_agg_tok_s: number;
	mean_acceptance_len?: number | null;
	effective_weight_bandwidth_gb_s?: number | null;
}

export interface ParsedSpeedBench {
	ok: boolean;
	error?: string | null;
	dataset_source: string;
	learned_drafter: boolean;
	max_tokens_per_turn: number;
	wall_s: number;
	macro_acceptance_len?: number | null;
	macro_mtp_acceptance_rate?: number | null;
	macro_decode_tok_s?: number | null;
	peak_throughput_agg_tok_s?: number | null;
	peak_effective_bw_gb_s?: number | null;
	qualitative?: ParsedSpeedBenchCategory[];
	throughput?: ParsedSpeedBenchThroughputCell[];
}

export interface BenchmarkArtifact {
	name: string;
	kind: string;
	bytes: number;
}

export interface ParsedTimings {
	samples: number;
	prompt_ms_mean?: number | null;
	prompt_ms_p50?: number | null;
	prompt_ms_p95?: number | null;
	predicted_ms_mean?: number | null;
	predicted_ms_p50?: number | null;
	predicted_ms_p95?: number | null;
	prompt_per_second_mean?: number | null;
	predicted_per_second_mean?: number | null;
}

export interface ParsedBenchmarkResults {
	astrolabe_version?: string | null;
	model_id?: string | null;
	cancelled_early?: boolean;
	smoke?: ParsedSmoke | null;
	prefill?: ParsedPrefill | null;
	decode?: ParsedDecode | null;
	mixed?: ParsedMixed | null;
	tetris?: ParsedTetris | null;
	evals?: ParsedEvalProfile[];
	tool_eval?: ParsedToolEval | null;
	speed_bench?: ParsedSpeedBench | null;
	timings?: ParsedTimings | null;
	headline: string[];
}

export interface BenchmarkRun {
	id: number;
	state: 'running' | 'succeeded' | 'failed' | 'cancelled' | string;
	group: string;
	launch?: string;
	model?: string | null;
	url?: string;
	profile: string;
	suites: string[];
	thinking?: string | null;
	requested_by?: string;
	started_at: number;
	finished_at?: number | null;
	error?: string | null;
	log?: string[];
	parsed?: ParsedBenchmarkResults | null;
	discord_card?: string | null;
	artifacts?: BenchmarkArtifact[];
}

export interface BenchmarkSummary {
	id: number;
	state: 'running' | 'succeeded' | 'failed' | 'cancelled' | string;
	group: string;
	model?: string | null;
	profile: string;
	suites: string[];
	started_at: number;
	finished_at?: number | null;
	error?: string | null;
	parsed?: ParsedBenchmarkResults | null;
	discord_card?: string | null;
	artifacts?: BenchmarkArtifact[];
}

export interface BenchmarkResponse {
	available: boolean;
	version?: string | null;
	program?: string;
	catalog: BenchmarkCatalog;
	current: BenchmarkRun | null;
	history: BenchmarkRun[];
}

export interface PlacementOption {
	nodes: string[];
	roce_flag?: string | null;
	transport: string;
	port_suggestion: number;
}

export interface PlacementsResponse {
	topology: {
		kind: string;
		nodes: string[];
		shared_models_mount?: string | null;
	};
	tp: number;
	free_nodes: string[];
	busy_nodes: string[];
	unreachable_nodes: string[];
	rdma_degraded_nodes: string[];
	used_ports: number[];
	placements: PlacementOption[];
}

export interface CoreParameterSpec {
	name: string;
	value: number;
}

export interface OrbitRunSpec {
	core: string;
	nodes: string[];
	name?: string | null;
	persistent: boolean;
	dry_run: boolean;
	read_in_place: boolean;
	roce_topology?: string | null;
	roce_proxy?: boolean | null;
	host?: string | null;
	port?: number | null;
	served_model_name?: string | null;
	embedding_table_storage?: string | null;
	embedding_table_cache_size?: string | null;
	embedding_table_workers?: number | null;
	embedding_table_resident_scales?: boolean | null;
	mtp_draft_tokens?: number | null;
	mtp_adaptive_verification?: boolean | null;
	mtp_adaptive_verification_alpha?: number | null;
	lossless_kv_compression?: string | null;
	memory_limit?: string | null;
	audio_voices_dir?: string | null;
	sleep_on_idle?: string | null;
	sleep_on_idle_level?: string | null;
	wake_on_request?: boolean;
	publisher_keys?: string | null;
	approve_publisher?: string | null;
	approve_key_fingerprint?: string | null;
	core_parameters?: CoreParameterSpec[];
	allow_origins?: string[];
	extra_args?: string[];
}

export interface GroupPlanRequest extends Omit<
	OrbitRunSpec,
	'nodes' | 'persistent' | 'dry_run' | 'read_in_place'
> {
	nodes?: string[];
	node?: string | null;
	gpus?: string | null;
	allow_remote?: boolean;
	persistent?: boolean;
	dry_run?: boolean;
	read_in_place?: boolean;
}

export interface GroupPlanCandidate {
	id: string;
	selected: boolean;
	reason: string | null;
}

export interface GroupPlanEstimates {
	pool_bytes: number | null;
	concurrency: number | null;
	device_kv_tokens: number | null;
	host_kv_tokens: number | null;
}

export interface GroupPlanResponse {
	node: string;
	command: string;
	deployment: string | null;
	candidates: GroupPlanCandidate[];
	estimates: GroupPlanEstimates;
	concurrency_reason?: string | null;
	memory_class?: string | null;
	download_bytes?: number | null;
	download_files?: number | null;
	raw: Record<string, unknown>;
}

export interface CoreDescribeRequest {
	core: string;
	node?: string | null;
	deployment?: string | null;
}

export interface ReasoningEffortSpec {
	values: string[];
	default_value: string | null;
}

export interface CapturedDraftDepthSpec {
	draft_tokens: number;
	batch_capacities: number[];
}

export interface CoreDescribeResponse {
	core: string;
	node: string;
	deployment: string | null;
	deployments: string[];
	reasoning: Record<string, unknown> | null;
	reasoning_effort: ReasoningEffortSpec | null;
	speech: Record<string, unknown> | null;
	captured_draft_depths?: CapturedDraftDepthSpec[];
	raw: Record<string, unknown>;
}

export interface CoreModalityInfo {
	modality: 'diffusion' | 'omni' | 'text' | string;
	source: string;
	zero_kv: boolean;
	image_editing: boolean;
	resolutions?: string[];
}

export interface CoreTrustInfo {
	core: string;
	has_publisher_json: boolean;
	publisher_keys_path?: string | null;
	publisher?: string | null;
	namespace?: string | null;
	fingerprint?: string | null;
	official_source?: string | null;
	license?: string | null;
	trusted: boolean;
	needs_approval: boolean;
	capabilities?: CoreModalityInfo | null;
}

export interface StorageInventoryItem {
	dir_name: string;
	path: string;
	bytes?: number | null;
	kind: string;
	repository?: string | null;
	revision?: string | null;
	promotable_core_path?: string | null;
	fingerprint?: string | null;
	shard_fingerprint?: string | null;
	weight_files?: number;
	metadata_files?: number;
	incomplete?: boolean;
	incomplete_reasons?: string[];
	scan_truncated?: boolean;
	downloading?: boolean;
}

export interface InventoryMismatch {
	core: string;
	display_name: string;
	parent_model?: string | null;
	nodes: string[];
	reasons: string[];
}

export interface InventoryDuplicateCopy {
	tier: string;
	dir_name?: string;
	path?: string;
	core?: string;
	display_name?: string;
	nodes?: string[];
	bytes?: number;
	verified?: boolean;
}

export interface InventoryDuplicate {
	kind: 'redundant_local' | 'staged_also_in_orbit' | 'cold_hot_mirror' | string;
	match_basis: string;
	fingerprint?: string;
	shard_fingerprint?: string;
	reclaimable_bytes: number;
	copies: InventoryDuplicateCopy[];
}

export interface InventoryIncomplete {
	tier: string;
	dir_name?: string;
	path?: string;
	node?: string;
	core?: string;
	display_name?: string;
	bytes?: number;
	downloading?: boolean;
	reasons: string[];
}

export interface StorageInventoryDiagnostics {
	cross_node_mismatches: InventoryMismatch[];
	duplicates: InventoryDuplicate[];
	incomplete: InventoryIncomplete[];
	reclaimable_bytes: number;
	summary: {
		cross_node_mismatches: number;
		redundant_duplicates: number;
		cold_hot_mirrors: number;
		incomplete_items: number;
		reclaimable_bytes: number;
	};
}

export interface StorageInventoryResponse {
	cold_storage?: {
		path: string;
		is_network_fs?: boolean | null;
		items: StorageInventoryItem[];
	};
	local_cores_dir?: {
		path: string;
		items: StorageInventoryItem[];
	};
	by_core?: {
		name: string;
		display_name: string;
		parent_model?: string | null;
		nodes: string[];
		saved_groups: string[];
		consistent?: boolean;
		mismatch_reasons?: string[];
		shard_fingerprint?: string | null;
	}[];
	diagnostics?: StorageInventoryDiagnostics;
}

export interface DeleteDryRunPreview {
	dry_run: true;
	action: 'models_delete';
	dir_name: string;
	target: string;
	path: string;
	would_free_bytes: number;
	file_count: number;
	weight_files: number;
	sample_files: string[];
	fingerprint?: string | null;
	truncated?: boolean;
	warnings: string[];
}

export interface RelocateDryRunPreview {
	dry_run: true;
	action: 'cores_relocate';
	dir_name: string;
	destination: 'cold_storage' | 'node' | string;
	source_path: string;
	dest_path?: string | null;
	target_node?: string | null;
	new_core_ref?: string | null;
	ssh_candidates?: string[];
	transfer_bytes: number;
	file_count: number;
	sample_files: string[];
	delete_source: boolean;
	would_free_source_bytes: number;
	dest_free_bytes?: number | null;
	commands: string[];
	truncated?: boolean;
	warnings: string[];
}

export interface BuiltOrbitRun {
	args: string[];
	command: string;
	persistent: boolean;
	dry_run: boolean;
	nodes: string[];
	roce_flag?: string | null;
	transport: string;
	warnings: string[];
}

export interface RecipeCatalogItem {
	recipe: string;
	alias: string;
	served_model_name: string;
	repository: string;
	revision: string;
	architecture?: string | null;
	context?: number | null;
	stored_bytes?: number | null;
	device_bytes?: number | null;
	tp_sizes: number[];
	has_engram: boolean;
	modality?: string | null;
	export_command?: string | null;
	source_kind: 'main' | 'fork_new' | 'fork_override' | string;
	source_name: string;
	dir_name: string;
	target_dir?: string;
	hf_command: string;
	local_status: string;
	installed_revision?: string | null;
}

export interface RecipeCatalogResponse {
	models_dir: string;
	disk_total_bytes?: number | null;
	disk_free_bytes?: number | null;
	is_network_fs?: boolean | null;
	fetched_at: number;
	recipes: RecipeCatalogItem[];
}

export interface CoreBranchVariant {
	revision: string;
	platform: string;
	tp_size?: number | null;
	matches_cluster: boolean;
	compat_note?: string | null;
	total_bytes?: number | null;
	file_count?: number | null;
	has_engram?: boolean | null;
	dir_name: string;
	flare_command: string;
	hf_command: string;
	local_status: string;
	local_status_verified: boolean;
	local_commit?: string | null;
	cached_on_nodes?: string[];
}

export interface CoreRepoEntry {
	repository: string;
	source_name: string;
	base_model?: string | null;
	license?: string | null;
	likes: number;
	gated: boolean;
	modality?: string | null;
	platforms: string[];
	variants: CoreBranchVariant[];
}

export interface CoreCatalogResponse {
	cluster_platform?: string | null;
	cluster_gpus: number;
	cores_dir: string;
	flare_core_cache: string;
	disk_total_bytes?: number | null;
	disk_free_bytes?: number | null;
	is_network_fs?: boolean | null;
	fetched_at: number;
	repos: CoreRepoEntry[];
}

export interface CatalogSearchModelItem {
	id: string;
	title?: string;
	publisher?: string;
	downloads?: number;
	likes?: number;
	last_modified?: string;
	tags?: string[];
	platforms?: string[];
	deployments?: unknown[];
	verified?: boolean;
	gated?: boolean;
	description?: string;
	[key: string]: unknown;
}

export interface CatalogModelSearchResponse {
	supported: boolean;
	reason?: string;
	query?: string;
	platform?: string;
	single_gpu_only?: boolean;
	tensor_parallel?: number;
	topology?: string;
	filtered?: boolean;
	metadata?: Record<string, unknown>;
	hidden?: number;
	models: CatalogSearchModelItem[];
}

export interface CoreInspectResponse {
	cluster_platform?: string | null;
	cluster_gpus: number;
	cores_dir: string;
	disk_free_bytes?: number | null;
	repo: CoreRepoEntry;
	report: {
		requires_confirmation: boolean;
		recommended_revision?: string | null;
		fits_disk?: boolean | null;
		storage_warning?: string | null;
		suggested_tp?: number | null;
		suggested_nodes?: string[];
		suggested_roce_flag?: string | null;
		suggested_port?: number | null;
		free_nodes?: string[];
		valid_placements?: PlacementOption[];
		recommended_flags?: Record<string, unknown> | null;
		publisher_profile?: {
			name?: string | null;
			namespace?: string | null;
			fingerprint?: string | null;
			official_source?: string | null;
			license?: string | null;
			branch?: string | null;
		} | null;
		publisher_warning?: string | null;
	};
}

export interface DownloadJob {
	id: number;
	state: 'running' | 'succeeded' | 'failed' | 'cancelled' | string;
	mode: string;
	target: string;
	repository: string;
	revision: string;
	dir_name: string;
	target_dir: string;
	target_nodes?: string[];
	roce_flag?: string | null;
	started_at?: number;
	finished_at?: number | null;
	error?: string | null;
	log?: string[];
}

export interface DownloadsResponse {
	models_dir: string;
	current: DownloadJob | null;
	history: DownloadJob[];
}

export type IgnitionKind = 'llm' | 'diffusion';

export interface IgnitionRecipeMatch {
	recipe: string;
	alias: string;
	served_model_name: string;
	repository: string;
	revision: string;
	source_kind: 'main' | 'fork_new' | 'fork_override' | string;
	source_name: string;
	kind: IgnitionKind;
	modality?: string | null;
	architecture?: string | null;
	context?: number | null;
	stored_bytes?: number | null;
	device_bytes?: number | null;
	tp_sizes: number[];
	has_engram: boolean;
	revision_matches: boolean;
	supports_single_node: boolean;
	config_sha256?: string | null;
	draft_checkpoints?: Array<{
		name: string;
		repository: string;
		revision: string;
		hf_command: string;
	}>;
}

export interface IgnitionTpEstimate {
	tp_size: number;
	device_bytes_per_rank?: number | null;
	estimated_peak_per_rank?: number | null;
	usable_node_mem_bytes?: number | null;
	headroom_bytes_per_rank?: number | null;
	verdict: 'fits' | 'tight' | 'exceeds_node_mem' | 'exceeds_cluster' | 'unknown' | string;
	supported_by_recipe: boolean;
	single_node_managed: boolean;
}

export interface IgnitionNodeCandidate {
	name: string;
	is_controller: boolean;
	reachable: boolean;
	idle: boolean;
	ignition_busy: boolean;
	active_job_id?: number | null;
	busy_groups?: string[];
	mem_total_bytes?: number | null;
	mem_free_bytes?: number | null;
	disk_free_bytes?: number | null;
	recommended: boolean;
}

export interface IgnitionPlacementOption {
	tp_size: number;
	nodes: string[];
	roce_flag?: string | null;
	transport_label: string;
}

export interface IgnitionRankStatus {
	node: string;
	rank: number;
	is_controller: boolean;
	state: 'running' | 'succeeded' | 'failed' | 'cancelled' | string;
	command?: string | null;
	error?: string | null;
}

export interface PeerJoinCommand {
	node: string;
	rank: number;
	command: string;
}

export interface MultiNodePreview {
	tp_size: number;
	rank0_node: string;
	peer_nodes: string[];
	rendezvous: string;
	rank0_command: string;
	peer_commands: PeerJoinCommand[];
}

export interface HfProbeSummary {
	repository: string;
	resolved_sha?: string | null;
	model_type?: string | null;
	architectures?: string[];
	pipeline_class?: string | null;
	weight_bytes?: number | null;
	error?: string | null;
}

export interface IgnitionValidateResponse {
	query: string;
	repository?: string | null;
	requested_revision?: string | null;
	status:
		| 'ready'
		| 'revision_mismatch'
		| 'architecture_match'
		| 'ambiguous_architecture'
		| 'unsupported'
		| string;
	summary: string;
	ignitable: boolean;
	single_node_managed: boolean;
	primary_match?: IgnitionRecipeMatch | null;
	matches?: IgnitionRecipeMatch[];
	hf_probe?: HfProbeSummary | null;
	memory_source: 'recipe_device' | 'recipe_stored' | 'hf_weights' | 'unknown' | string;
	estimated_device_bytes?: number | null;
	estimated_stored_bytes?: number | null;
	per_node_mem_bytes?: number | null;
	cluster_nodes: number;
	cluster_platform?: string | null;
	recommended_tp?: number | null;
	fit_verdict:
		'fits_single_node' | 'fits_multi_node' | 'tight' | 'exceeds_cluster' | 'unknown' | string;
	tp_estimates?: IgnitionTpEstimate[];
	local_checkpoint_dir?: string | null;
	models_dir_shared?: boolean;
	local_status: string;
	installed_revision?: string | null;
	local_config_sha256_match?: boolean | null;
	default_single_node_command?: string | null;
	multi_node_preview?: MultiNodePreview | null;
	nodes: IgnitionNodeCandidate[];
	warnings?: string[];
}

export interface IgnitionJob {
	id: number;
	state: 'running' | 'succeeded' | 'failed' | 'cancelled' | string;
	kind: IgnitionKind;
	binary: string;
	model: string;
	node: string;
	nodes?: string[];
	tp_size?: number;
	is_controller: boolean;
	rendezvous?: string | null;
	roce_flag?: string | null;
	ranks?: IgnitionRankStatus[];
	command: string;
	args: string[];
	requested_by: string;
	started_at: number;
	finished_at?: number | null;
	error?: string | null;
	log?: string[];
}

export interface IgnitionStatusResponse {
	active?: IgnitionJob[];
	current: IgnitionJob | null;
	history: IgnitionJob[];
	nodes: IgnitionNodeCandidate[];
	placements?: IgnitionPlacementOption[];
	free_idle_nodes?: number;
}

export interface IgnitionHelpResponse {
	binary: string;
	node: string;
	command: string;
	output: string;
	truncated: boolean;
}

export interface NodeMaintState {
	name: string;
	role: 'peer' | 'controller' | string;
	order: number;
	status:
		| 'pending'
		| 'upgrading'
		| 'upgraded'
		| 'rebooting'
		| 'rebooted'
		| 'verifying'
		| 'verified'
		| 'shutting_down'
		| 'shutdown'
		| 'failed'
		| 'skipped'
		| string;
	exit_code?: number | null;
	needs_reboot: boolean;
	error?: string | null;
	pre_boot_id?: string | null;
	verified_boot_id?: string | null;
	log: string[];
}

export interface MaintenanceJob {
	id: number;
	kind?: 'upgrade' | 'reboot' | 'shutdown' | string;
	state:
		| 'upgrading_peers'
		| 'upgrading_controller'
		| 'awaiting_reboot'
		| 'rebooting_peers'
		| 'rebooting_controller'
		| 'verifying_reboot'
		| 'shutting_down_peers'
		| 'shutting_down_controller'
		| 'succeeded'
		| 'completed_no_reboot'
		| 'failed'
		| 'cancelled'
		| string;
	requested_by: string;
	started_at: number;
	finished_at?: number | null;
	any_needs_reboot: boolean;
	any_failed: boolean;
	error?: string | null;
	order: string[];
	nodes: Record<string, NodeMaintState>;
}

export interface DoctorCheck {
	name: string;
	status: 'pass' | 'warn' | 'fail' | 'info' | string;
	detail: string;
	hint?: string | null;
}

export interface DoctorReport {
	ok: boolean;
	host: string;
	config_dir: string;
	state_dir: string;
	checks: DoctorCheck[];
}

export interface ToolStatus {
	name: string;
	description: string;
	program: string;
	installed: boolean;
	resolved_path?: string | null;
	version?: string | null;
	check: string;
	repo?: string | null;
	package?: string | null;
	install_hint?: string | null;
	latest?: string | null;
	published_at?: string | null;
	upstream_url?: string | null;
	update_available?: boolean | null;
	update_error?: string | null;
	upgradeable?: boolean;
	upgrade_hint?: string | null;
}

export interface ToolUpgradeResult {
	tool: string;
	previous_version: string | null;
	new_version: string | null;
	output: string;
}

export interface MaintenanceClearResponse {
	cleared: boolean;
	job: null;
}

export interface FlareUpdateClearResponse {
	cleared: boolean;
	job: null;
}

export interface AuditEntry {
	at: number;
	category?: string;
	event?: string;
	kind?: string;
	group?: string;
	key?: string;
	state?: string;
	[k: string]: unknown;
}

export type QuietHoursWeekday = 'mon' | 'tue' | 'wed' | 'thu' | 'fri' | 'sat' | 'sun';

export type QuietHoursResumeMode = 'none' | 'last_running' | 'saved_groups';

export interface QuietHoursConfig {
	enabled: boolean;
	days: QuietHoursWeekday[];
	start_time: string;
	end_time: string;
	stop_services: boolean;
	purge_caches: boolean;
	drain_timeout_seconds: number;
	force_after_drain: boolean;
	resume_mode: QuietHoursResumeMode;
	resume_groups: string[];
	resume_services: boolean;
}

export interface QuietHoursStatus {
	config: QuietHoursConfig;
	timezone: string;
	local_time: string;
	in_window: boolean;
	active_window_id?: string | null;
	next_window_id?: string | null;
	next_window_label?: string | null;
	snoozed: boolean;
	snoozed_window_id?: string | null;
	running: boolean;
	last_unloaded_window_id?: string | null;
	last_unloaded_at?: number | null;
	last_unloaded_groups: string[];
	last_unloaded_services: string[];
	last_resumed_window_id?: string | null;
	last_resumed_at?: number | null;
	last_event?: string | null;
	last_error?: string | null;
}

export interface UpsReadingInfo {
	connection_state: 'ok' | 'stale' | 'unreachable' | 'disabled' | 'starting' | string;
	raw_status: string;
	status_label: string;
	on_line: boolean;
	on_battery: boolean;
	low_battery: boolean;
	battery_charge: number | null;
	battery_runtime_secs: number | null;
	load_pct: number | null;
	realpower_nominal_w: number | null;
	estimated_load_w: number | null;
	input_voltage: number | null;
	output_voltage: number | null;
	model: string | null;
	error: string | null;
}

export interface UplinkUpsStatus {
	enabled: boolean;
	host: string;
	port: number;
	ups_name: string;
	connection_state: string;
	status_label: string;
	raw_status?: string | null;
	on_line?: boolean | null;
	on_battery?: boolean | null;
	low_battery?: boolean | null;
	charging?: boolean | null;
	discharging?: boolean | null;
	battery_charge?: number | null;
	battery_runtime_secs?: number | null;
	load_pct?: number | null;
	realpower_nominal_w?: number | null;
	estimated_load_w?: number | null;
	input_voltage?: number | null;
	output_voltage?: number | null;
	model?: string | null;
	on_battery_since?: number | null;
	on_battery_seconds?: number | null;
	shutdown_in_seconds?: number | null;
	shutdown_retry_in_seconds?: number | null;
	restore_in_seconds?: number | null;
	unload_in_flight?: boolean;
	unloaded_for_outage: boolean;
	shutdown_triggered: boolean;
	unloaded_groups: string[];
	unloaded_services: string[];
	last_poll_at?: number | null;
	last_event?: string | null;
	last_error?: string | null;
	policy?: {
		poll_interval_seconds: number;
		debounce_seconds: number;
		unload_on_battery: boolean;
		shutdown_after_seconds: number;
		low_battery_pct: number;
		on_restore: 'stay_idle' | 'resume_last' | string;
		restore_settle_seconds: number;
	};
}

export interface AuroraPowerTargetInfo {
	id: string;
	name: string;
	scope: 'fleet' | 'node';
	node?: string;
	driver: 'nut' | 'webhook';
	can_wake: boolean;
	host?: string;
	port?: number;
	ups_name?: string;
	wake_cmd?: string;
	ups: UpsReadingInfo | null;
}

export interface AuroraPowerJob {
	id: number;
	kind: 'wake' | 'graceful_cycle';
	target_id: string;
	phase:
		| 'unloading'
		| 'shutting_down'
		| 'waiting_offline'
		| 'settling'
		| 'cycling_ups'
		| 'waiting_for_uplink'
		| 'succeeded'
		| 'failed';
	started_at: number;
	finished_at: number | null;
	error: string | null;
	log: string[];
}

export interface AuroraPowerStatus {
	configured: boolean;
	uplink_online: boolean;
	active_groups: string[];
	active_services: string[];
	settle_seconds: number;
	boot_timeout_seconds: number;
	targets: AuroraPowerTargetInfo[];
	job: AuroraPowerJob | null;
}

export type FlareRecipesNodeScope = 'all' | 'controller';

export type FlareUpdateChannel = 'source' | 'release';

export interface FlareUpdateSettings {
	enabled: boolean;
	channel?: FlareUpdateChannel;
	target_version?: string | null;
	core_dir: string;
	core_repo_url: string;
	core_branch: string;
	build_selene: boolean;
	install_agent: boolean;
	update_recipes: boolean;
	recipes_nodes: FlareRecipesNodeScope;
	recipes_dir: string;
	recipes_repo_url: string;
	recipes_branch: string;
	update_diffusion_recipes: boolean;
	diffusion_recipes_dir: string;
	diffusion_recipes_repo_url: string;
	diffusion_recipes_branch: string;
	build_timeout_seconds: number;
}

export interface FlareNodeParity {
	core_sha?: string | null;
	built_core_sha?: string | null;
	core_branch?: string | null;
	recipes_sha?: string | null;
	diffusion_recipes_sha?: string | null;
	flare_version?: string | null;
	selene_status?: string | null;
	agent_state?: string | null;
}

export interface NodeFlareState {
	name: string;
	role: 'peer' | 'controller';
	order: number;
	status:
		| 'pending'
		| 'building'
		| 'built'
		| 'installing'
		| 'installed'
		| 'verifying'
		| 'verified'
		| 'failed'
		| 'skipped';
	exit_code?: number | null;
	error?: string | null;
	parity: FlareNodeParity;
	log: string[];
}

export interface FlareUpdateTarget {
	channel?: FlareUpdateChannel;
	target_version?: string | null;
	core_dir: string;
	core_repo_url: string;
	core_branch: string;
	pinned_core_sha?: string | null;
	build_selene: boolean;
	install_agent: boolean;
	update_recipes: boolean;
	recipes_nodes: FlareRecipesNodeScope;
	recipes_dir: string;
	recipes_repo_url: string;
	recipes_branch: string;
	pinned_recipes_sha?: string | null;
	update_diffusion_recipes?: boolean;
	diffusion_recipes_dir?: string;
	diffusion_recipes_repo_url?: string;
	diffusion_recipes_branch?: string;
	pinned_diffusion_recipes_sha?: string | null;
	clean_dirty: boolean;
}

export interface StartFlareUpdateRequest {
	channel?: FlareUpdateChannel;
	target_version?: string | null;
	core_repo_url?: string;
	core_branch?: string;
	core_dir?: string;
	update_recipes?: boolean;
	recipes_nodes?: FlareRecipesNodeScope;
	recipes_repo_url?: string;
	recipes_branch?: string;
	recipes_dir?: string;
	update_diffusion_recipes?: boolean;
	diffusion_recipes_repo_url?: string;
	diffusion_recipes_branch?: string;
	diffusion_recipes_dir?: string;
	build_selene?: boolean;
	install_agent?: boolean;
	clean_dirty?: boolean;
	force?: boolean;
	nodes?: string[];
}

export interface VerifyFlareRequest {
	channel?: FlareUpdateChannel;
	target_version?: string | null;
	nodes?: string[];
	check_remote?: boolean;
	core_repo_url?: string;
	core_branch?: string;
	recipes_repo_url?: string;
	recipes_branch?: string;
	diffusion_recipes_repo_url?: string;
	diffusion_recipes_branch?: string;
}

export interface FlareUpdateJob {
	id: number;
	state:
		'resolving' | 'building' | 'installing' | 'verifying' | 'succeeded' | 'failed' | 'cancelled';
	requested_by: string;
	started_at: number;
	finished_at?: number | null;
	target: FlareUpdateTarget;
	agents_untouched: boolean;
	parity_ok?: boolean | null;
	parity_mismatches: string[];
	any_failed: boolean;
	error?: string | null;
	order: string[];
	nodes: Record<string, NodeFlareState>;
}

export interface FlareRemoteRevisionStatus {
	core_repo_url: string;
	core_branch: string;
	remote_core_sha?: string | null;
	core_update_available?: boolean | null;
	core_remote_error?: string | null;
	upstream_core_url: string;
	upstream_core_branch: string;
	upstream_main_sha?: string | null;
	upstream_differs?: boolean | null;
	upstream_error?: string | null;
	recipes_checked: boolean;
	recipes_repo_url?: string | null;
	recipes_branch?: string | null;
	remote_recipes_sha?: string | null;
	recipes_update_available?: boolean | null;
	recipes_remote_error?: string | null;
	diffusion_recipes_checked?: boolean;
	diffusion_recipes_repo_url?: string | null;
	diffusion_recipes_branch?: string | null;
	remote_diffusion_recipes_sha?: string | null;
	diffusion_recipes_update_available?: boolean | null;
	diffusion_recipes_remote_error?: string | null;
}

export interface FlareParityReport {
	checked_at: number;
	channel?: FlareUpdateChannel;
	parity_ok: boolean;
	mismatches: string[];
	order: string[];
	nodes: Record<string, FlareNodeParity>;
	remote?: FlareRemoteRevisionStatus | null;
}

export interface FlareUpdateSnapshot {
	config: FlareUpdateSettings;
	helper_installed: boolean;
	job: FlareUpdateJob | null;
	parity: FlareParityReport | null;
}

export interface GatewayStatus {
	state: 'running' | 'standby' | 'degraded' | 'shutting_down';
	listen_addr: string | null;
	model_prefix: string;
	active_streams: number;
	active_keys: number;
	total_keys: number;
	log_dropped_total: number;
	store_errors_total: number;
	parse_fallbacks_total: number;
	retention_days: number;
	usage_retention_days: number;
	uptime_secs: number;
	last_error?: string | null;
	restart_count?: number;
	next_retry_at?: number | null;
}

export interface VirtualKeyRecord {
	id: string;
	name: string;
	key_prefix: string;
	enabled: boolean;
	notes: string;
	created_at_ms: number;
	updated_at_ms: number;
	rotated_at_ms: number | null;
	revoked_at_ms: number | null;
	last_used_at_ms: number | null;
}

export interface VirtualKeySecretResponse {
	key: VirtualKeyRecord;
	secret: string;
}

export interface GatewayRequestLog {
	id: number;
	request_id: string;
	cluster_id: string;
	started_at_ms: number;
	ended_at_ms: number;
	duration_ms: number;
	ttft_ms: number | null;
	key_id: string;
	key_name_snapshot: string | null;
	endpoint: string;
	protocol: string;
	requested_model: string | null;
	served_model: string | null;
	chaldea_group: string | null;
	streaming: boolean;
	status: number;
	error_code: string | null;
	prompt_tokens: number | null;
	completion_tokens: number | null;
	total_tokens: number | null;
	cached_tokens: number | null;
	reasoning_tokens: number | null;
	bytes_in: number;
	bytes_out: number;
	media_kind: string | null;
	media_meta_json: string | null;
}

export interface GatewayRequestsPage {
	requests: GatewayRequestLog[];
	next_cursor: string | null;
}

export interface GatewayUsageTotals {
	requests: number;
	errors: number;
	prompt_tokens: number;
	completion_tokens: number;
	cached_tokens: number;
	reasoning_tokens: number;
	total_tokens: number;
	bytes_in: number;
	bytes_out: number;
	ttft_sum_ms: number;
	ttft_count: number;
	duration_sum_ms: number;
}

export interface GatewayUsageBucket {
	hour_bucket_ms: number;
	requests: number;
	errors: number;
	prompt_tokens: number;
	completion_tokens: number;
	cached_tokens: number;
	reasoning_tokens: number;
	total_tokens: number;
	bytes_in: number;
	bytes_out: number;
	ttft_sum_ms: number;
	ttft_count: number;
	duration_sum_ms: number;
}

export interface GatewayUsageByModel {
	model: string;
	requests: number;
	errors: number;
	total_tokens: number;
	cached_tokens: number;
	bytes_out: number;
	duration_sum_ms: number;
}

export interface GatewayUsageByKey {
	key_id: string;
	key_name: string | null;
	key_prefix: string | null;
	requests: number;
	errors: number;
	total_tokens: number;
	cached_tokens: number;
	bytes_out: number;
	duration_sum_ms: number;
}

export interface GatewayUsageSummary {
	from_ms: number;
	to_ms: number;
	effective_from_ms?: number;
	effective_to_ms?: number;
	totals: GatewayUsageTotals;
	buckets: GatewayUsageBucket[];
	top_models: GatewayUsageByModel[];
	top_keys: GatewayUsageByKey[];
}
