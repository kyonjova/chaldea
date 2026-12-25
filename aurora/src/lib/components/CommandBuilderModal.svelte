<script lang="ts">
	import { untrack } from 'svelte';
	import {
		AlertTriangle,
		Check,
		CheckCircle2,
		Copy,
		HardDrive,
		Info,
		Play,
		Plus,
		Search,
		ShieldAlert,
		SlidersHorizontal,
		Terminal,
		Trash2,
		X
	} from '@lucide/svelte';
	import { apiGet, apiPost, fetchJsonOrNull } from '$lib/api';
	import AlertBanner from '$lib/components/AlertBanner.svelte';
	import ModalShell from '$lib/components/ModalShell.svelte';
	import { fmtBytes, fmtTokens } from '$lib/format';
	import { cluster } from '$lib/stores/cluster.svelte';
	import type {
		BuiltOrbitRun,
		CoreInspectResponse,
		CoreParameterSpec,
		CoreTrustInfo,
		GroupPlanRequest,
		GroupPlanResponse,
		OrbitRunSpec,
		PlacementsResponse,
		StorageInventoryResponse
	} from '$lib/types';

	let {
		open = $bindable(false),
		initialCore = '',
		initialNodes = [] as string[],
		initialEngram = false,
		initialKvCodec = ''
	}: {
		open: boolean;
		initialCore?: string;
		initialNodes?: string[];
		initialEngram?: boolean;
		initialKvCodec?: string;
	} = $props();

	interface DownloadedCoreOption {
		label: string;
		value: string;
		tier: 'Local NVMe' | 'Cold NFS' | 'Orbit Cache';
		size?: string;
		repo?: string | null;
	}

	let coreSourceMode = $state<'downloaded' | 'custom'>('downloaded');
	let downloadedCores = $state<DownloadedCoreOption[]>([]);
	let loadingCores = $state(false);

	let core = $state('');
	let name = $state('');
	let persistent = $state(true);
	let readInPlace = $state(false);
	let port = $state<number>(7777);
	let selectedNodes = $state<string[]>([]);
	let roceTopology = $state<string>('auto');
	let roceProxy = $state(false);
	let engramStorage = $state<string>('');
	let engramCache = $state<string>('32G');
	let engramResidentScales = $state(true);
	let kvCodec = $state<string>('');
	let memoryLimit = $state<string>('');
	let audioVoicesDir = $state<string>('');
	let sleepOnIdle = $state<string>('');
	let sleepOnIdleLevel = $state<'auto' | '1' | '2'>('auto');
	let wakeOnRequest = $state(false);
	let allowOriginsText = $state('');

	interface CoreParamRow {
		id: number;
		name: string;
		value: string | number | null;
	}

	let coreParams = $state<CoreParamRow[]>([]);
	let nextCoreParamId = 1;

	// "Other / Custom --flags" blank input box (validated by Uplink extra_args)
	let showCustomFlags = $state(false);
	let customFlagsText = $state('');

	// Third-Party Publisher Trust inspection & explicit operator approval
	let trustInfo = $state<CoreTrustInfo | null>(null);
	let trustFor = $state<string | null>(null);
	let approveThirdParty = $state(false);
	let activeTrust = $derived(trustInfo && trustFor === core.trim() ? trustInfo : null);

	// Verify / README inspector state
	let verifying = $state(false);
	let verifiedNote = $state<string | null>(null);

	let placements = $state<PlacementsResponse | null>(null);
	let preview = $state<BuiltOrbitRun | null>(null);
	let planPreview = $state<GroupPlanResponse | null>(null);
	let dryRunOutput = $state<string | null>(null);
	let error = $state<string | null>(null);
	let busy = $state(false);
	let planning = $state(false);
	let portTouched = $state(false);
	let isSingleHost = $derived(selectedNodes.length <= 1);

	let allNodes = $derived(cluster.sortedNodes.map(([n]) => n));
	let nodeCount = $derived(cluster.sortedNodes.length);
	let wasOpen = false;
	let trustSeq = 0;
	let placementSeq = 0;

	function isClusterCorePath(s: string): boolean {
		return s.startsWith('/') || /^[a-zA-Z0-9._-]+:\/(?!\/)/.test(s);
	}

	// Initialize form strictly on closed -> open transitions so toggling Spark nodes never resets state.
	$effect(() => {
		const isOpen = open;
		if (!isOpen) {
			wasOpen = false;
			return;
		}
		if (wasOpen) return;
		wasOpen = true;
		untrack(() => {
			if (initialCore) {
				core = initialCore;
				coreSourceMode = 'custom';
				if (isClusterCorePath(initialCore.trim())) {
					void checkCoreTrust(initialCore);
				} else {
					trustSeq++;
					trustInfo = null;
					trustFor = null;
					approveThirdParty = false;
				}
			} else {
				core = '';
				coreSourceMode = 'downloaded';
				trustSeq++;
				trustInfo = null;
				trustFor = null;
				approveThirdParty = false;
			}
			selectedNodes = initialNodes.length > 0 ? [...initialNodes] : [...allNodes];
			name = '';
			persistent = true;
			readInPlace = false;
			roceTopology = 'auto';
			roceProxy = false;
			engramStorage = initialEngram ? 'disk' : '';
			engramCache = '32G';
			engramResidentScales = true;
			kvCodec = initialKvCodec || '';
			memoryLimit = '';
			audioVoicesDir = '';
			sleepOnIdle = '';
			sleepOnIdleLevel = 'auto';
			wakeOnRequest = false;
			allowOriginsText = '';
			coreParams = [];
			showCustomFlags = false;
			customFlagsText = '';
			error = null;
			verifiedNote = null;
			dryRunOutput = null;
			preview = null;
			planPreview = null;
			port = 7777;
			portTouched = false;
			void loadDownloadedCores();
		});
	});

	// Refresh placement suggestions whenever TP changes while the modal is open.
	$effect(() => {
		if (!open) return;
		const tp = Math.max(1, selectedNodes.length || nodeCount || 1);
		untrack(() => {
			void loadPlacements(tp);
		});
	});

	let coresLoadSeq = 0;

	async function loadDownloadedCores() {
		const seq = ++coresLoadSeq;
		loadingCores = true;
		try {
			const inv = await fetchJsonOrNull<StorageInventoryResponse>('/api/catalog/inventory');
			if (!inv || seq !== coresLoadSeq) return;
			const opts: DownloadedCoreOption[] = [];
			const seen = new Set<string>();

			for (const item of inv.local_cores_dir?.items ?? []) {
				const targetPath = item.promotable_core_path || item.path;
				if (!seen.has(targetPath)) {
					seen.add(targetPath);
					opts.push({
						label: item.dir_name,
						value: targetPath,
						tier: 'Local NVMe',
						size: item.bytes ? fmtBytes(item.bytes, 1) : undefined,
						repo: item.repository
					});
				}
			}
			for (const item of inv.cold_storage?.items ?? []) {
				if (item.kind !== 'flare_core') continue;
				const targetPath = item.promotable_core_path || item.path;
				if (!seen.has(targetPath)) {
					seen.add(targetPath);
					opts.push({
						label: item.dir_name,
						value: targetPath,
						tier: 'Cold NFS',
						size: item.bytes ? fmtBytes(item.bytes, 1) : undefined,
						repo: item.repository
					});
				}
			}
			downloadedCores = opts;
			if (coreSourceMode === 'downloaded' && opts.length > 0 && !opts.some((o) => o.value === core)) {
				selectDownloadedCore(opts[0]);
			}
		} finally {
			if (seq === coresLoadSeq) loadingCores = false;
		}
	}

	async function checkCoreTrust(corePath: string) {
		const seq = ++trustSeq;
		const trimmed = corePath.trim();
		trustInfo = null;
		trustFor = null;
		approveThirdParty = false;
		if (!trimmed) return;
		const info = await fetchJsonOrNull<CoreTrustInfo>(
			`/api/cores/inspect-trust?core=${encodeURIComponent(trimmed)}`
		);
		if (seq === trustSeq) {
			trustInfo = info;
			trustFor = trimmed;
		}
	}

	function selectDownloadedCore(opt: DownloadedCoreOption) {
		core = opt.value;
		verifiedNote = `${opt.tier}${opt.size ? ` · ${opt.size}` : ''}`;
		error = null;
		void checkCoreTrust(opt.value);
	}

	async function verifyAndPullReadme() {
		const raw = core.trim();
		if (!raw) {
			error = 'Enter a Hugging Face URL or owner/repo first';
			return;
		}
		if (isClusterCorePath(raw)) {
			verifiedNote = 'Local absolute path selected (README auto-fill applies to Hugging Face repos)';
			error = null;
			void checkCoreTrust(raw);
			return;
		}
		verifying = true;
		error = null;
		verifiedNote = null;
		try {
			const res = await apiGet<CoreInspectResponse>(
				`/api/catalog/cores/inspect?url=${encodeURIComponent(raw)}`,
				{ fallbackError: 'Could not verify repo' }
			);
			if (!res.ok) {
				error = res.error;
				return;
			}
			const data = res.data;
			const rev = data.report.recommended_revision;
			core = rev ? `${data.repo.repository}@${rev}` : data.repo.repository;
			if (data.report.suggested_nodes && data.report.suggested_nodes.length > 0) {
				selectedNodes = [...data.report.suggested_nodes];
			}
			if (data.report.suggested_port) {
				port = data.report.suggested_port;
				portTouched = true;
			}
			if (data.report.suggested_roce_flag === '--roce-ring') roceTopology = 'ring';
			else if (data.report.suggested_roce_flag === '--roce-chain') roceTopology = 'chain';
			else roceTopology = 'auto';

			const flags = data.report.recommended_flags ?? {};
			if (typeof flags.embedding_table_storage === 'string') {
				engramStorage = flags.embedding_table_storage;
			}
			if (typeof flags.embedding_table_cache_size === 'string') {
				engramCache = flags.embedding_table_cache_size;
			}
			if (typeof flags.embedding_table_resident_scales === 'boolean') {
				engramResidentScales = flags.embedding_table_resident_scales;
			}
			if (typeof flags.lossless_kv_compression === 'string') {
				kvCodec = flags.lossless_kv_compression;
			}
			verifiedNote = `Verified ${data.repo.repository} · pulled README flags & TP${data.report.suggested_tp ?? selectedNodes.length} placement`;
			cluster.pushToast('ok', 'Verified repo & populated README flags');
		} finally {
			verifying = false;
		}
	}

	async function loadPlacements(tp: number) {
		const seq = ++placementSeq;
		const data = await fetchJsonOrNull<PlacementsResponse>(`/api/cluster/placements?tp=${tp}`);
		if (seq !== placementSeq || !data) return;
		placements = data;
		if (!portTouched && placements.placements[0]?.port_suggestion) {
			port = placements.placements[0].port_suggestion;
		}
	}

	function toggleNode(n: string) {
		if (selectedNodes.includes(n)) {
			if (selectedNodes.length > 1) selectedNodes = selectedNodes.filter((x) => x !== n);
		} else {
			selectedNodes = [...selectedNodes, n];
		}
	}

	function addCoreParam() {
		if (coreParams.length >= 64) return;
		coreParams = [...coreParams, { id: nextCoreParamId++, name: '', value: '' }];
	}

	function removeCoreParam(id: number) {
		coreParams = coreParams.filter((row) => row.id !== id);
	}

	function collectCoreParameters(): { params: CoreParameterSpec[]; error: string | null } {
		const params: CoreParameterSpec[] = [];
		for (const row of coreParams) {
			const trimmedName = row.name.trim();
			const rawValue = String(row.value ?? '').trim();
			if (!trimmedName && !rawValue) continue;
			if (!trimmedName) {
				return { params: [], error: 'Each core parameter requires a parameter name' };
			}
			if (!/^[A-Za-z0-9_][A-Za-z0-9_.-]{0,63}$/.test(trimmedName)) {
				return {
					params: [],
					error: `Invalid core parameter name '${trimmedName}' (use 1–64 ASCII chars matching [A-Za-z0-9_][A-Za-z0-9_.-]*)`
				};
			}
			if (!rawValue) {
				return {
					params: [],
					error: `Core parameter '${trimmedName}' requires a finite FP32 number`
				};
			}
			const parsed = Number(rawValue);
			if (!Number.isFinite(parsed) || !Number.isFinite(Math.fround(parsed))) {
				return {
					params: [],
					error: `Core parameter '${trimmedName}' must be a finite FP32 number`
				};
			}
			params.push({ name: trimmedName, value: parsed });
		}
		if (params.length > 64) {
			return { params: [], error: 'Too many core parameters (max 64 entries)' };
		}
		return { params, error: null };
	}

	function parseAllowOrigins(): string[] {
		return allowOriginsText
			.split(/[\n,]+/)
			.map((s) => s.trim())
			.filter(Boolean);
	}

	function buildSpec(dryRun: boolean, coreParameters: CoreParameterSpec[]): OrbitRunSpec {
		const extraArgs = showCustomFlags
			? customFlagsText
					.trim()
					.split(/\s+/)
					.filter(Boolean)
			: [];
		const allowOrigins = parseAllowOrigins();
		return {
			core: core.trim(),
			nodes: selectedNodes,
			name: name.trim() || null,
			persistent,
			dry_run: dryRun,
			read_in_place: readInPlace,
			roce_topology: roceTopology === 'auto' ? null : roceTopology,
			roce_proxy: roceProxy ? true : null,
			port: port || null,
			embedding_table_storage: engramStorage || null,
			embedding_table_cache_size: engramStorage ? engramCache.trim() || null : null,
			embedding_table_resident_scales: engramStorage ? engramResidentScales : null,
			lossless_kv_compression: kvCodec || null,
			memory_limit: memoryLimit.trim() || null,
			audio_voices_dir: audioVoicesDir.trim() || null,
			sleep_on_idle: sleepOnIdle.trim() || null,
			sleep_on_idle_level: sleepOnIdle.trim() ? sleepOnIdleLevel : null,
			wake_on_request: wakeOnRequest,
			publisher_keys: activeTrust?.publisher_keys_path ?? null,
			approve_publisher:
				activeTrust?.needs_approval && approveThirdParty ? (activeTrust.namespace ?? null) : null,
			approve_key_fingerprint:
				activeTrust?.needs_approval && approveThirdParty ? (activeTrust.fingerprint ?? null) : null,
			...(coreParameters.length > 0 ? { core_parameters: coreParameters } : {}),
			...(allowOrigins.length > 0 ? { allow_origins: allowOrigins } : {}),
			extra_args: extraArgs
		};
	}

	async function previewPlan() {
		error = null;
		planPreview = null;
		if (!core.trim()) {
			error = 'Select a downloaded core or enter a valid path / HF repo';
			return;
		}
		if (selectedNodes.length > 1) {
			error =
				'flare plan previews single-host deployments only; select 1 node or use Dry Run for multi-host Orbit placement';
			return;
		}
		const collected = collectCoreParameters();
		if (collected.error) {
			error = collected.error;
			return;
		}
		planning = true;
		try {
			const spec = buildSpec(true, collected.params);
			const req: GroupPlanRequest = {
				...spec,
				...(selectedNodes.length === 1 ? { node: selectedNodes[0] } : {})
			};
			const res = await apiPost<GroupPlanResponse>('/api/groups/plan', req, {
				fallbackError: 'Serving plan preview failed'
			});
			if (!res.ok) {
				error = res.error;
				return;
			}
			planPreview = res.data;
		} finally {
			planning = false;
		}
	}

	async function previewCommand() {
		error = null;
		dryRunOutput = null;
		if (!core.trim()) {
			error = 'Select a downloaded core or enter a valid path / HF repo';
			return;
		}
		const collected = collectCoreParameters();
		if (collected.error) {
			error = collected.error;
			preview = null;
			return;
		}
		busy = true;
		try {
			const res = await apiPost<BuiltOrbitRun>(
				'/api/groups/build-command',
				buildSpec(false, collected.params),
				{
					fallbackError: 'Validation failed'
				}
			);
			if (!res.ok) {
				error = res.error;
				preview = null;
				return;
			}
			preview = res.data;
		} finally {
			busy = false;
		}
	}

	async function runLaunch(dryRun: boolean) {
		error = null;
		dryRunOutput = null;
		if (!core.trim()) {
			error = 'Select a downloaded core or enter a valid path / HF repo';
			return;
		}
		if (persistent && !name.trim()) {
			error = 'Group name is required when --persistent is checked';
			return;
		}
		const collected = collectCoreParameters();
		if (collected.error) {
			error = collected.error;
			return;
		}
		busy = true;
		try {
			const res = await apiPost<{ output?: string; command?: string }>(
				'/api/groups/launch',
				buildSpec(dryRun, collected.params),
				{ fallbackError: 'Launch failed' }
			);
			if (!res.ok) {
				error = res.error;
				return;
			}
			if (dryRun) {
				dryRunOutput = res.data.output || res.data.command || 'Dry run validated cleanly.';
				cluster.pushToast('ok', 'Dry run validated');
			} else {
				cluster.pushToast('ok', `Launching ${name.trim() || 'custom group'}…`);
				open = false;
				cluster.openOperationLogs();
				void cluster.refreshGroups();
			}
		} finally {
			busy = false;
		}
	}

	async function copyCmd() {
		if (!preview?.command) return;
		await cluster.copyText(preview.command, 'Copied flare orbit run command');
	}
</script>

<ModalShell
	{open}
	{busy}
	onclose={() => (open = false)}
	ariaLabel="Orbit Command Builder"
	panelClass="flex max-h-[92dvh] flex-col overflow-hidden sm:max-w-2xl"
>
			<div
				class="flex items-center justify-between border-b px-4 py-3"
				style="border-color: color-mix(in srgb, var(--c-border) 45%, transparent)"
			>
				<div class="flex items-center gap-2">
					<Terminal class="h-4 w-4" style="color: var(--c-accent)" />
					<h2 class="text-sm font-semibold tracking-wide uppercase">Launch Model / Command Builder</h2>
				</div>
				<button type="button" class="rounded-lg p-1.5 transition hover:bg-white/10" onclick={() => (open = false)} aria-label="Close">
					<X class="h-4 w-4" />
				</button>
			</div>

			<div class="space-y-3.5 overflow-x-hidden overflow-y-auto p-4 text-xs">
				<!-- Source Mode Switcher: Downloaded Cores vs Custom Path / HF Repo -->
				<div class="space-y-2.5 rounded-xl p-3" style="background: var(--c-bg)">
					<div class="flex flex-wrap items-center justify-between gap-2">
						<span class="font-semibold" style="color: var(--c-subtext)">FLARE Core Source</span>
						<div class="flex items-center gap-1 rounded-lg p-0.5" style="background: var(--c-surface)">
							<button
								type="button"
								class="inline-flex items-center gap-1 rounded-md px-2.5 py-1 text-[11px] font-semibold transition"
								style="
									background: {coreSourceMode === 'downloaded' ? 'var(--c-surface-alt)' : 'transparent'};
									color: {coreSourceMode === 'downloaded' ? 'var(--c-accent)' : 'var(--c-muted)'};
								"
								onclick={() => {
									coreSourceMode = 'downloaded';
									if (
										downloadedCores.length > 0 &&
										!downloadedCores.some((o) => o.value === core)
									) {
										selectDownloadedCore(downloadedCores[0]);
									}
								}}
							>
								<HardDrive class="h-3 w-3" />
								Downloaded ({downloadedCores.length})
							</button>
							<button
								type="button"
								class="rounded-md px-2.5 py-1 text-[11px] font-semibold transition"
								style="
									background: {coreSourceMode === 'custom' ? 'var(--c-surface-alt)' : 'transparent'};
									color: {coreSourceMode === 'custom' ? 'var(--c-cyan)' : 'var(--c-muted)'};
								"
								onclick={() => (coreSourceMode = 'custom')}
							>
								Custom / HF Repo
							</button>
						</div>
					</div>

					{#if coreSourceMode === 'downloaded'}
						{#if loadingCores}
							<p class="py-1 text-[11px]" style="color: var(--c-muted)">Scanning downloaded local NVMe &amp; NFS cores…</p>
						{:else if downloadedCores.length === 0}
							<p class="py-1 text-[11px]" style="color: var(--c-muted)">
								No downloaded cores detected yet. Download one in <strong>Catalog</strong> or switch to <strong>Custom / HF Repo</strong>.
							</p>
						{:else}
							<select
								class="min-h-10 w-full rounded-xl border px-3 font-mono text-xs outline-none"
								style="background: var(--c-surface); border-color: var(--c-border); color: var(--c-text)"
								value={core}
								onchange={(e) => {
									const val = (e.currentTarget as HTMLSelectElement).value;
									const opt = downloadedCores.find((o) => o.value === val);
									if (opt) selectDownloadedCore(opt);
								}}
							>
								{#each downloadedCores as opt (opt.value)}
									<option value={opt.value}>
										{opt.label} [{opt.tier}{opt.size ? ` · ${opt.size}` : ''}]
									</option>
								{/each}
							</select>
							<div class="truncate font-mono text-[11px]" style="color: var(--c-muted)">
								{core}
							</div>
						{/if}
					{:else}
						<div class="flex flex-col gap-2 sm:flex-row">
							<input
								id="cb-core"
								bind:value={core}
								oninput={() => (approveThirdParty = false)}
								placeholder="/path/to/core or owner/repo@gb10 (or paste HF URL)"
								class="min-h-10 min-w-0 flex-1 rounded-xl border px-3 font-mono text-xs outline-none"
								style="background: var(--c-surface); border-color: var(--c-border); color: var(--c-text)"
							/>
							<button
								type="button"
								disabled={verifying || !core.trim()}
								class="inline-flex min-h-10 shrink-0 items-center justify-center gap-1.5 rounded-xl border px-3 text-xs font-semibold transition hover:bg-white/10 disabled:opacity-45"
								style="border-color: var(--c-cyan); color: var(--c-cyan)"
								onclick={verifyAndPullReadme}
								title="Check if the Hugging Face repo exists and auto-fill recommended flags from its README"
							>
								<Search class="h-3.5 w-3.5" />
								{verifying ? 'Checking…' : 'Verify & Pull README'}
							</button>
						</div>
					{/if}

					{#if verifiedNote}
						<div class="flex items-center gap-1.5 text-[11px]" style="color: var(--c-ok)">
							<CheckCircle2 class="h-3.5 w-3.5 shrink-0" />
							<span>{verifiedNote}</span>
						</div>
					{/if}

					{#if activeTrust?.capabilities}
						{@const caps = activeTrust.capabilities}
						<div class="flex flex-wrap items-center gap-1.5 font-mono text-[11px]" style="color: var(--c-subtext)">
							<span
								class="rounded-full px-2 py-0.5 text-[10px] font-semibold uppercase"
								style="
									background: color-mix(in srgb, {caps.modality === 'diffusion' ? 'var(--c-violet)' : caps.modality === 'omni' ? 'var(--c-cyan)' : 'var(--c-ok)'} 16%, transparent);
									color: {caps.modality === 'diffusion' ? 'var(--c-violet)' : caps.modality === 'omni' ? 'var(--c-cyan)' : 'var(--c-ok)'};
								"
							>
								{caps.modality}
							</span>
							{#if caps.zero_kv}
								<span class="cockpit-pill px-2 py-0.5 text-[10px]">zero-KV</span>
							{/if}
							{#if caps.image_editing}
								<span class="cockpit-pill px-2 py-0.5 text-[10px]" style="color: var(--c-ok)">image editing</span>
							{/if}
							{#if caps.resolutions && caps.resolutions.length > 0}
								<span style="color: var(--c-muted)">{caps.resolutions.slice(0, 3).join(', ')}</span>
							{/if}
							<span style="color: var(--c-muted)">({caps.source})</span>
						</div>
					{/if}

					{#if activeTrust?.needs_approval}
						<div
							class="space-y-2 rounded-xl border p-3 text-[11px]"
							style="background: color-mix(in srgb, var(--c-amber) 10%, var(--c-surface)); border-color: var(--c-amber)"
						>
							<div class="flex items-center gap-1.5 font-semibold" style="color: var(--c-amber)">
								<ShieldAlert class="h-4 w-4 shrink-0" />
								<span>Third-Party Publisher Requires Trust Approval</span>
							</div>
							<div class="space-y-0.5 font-mono" style="color: var(--c-subtext)">
								{#if activeTrust.publisher}<div>Publisher: <strong style="color: var(--c-text)">{activeTrust.publisher}</strong> {#if activeTrust.namespace}({activeTrust.namespace}){/if}</div>{/if}
								{#if activeTrust.fingerprint}<div class="break-all">Key: {activeTrust.fingerprint}</div>{/if}
								{#if activeTrust.license}<div>License: {activeTrust.license}</div>{/if}
							</div>
							<label class="flex cursor-pointer items-center gap-2 pt-0.5 font-semibold select-none" style="color: var(--c-text)">
								<input type="checkbox" bind:checked={approveThirdParty} class="accent-[var(--c-amber)]" />
								<span>Trust &amp; approve this publisher key for launch</span>
							</label>
						</div>
					{/if}
				</div>

				<!-- Group Name -->
				<div>
					<label class="mb-1 block font-medium" style="color: var(--c-subtext)" for="cb-name">
						Group Name {persistent ? '*' : '(optional for ephemeral launch)'}
					</label>
					<input
						id="cb-name"
						bind:value={name}
						placeholder="e.g. qwen38-tp4"
						class="min-h-10 w-full rounded-xl border px-3 font-mono text-xs outline-none"
						style="background: var(--c-bg); border-color: var(--c-border); color: var(--c-text)"
					/>
				</div>

				<!-- Target Nodes & Suggested Placements -->
				<div class="space-y-2 rounded-xl p-3" style="background: var(--c-bg)">
					<div class="flex flex-wrap items-center justify-between gap-2">
						<span class="font-semibold" style="color: var(--c-subtext)">Target Nodes (Rank 0 first)</span>
						<div class="flex items-center gap-1">
							{#each [1, 2, 3, 4].filter((n) => n <= Math.min(4, Math.max(1, allNodes.length))) as tp (tp)}
								<button
									type="button"
									class="rounded-md px-2 py-0.5 font-mono text-[11px] transition hover:bg-white/10"
									style="background: var(--c-surface); color: var(--c-cyan)"
									onclick={async () => {
										await loadPlacements(tp);
										const firstValid = placements?.placements?.[0]?.nodes;
										if (firstValid && firstValid.length === tp) {
											selectedNodes = [...firstValid];
										} else if (allNodes.length >= tp) {
											selectedNodes = allNodes.slice(0, tp);
										}
									}}
								>
									TP{tp}
								</button>
							{/each}
						</div>
					</div>

					<div class="flex flex-wrap gap-1.5">
						{#each allNodes as n (n)}
							{@const on = selectedNodes.includes(n)}
							<button
								type="button"
								class="inline-flex items-center gap-1 rounded-lg border px-2.5 py-1.5 font-mono text-xs font-medium transition"
								style="
									background: {on ? 'var(--c-surface-alt)' : 'var(--c-surface)'};
									border-color: {on ? 'var(--c-accent)' : 'transparent'};
									color: {on ? 'var(--c-accent)' : 'var(--c-muted)'};
								"
								onclick={() => toggleNode(n)}
							>
								{#if on}<Check class="h-3 w-3" />{/if}
								{n}
							</button>
						{/each}
					</div>

					{#if placements && placements.placements.length > 0}
						<div class="flex flex-wrap items-center gap-1.5 pt-1">
							<span class="text-[11px]" style="color: var(--c-muted)">Valid ring arcs:</span>
							{#each placements.placements as pl}
								<button
									type="button"
									class="rounded-md border px-2 py-0.5 font-mono text-[11px] transition hover:bg-white/10"
									style="border-color: color-mix(in srgb, var(--c-border) 45%, transparent); color: var(--c-subtext)"
									onclick={() => {
										selectedNodes = [...pl.nodes];
										port = pl.port_suggestion;
										portTouched = true;
									}}
								>
									{pl.nodes.join(',')} ({pl.transport})
								</button>
							{/each}
						</div>
					{/if}
				</div>

				<!-- Transport, Port, KV Codec, Memory Limit -->
				<div class="grid grid-cols-2 gap-3 sm:grid-cols-4">
					<div>
						<label class="mb-1 block" style="color: var(--c-muted)" for="cb-port">Port</label>
						<input
							id="cb-port"
							type="number"
							bind:value={port}
							oninput={() => (portTouched = true)}
							class="min-h-9 w-full rounded-lg border px-2.5 font-mono outline-none"
							style="background: var(--c-bg); border-color: var(--c-border); color: var(--c-text)"
						/>
					</div>
					<div>
						<label class="mb-1 block" style="color: var(--c-muted)" for="cb-roce">RoCE Fabric</label>
						<select
							id="cb-roce"
							bind:value={roceTopology}
							class="min-h-9 w-full rounded-lg border px-2 outline-none"
							style="background: var(--c-bg); border-color: var(--c-border); color: var(--c-text)"
						>
							<option value="auto">auto (topology)</option>
							<option value="ring">--roce-ring</option>
							<option value="chain">--roce-chain</option>
							<option value="direct">direct</option>
						</select>
					</div>
					<div>
						<label class="mb-1 flex items-center gap-1" style="color: var(--c-muted)" for="cb-kv">
							<span>KV Codec</span>
							<span title="Lossless KV-cache compression (~2-2.5x more context tokens in RAM using GPU CUDA rANS or CPU Zstd)">
								<Info class="h-3 w-3" />
							</span>
						</label>
						<select
							id="cb-kv"
							bind:value={kvCodec}
							class="min-h-9 w-full rounded-lg border px-2 outline-none"
							style="background: var(--c-bg); border-color: var(--c-border); color: var(--c-text)"
						>
							<option value="">disabled</option>
							<option value="gpu">gpu (CUDA rANS)</option>
							<option value="cpu">cpu (Zstd)</option>
						</select>
					</div>
					<div>
						<label class="mb-1 block" style="color: var(--c-muted)" for="cb-mem">Memory Limit</label>
						<input
							id="cb-mem"
							bind:value={memoryLimit}
							placeholder="e.g. 117G"
							class="min-h-9 w-full rounded-lg border px-2.5 font-mono outline-none"
							style="background: var(--c-bg); border-color: var(--c-border); color: var(--c-text)"
						/>
					</div>
				</div>

				<!-- Audio voice store for /v1/audio/voices -->
				<div class="grid grid-cols-1 gap-3 sm:grid-cols-3">
					<div>
						<label class="mb-1 block" style="color: var(--c-muted)" for="cb-audio-voices">
							Audio Voices Dir <span class="font-mono text-[10px]">(--audio-voices-dir)</span>
						</label>
						<input
							id="cb-audio-voices"
							bind:value={audioVoicesDir}
							placeholder="/home/operator/flare-voices (optional)"
							title="Optional absolute directory for uploaded /v1/audio/voices reference WAV files; Flare defaults to ~/.cache/flare/voices"
							class="min-h-9 w-full rounded-lg border px-2.5 font-mono outline-none"
							style="background: var(--c-bg); border-color: var(--c-border); color: var(--c-text)"
						/>
					</div>
				</div>

				<!-- Helios idle sleep / wake-on-request -->
				<div class="grid grid-cols-1 items-end gap-3 sm:grid-cols-3">
					<div>
						<label class="mb-1 block" style="color: var(--c-muted)" for="cb-sleep-idle">
							Sleep On Idle <span class="font-mono text-[10px]">(--sleep-on-idle)</span>
						</label>
						<input
							id="cb-sleep-idle"
							bind:value={sleepOnIdle}
							placeholder="off / 30s / 5m / 1h (optional)"
							title="Optional Helios server idle sleep duration (off or a positive duration such as 30s, 5m, or 1h)."
							class="min-h-9 w-full rounded-lg border px-2.5 font-mono outline-none"
							style="background: var(--c-bg); border-color: var(--c-border); color: var(--c-text)"
						/>
					</div>
					<div>
						<label class="mb-1 block" style="color: var(--c-muted)" for="cb-sleep-level">
							Sleep Level <span class="font-mono text-[10px]">(--sleep-on-idle-level)</span>
						</label>
						<select
							id="cb-sleep-level"
							bind:value={sleepOnIdleLevel}
							disabled={!sleepOnIdle.trim()}
							title="auto uses level 2 on GB10 unified-memory nodes and level 1 on discrete GPUs"
							class="min-h-9 w-full rounded-lg border px-2 outline-none disabled:opacity-45"
							style="background: var(--c-bg); border-color: var(--c-border); color: var(--c-text)"
						>
							<option value="auto">auto (L2 on GB10)</option>
							<option value="1">1 (host backup)</option>
							<option value="2">2 (reload from core)</option>
						</select>
					</div>
					<label
						class="flex min-h-9 cursor-pointer items-center gap-2 select-none"
						style="color: var(--c-subtext)"
						title="Wake a sleeping Helios server when an inference request arrives (--wake-on-request)"
					>
						<input type="checkbox" bind:checked={wakeOnRequest} class="accent-[var(--c-accent)]" />
						<span>Wake On Request <span class="font-mono text-[10px]">(--wake-on-request)</span></span>
					</label>
				</div>

				<!-- Engram Options -->
				<div class="grid grid-cols-1 gap-3 sm:grid-cols-3">
					<div>
						<label class="mb-1 block" style="color: var(--c-muted)" for="cb-eg">Engram Storage</label>
						<select
							id="cb-eg"
							bind:value={engramStorage}
							class="min-h-9 w-full rounded-lg border px-2 outline-none"
							style="background: var(--c-bg); border-color: var(--c-border); color: var(--c-text)"
						>
							<option value="">none</option>
							<option value="disk">disk (NVMe direct I/O)</option>
							<option value="ram">ram (host RAM)</option>
						</select>
					</div>
					{#if engramStorage}
						<div>
							<label class="mb-1 block" style="color: var(--c-muted)" for="cb-eg-cache">Engram Cache</label>
							<input
								id="cb-eg-cache"
								bind:value={engramCache}
								placeholder="32G"
								class="min-h-9 w-full rounded-lg border px-2.5 font-mono outline-none"
								style="background: var(--c-bg); border-color: var(--c-border); color: var(--c-text)"
							/>
						</div>
						<div class="flex items-end pb-1.5">
							<label class="flex cursor-pointer items-center gap-2 select-none" style="color: var(--c-subtext)">
								<input type="checkbox" bind:checked={engramResidentScales} class="accent-[var(--c-accent)]" />
								<span>Resident scales</span>
							</label>
						</div>
					{/if}
				</div>

				<!-- Allowed Browser Origins (--allow-origin) -->
				<div>
					<label class="mb-1 block" style="color: var(--c-muted)" for="cb-allow-origins">
						Allowed Origins <span class="font-mono text-[10px]">(--allow-origin)</span>
					</label>
					<textarea
						id="cb-allow-origins"
						bind:value={allowOriginsText}
						rows="2"
						placeholder="https://webui.example.com, http://192.0.2.10:3000 (optional; comma or newline separated)"
						title="Optional browser origins allowed by direct Helios CORS/origin checks (http:// or https:// host[:port], max 16; not needed when routing through Uplink :7979)"
						class="w-full rounded-lg border px-2.5 py-2 font-mono text-xs outline-none"
						style="background: var(--c-bg); border-color: var(--c-border); color: var(--c-text)"
					></textarea>
				</div>

				<!-- Core Parameters (--core-parameter) -->
				<div class="space-y-2 rounded-xl p-3" style="background: var(--c-bg)">
					<div class="flex flex-wrap items-center justify-between gap-2">
						<div>
							<span class="font-semibold" style="color: var(--c-subtext)">
								Core Parameters <span class="font-mono text-[10px]">(--core-parameter)</span>
							</span>
							<p class="text-[11px]" style="color: var(--c-muted)">
								Optional runtime FP32 overrides (emitted as <code class="font-mono">--core-parameter NAME=VALUE</code>).
							</p>
						</div>
						<button
							type="button"
							disabled={coreParams.length >= 64}
							class="inline-flex min-h-8 items-center gap-1 rounded-lg border px-2.5 text-[11px] font-semibold transition hover:bg-white/10 disabled:opacity-45"
							style="border-color: var(--c-border); color: var(--c-cyan)"
							onclick={addCoreParam}
						>
							<Plus class="h-3.5 w-3.5" />
							Add Parameter
						</button>
					</div>

					{#if coreParams.length > 0}
						<div class="space-y-1.5">
							{#each coreParams as row, idx (row.id)}
								<div class="flex items-center gap-2">
									<input
										id={`cb-core-param-name-${row.id}`}
										bind:value={row.name}
										aria-label={`Core parameter ${idx + 1} name`}
										placeholder="guidance_scale"
										class="min-h-9 min-w-0 flex-1 rounded-lg border px-2.5 font-mono text-xs outline-none"
										style="background: var(--c-surface); border-color: var(--c-border); color: var(--c-text)"
									/>
									<input
										id={`cb-core-param-val-${row.id}`}
										type="number"
										step="any"
										bind:value={row.value}
										aria-label={`Core parameter ${idx + 1} value`}
										placeholder="3.5"
										class="min-h-9 w-32 shrink-0 rounded-lg border px-2.5 font-mono text-xs outline-none"
										style="background: var(--c-surface); border-color: var(--c-border); color: var(--c-text)"
									/>
									<button
										type="button"
										class="inline-flex min-h-9 min-w-9 shrink-0 items-center justify-center rounded-lg border transition hover:bg-white/10"
										style="border-color: var(--c-border); color: var(--c-muted)"
										aria-label="Remove parameter"
										onclick={() => removeCoreParam(row.id)}
									>
										<Trash2 class="h-3.5 w-3.5" />
									</button>
								</div>
							{/each}
						</div>
					{/if}
				</div>

				<!-- Standard Toggles + "Other / More Flags" Checkbox -->
				<div class="flex flex-wrap gap-x-5 gap-y-2 pt-1" style="color: var(--c-subtext)">
					<label class="flex cursor-pointer items-center gap-2 select-none">
						<input type="checkbox" bind:checked={persistent} class="accent-[var(--c-accent)]" />
						<span>Save to orbit.toml (<code class="font-mono">--persistent</code>)</span>
					</label>
					<label class="flex cursor-pointer items-center gap-2 select-none">
						<input type="checkbox" bind:checked={readInPlace} class="accent-[var(--c-accent)]" />
						<span>Read in place from NFS</span>
					</label>
					<label class="flex cursor-pointer items-center gap-2 select-none">
						<input type="checkbox" bind:checked={roceProxy} class="accent-[var(--c-accent)]" />
						<span><code class="font-mono">--roce-proxy</code></span>
					</label>
					<label class="flex cursor-pointer items-center gap-2 font-medium select-none" style="color: var(--c-cyan)">
						<input type="checkbox" bind:checked={showCustomFlags} class="accent-[var(--c-cyan)]" />
						<SlidersHorizontal class="h-3.5 w-3.5" />
						<span>Other / Custom <code class="font-mono">--flags</code></span>
					</label>
				</div>

				<!-- Blank Custom --flags Box -->
				{#if showCustomFlags}
					<div
						class="space-y-1.5 rounded-xl border p-3"
						style="background: var(--c-bg); border-color: color-mix(in srgb, var(--c-cyan) 35%, transparent)"
					>
						<label class="block font-medium" style="color: var(--c-subtext)" for="cb-extra">
							Extra Flare CLI Flags (validated <code class="font-mono">--flag [value]</code> tokens)
						</label>
						<input
							id="cb-extra"
							bind:value={customFlagsText}
							placeholder="--max-concurrency 16 --mtp-draft-tokens 4 --served-model-name MyModel"
							class="min-h-10 w-full rounded-lg border px-3 font-mono text-xs outline-none"
							style="background: var(--c-surface); border-color: var(--c-border); color: var(--c-text)"
						/>
						<p class="text-[11px]" style="color: var(--c-muted)">
							Passed directly to <code class="font-mono">flare orbit run</code> without a shell (blocks dangerous or conflicting placement flags).
						</p>
					</div>
				{/if}

				<!-- Preview Command Box -->
				{#if preview}
					<div class="space-y-2 rounded-xl border p-3" style="background: var(--c-bg); border-color: color-mix(in srgb, var(--c-cyan) 45%, transparent)">
						<div class="flex items-center justify-between">
							<span class="font-semibold" style="color: var(--c-cyan)">
								Preview ({preview.transport})
							</span>
							<button
								type="button"
								class="inline-flex items-center gap-1 rounded px-2 py-0.5 text-[11px] hover:bg-white/10"
								style="color: var(--c-subtext)"
								onclick={copyCmd}
							>
								<Copy class="h-3 w-3" /> Copy
							</button>
						</div>
						<pre class="overflow-x-auto font-mono text-[11px] whitespace-pre-wrap break-all" style="color: var(--c-text)">{preview.command}</pre>
						{#each preview.warnings as w (w)}
							<div class="flex items-start gap-1.5 text-[11px]" style="color: var(--c-amber)">
								<AlertTriangle class="mt-0.5 h-3.5 w-3.5 shrink-0" />
								<span>{w}</span>
							</div>
						{/each}
					</div>
				{/if}

				<!-- Serving Plan Preview (single-host flare plan) -->
				{#if planPreview}
					<div
						class="space-y-2.5 border-t pt-3"
						style="border-color: color-mix(in srgb, var(--c-border) 50%, transparent)"
					>
						<div class="flex flex-wrap items-center justify-between gap-2">
							<div class="flex flex-wrap items-center gap-2">
								<span class="font-semibold" style="color: var(--c-accent)">
									Serving Plan ({planPreview.node})
								</span>
								{#if planPreview.deployment}
									<span class="font-mono text-[11px] font-semibold" style="color: var(--c-ok)">
										{planPreview.deployment}
									</span>
								{/if}
							</div>
							<button
								type="button"
								class="inline-flex items-center gap-1 rounded px-2 py-0.5 text-[11px] hover:bg-white/10"
								style="color: var(--c-subtext)"
								onclick={() =>
									planPreview &&
									cluster.copyText(planPreview.command, 'Copied flare plan command')}
							>
								<Copy class="h-3 w-3" /> Copy
							</button>
						</div>

						<div
							class="tabular grid grid-cols-2 gap-x-4 gap-y-1.5 border-y py-2 font-mono text-[11px] sm:grid-cols-4"
							style="border-color: color-mix(in srgb, var(--c-border) 35%, transparent)"
						>
							<div>
								<div class="text-[10px] uppercase" style="color: var(--c-muted)">Pool Bytes</div>
								<div style="color: var(--c-text)">
									{planPreview.estimates.pool_bytes != null
										? fmtBytes(planPreview.estimates.pool_bytes, 1)
										: '—'}
								</div>
							</div>
							<div>
								<div class="text-[10px] uppercase" style="color: var(--c-muted)">Concurrency</div>
								<div style="color: var(--c-text)">
									{planPreview.estimates.concurrency ?? '—'}
								</div>
							</div>
							<div>
								<div class="text-[10px] uppercase" style="color: var(--c-muted)">Device KV</div>
								<div style="color: var(--c-text)">
									{planPreview.estimates.device_kv_tokens != null
										? `${fmtTokens(planPreview.estimates.device_kv_tokens)} tok`
										: '—'}
								</div>
							</div>
							<div>
								<div class="text-[10px] uppercase" style="color: var(--c-muted)">Host KV</div>
								<div style="color: var(--c-text)">
									{planPreview.estimates.host_kv_tokens != null
										? `${fmtTokens(planPreview.estimates.host_kv_tokens)} tok`
										: '—'}
								</div>
							</div>
						</div>

						{#if planPreview.candidates.length > 0}
							<div class="space-y-1">
								<div class="text-[10px] font-semibold uppercase" style="color: var(--c-muted)">
									Candidate Deployments
								</div>
								<ul
									class="divide-y font-mono text-[11px]"
									style="border-color: color-mix(in srgb, var(--c-border) 30%, transparent)"
								>
									{#each planPreview.candidates as cand, idx (`${cand.id}-${idx}`)}
										<li class="flex flex-wrap items-baseline justify-between gap-2 py-1">
											<span
												class="font-semibold"
												style="color: {cand.selected ? 'var(--c-ok)' : 'var(--c-muted)'}"
											>
												{cand.selected ? '✓' : '×'} {cand.id}
											</span>
											{#if cand.reason}
												<span class="text-right" style="color: var(--c-subtext)">
													{cand.reason}
												</span>
											{/if}
										</li>
									{/each}
								</ul>
							</div>
						{/if}

						<pre
							class="overflow-x-auto font-mono text-[11px] whitespace-pre-wrap break-all"
							style="color: var(--c-muted)">{planPreview.command}</pre>
					</div>
				{/if}

				{#if dryRunOutput}
					<div class="rounded-xl border p-3 font-mono text-[11px]" style="background: var(--c-bg); border-color: var(--c-ok); color: var(--c-ok)">
						{dryRunOutput}
					</div>
				{/if}

				{#if error}
					<AlertBanner tone="error" message={error} ondismiss={() => (error = null)} />
				{/if}
			</div>

			<div
				class="pb-safe flex flex-wrap items-center justify-end gap-2 border-t px-4 py-3"
				style="border-color: color-mix(in srgb, var(--c-border) 45%, transparent)"
			>
				<button
					type="button"
					class="min-h-10 rounded-xl border px-3.5 text-xs font-medium transition hover:bg-white/5 disabled:opacity-45"
					style="border-color: var(--c-border); color: var(--c-subtext)"
					disabled={busy || planning || !isSingleHost}
					title={isSingleHost
						? 'Run offline single-host flare plan to preview deployment choice, pool bytes, concurrency, and KV tokens'
						: 'Single-host only — select 1 node to preview flare plan (use Dry Run for multi-host Orbit placement)'}
					onclick={previewPlan}
				>
					{planning ? 'Planning…' : 'Preview Plan'}
				</button>
				<button
					type="button"
					class="min-h-10 rounded-xl border px-3.5 text-xs font-medium transition hover:bg-white/5"
					style="border-color: var(--c-border); color: var(--c-subtext)"
					disabled={busy || planning}
					onclick={previewCommand}
				>
					Preview Cmd
				</button>
				<button
					type="button"
					class="min-h-10 rounded-xl border px-3.5 text-xs font-medium transition hover:bg-white/5"
					style="border-color: var(--c-cyan); color: var(--c-cyan)"
					disabled={busy}
					onclick={() => runLaunch(true)}
				>
					Dry Run
				</button>
				<button
					type="button"
					class="inline-flex min-h-10 items-center gap-1.5 rounded-xl px-4 text-xs font-semibold transition hover:brightness-110 disabled:opacity-45"
					style="background: var(--c-accent); color: var(--c-bg)"
					disabled={busy}
					onclick={() => runLaunch(false)}
				>
					<Play class="h-3.5 w-3.5" />
					Launch
				</button>
			</div>
</ModalShell>
