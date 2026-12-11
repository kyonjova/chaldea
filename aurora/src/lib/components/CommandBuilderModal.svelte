<script lang="ts">
	import {
		AlertTriangle,
		Check,
		CheckCircle2,
		Copy,
		HardDrive,
		Info,
		Play,
		Search,
		ShieldAlert,
		SlidersHorizontal,
		Terminal,
		X
	} from '@lucide/svelte';
	import { fmtBytes } from '$lib/format';
	import { cluster } from '$lib/stores/cluster.svelte';
	import type {
		BuiltOrbitRun,
		CoreInspectResponse,
		CoreTrustInfo,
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

	// "Other / Custom --flags" blank input box (validated by Uplink extra_args)
	let showCustomFlags = $state(false);
	let customFlagsText = $state('');

	// Third-Party Publisher Trust inspection & explicit operator approval
	let trustInfo = $state<CoreTrustInfo | null>(null);
	let approveThirdParty = $state(false);

	// Verify / README inspector state
	let verifying = $state(false);
	let verifiedNote = $state<string | null>(null);

	let placements = $state<PlacementsResponse | null>(null);
	let preview = $state<BuiltOrbitRun | null>(null);
	let dryRunOutput = $state<string | null>(null);
	let error = $state<string | null>(null);
	let busy = $state(false);

	let allNodes = $derived(cluster.sortedNodes.map(([n]) => n));

	$effect(() => {
		if (open) {
			if (initialCore) {
				core = initialCore;
				coreSourceMode = 'custom';
			} else {
				coreSourceMode = 'downloaded';
			}
			if (initialNodes.length > 0) selectedNodes = [...initialNodes];
			else if (selectedNodes.length === 0 && allNodes.length > 0) selectedNodes = [...allNodes];
			if (initialEngram) engramStorage = 'disk';
			if (initialKvCodec) kvCodec = initialKvCodec;
			error = null;
			verifiedNote = null;
			dryRunOutput = null;
			preview = null;
			void loadDownloadedCores();
			void loadPlacements(Math.max(1, selectedNodes.length || allNodes.length || 1));
		}
	});

	async function loadDownloadedCores() {
		loadingCores = true;
		try {
			const res = await fetch('/api/catalog/inventory');
			if (!res.ok) return;
			const inv = (await res.json()) as StorageInventoryResponse;
			const opts: DownloadedCoreOption[] = [];
			const seen = new Set<string>();

			for (const item of inv.local_cores_dir?.items ?? []) {
				if (!seen.has(item.path)) {
					seen.add(item.path);
					opts.push({
						label: item.dir_name,
						value: item.path,
						tier: 'Local NVMe',
						size: item.bytes ? fmtBytes(item.bytes, 1) : undefined,
						repo: item.repository
					});
				}
			}
			for (const item of inv.cold_storage?.items ?? []) {
				const targetPath = item.promotable_core_path || item.path;
				if ((item.kind === 'flare_core' || item.promotable_core_path) && !seen.has(targetPath)) {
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
			if (!initialCore && !core && opts.length > 0) {
				selectDownloadedCore(opts[0]);
			}
		} finally {
			loadingCores = false;
		}
	}

	async function checkCoreTrust(corePath: string) {
		trustInfo = null;
		approveThirdParty = false;
		if (!corePath.trim()) return;
		try {
			const res = await fetch(`/api/cores/inspect-trust?core=${encodeURIComponent(corePath.trim())}`);
			if (res.ok) {
				trustInfo = (await res.json()) as CoreTrustInfo;
			}
		} catch {
			// Ignore
		}
	}

	function selectDownloadedCore(opt: DownloadedCoreOption) {
		core = opt.value;
		verifiedNote = `${opt.tier}${opt.size ? ` · ${opt.size}` : ''}`;
		error = null;
		void checkCoreTrust(opt.value);
		if (!name.trim()) {
			const slug = opt.label
				.toLowerCase()
				.replace(/-flare$/i, '')
				.replace(/[^a-z0-9]+/g, '-')
				.replace(/^-|-$/g, '')
				.slice(0, 24);
			if (slug) name = slug;
		}
	}

	async function verifyAndPullReadme() {
		const raw = core.trim();
		if (!raw) {
			error = 'Enter a Hugging Face URL or owner/repo first';
			return;
		}
		if (raw.startsWith('/')) {
			verifiedNote = 'Local absolute path selected (README auto-fill applies to Hugging Face repos)';
			error = null;
			return;
		}
		verifying = true;
		error = null;
		verifiedNote = null;
		try {
			const res = await fetch(`/api/catalog/cores/inspect?url=${encodeURIComponent(raw)}`);
			const data = (await res.json().catch(() => ({}))) as CoreInspectResponse & { error?: string };
			if (!res.ok) {
				error = data.error || `Could not verify repo (${res.status})`;
				return;
			}
			const rev = data.report.recommended_revision;
			core = rev ? `${data.repo.repository}@${rev}` : data.repo.repository;
			if (data.report.suggested_nodes && data.report.suggested_nodes.length > 0) {
				selectedNodes = [...data.report.suggested_nodes];
			}
			if (data.report.suggested_port) {
				port = data.report.suggested_port;
			}
			if (data.report.suggested_roce_flag === '--roce-ring') roceTopology = 'ring';
			else if (data.report.suggested_roce_flag === '--roce-chain') roceTopology = 'chain';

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
			if (!name.trim()) {
				const tail = data.repo.repository.split('/').pop() ?? '';
				name = tail
					.toLowerCase()
					.replace(/-flare$/i, '')
					.replace(/[^a-z0-9]+/g, '-')
					.replace(/^-|-$/g, '')
					.slice(0, 24);
			}
			verifiedNote = `Verified ${data.repo.repository} · pulled README flags & TP${data.report.suggested_tp ?? selectedNodes.length} placement`;
			cluster.pushToast('ok', 'Verified repo & populated README flags');
		} finally {
			verifying = false;
		}
	}

	async function loadPlacements(tp: number) {
		try {
			const res = await fetch(`/api/cluster/placements?tp=${tp}`);
			if (res.ok) {
				placements = (await res.json()) as PlacementsResponse;
				if (placements.placements[0]?.port_suggestion) {
					port = placements.placements[0].port_suggestion;
				}
			}
		} catch {
			// Ignore
		}
	}

	function toggleNode(n: string) {
		if (selectedNodes.includes(n)) {
			if (selectedNodes.length > 1) selectedNodes = selectedNodes.filter((x) => x !== n);
		} else {
			selectedNodes = [...selectedNodes, n];
		}
	}

	function buildSpec(dryRun: boolean): OrbitRunSpec {
		const extraArgs = showCustomFlags
			? customFlagsText
					.trim()
					.split(/\s+/)
					.filter(Boolean)
			: [];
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
			publisher_keys: trustInfo?.publisher_keys_path ?? null,
			approve_publisher:
				trustInfo?.needs_approval && approveThirdParty ? (trustInfo.namespace ?? null) : null,
			approve_key_fingerprint:
				trustInfo?.needs_approval && approveThirdParty ? (trustInfo.fingerprint ?? null) : null,
			extra_args: extraArgs
		};
	}

	async function previewCommand() {
		error = null;
		dryRunOutput = null;
		if (!core.trim()) {
			error = 'Select a downloaded core or enter a valid path / HF repo';
			return;
		}
		busy = true;
		try {
			const res = await fetch('/api/groups/build-command', {
				method: 'POST',
				headers: { 'Content-Type': 'application/json' },
				body: JSON.stringify(buildSpec(false))
			});
			const data = (await res.json().catch(() => ({}))) as BuiltOrbitRun & { error?: string };
			if (!res.ok) {
				error = data.error || `Validation failed (${res.status})`;
				preview = null;
				return;
			}
			preview = data;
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
		busy = true;
		try {
			const res = await fetch('/api/groups/launch', {
				method: 'POST',
				headers: { 'Content-Type': 'application/json' },
				body: JSON.stringify(buildSpec(dryRun))
			});
			const data = (await res.json().catch(() => ({}))) as {
				error?: string;
				output?: string;
				command?: string;
			};
			if (!res.ok) {
				error = data.error || `Launch failed (${res.status})`;
				return;
			}
			if (dryRun) {
				dryRunOutput = data.output || data.command || 'Dry run validated cleanly.';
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
		await navigator.clipboard.writeText(preview.command);
		cluster.pushToast('ok', 'Copied flare orbit run command');
	}
</script>

{#if open}
	<div
		class="fixed inset-0 z-50 flex items-end justify-center bg-black/70 p-0 backdrop-blur-[2px] sm:items-center sm:p-4"
		role="dialog"
		aria-modal="true"
		aria-label="Orbit Command Builder"
	>
		<button type="button" class="fixed inset-0 cursor-default" aria-label="Close" onclick={() => (open = false)}></button>

		<div class="cockpit-card relative z-10 flex max-h-[92dvh] w-full flex-col overflow-hidden rounded-t-2xl sm:max-w-2xl sm:rounded-xl">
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
								onclick={() => (coreSourceMode = 'downloaded')}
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

					{#if trustInfo?.capabilities}
						{@const caps = trustInfo.capabilities}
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

					{#if trustInfo?.needs_approval}
						<div
							class="space-y-2 rounded-xl border p-3 text-[11px]"
							style="background: color-mix(in srgb, var(--c-amber) 10%, var(--c-surface)); border-color: var(--c-amber)"
						>
							<div class="flex items-center gap-1.5 font-semibold" style="color: var(--c-amber)">
								<ShieldAlert class="h-4 w-4 shrink-0" />
								<span>Third-Party Publisher Requires Trust Approval</span>
							</div>
							<div class="space-y-0.5 font-mono" style="color: var(--c-subtext)">
								{#if trustInfo.publisher}<div>Publisher: <strong style="color: var(--c-text)">{trustInfo.publisher}</strong> {#if trustInfo.namespace}({trustInfo.namespace}){/if}</div>{/if}
								{#if trustInfo.fingerprint}<div class="break-all">Key: {trustInfo.fingerprint}</div>{/if}
								{#if trustInfo.license}<div>License: {trustInfo.license}</div>{/if}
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
							{#each [1, 2, 3, 4].filter((n) => n <= Math.max(4, allNodes.length)) as tp (tp)}
								<button
									type="button"
									class="rounded-md px-2 py-0.5 font-mono text-[11px] transition hover:bg-white/10"
									style="background: var(--c-surface); color: var(--c-cyan)"
									onclick={() => loadPlacements(tp)}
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

				{#if dryRunOutput}
					<div class="rounded-xl border p-3 font-mono text-[11px]" style="background: var(--c-bg); border-color: var(--c-ok); color: var(--c-ok)">
						{dryRunOutput}
					</div>
				{/if}

				{#if error}
					<div class="rounded-xl border p-3 text-xs font-medium" style="background: color-mix(in srgb, var(--c-crimson) 12%, var(--c-bg)); border-color: var(--c-crimson); color: var(--c-crimson)">
						{error}
					</div>
				{/if}
			</div>

			<div
				class="pb-safe flex flex-wrap items-center justify-end gap-2 border-t px-4 py-3"
				style="border-color: color-mix(in srgb, var(--c-border) 45%, transparent)"
			>
				<button
					type="button"
					class="min-h-10 rounded-xl border px-3.5 text-xs font-medium transition hover:bg-white/5"
					style="border-color: var(--c-border); color: var(--c-subtext)"
					disabled={busy}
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
		</div>
	</div>
{/if}
