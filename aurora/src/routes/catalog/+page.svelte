<script lang="ts">
	import { onDestroy, onMount } from 'svelte';
	import { goto } from '$app/navigation';
	import {
		AlertTriangle,
		ArrowRightLeft,
		CheckCircle2,
		Copy,
		Database,
		Download,
		GitBranch,
		HardDrive,
		RefreshCw,
		Search,
		ShieldAlert,
		Sparkles,
		Square,
		Terminal,
		Trash2
	} from '@lucide/svelte';
	import { fmtBytes } from '$lib/format';
	import { cluster } from '$lib/stores/cluster.svelte';
	import type {
		CoreCatalogResponse,
		CoreInspectResponse,
		DeleteDryRunPreview,
		DownloadJob,
		DownloadsResponse,
		RecipeCatalogItem,
		RecipeCatalogResponse,
		RelocateDryRunPreview,
		StorageInventoryResponse
	} from '$lib/types';

	let tab = $state<'cores' | 'recipes' | 'downloads'>('cores');
	let search = $state('');
	let coresData = $state<CoreCatalogResponse | null>(null);
	let recipesData = $state<RecipeCatalogResponse | null>(null);
	let downloadsData = $state<DownloadsResponse | null>(null);
	let inventoryData = $state<StorageInventoryResponse | null>(null);
	let loading = $state(true);
	let relocateNode = $state<string>('');
	let relocateDeleteSrc = $state<boolean>(true);
	let relocatingDir = $state<string | null>(null);

	// Paste-HF-Link Inspector state
	let inspectUrl = $state('');
	let inspecting = $state(false);
	let inspectResult = $state<CoreInspectResponse | null>(null);
	let inspectError = $state<string | null>(null);
	let inspectStageNodes = $state<string[]>([]);

	let allClusterNodes = $derived(Object.keys(cluster.sample?.nodes ?? {}).sort());

	// Confirm delete modal (with live dry-run preview)
	let deleteTarget = $state<{ dir_name: string; target: 'models' | 'cores'; label: string } | null>(null);
	let deletePreview = $state<DeleteDryRunPreview | null>(null);
	let deletePreviewError = $state<string | null>(null);
	let deletePreviewLoading = $state(false);
	let deletePreviewSeq = 0;
	let deleting = $state(false);

	// Confirm relocate modal (with live dry-run preview)
	let relocateTarget = $state<{
		dir_name: string;
		destination: 'node' | 'cold_storage';
		target_node?: string;
		delete_source: boolean;
	} | null>(null);
	let relocatePreview = $state<RelocateDryRunPreview | null>(null);
	let relocatePreviewError = $state<string | null>(null);
	let relocatePreviewLoading = $state(false);
	let relocatePreviewSeq = 0;

	let dlEs: EventSource | null = null;
	let dlLogEl = $state<HTMLDivElement | null>(null);

	let currentDl = $derived(downloadsData?.current ?? null);
	let dlRunning = $derived(currentDl?.state === 'running');
	let invDiag = $derived(inventoryData?.diagnostics ?? null);
	let hasDiagFindings = $derived(
		(invDiag?.summary?.cross_node_mismatches ?? 0) > 0 ||
			(invDiag?.summary?.incomplete_items ?? 0) > 0 ||
			(invDiag?.summary?.redundant_duplicates ?? 0) > 0 ||
			(invDiag?.summary?.cold_hot_mirrors ?? 0) > 0
	);

	let filteredCores = $derived.by(() => {
		const q = search.trim().toLowerCase();
		const list = coresData?.repos ?? [];
		if (!q) return list;
		return list.filter(
			(r) =>
				r.repository.toLowerCase().includes(q) ||
				(r.base_model ?? '').toLowerCase().includes(q) ||
				r.source_name.toLowerCase().includes(q)
		);
	});

	let filteredRecipes = $derived.by(() => {
		const q = search.trim().toLowerCase();
		const list = recipesData?.recipes ?? [];
		if (!q) return list;
		return list.filter(
			(r) =>
				r.alias.toLowerCase().includes(q) ||
				r.served_model_name.toLowerCase().includes(q) ||
				r.repository.toLowerCase().includes(q)
		);
	});

	$effect(() => {
		const _len = currentDl?.log?.length ?? 0;
		if (dlLogEl && _len > 0 && dlRunning) {
			dlLogEl.scrollTop = dlLogEl.scrollHeight;
		}
	});

	onMount(() => {
		void loadAll(false);
		connectDownloadStream();
	});

	onDestroy(() => {
		dlEs?.close();
		dlEs = null;
	});

	async function loadAll(refresh: boolean) {
		loading = true;
		const qs = refresh ? '?refresh=1' : '';
		try {
			const [cRes, rRes, dRes, iRes] = await Promise.all([
				fetch(`/api/catalog/cores${qs}`),
				fetch(`/api/catalog/recipes${qs}`),
				fetch('/api/downloads'),
				fetch('/api/catalog/inventory')
			]);
			if (cRes.ok) coresData = (await cRes.json()) as CoreCatalogResponse;
			if (rRes.ok) recipesData = (await rRes.json()) as RecipeCatalogResponse;
			if (dRes.ok) downloadsData = (await dRes.json()) as DownloadsResponse;
			if (iRes.ok) inventoryData = (await iRes.json()) as StorageInventoryResponse;
			const peers = cluster.sortedNodes.map(([n]) => n).slice(1);
			if (!relocateNode && peers.length > 0) relocateNode = peers[0];
		} finally {
			loading = false;
		}
	}

	async function openRelocateModal(dirName: string, destination: 'node' | 'cold_storage') {
		const target = {
			dir_name: dirName,
			destination,
			target_node: destination === 'node' ? relocateNode : undefined,
			delete_source: relocateDeleteSrc
		};
		relocateTarget = target;
		relocatePreview = null;
		relocatePreviewError = null;
		relocatePreviewLoading = true;
		const seq = ++relocatePreviewSeq;
		try {
			const res = await fetch('/api/cores/relocate', {
				method: 'POST',
				headers: { 'Content-Type': 'application/json' },
				body: JSON.stringify({
					...target,
					dry_run: true
				})
			});
			const data = (await res.json().catch(() => ({}))) as RelocateDryRunPreview & { error?: string };
			if (seq !== relocatePreviewSeq) return;
			if (!res.ok) {
				relocatePreviewError = data.error || `Preview failed (${res.status})`;
				return;
			}
			relocatePreview = data;
		} catch (e) {
			if (seq === relocatePreviewSeq) {
				relocatePreviewError = e instanceof Error ? e.message : 'Preview request failed';
			}
		} finally {
			if (seq === relocatePreviewSeq) relocatePreviewLoading = false;
		}
	}

	function closeRelocateModal() {
		relocatePreviewSeq++;
		relocateTarget = null;
		relocatePreview = null;
		relocatePreviewError = null;
		relocatePreviewLoading = false;
	}

	async function confirmRelocate() {
		if (!relocateTarget) return;
		const req = relocateTarget;
		relocatingDir = req.dir_name;
		try {
			const res = await fetch('/api/cores/relocate', {
				method: 'POST',
				headers: { 'Content-Type': 'application/json' },
				body: JSON.stringify({
					dir_name: req.dir_name,
					destination: req.destination,
					target_node: req.target_node,
					delete_source: req.delete_source
				})
			});
			const data = (await res.json().catch(() => ({}))) as {
				error?: string;
				job?: DownloadJob;
				new_core_ref?: string;
				new_path?: string;
			};
			if (!res.ok) {
				cluster.pushToast('err', data.error || `Relocate failed (${res.status})`);
				return;
			}
			if (data.job) {
				downloadsData = {
					models_dir: downloadsData?.models_dir ?? '/mnt/models',
					current: data.job,
					history: downloadsData?.history ?? []
				};
				cluster.pushToast(
					'ok',
					`Relocate started (job #${data.job.id}) → ${data.new_core_ref || data.new_path || req.destination}`
				);
			} else {
				cluster.pushToast(
					'ok',
					`Moved ${req.dir_name} → ${data.new_core_ref || data.new_path || req.destination}`
				);
				await loadAll(false);
			}
			closeRelocateModal();
		} finally {
			relocatingDir = null;
		}
	}

	function connectDownloadStream() {
		dlEs?.close();
		const src = new EventSource('/api/downloads/stream');
		dlEs = src;
		src.addEventListener('state', (ev) => {
			try {
				const job = JSON.parse((ev as MessageEvent).data) as DownloadJob;
				const prev = downloadsData?.current?.state;
				downloadsData = {
					models_dir: downloadsData?.models_dir ?? '/mnt/models',
					current: job,
					history: downloadsData?.history ?? []
				};
				if (prev === 'running' && job.state !== 'running') {
					void loadAll(false);
					const verb = job.mode === 'relocate' ? 'Relocate' : 'Download';
					cluster.pushToast(
						job.state === 'succeeded' ? 'ok' : job.state === 'cancelled' ? 'warn' : 'err',
						`${verb} ${job.repository} ${job.state}`
					);
				}
			} catch {
				// Ignore
			}
		});
		src.addEventListener('line', (ev) => {
			try {
				const payload = JSON.parse((ev as MessageEvent).data) as { id: number; line: string };
				if (downloadsData?.current && downloadsData.current.id === payload.id) {
					const prev = downloadsData.current.log ?? [];
					downloadsData = {
						...downloadsData,
						current: { ...downloadsData.current, log: [...prev.slice(-300), payload.line] }
					};
				}
			} catch {
				// Ignore
			}
		});
	}

	async function runInspect(urlOverride?: string) {
		const target = (urlOverride ?? inspectUrl).trim();
		if (!target) return;
		inspectUrl = target;
		inspecting = true;
		inspectError = null;
		try {
			const res = await fetch(`/api/catalog/cores/inspect?url=${encodeURIComponent(target)}`);
			const data = (await res.json().catch(() => ({}))) as CoreInspectResponse & { error?: string };
			if (!res.ok) {
				inspectError = data.error || `Inspect failed (${res.status})`;
				inspectResult = null;
				return;
			}
			inspectResult = data;
			const suggested = data.report.suggested_nodes ?? [];
			if (data.report.suggested_tp === 1 && suggested.length > 0) {
				inspectStageNodes = [suggested[0]];
			} else if (suggested.length > 0) {
				inspectStageNodes = [...suggested];
			} else if (allClusterNodes.length > 0) {
				inspectStageNodes = [allClusterNodes[0]];
			} else {
				inspectStageNodes = [];
			}
		} finally {
			inspecting = false;
		}
	}

	function toggleInspectStageNode(nodeName: string, singleNodePreferred: boolean) {
		if (singleNodePreferred) {
			inspectStageNodes = [nodeName];
			return;
		}
		if (inspectStageNodes.includes(nodeName)) {
			if (inspectStageNodes.length > 1) {
				inspectStageNodes = inspectStageNodes.filter((n) => n !== nodeName);
			}
		} else {
			inspectStageNodes = [...inspectStageNodes, nodeName];
		}
	}

	async function copyCommand(cmd: string) {
		await cluster.copyText(cmd, 'Copied command to clipboard');
	}

	async function startDownload(payload: {
		repository: string;
		revision: string;
		mode?: 'hf' | 'flare';
		target?: 'models' | 'cores';
		dir_name?: string;
		nodes?: string[];
	}) {
		const res = await fetch('/api/downloads', {
			method: 'POST',
			headers: { 'Content-Type': 'application/json' },
			body: JSON.stringify(payload)
		});
		const data = (await res.json().catch(() => ({}))) as { error?: string; job?: DownloadJob };
		if (!res.ok) {
			cluster.pushToast('err', data.error || `Download failed (${res.status})`);
			return;
		}
		if (data.job) {
			downloadsData = {
				models_dir: downloadsData?.models_dir ?? '/mnt/models',
				current: data.job,
				history: downloadsData?.history ?? []
			};
		}
		tab = 'downloads';
		cluster.pushToast('ok', `Started download: ${payload.repository}@${payload.revision}`);
	}

	async function cancelDownload() {
		const res = await fetch('/api/downloads/cancel', { method: 'POST' });
		if (res.ok) cluster.pushToast('warn', 'Download cancel requested');
	}

	async function openDeleteModal(target: { dir_name: string; target: 'models' | 'cores'; label: string }) {
		deleteTarget = target;
		deletePreview = null;
		deletePreviewError = null;
		deletePreviewLoading = true;
		const seq = ++deletePreviewSeq;
		try {
			const res = await fetch('/api/models/delete', {
				method: 'POST',
				headers: { 'Content-Type': 'application/json' },
				body: JSON.stringify({
					dir_name: target.dir_name,
					target: target.target,
					dry_run: true
				})
			});
			const data = (await res.json().catch(() => ({}))) as DeleteDryRunPreview & { error?: string };
			if (seq !== deletePreviewSeq) return;
			if (!res.ok) {
				deletePreviewError = data.error || `Preview failed (${res.status})`;
				return;
			}
			deletePreview = data;
		} catch (e) {
			if (seq === deletePreviewSeq) {
				deletePreviewError = e instanceof Error ? e.message : 'Preview request failed';
			}
		} finally {
			if (seq === deletePreviewSeq) deletePreviewLoading = false;
		}
	}

	function closeDeleteModal() {
		deletePreviewSeq++;
		deleteTarget = null;
		deletePreview = null;
		deletePreviewError = null;
		deletePreviewLoading = false;
	}

	async function confirmDelete() {
		if (!deleteTarget) return;
		const target = deleteTarget;
		deleting = true;
		try {
			const res = await fetch('/api/models/delete', {
				method: 'POST',
				headers: { 'Content-Type': 'application/json' },
				body: JSON.stringify({
					dir_name: target.dir_name,
					target: target.target,
					confirm: true
				})
			});
			const data = (await res.json().catch(() => ({}))) as { error?: string };
			if (!res.ok) {
				cluster.pushToast('err', data.error || `Delete failed (${res.status})`);
				return;
			}
			cluster.pushToast('ok', `Deleted ${target.dir_name}`);
			closeDeleteModal();
			await loadAll(false);
		} finally {
			deleting = false;
		}
	}

	function openInCommandBuilder(ins: CoreInspectResponse) {
		const rev = ins.report.recommended_revision;
		const coreSpec = rev ? `${ins.repo.repository}@${rev}` : ins.repo.repository;
		const params = new URLSearchParams({ core: coreSpec });
		const targetNodes =
			inspectStageNodes.length > 0 ? inspectStageNodes : (ins.report.suggested_nodes ?? []);
		if (targetNodes.length > 0) {
			params.set('nodes', targetNodes.join(','));
		}
		const flags = ins.report.recommended_flags ?? {};
		if (flags.embedding_table_storage) params.set('engram', '1');
		if (typeof flags.lossless_kv_compression === 'string') {
			params.set('kv', flags.lossless_kv_compression);
		}
		void goto(`/models?${params.toString()}`);
	}

	function sourceBadgeStyle(kind: RecipeCatalogItem['source_kind']): string {
		if (kind === 'fork_new') return 'background: color-mix(in srgb, var(--c-ok) 18%, transparent); color: var(--c-ok)';
		if (kind === 'fork_override') return 'background: color-mix(in srgb, var(--c-amber) 18%, transparent); color: var(--c-amber)';
		return 'background: var(--c-surface-alt); color: var(--c-subtext)';
	}
</script>

<div class="mx-auto max-w-7xl space-y-4 sm:space-y-5">
	<!-- Header -->
	<div class="flex flex-wrap items-center justify-between gap-2">
		<div>
			<h1 class="text-lg font-bold tracking-tight sm:text-xl" style="color: var(--c-text)">
				Catalog &amp; Storage
			</h1>
			<p class="text-xs" style="color: var(--c-muted)">
				Published FLARE cores, Hugging Face link inspector, Ignition recipes, and two-tier storage
			</p>
		</div>

		<button
			type="button"
			class="inline-flex min-h-9 items-center gap-1.5 rounded-xl border px-3 text-xs font-medium transition hover:bg-white/5"
			style="border-color: var(--c-border); color: var(--c-subtext)"
			onclick={() => loadAll(true)}
		>
			<RefreshCw class="h-3.5 w-3.5 {loading ? 'animate-spin' : ''}" />
			Refresh
		</button>
	</div>

	<!-- Paste Hugging Face FLARE Link Inspector -->
	<section class="cockpit-card space-y-3 p-4">
		<div class="flex items-center gap-2 text-xs font-bold tracking-wider uppercase" style="color: var(--c-accent)">
			<Sparkles class="h-3.5 w-3.5" />
			Paste Hugging Face FLARE Link (Pre-Download Inspector)
		</div>

		<form
			class="flex flex-col gap-2 sm:flex-row"
			onsubmit={(e) => {
				e.preventDefault();
				void runInspect();
			}}
		>
			<input
				bind:value={inspectUrl}
				placeholder="local-inference-lab/DeepSeek-V4.1-Flash-1017-FLARE or https://huggingface.co/…"
				class="min-h-11 flex-1 rounded-xl border px-3.5 font-mono text-xs outline-none sm:min-h-10"
				style="background: var(--c-bg); border-color: var(--c-border); color: var(--c-text)"
			/>
			<button
				type="submit"
				disabled={inspecting || !inspectUrl.trim()}
				class="inline-flex min-h-11 items-center justify-center gap-1.5 rounded-xl px-4 text-xs font-semibold transition hover:brightness-110 disabled:opacity-45 sm:min-h-10"
				style="background: var(--c-accent); color: var(--c-bg)"
			>
				<Search class="h-3.5 w-3.5" />
				{inspecting ? 'Inspecting…' : 'Inspect Core'}
			</button>
		</form>

		{#if inspectError}
			<div class="rounded-xl border p-3 text-xs" style="border-color: var(--c-crimson); color: var(--c-crimson)">
				{inspectError}
			</div>
		{/if}

		{#if inspectResult}
			{@const ins = inspectResult}
			{@const rep = ins.report}
			{@const recVar =
				ins.repo.variants.find((v) => v.revision === rep.recommended_revision) ?? ins.repo.variants[0]}
			<div
				class="space-y-3 rounded-xl border p-3.5 text-xs"
				style="background: var(--c-bg); border-color: color-mix(in srgb, var(--c-accent) 45%, transparent)"
			>
				<div class="flex flex-wrap items-start justify-between gap-2">
					<div>
						<div class="flex flex-wrap items-center gap-1.5 font-mono text-sm font-bold" style="color: var(--c-text)">
							<span>{ins.repo.repository}</span>
							{#if ins.repo.modality === 'diffusion'}
								<span class="rounded-full px-2 py-0.5 text-[10px] font-semibold uppercase" style="background: color-mix(in srgb, var(--c-violet) 18%, transparent); color: var(--c-violet)">
									Diffusion
								</span>
							{:else if ins.repo.modality === 'omni'}
								<span class="rounded-full px-2 py-0.5 text-[10px] font-semibold uppercase" style="background: color-mix(in srgb, var(--c-cyan) 18%, transparent); color: var(--c-cyan)">
									Omni
								</span>
							{/if}
						</div>
						<div class="mt-0.5 flex flex-wrap gap-2" style="color: var(--c-muted)">
							{#if rep.recommended_revision}
								<span>Recommended rev: <strong style="color: var(--c-cyan)">{rep.recommended_revision}</strong></span>
							{/if}
							{#if recVar?.total_bytes}
								<span>Size: <strong style="color: var(--c-text)">{fmtBytes(recVar.total_bytes, 1)}</strong></span>
							{/if}
							{#if recVar?.has_engram}
								<span style="color: var(--c-violet)">Engram detected</span>
							{/if}
						</div>
					</div>

					{#if rep.fits_disk === true}
						<span class="inline-flex items-center gap-1 rounded-full px-2.5 py-0.5 font-semibold" style="background: color-mix(in srgb, var(--c-ok) 18%, transparent); color: var(--c-ok)">
							<CheckCircle2 class="h-3.5 w-3.5" /> Fits NVMe ({fmtBytes(ins.disk_free_bytes, 1)} free)
						</span>
					{:else if rep.fits_disk === false}
						<span class="inline-flex items-center gap-1 rounded-full px-2.5 py-0.5 font-semibold" style="background: color-mix(in srgb, var(--c-crimson) 18%, transparent); color: var(--c-crimson)">
							<AlertTriangle class="h-3.5 w-3.5" /> Exceeds free space
						</span>
					{/if}
				</div>

				<!-- Memory-aware Suggested Placement & Target Node Picker -->
				<div class="flex flex-wrap items-center gap-2 font-mono text-[11px]">
					{#if rep.suggested_tp}
						<span class="cockpit-pill px-2.5 py-0.5 font-semibold" style="color: var(--c-accent)">
							Suggested TP{rep.suggested_tp}
						</span>
					{/if}
					{#if allClusterNodes.length > 0}
						{@const isSingleGpu = rep.suggested_tp === 1}
						<span style="color: var(--c-muted)">
							{isSingleGpu ? 'Target Spark (1-GPU):' : 'Target Sparks:'}
						</span>
						{#each allClusterNodes as n (n)}
							{@const selected = inspectStageNodes.includes(n)}
							<button
								type="button"
								class="rounded-md border px-2 py-0.5 transition"
								style="
									background: {selected ? 'color-mix(in srgb, var(--c-accent) 18%, var(--c-surface))' : 'var(--c-surface)'};
									border-color: {selected ? 'var(--c-accent)' : 'var(--c-border)'};
									color: {selected ? 'var(--c-accent)' : 'var(--c-subtext)'};
								"
								onclick={() => toggleInspectStageNode(n, isSingleGpu)}
							>
								{n}
							</button>
						{/each}
						{#if rep.suggested_tp && inspectStageNodes.length !== rep.suggested_tp}
							<span
								class="rounded-md px-2 py-0.5 text-[10px]"
								style="background: color-mix(in srgb, var(--c-amber) 14%, var(--c-surface)); color: var(--c-amber)"
							>
								Selected {inspectStageNodes.length} Spark{inspectStageNodes.length === 1 ? '' : 's'} (core expects TP{rep.suggested_tp})
							</span>
						{/if}
					{:else if rep.suggested_nodes && rep.suggested_nodes.length > 0}
						<span class="rounded-md px-2 py-0.5" style="background: var(--c-surface); color: var(--c-text)">
							Nodes: {rep.suggested_nodes.join(', ')}
						</span>
					{/if}
					{#if rep.suggested_roce_flag}
						<span class="rounded-md px-2 py-0.5" style="background: var(--c-surface); color: var(--c-cyan)">
							{rep.suggested_roce_flag}
						</span>
					{/if}
				</div>

				{#if rep.storage_warning}
					<div class="flex items-start gap-1.5 text-[11px]" style="color: var(--c-amber)">
						<AlertTriangle class="mt-0.5 h-3.5 w-3.5 shrink-0" />
						<span>{rep.storage_warning}</span>
					</div>
				{/if}

				{#if rep.publisher_profile || rep.publisher_warning}
					<div
						class="space-y-1 rounded-xl border p-2.5 text-[11px]"
						style="background: color-mix(in srgb, var(--c-amber) 8%, var(--c-surface)); border-color: color-mix(in srgb, var(--c-amber) 45%, transparent)"
					>
						{#if rep.publisher_profile}
							<div class="flex flex-wrap items-center gap-2 font-mono" style="color: var(--c-text)">
								<ShieldAlert class="h-3.5 w-3.5 shrink-0" style="color: var(--c-amber)" />
								<span>Publisher: <strong>{rep.publisher_profile.name || rep.publisher_profile.namespace || 'third-party'}</strong></span>
								{#if rep.publisher_profile.branch}
									<span class="cockpit-pill px-2 py-0.5 text-[10px]" style="color: var(--c-cyan)">
										publisher.json on {rep.publisher_profile.branch}
									</span>
								{/if}
							</div>
						{/if}
						{#if rep.publisher_warning}
							<div style="color: var(--c-amber)">{rep.publisher_warning}</div>
						{/if}
					</div>
				{/if}

				<div class="flex flex-wrap gap-2 pt-1">
					<button
						type="button"
						class="inline-flex min-h-9 items-center gap-1.5 rounded-xl px-3.5 font-semibold transition hover:brightness-110"
						style="background: var(--c-accent); color: var(--c-bg)"
						onclick={() =>
							startDownload({
								repository: ins.repo.repository,
								revision: rep.recommended_revision || recVar?.revision || 'gb10',
								mode: 'flare',
								nodes: inspectStageNodes.length > 0 ? inspectStageNodes : rep.suggested_nodes
							})}
					>
						<Download class="h-3.5 w-3.5" />
						Stage to {inspectStageNodes.length === 1 ? inspectStageNodes[0] : 'Selected Sparks'}
					</button>

					<button
						type="button"
						class="inline-flex min-h-9 items-center gap-1.5 rounded-xl border px-3.5 font-medium transition hover:bg-white/5"
						style="border-color: var(--c-border); color: var(--c-text)"
						onclick={() =>
							startDownload({
								repository: ins.repo.repository,
								revision: rep.recommended_revision || recVar?.revision || 'gb10',
								mode: 'hf',
								target: 'cores'
							})}
					>
						<Download class="h-3.5 w-3.5" />
						Download to Local NVMe
					</button>

					<button
						type="button"
						class="inline-flex min-h-9 items-center gap-1.5 rounded-xl border px-3.5 font-medium transition hover:bg-white/5"
						style="border-color: var(--c-cyan); color: var(--c-cyan)"
						onclick={() => openInCommandBuilder(ins)}
					>
						<Terminal class="h-3.5 w-3.5" />
						Open in Command Builder
					</button>
				</div>
			</div>
		{/if}
	</section>

	<!-- Tabs + Search -->
	<div class="flex flex-wrap items-center justify-between gap-2">
		<div class="flex items-center gap-1 rounded-xl p-1 text-xs" style="background: var(--c-surface)">
			<button
				type="button"
				class="rounded-lg px-3 py-1.5 font-semibold transition"
				style="
					background: {tab === 'cores' ? 'var(--c-surface-alt)' : 'transparent'};
					color: {tab === 'cores' ? 'var(--c-accent)' : 'var(--c-muted)'};
				"
				onclick={() => (tab = 'cores')}
			>
				FLARE Cores ({coresData?.repos?.length ?? 0})
			</button>
			<button
				type="button"
				class="rounded-lg px-3 py-1.5 font-semibold transition"
				style="
					background: {tab === 'recipes' ? 'var(--c-surface-alt)' : 'transparent'};
					color: {tab === 'recipes' ? 'var(--c-accent)' : 'var(--c-muted)'};
				"
				onclick={() => (tab = 'recipes')}
			>
				Ignition Recipes ({recipesData?.recipes?.length ?? 0})
			</button>
			<button
				type="button"
				class="flex items-center gap-1.5 rounded-lg px-3 py-1.5 font-semibold transition"
				style="
					background: {tab === 'downloads' ? 'var(--c-surface-alt)' : 'transparent'};
					color: {tab === 'downloads' ? 'var(--c-accent)' : 'var(--c-muted)'};
				"
				onclick={() => (tab = 'downloads')}
			>
				<span>Storage &amp; Downloads</span>
				{#if dlRunning}
					<span class="h-2 w-2 animate-pulse rounded-full" style="background: var(--c-amber)"></span>
				{/if}
			</button>
		</div>

		{#if tab !== 'downloads'}
			<div class="relative w-full sm:w-64">
				<Search class="pointer-events-none absolute top-1/2 left-3 h-3.5 w-3.5 -translate-y-1/2" style="color: var(--c-muted)" />
				<input
					bind:value={search}
					placeholder="Filter {tab}…"
					class="min-h-9 w-full rounded-xl border pr-3 pl-8 text-xs outline-none"
					style="background: var(--c-surface); border-color: var(--c-border); color: var(--c-text)"
				/>
			</div>
		{/if}
	</div>

	<!-- TAB 1: FLARE Cores -->
	{#if tab === 'cores'}
		<div class="grid min-w-0 gap-3">
			{#each filteredCores as repo (repo.repository)}
				<article class="cockpit-card min-w-0 space-y-3 overflow-hidden p-3.5 sm:p-4">
					<div class="flex min-w-0 flex-wrap items-start justify-between gap-2">
						<div class="min-w-0 flex-1">
							<div class="flex min-w-0 flex-wrap items-center gap-1.5">
								<h2 class="min-w-0 break-all font-mono text-sm font-bold" style="color: var(--c-text)">
									{repo.repository}
								</h2>
								<span class="cockpit-pill shrink-0 px-2 py-0.5 text-[10px]" style="color: var(--c-muted)">
									{repo.source_name}
								</span>
								{#if repo.modality === 'diffusion'}
									<span class="shrink-0 rounded-full px-2 py-0.5 text-[10px] font-semibold uppercase" style="background: color-mix(in srgb, var(--c-violet) 18%, transparent); color: var(--c-violet)">
										Diffusion
									</span>
								{:else if repo.modality === 'omni'}
									<span class="shrink-0 rounded-full px-2 py-0.5 text-[10px] font-semibold uppercase" style="background: color-mix(in srgb, var(--c-cyan) 18%, transparent); color: var(--c-cyan)">
										Omni
									</span>
								{/if}
								{#if repo.gated}
									<span class="shrink-0 rounded px-1.5 py-0.5 text-[10px] font-semibold" style="background: color-mix(in srgb, var(--c-amber) 18%, transparent); color: var(--c-amber)">
										GATED
									</span>
								{/if}
							</div>
							{#if repo.base_model}
								<p class="mt-0.5 break-all text-xs" style="color: var(--c-muted)">Base: {repo.base_model}</p>
							{/if}
						</div>

						<button
							type="button"
							class="inline-flex min-h-9 shrink-0 items-center gap-1.5 rounded-xl border px-3 text-xs font-medium transition hover:bg-white/5"
							style="border-color: var(--c-accent); color: var(--c-accent)"
							onclick={() => runInspect(repo.repository)}
						>
							<Search class="h-3.5 w-3.5" />
							Inspect
						</button>
					</div>

					<div class="grid min-w-0 gap-2 sm:grid-cols-2">
						{#each repo.variants as v (v.revision)}
							<div
								class="flex min-w-0 flex-col justify-between gap-2 overflow-hidden rounded-xl border p-3 text-xs"
								style="
									background: var(--c-bg);
									border-color: {v.matches_cluster
									? 'color-mix(in srgb, var(--c-ok) 40%, transparent)'
									: 'color-mix(in srgb, var(--c-border) 35%, transparent)'};
								"
							>
								<div class="space-y-1">
									<div class="flex flex-wrap items-center gap-1.5">
										<span class="font-mono font-bold" style="color: var(--c-text)">{v.revision}</span>
										{#if v.matches_cluster}
											<span class="rounded-full px-2 py-0.5 text-[10px] font-semibold" style="background: color-mix(in srgb, var(--c-ok) 18%, transparent); color: var(--c-ok)">
												Matches {coresData?.cluster_platform ?? 'cluster'}
											</span>
										{/if}
										{#if v.total_bytes}
											<span class="tabular font-mono text-[11px]" style="color: var(--c-subtext)">
												{fmtBytes(v.total_bytes, 1)}
											</span>
										{/if}
										{#if v.has_engram}
											<span class="rounded px-1.5 py-0.5 font-mono text-[10px]" style="background: color-mix(in srgb, var(--c-violet) 18%, transparent); color: var(--c-violet)">
												ENGRAM
											</span>
										{/if}
									</div>

									{#if v.cached_on_nodes && v.cached_on_nodes.length > 0}
										<div class="font-mono text-[11px]" style="color: var(--c-ok)">
											Cached on: {v.cached_on_nodes.join(', ')}
										</div>
									{:else}
										<div class="text-[11px]" style="color: var(--c-muted)">
											Local status: {v.local_status}
										</div>
									{/if}
								</div>

								<div class="flex flex-wrap gap-1.5">
									<button
										type="button"
										class="inline-flex min-h-8 items-center gap-1 rounded-lg px-2.5 text-[11px] font-semibold transition hover:brightness-110"
										style="background: var(--c-accent); color: var(--c-bg)"
										onclick={() =>
											startDownload({
												repository: repo.repository,
												revision: v.revision,
												mode: 'hf',
												target: 'cores',
												dir_name: v.dir_name
											})}
									>
										<Download class="h-3 w-3" />
										Download
									</button>
									{#if v.local_status === 'up_to_date'}
										<button
											type="button"
											class="inline-flex min-h-8 items-center gap-1 rounded-lg border px-2.5 text-[11px] transition hover:bg-white/5"
											style="border-color: color-mix(in srgb, var(--c-crimson) 55%, transparent); color: var(--c-crimson)"
											onclick={() =>
												openDeleteModal({
													dir_name: v.dir_name,
													target: 'cores',
													label: `${repo.repository} (${v.revision})`
												})}
										>
											<Trash2 class="h-3 w-3" />
											Delete
										</button>
									{/if}
								</div>
							</div>
						{/each}
					</div>
				</article>
			{/each}
		</div>
	{:else if tab === 'recipes'}
		<!-- TAB 2: Ignition Recipes -->
		<div class="grid min-w-0 gap-3">
			{#each filteredRecipes as r (`${r.source_name}:${r.recipe}:${r.alias}`)}
				<article class="cockpit-card flex min-w-0 flex-col justify-between gap-3 overflow-hidden p-3.5 sm:flex-row sm:items-center sm:p-4">
					<div class="min-w-0 space-y-1">
						<div class="flex flex-wrap items-center gap-2">
							<h2 class="text-sm font-bold" style="color: var(--c-text)">{r.served_model_name}</h2>
							<span class="font-mono text-xs" style="color: var(--c-muted)">({r.alias})</span>
							{#if r.modality === 'diffusion'}
								<span class="rounded-full px-2 py-0.5 text-[10px] font-semibold uppercase" style="background: color-mix(in srgb, var(--c-violet) 18%, transparent); color: var(--c-violet)">
									Diffusion
								</span>
							{:else if r.modality === 'omni'}
								<span class="rounded-full px-2 py-0.5 text-[10px] font-semibold uppercase" style="background: color-mix(in srgb, var(--c-cyan) 18%, transparent); color: var(--c-cyan)">
									Omni
								</span>
							{/if}
							<span class="inline-flex items-center gap-1 rounded-full px-2 py-0.5 text-[10px] font-semibold uppercase" style={sourceBadgeStyle(r.source_kind)}>
								<GitBranch class="h-3 w-3" />
								{r.source_kind === 'main' && r.source_name !== 'main' ? r.source_name : r.source_kind}
							</span>
							<span
								class="rounded-full px-2 py-0.5 text-[10px] font-semibold uppercase"
								style="
									background: {r.local_status === 'up_to_date'
									? 'color-mix(in srgb, var(--c-ok) 18%, transparent)'
									: r.local_status === 'update_available'
										? 'color-mix(in srgb, var(--c-amber) 18%, transparent)'
										: 'var(--c-bg)'};
									color: {r.local_status === 'up_to_date'
									? 'var(--c-ok)'
									: r.local_status === 'update_available'
										? 'var(--c-amber)'
										: 'var(--c-muted)'};
								"
							>
								{r.local_status.replaceAll('_', ' ')}
							</span>
						</div>
						<div class="flex flex-wrap gap-3 font-mono text-[11px]" style="color: var(--c-muted)">
							<span>{r.repository}@{r.revision}</span>
							{#if r.stored_bytes}<span>{fmtBytes(r.stored_bytes, 1)}</span>{/if}
							{#if r.tp_sizes.length > 0}<span>TP {r.tp_sizes.join('/')}</span>{/if}
							{#if r.has_engram}<span style="color: var(--c-violet)">Engram</span>{/if}
						</div>
						{#if r.export_command}
							<div class="flex flex-wrap items-center gap-1.5 pt-0.5 font-mono text-[11px]" style="color: var(--c-subtext)">
								<code class="rounded px-1.5 py-0.5" style="background: var(--c-bg); color: var(--c-cyan)">{r.export_command}</code>
								<button
									type="button"
									class="inline-flex items-center gap-1 rounded border px-1.5 py-0.5 text-[10px] transition hover:bg-white/5"
									style="border-color: var(--c-border); color: var(--c-muted)"
									onclick={() => copyCommand(r.export_command ?? '')}
								>
									<Copy class="h-3 w-3" /> Copy export
								</button>
							</div>
						{/if}
					</div>

					<div class="flex shrink-0 flex-wrap items-center gap-2">
						<button
							type="button"
							class="inline-flex min-h-9 items-center gap-1.5 rounded-xl px-3.5 text-xs font-semibold transition hover:brightness-110"
							style="background: var(--c-accent); color: var(--c-bg)"
							onclick={() =>
								startDownload({
									repository: r.repository,
									revision: r.revision,
									mode: 'hf',
									target: 'models',
									dir_name: r.dir_name
								})}
						>
							<Download class="h-3.5 w-3.5" />
							{r.local_status === 'update_available' ? 'Update' : 'Download'}
						</button>

						{#if r.local_status !== 'not_downloaded'}
							<button
								type="button"
								class="inline-flex min-h-9 items-center gap-1 rounded-xl border px-3 text-xs transition hover:bg-white/5"
								style="border-color: color-mix(in srgb, var(--c-crimson) 55%, transparent); color: var(--c-crimson)"
								onclick={() =>
									openDeleteModal({
										dir_name: r.dir_name,
										target: 'models',
										label: r.served_model_name
									})}
							>
								<Trash2 class="h-3.5 w-3.5" />
								Delete
							</button>
						{/if}
					</div>
				</article>
			{/each}
		</div>
	{:else}
		<!-- TAB 3: Two-Tier Storage & Active Downloads -->
		<div class="grid grid-cols-1 gap-4 lg:grid-cols-2">
			<section class="cockpit-card space-y-2 p-4">
				<div class="flex items-center justify-between text-xs font-bold uppercase" style="color: var(--c-cyan)">
					<span class="inline-flex items-center gap-1.5">
						<Database class="h-3.5 w-3.5" />
						Cold Storage (Ignition Checkpoints)
					</span>
					<span class="font-mono" style="color: var(--c-muted)">
						{recipesData?.is_network_fs ? 'NFS / Network' : 'Local'}
					</span>
				</div>
				<div class="font-mono text-xs" style="color: var(--c-text)">
					{recipesData?.models_dir ?? '/mnt/models'}
				</div>
				<div class="tabular font-mono text-sm font-semibold" style="color: var(--c-ok)">
					{fmtBytes(recipesData?.disk_free_bytes, 1)} free
					{#if recipesData?.disk_total_bytes}
						<span class="text-xs font-normal" style="color: var(--c-muted)">
							/ {fmtBytes(recipesData.disk_total_bytes, 1)} total
						</span>
					{/if}
				</div>
			</section>

			<section class="cockpit-card space-y-2 p-4">
				<div class="flex items-center justify-between text-xs font-bold uppercase" style="color: var(--c-accent)">
					<span class="inline-flex items-center gap-1.5">
						<HardDrive class="h-3.5 w-3.5" />
						Hot Local NVMe (FLARE Cores)
					</span>
					<span class="font-mono" style="color: var(--c-muted)">
						{coresData?.is_network_fs ? 'Network' : 'Local NVMe'}
					</span>
				</div>
				<div class="font-mono text-xs" style="color: var(--c-text)">
					{coresData?.cores_dir ?? '~/.cache/flare/cores'}
				</div>
				<div class="tabular font-mono text-sm font-semibold" style="color: var(--c-ok)">
					{fmtBytes(coresData?.disk_free_bytes, 1)} free
					{#if coresData?.disk_total_bytes}
						<span class="text-xs font-normal" style="color: var(--c-muted)">
							/ {fmtBytes(coresData.disk_total_bytes, 1)} total
						</span>
					{/if}
				</div>
			</section>
		</div>

		<!-- Inventory Health & Content-Addressed Fingerprints -->
		{#if invDiag && hasDiagFindings}
			<section class="cockpit-card space-y-3 p-4">
				<div class="flex flex-wrap items-center justify-between gap-2 text-xs">
					<div class="flex items-center gap-2 font-bold uppercase" style="color: var(--c-text)">
						{#if invDiag.summary.cross_node_mismatches > 0 || invDiag.summary.incomplete_items > 0}
							<AlertTriangle class="h-3.5 w-3.5" style="color: var(--c-amber)" />
						{:else}
							<CheckCircle2 class="h-3.5 w-3.5" style="color: var(--c-ok)" />
						{/if}
						<span>Core Fingerprints &amp; Integrity Diagnostics</span>
					</div>
					<div class="flex flex-wrap items-center gap-2 font-mono text-[11px]">
						{#if invDiag.summary.cross_node_mismatches > 0}
							<span
								class="cockpit-pill px-2 py-0.5 font-semibold"
								style="background: color-mix(in srgb, var(--c-crimson) 18%, transparent); color: var(--c-crimson)"
							>
								{invDiag.summary.cross_node_mismatches} cross-Spark mismatch{invDiag.summary.cross_node_mismatches === 1 ? '' : 'es'}
							</span>
						{/if}
						{#if invDiag.summary.incomplete_items > 0}
							<span
								class="cockpit-pill px-2 py-0.5 font-semibold"
								style="background: color-mix(in srgb, var(--c-amber) 18%, transparent); color: var(--c-amber)"
							>
								{invDiag.summary.incomplete_items} incomplete
							</span>
						{/if}
						{#if invDiag.summary.reclaimable_bytes > 0}
							<span
								class="cockpit-pill px-2 py-0.5 font-semibold"
								style="background: color-mix(in srgb, var(--c-cyan) 16%, transparent); color: var(--c-cyan)"
							>
								{fmtBytes(invDiag.summary.reclaimable_bytes, 1)} reclaimable
							</span>
						{/if}
						{#if invDiag.summary.cold_hot_mirrors > 0}
							<span class="cockpit-pill px-2 py-0.5" style="color: var(--c-ok)">
								{invDiag.summary.cold_hot_mirrors} backed up in cold
							</span>
						{/if}
					</div>
				</div>

				{#if invDiag.cross_node_mismatches.length > 0}
					<div class="space-y-1.5">
						{#each invDiag.cross_node_mismatches as m (m.core)}
							<div
								class="rounded-xl border px-3 py-2 text-xs"
								style="background: color-mix(in srgb, var(--c-crimson) 8%, var(--c-bg)); border-color: color-mix(in srgb, var(--c-crimson) 40%, transparent)"
							>
								<div class="flex flex-wrap items-center justify-between gap-2 font-mono font-semibold" style="color: var(--c-crimson)">
									<span>Mismatch: {m.display_name}</span>
									<span class="text-[11px]" style="color: var(--c-muted)">{m.nodes.join(', ')}</span>
								</div>
								<div class="mt-0.5 text-[11px]" style="color: var(--c-subtext)">
									{m.reasons.join(' · ')}
								</div>
							</div>
						{/each}
					</div>
				{/if}

				{#if invDiag.incomplete.length > 0}
					<div class="space-y-1.5">
						{#each invDiag.incomplete as inc, idx (idx)}
							<div
								class="rounded-xl border px-3 py-2 text-xs"
								style="background: color-mix(in srgb, var(--c-amber) 8%, var(--c-bg)); border-color: color-mix(in srgb, var(--c-amber) 40%, transparent)"
							>
								<div class="flex flex-wrap items-center justify-between gap-2 font-mono">
									<span class="font-semibold" style="color: var(--c-amber)">
										{inc.downloading ? 'Downloading:' : 'Incomplete:'}
										{inc.dir_name ?? inc.display_name ?? inc.core}
									</span>
									<span class="text-[11px]" style="color: var(--c-muted)">
										{inc.tier}{inc.node ? ` · ${inc.node}` : ''}
									</span>
								</div>
								<div class="mt-0.5 text-[11px]" style="color: var(--c-subtext)">
									{inc.reasons.join(' · ')}
								</div>
							</div>
						{/each}
					</div>
				{/if}

				{#if invDiag.duplicates.length > 0}
					<div class="space-y-1.5">
						{#each invDiag.duplicates as dup, idx (idx)}
							<div
								class="rounded-xl border px-3 py-2 text-xs"
								style="background: var(--c-bg); border-color: color-mix(in srgb, var(--c-border) 40%, transparent)"
							>
								<div class="flex flex-wrap items-center justify-between gap-2">
									<span
										class="font-mono text-[11px] font-semibold"
										style="color: {dup.kind === 'cold_hot_mirror' ? 'var(--c-ok)' : 'var(--c-cyan)'}"
									>
										{#if dup.kind === 'redundant_local'}
											Duplicate local copy ({fmtBytes(dup.reclaimable_bytes, 1)} reclaimable)
										{:else if dup.kind === 'staged_also_in_orbit'}
											Staged copy already cached in Orbit ({fmtBytes(dup.reclaimable_bytes, 1)} reclaimable)
										{:else}
											Verified cold ↔ hot backup
										{/if}
									</span>
									{#if dup.fingerprint || dup.shard_fingerprint}
										<span class="font-mono text-[10px]" style="color: var(--c-muted)">
											fp:{(dup.fingerprint ?? dup.shard_fingerprint ?? '').slice(0, 12)}
										</span>
									{/if}
								</div>
								<div class="mt-1 flex flex-wrap gap-1.5 font-mono text-[11px]" style="color: var(--c-subtext)">
									{#each dup.copies as cp, cIdx (cIdx)}
										<span class="cockpit-pill px-2 py-0.5">
											{cp.tier}: {cp.dir_name ?? cp.display_name ?? cp.core}{#if cp.nodes?.length} ({cp.nodes.join(',')}){/if}
										</span>
									{/each}
								</div>
							</div>
						{/each}
					</div>
				{/if}
			</section>
		{/if}

		<!-- Controller Local NVMe Cores — Offload / Relocate to Peer Spark or Cold NFS -->
		{#if (inventoryData?.local_cores_dir?.items?.length ?? 0) > 0}
			<section class="cockpit-card space-y-3 p-4">
				<div class="flex flex-wrap items-center justify-between gap-2 text-xs">
					<div class="flex items-center gap-2 font-bold uppercase" style="color: var(--c-accent)">
						<ArrowRightLeft class="h-3.5 w-3.5" />
						Controller NVMe Cores — Move / Offload off Rank 0
					</div>
					<div class="flex flex-wrap items-center gap-3">
						<select
							bind:value={relocateNode}
							class="min-h-8 rounded-lg border px-2 font-mono text-xs outline-none"
							style="background: var(--c-bg); border-color: var(--c-border); color: var(--c-text)"
							aria-label="Target Spark node"
						>
							{#each cluster.sortedNodes.map(([n]) => n) as n (n)}
								<option value={n}>{n}</option>
							{/each}
						</select>
						<label class="flex cursor-pointer items-center gap-1.5 select-none" style="color: var(--c-muted)">
							<input type="checkbox" bind:checked={relocateDeleteSrc} class="accent-[var(--c-accent)]" />
							<span>Free rank-0 copy after move</span>
						</label>
					</div>
				</div>

				<div class="space-y-2">
					{#each inventoryData?.local_cores_dir?.items ?? [] as item (item.dir_name)}
						<div
							class="flex flex-col justify-between gap-2 rounded-xl border p-3 text-xs sm:flex-row sm:items-center"
							style="background: var(--c-bg); border-color: color-mix(in srgb, var(--c-border) 35%, transparent)"
						>
							<div class="min-w-0">
								<div class="flex flex-wrap items-center gap-2">
									<span class="break-all font-mono font-semibold" style="color: var(--c-text)">
										{item.dir_name}
									</span>
									{#if item.fingerprint}
										<span class="cockpit-pill px-1.5 py-0.5 font-mono text-[10px]" style="color: var(--c-muted)">
											fp:{item.fingerprint.slice(0, 10)}
										</span>
									{:else if item.scan_truncated}
										<span
											class="cockpit-pill px-1.5 py-0.5 font-mono text-[10px]"
											style="color: var(--c-muted)"
											title="Directory exceeded scan depth or entry cap; fingerprint omitted"
										>
											scan truncated
										</span>
									{/if}
									{#if item.incomplete}
										<span
											class="cockpit-pill px-1.5 py-0.5 font-mono text-[10px] font-semibold"
											style="background: color-mix(in srgb, var(--c-amber) 18%, transparent); color: var(--c-amber)"
										>
											{item.downloading ? 'downloading' : 'incomplete'}
										</span>
									{/if}
								</div>
								<div class="font-mono text-[11px]" style="color: var(--c-muted)">
									{item.bytes ? fmtBytes(item.bytes, 1) : '—'} · {item.path}
								</div>
							</div>
							<div class="flex shrink-0 flex-wrap gap-1.5">
								<button
									type="button"
									disabled={relocatingDir === item.dir_name || !relocateNode}
									class="inline-flex min-h-8 items-center gap-1 rounded-lg border px-2.5 text-[11px] font-medium transition hover:bg-white/5 disabled:opacity-45"
									style="border-color: var(--c-cyan); color: var(--c-cyan)"
									onclick={() => openRelocateModal(item.dir_name, 'node')}
								>
									Move to {relocateNode || 'peer'}
								</button>
								<button
									type="button"
									disabled={relocatingDir === item.dir_name}
									class="inline-flex min-h-8 items-center gap-1 rounded-lg border px-2.5 text-[11px] font-medium transition hover:bg-white/5 disabled:opacity-45"
									style="border-color: var(--c-border); color: var(--c-subtext)"
									onclick={() => openRelocateModal(item.dir_name, 'cold_storage')}
								>
									Archive to NFS
								</button>
							</div>
						</div>
					{/each}
				</div>
			</section>
		{/if}

		<!-- Active Download / Push Job -->
		<section class="cockpit-card overflow-hidden">
			<div
				class="flex flex-wrap items-center justify-between gap-2 border-b px-4 py-3 text-xs"
				style="border-color: color-mix(in srgb, var(--c-border) 40%, transparent)"
			>
				<div class="flex items-center gap-2 font-semibold">
					<Download class="h-4 w-4" style="color: var(--c-accent)" />
					<span>Active Download / Push</span>
					{#if currentDl}
						<span class="cockpit-pill px-2 py-0.5 font-mono text-[11px]" style="color: var(--c-cyan)">
							{currentDl.mode} · {currentDl.state}
						</span>
					{/if}
				</div>
				{#if dlRunning}
					<button
						type="button"
						class="inline-flex min-h-8 items-center gap-1 rounded-lg border px-2.5 text-xs font-semibold"
						style="border-color: var(--c-crimson); color: var(--c-crimson)"
						onclick={cancelDownload}
					>
						<Square class="h-3 w-3" /> Cancel
					</button>
				{/if}
			</div>

			{#if currentDl}
				<div
					bind:this={dlLogEl}
					class="max-h-64 overflow-y-auto p-3.5 font-mono text-[11.5px] leading-relaxed"
					style="background: var(--c-bg); color: var(--c-subtext)"
				>
					{#each currentDl.log ?? [] as line, i (i)}
						<div class="py-0.5 break-all whitespace-pre-wrap">{line}</div>
					{/each}
				</div>
			{:else}
				<p class="p-6 text-center text-xs" style="color: var(--c-muted)">
					No active downloads. Start one from the FLARE Cores or Ignition Recipes tab.
				</p>
			{/if}
		</section>
	{/if}
</div>

<!-- Confirm Delete Modal (with dry-run preview) -->
{#if deleteTarget}
	<div
		class="fixed inset-0 z-50 flex items-end justify-center bg-black/70 p-0 backdrop-blur-[2px] sm:items-center sm:p-4"
		role="dialog"
		aria-modal="true"
	>
		<button type="button" class="fixed inset-0 cursor-default" aria-label="Close" onclick={closeDeleteModal}></button>
		<div class="cockpit-card relative z-10 w-full rounded-t-2xl p-5 sm:max-w-lg sm:rounded-xl">
			<h2 class="text-base font-bold" style="color: var(--c-text)">Delete {deleteTarget.label}?</h2>
			<p class="mt-2 text-xs leading-relaxed" style="color: var(--c-subtext)">
				This permanently removes <code class="font-mono">{deleteTarget.dir_name}</code> from
				<code class="font-mono">{deleteTarget.target === 'cores' ? 'cores_dir' : 'models_dir'}</code>.
			</p>

			{#if deletePreviewLoading}
				<div class="mt-3 rounded-xl border p-3 font-mono text-[11px]" style="background: var(--c-bg); border-color: var(--c-border); color: var(--c-muted)">
					Running dry-run preview…
				</div>
			{:else if deletePreviewError}
				<div
					class="mt-3 rounded-xl border p-3 text-xs"
					style="background: color-mix(in srgb, var(--c-crimson) 10%, var(--c-bg)); border-color: color-mix(in srgb, var(--c-crimson) 45%, transparent); color: var(--c-crimson)"
				>
					Blocked: {deletePreviewError}
				</div>
			{:else if deletePreview}
				<div
					class="mt-3 space-y-2 rounded-xl border p-3 font-mono text-[11px]"
					style="background: var(--c-bg); border-color: color-mix(in srgb, var(--c-border) 50%, transparent)"
				>
					<div class="flex flex-wrap items-center justify-between gap-2">
						<span style="color: var(--c-muted)">Dry-run preview</span>
						<span class="font-semibold" style="color: var(--c-ok)">
							Frees {fmtBytes(deletePreview.would_free_bytes, 1)} ({deletePreview.file_count} file{deletePreview.file_count === 1 ? '' : 's'})
						</span>
					</div>
					<div class="break-all" style="color: var(--c-text)">{deletePreview.path}</div>
					{#if deletePreview.fingerprint}
						<div style="color: var(--c-muted)">fp:{deletePreview.fingerprint.slice(0, 16)}</div>
					{/if}
					{#if deletePreview.sample_files.length > 0}
						<div class="flex flex-wrap gap-1 pt-0.5">
							{#each deletePreview.sample_files as f (f)}
								<span class="cockpit-pill px-1.5 py-0.5 text-[10px]" style="color: var(--c-subtext)">{f}</span>
							{/each}
						</div>
					{/if}
					{#if deletePreview.warnings.length > 0}
						<div
							class="rounded-lg border px-2.5 py-1.5 font-sans text-[11px]"
							style="background: color-mix(in srgb, var(--c-amber) 10%, transparent); border-color: color-mix(in srgb, var(--c-amber) 40%, transparent); color: var(--c-amber)"
						>
							{deletePreview.warnings.join(' · ')}
						</div>
					{/if}
				</div>
			{/if}

			<div class="pb-safe mt-5 flex justify-end gap-2">
				<button
					type="button"
					class="min-h-10 rounded-xl border px-4 text-xs font-medium"
					style="border-color: var(--c-border); color: var(--c-subtext)"
					onclick={closeDeleteModal}
				>
					Cancel
				</button>
				<button
					type="button"
					disabled={deleting || deletePreviewLoading || Boolean(deletePreviewError)}
					class="min-h-10 rounded-xl px-4 text-xs font-semibold disabled:opacity-45"
					style="background: var(--c-crimson); color: #fff"
					onclick={confirmDelete}
				>
					{deleting ? 'Deleting…' : 'Confirm Delete'}
				</button>
			</div>
		</div>
	</div>
{/if}

<!-- Confirm Relocate Modal (with dry-run preview) -->
{#if relocateTarget}
	<div
		class="fixed inset-0 z-50 flex items-end justify-center bg-black/70 p-0 backdrop-blur-[2px] sm:items-center sm:p-4"
		role="dialog"
		aria-modal="true"
	>
		<button type="button" class="fixed inset-0 cursor-default" aria-label="Close" onclick={closeRelocateModal}></button>
		<div class="cockpit-card relative z-10 w-full rounded-t-2xl p-5 sm:max-w-lg sm:rounded-xl">
			<h2 class="text-base font-bold" style="color: var(--c-text)">
				{relocateTarget.destination === 'cold_storage'
					? `Archive ${relocateTarget.dir_name} to NFS?`
					: `Move ${relocateTarget.dir_name} to ${relocateTarget.target_node}?`}
			</h2>
			<p class="mt-2 text-xs leading-relaxed" style="color: var(--c-subtext)">
				{relocateTarget.delete_source
					? 'Transfers the core directory and removes the rank-0 source copy after verification.'
					: 'Copies the core directory while keeping the rank-0 source copy intact.'}
			</p>

			{#if relocatePreviewLoading}
				<div class="mt-3 rounded-xl border p-3 font-mono text-[11px]" style="background: var(--c-bg); border-color: var(--c-border); color: var(--c-muted)">
					Running dry-run preview…
				</div>
			{:else if relocatePreviewError}
				<div
					class="mt-3 rounded-xl border p-3 text-xs"
					style="background: color-mix(in srgb, var(--c-crimson) 10%, var(--c-bg)); border-color: color-mix(in srgb, var(--c-crimson) 45%, transparent); color: var(--c-crimson)"
				>
					Blocked: {relocatePreviewError}
				</div>
			{:else if relocatePreview}
				<div
					class="mt-3 space-y-2 rounded-xl border p-3 font-mono text-[11px]"
					style="background: var(--c-bg); border-color: color-mix(in srgb, var(--c-border) 50%, transparent)"
				>
					<div class="flex flex-wrap items-center justify-between gap-2">
						<span style="color: var(--c-muted)">Dry-run preview</span>
						<span class="font-semibold" style="color: var(--c-cyan)">
							Transfer {fmtBytes(relocatePreview.transfer_bytes, 1)} ({relocatePreview.file_count} file{relocatePreview.file_count === 1 ? '' : 's'})
						</span>
					</div>
					<div class="break-all" style="color: var(--c-subtext)">
						From: <span style="color: var(--c-text)">{relocatePreview.source_path}</span>
					</div>
					<div class="break-all" style="color: var(--c-subtext)">
						To: <span style="color: var(--c-text)">{relocatePreview.dest_path ?? relocatePreview.new_core_ref}</span>
					</div>
					{#if relocatePreview.would_free_source_bytes > 0}
						<div style="color: var(--c-ok)">
							Frees on rank-0: {fmtBytes(relocatePreview.would_free_source_bytes, 1)}
						</div>
					{/if}
					{#if relocatePreview.dest_free_bytes != null}
						<div style="color: var(--c-muted)">
							Destination free space: {fmtBytes(relocatePreview.dest_free_bytes, 1)}
						</div>
					{/if}
					{#if (relocatePreview.commands?.length ?? 0) > 0}
						<div class="space-y-1 pt-1">
							{#each relocatePreview.commands ?? [] as cmd, i (i)}
								<div class="rounded-lg px-2 py-1 text-[10px] break-all" style="background: var(--c-surface-alt); color: var(--c-subtext)">
									$ {cmd}
								</div>
							{/each}
						</div>
					{/if}
					{#if (relocatePreview.warnings?.length ?? 0) > 0}
						<div
							class="rounded-lg border px-2.5 py-1.5 font-sans text-[11px]"
							style="background: color-mix(in srgb, var(--c-amber) 10%, transparent); border-color: color-mix(in srgb, var(--c-amber) 40%, transparent); color: var(--c-amber)"
						>
							{(relocatePreview.warnings ?? []).join(' · ')}
						</div>
					{/if}
				</div>
			{/if}

			<div class="pb-safe mt-5 flex justify-end gap-2">
				<button
					type="button"
					class="min-h-10 rounded-xl border px-4 text-xs font-medium"
					style="border-color: var(--c-border); color: var(--c-subtext)"
					onclick={closeRelocateModal}
				>
					Cancel
				</button>
				<button
					type="button"
					disabled={relocatingDir !== null || relocatePreviewLoading || Boolean(relocatePreviewError)}
					class="min-h-10 rounded-xl px-4 text-xs font-semibold disabled:opacity-45"
					style="background: var(--c-accent); color: var(--c-bg)"
					onclick={confirmRelocate}
				>
					{relocatingDir !== null
						? 'Transferring…'
						: relocateTarget.destination === 'cold_storage'
							? 'Confirm Archive'
							: 'Confirm Move'}
				</button>
			</div>
		</div>
	</div>
{/if}
