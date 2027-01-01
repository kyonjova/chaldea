<script lang="ts">
	import { onDestroy, onMount } from 'svelte';
	import { page } from '$app/state';
	import { afterNavigate } from '$app/navigation';
	import { Flame, RefreshCw, Search } from '@lucide/svelte';
	import { apiGet, apiPost, fetchJsonOrNull } from '$lib/api';
	import ModalShell from '$lib/components/ModalShell.svelte';
	import PaginationBar from '$lib/components/PaginationBar.svelte';
	import CoreInspectorCard, {
		type DownloadRequest
	} from '$lib/components/catalog/CoreInspectorCard.svelte';
	import CoresTab from '$lib/components/catalog/CoresTab.svelte';
	import DownloadsStorageTab from '$lib/components/catalog/DownloadsStorageTab.svelte';
	import HubSearchDrawer from '$lib/components/catalog/HubSearchDrawer.svelte';
	import IgniteCoreModal from '$lib/components/catalog/IgniteCoreModal.svelte';
	import IgnitionValidatorCard from '$lib/components/catalog/IgnitionValidatorCard.svelte';
	import RecipesTab from '$lib/components/catalog/RecipesTab.svelte';
	import { canStageDirectly } from '$lib/coreStatus';
	import { fmtBytes } from '$lib/format';
	import { subscribeMultiJobStream, type SseHandle } from '$lib/sse';
	import { cluster } from '$lib/stores/cluster.svelte';
	import type {
		CoreCatalogResponse,
		CoreInspectResponse,
		DeleteDryRunPreview,
		DownloadJob,
		IgnitionJob,
		IgnitionNodeCandidate,
		IgnitionStatusResponse,
		IgnitionValidateResponse,
		RecipeCatalogItem,
		RecipeCatalogResponse,
		RelocateDryRunPreview,
		StorageInventoryResponse
	} from '$lib/types';

	let tab = $state<'cores' | 'recipes' | 'downloads'>('cores');
	let search = $state('');
	let coreFilter = $state<'all' | 'matches' | 'local' | 'media'>('all');
	let coreSort = $state<'default' | 'name' | 'size_desc' | 'size_asc'>('default');
	let corePage = $state(1);
	let corePageSize = $state(12);
	let recipeFilter = $state<'all' | 'downloaded' | 'updates' | 'forks' | 'media'>('all');
	let recipeSort = $state<'name' | 'status' | 'vram_desc' | 'disk_desc'>('name');
	let recipePage = $state(1);
	let recipePageSize = $state(15);
	let coresData = $state<CoreCatalogResponse | null>(null);
	let recipesData = $state<RecipeCatalogResponse | null>(null);
	let ignitionData = $state<IgnitionStatusResponse | null>(null);
	let inventoryData = $state<StorageInventoryResponse | null>(null);
	let loading = $state(true);
	let igniteOpen = $state(false);
	let igniteRecipe = $state<RecipeCatalogItem | null>(null);
	let igniteValidated = $state<IgnitionValidateResponse | null>(null);
	let selectedRelocateNode = $state<string>('');
	let relocateDeleteSrc = $state<boolean>(true);
	let relocatingDir = $state<string | null>(null);
	let inspector = $state<ReturnType<typeof CoreInspectorCard> | null>(null);
	let inspectorEl = $state<HTMLDivElement | null>(null);
	let hubSearchOpen = $state(false);

	let allClusterNodes = $derived(cluster.sortedNodes.map(([n]) => n));
	let controllerNodeNames = $derived(
		new Set((ignitionData?.nodes ?? []).filter((n) => n.is_controller).map((n) => n.name))
	);
	let peerClusterNodes = $derived.by(() => {
		const ignNodes = ignitionData?.nodes ?? [];
		if (ignNodes.length > 0 && controllerNodeNames.size > 0) {
			if (allClusterNodes.length > 0) {
				return allClusterNodes.filter((n) => !controllerNodeNames.has(n));
			}
			return ignNodes.filter((n) => !n.is_controller).map((n) => n.name);
		}
		if (loading && !ignitionData) return [];
		return allClusterNodes;
	});
	let effectiveRelocateNode = $derived(
		selectedRelocateNode && peerClusterNodes.includes(selectedRelocateNode)
			? selectedRelocateNode
			: (peerClusterNodes[0] ?? '')
	);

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

	let ignEs: SseHandle | null = null;
	let showDlRawLog = $state(false);

	let currentDl = $derived(cluster.activeDownload);
	let dlRunning = $derived(currentDl?.state === 'running');

	// Refresh catalog history/state once per completed download (toast handled by cluster store).
	let seenDownloadFinishSeq = cluster.downloadFinishSeq;
	$effect(() => {
		const finishedSeq = cluster.downloadFinishSeq;
		if (finishedSeq !== seenDownloadFinishSeq) {
			seenDownloadFinishSeq = finishedSeq;
			void loadAll(false, false);
		}
	});
	let activeIgns = $derived(
		(ignitionData?.active ?? (ignitionData?.current?.state === 'running' ? [ignitionData.current] : [])).filter(
			(j) => j.state === 'running'
		)
	);
	let recentIgns = $derived.by(() => {
		const out: IgnitionJob[] = [];
		const seen = new Set<number>();
		for (const j of ignitionData?.history ?? []) {
			if (!seen.has(j.id)) {
				seen.add(j.id);
				out.push(j);
			}
		}
		if (ignitionData?.current && !seen.has(ignitionData.current.id)) {
			out.unshift(ignitionData.current);
		}
		return out;
	});
	let ignRunning = $derived(activeIgns.length > 0);

	let filteredCores = $derived.by(() => {
		const q = search.trim().toLowerCase();
		const list = (coresData?.repos ?? []).filter((r) => {
			if (coreFilter === 'matches' && !r.variants.some((v) => v.matches_cluster)) return false;
			if (
				coreFilter === 'local' &&
				!r.variants.some(
					(v) => v.local_status !== 'not_downloaded' || (v.cached_on_nodes?.length ?? 0) > 0
				)
			) {
				return false;
			}
			if (coreFilter === 'media' && r.modality !== 'diffusion' && r.modality !== 'omni') {
				return false;
			}
			if (!q) return true;
			return (
				r.repository.toLowerCase().includes(q) ||
				(r.base_model ?? '').toLowerCase().includes(q) ||
				r.source_name.toLowerCase().includes(q)
			);
		});
		if (coreSort === 'default') return list;
		const sorted = [...list];
		const maxBytes = (r: CoreCatalogResponse['repos'][number]) =>
			Math.max(0, ...r.variants.map((v) => v.total_bytes ?? 0));
		sorted.sort((a, b) => {
			if (coreSort === 'name') return a.repository.localeCompare(b.repository);
			if (coreSort === 'size_desc') {
				return maxBytes(b) - maxBytes(a) || a.repository.localeCompare(b.repository);
			}
			return maxBytes(a) - maxBytes(b) || a.repository.localeCompare(b.repository);
		});
		return sorted;
	});

	let pagedCores = $derived.by(() => {
		const totalPages = Math.max(1, Math.ceil(filteredCores.length / Math.max(1, corePageSize)));
		const clamped = Math.min(Math.max(1, corePage), totalPages);
		const start = (clamped - 1) * corePageSize;
		return filteredCores.slice(start, start + corePageSize);
	});

	let filteredRecipes = $derived.by(() => {
		const q = search.trim().toLowerCase();
		const list = (recipesData?.recipes ?? []).filter((r) => {
			if (recipeFilter === 'downloaded' && r.local_status === 'not_downloaded') return false;
			if (recipeFilter === 'updates' && r.local_status !== 'update_available') return false;
			if (recipeFilter === 'forks' && r.source_kind === 'main') return false;
			if (recipeFilter === 'media' && r.modality !== 'diffusion' && r.modality !== 'omni') {
				return false;
			}
			if (!q) return true;
			return (
				r.alias.toLowerCase().includes(q) ||
				r.served_model_name.toLowerCase().includes(q) ||
				r.repository.toLowerCase().includes(q)
			);
		});
		const sorted = [...list];
		const statusRank = (s: RecipeCatalogItem['local_status']) =>
			s === 'up_to_date' ? 0 : s === 'update_available' ? 1 : 2;
		sorted.sort((a, b) => {
			if (recipeSort === 'status') {
				return (
					statusRank(a.local_status) - statusRank(b.local_status) ||
					a.served_model_name.localeCompare(b.served_model_name)
				);
			}
			if (recipeSort === 'vram_desc') {
				return (b.device_bytes ?? 0) - (a.device_bytes ?? 0) || a.served_model_name.localeCompare(b.served_model_name);
			}
			if (recipeSort === 'disk_desc') {
				return (b.stored_bytes ?? 0) - (a.stored_bytes ?? 0) || a.served_model_name.localeCompare(b.served_model_name);
			}
			return a.served_model_name.localeCompare(b.served_model_name);
		});
		return sorted;
	});

	let pagedRecipes = $derived.by(() => {
		const totalPages = Math.max(1, Math.ceil(filteredRecipes.length / Math.max(1, recipePageSize)));
		const clamped = Math.min(Math.max(1, recipePage), totalPages);
		const start = (clamped - 1) * recipePageSize;
		return filteredRecipes.slice(start, start + recipePageSize);
	});

	$effect(() => {
		void search;
		void coreFilter;
		void coreSort;
		corePage = 1;
	});

	$effect(() => {
		void search;
		void recipeFilter;
		void recipeSort;
		recipePage = 1;
	});

	function syncTabFromUrl() {
		const wanted = page.url.searchParams.get('tab');
		if (wanted === 'downloads' || wanted === 'cores' || wanted === 'recipes') tab = wanted;
	}

	afterNavigate(() => syncTabFromUrl());

	onMount(() => {
		void loadAll(false);
		connectIgnitionStream();
	});

	onDestroy(() => {
		ignEs?.close();
		ignEs = null;
	});

	let ignRefreshSeq = 0;

	function applyIgnitionSnapshot(fresh: IgnitionStatusResponse) {
		const prevActiveById = new Map((ignitionData?.active ?? []).map((j) => [j.id, j]));
		const mergedActive = (fresh.active ?? []).map((job) => {
			const prev = prevActiveById.get(job.id);
			if (prev && prev.state === 'running' && (prev.log?.length ?? 0) > (job.log?.length ?? 0)) {
				return { ...job, log: prev.log };
			}
			return job;
		});
		const mergedCurrent =
			fresh.current && fresh.current.state === 'running'
				? (mergedActive.find((j) => j.id === fresh.current?.id) ?? fresh.current)
				: fresh.current;
		ignitionData = {
			...fresh,
			active: mergedActive,
			current: mergedCurrent
		};
	}

	async function loadAll(refresh: boolean, includeIgnition = true) {
		loading = true;
		const qs = refresh ? '?refresh=1' : '';
		const ignSeq = includeIgnition ? ++ignRefreshSeq : -1;
		try {
			void cluster.refreshDownloads();
			const [cData, rData, iData, ignData] = await Promise.all([
				fetchJsonOrNull<CoreCatalogResponse>(`/api/catalog/cores${qs}`),
				fetchJsonOrNull<RecipeCatalogResponse>(`/api/catalog/recipes${qs}`),
				fetchJsonOrNull<StorageInventoryResponse>('/api/catalog/inventory'),
				includeIgnition
					? fetchJsonOrNull<IgnitionStatusResponse>('/api/catalog/ignition')
					: Promise.resolve(null)
			]);
			if (cData) coresData = cData;
			if (rData) recipesData = rData;
			if (iData) inventoryData = iData;
			if (ignData && ignSeq === ignRefreshSeq) applyIgnitionSnapshot(ignData);
		} finally {
			loading = false;
		}
	}

	async function openRelocateModal(dirName: string, destination: 'node' | 'cold_storage') {
		if (destination === 'node' && !effectiveRelocateNode) return;
		const target = {
			dir_name: dirName,
			destination,
			target_node: destination === 'node' ? effectiveRelocateNode : undefined,
			delete_source: relocateDeleteSrc
		};
		relocateTarget = target;
		relocatePreview = null;
		relocatePreviewError = null;
		relocatePreviewLoading = true;
		const seq = ++relocatePreviewSeq;
		try {
			const res = await apiPost<RelocateDryRunPreview>(
				'/api/cores/relocate',
				{ ...target, dry_run: true },
				{ fallbackError: 'Preview failed', networkError: 'Preview request failed' }
			);
			if (seq !== relocatePreviewSeq) return;
			if (!res.ok) {
				relocatePreviewError = res.error;
				return;
			}
			relocatePreview = res.data;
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
			const res = await apiPost<{
				job?: DownloadJob;
				new_core_ref?: string;
				new_path?: string;
			}>(
				'/api/cores/relocate',
				{
					dir_name: req.dir_name,
					destination: req.destination,
					target_node: req.target_node,
					delete_source: req.delete_source
				},
				{ fallbackError: 'Relocate failed' }
			);
			if (!res.ok) {
				cluster.pushToast('err', res.error);
				return;
			}
			const data = res.data;
			if (data.job) {
				cluster.reconcileDownload(data.job);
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

	function reconcileIgnitionNodes(
		baseNodes: IgnitionNodeCandidate[],
		running: IgnitionJob[]
	): IgnitionNodeCandidate[] {
		const activeSparkMap = new Map<string, number>();
		for (const j of running) {
			for (const n of j.nodes?.length ? j.nodes : [j.node]) {
				activeSparkMap.set(n, j.id);
			}
		}
		let picked = false;
		return baseNodes.map((n) => {
			const activeJobId = activeSparkMap.get(n.name) ?? null;
			const ignition_busy = activeJobId != null;
			const idle = n.reachable && (n.busy_groups?.length ?? 0) === 0 && !ignition_busy;
			const recommended = idle && !picked;
			if (recommended) picked = true;
			return { ...n, ignition_busy, active_job_id: activeJobId, idle, recommended };
		});
	}

	async function refreshIgnition() {
		const seq = ++ignRefreshSeq;
		const fresh = await fetchJsonOrNull<IgnitionStatusResponse>('/api/catalog/ignition');
		if (fresh && seq === ignRefreshSeq) applyIgnitionSnapshot(fresh);
	}

	function connectIgnitionStream() {
		ignEs?.close();
		ignEs = subscribeMultiJobStream<IgnitionJob>({
			url: '/api/catalog/ignition/stream',
			maxLines: 800,
			getJobs: () => {
				const list = [...(ignitionData?.active ?? [])];
				const seen = new Set(list.map((j) => j.id));
				for (const h of ignitionData?.history ?? []) {
					if (!seen.has(h.id)) {
						seen.add(h.id);
						list.push(h);
					}
				}
				return list;
			},
			setJobs: (jobs) => {
				const running = jobs.filter((j) => j.state === 'running');
				const completed = jobs
					.filter((j) => j.state !== 'running')
					.sort((a, b) => b.id - a.id)
					.slice(0, 20);
				const updatedNodes = reconcileIgnitionNodes(ignitionData?.nodes ?? [], running);
				ignitionData = {
					active: running,
					current: running[running.length - 1] ?? completed[0] ?? null,
					history: completed,
					nodes: updatedNodes,
					placements: ignitionData?.placements ?? [],
					free_idle_nodes: updatedNodes.filter((n) => n.idle).length
				};
			},
			onOpen: (isReconnect) => {
				if (isReconnect) void refreshIgnition();
			},
			beforeReconnect: () => cluster.ensureSessionAlive(),
			onState: (job, prev) => {
				ignRefreshSeq++;
				if (prev?.state === 'running' && job.state !== 'running') {
					void refreshIgnition();
					void loadAll(false, false);
					const nodesLabel = (job.nodes?.length ? job.nodes : [job.node]).join('+');
					cluster.pushToast(
						job.state === 'succeeded' ? 'ok' : job.state === 'cancelled' ? 'warn' : 'err',
						`Ignition TP${job.tp_size ?? 1} ${job.model} on ${nodesLabel} ${job.state}`
					);
				}
			}
		});
	}

	function openIgniteForRecipe(r: RecipeCatalogItem) {
		igniteValidated = null;
		igniteRecipe = r;
		igniteOpen = true;
	}

	function openIgniteForValidated(v: IgnitionValidateResponse) {
		igniteRecipe = null;
		igniteValidated = v;
		igniteOpen = true;
	}

	function openActiveIgnition() {
		igniteRecipe = null;
		igniteValidated = null;
		igniteOpen = true;
	}

	async function cancelIgnition(jobId?: number) {
		const res = await apiPost(
			'/api/catalog/ignition/cancel',
			jobId != null ? { job_id: jobId } : {},
			{ fallbackError: 'Ignition cancel failed' }
		);
		if (res.ok) {
			cluster.pushToast(
				'warn',
				jobId != null ? `Ignition build #${jobId} cancel requested` : 'All Ignition builds cancel requested'
			);
		} else {
			cluster.pushToast('err', res.error);
		}
	}

	function handleHubInspect(repoId: string) {
		hubSearchOpen = false;
		inspectorEl?.scrollIntoView({ behavior: 'smooth', block: 'start' });
		void inspector?.inspect(repoId);
	}

	async function handleHubDownload(repoId: string) {
		hubSearchOpen = false;
		const res = await apiGet<CoreInspectResponse>(
			`/api/catalog/cores/inspect?url=${encodeURIComponent(repoId)}`,
			{ fallbackError: 'Inspect failed' }
		);
		if (!res.ok) {
			handleHubInspect(repoId);
			return;
		}
		const report = res.data.report;
		if (!canStageDirectly(report) || !report.recommended_revision) {
			handleHubInspect(repoId);
			return;
		}
		await startDownload({
			repository: res.data.repo.repository || repoId,
			revision: report.recommended_revision,
			mode: 'flare',
			target: 'cores',
			nodes: report.suggested_nodes
		});
	}

	async function startDownload(payload: DownloadRequest) {
		const res = await apiPost<{ job?: DownloadJob }>('/api/downloads', payload, {
			fallbackError: 'Download failed'
		});
		if (!res.ok) {
			cluster.pushToast('err', res.error);
			return;
		}
		if (res.data.job) {
			cluster.reconcileDownload(res.data.job);
		}
		tab = 'downloads';
		cluster.pushToast('ok', `Started download: ${payload.repository}@${payload.revision}`);
	}

	async function cancelDownload() {
		const res = await apiPost('/api/downloads/cancel', undefined, {
			fallbackError: 'Download cancel failed'
		});
		if (res.ok) cluster.pushToast('warn', 'Download cancel requested');
		else cluster.pushToast('err', res.error);
	}

	async function openDeleteModal(target: { dir_name: string; target: 'models' | 'cores'; label: string }) {
		deleteTarget = target;
		deletePreview = null;
		deletePreviewError = null;
		deletePreviewLoading = true;
		const seq = ++deletePreviewSeq;
		try {
			const res = await apiPost<DeleteDryRunPreview>(
				'/api/models/delete',
				{ dir_name: target.dir_name, target: target.target, dry_run: true },
				{ fallbackError: 'Preview failed', networkError: 'Preview request failed' }
			);
			if (seq !== deletePreviewSeq) return;
			if (!res.ok) {
				deletePreviewError = res.error;
				return;
			}
			deletePreview = res.data;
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
			const res = await apiPost(
				'/api/models/delete',
				{ dir_name: target.dir_name, target: target.target, confirm: true },
				{ fallbackError: 'Delete failed' }
			);
			if (!res.ok) {
				cluster.pushToast('err', res.error);
				return;
			}
			cluster.pushToast('ok', `Deleted ${target.dir_name}`);
			closeDeleteModal();
			await loadAll(false);
		} finally {
			deleting = false;
		}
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

		<div class="flex items-center gap-2">
			<button
				type="button"
				class="inline-flex min-h-9 items-center gap-1.5 rounded-lg border px-3 text-xs font-semibold transition hover:bg-[color-mix(in_srgb,var(--c-text)_8%,transparent)]"
				style="border-color: var(--c-border); color: var(--c-text)"
				onclick={() => (hubSearchOpen = true)}
			>
				<Search class="h-3.5 w-3.5" style="color: var(--c-cyan)" />
				Search Hub
			</button>
			<button
				type="button"
				class="inline-flex min-h-9 items-center gap-1.5 px-2.5 text-xs font-medium transition hover:underline"
				style="color: var(--c-subtext)"
				onclick={() => loadAll(true)}
			>
				<RefreshCw class="h-3.5 w-3.5 {loading ? 'animate-spin' : ''}" />
				Refresh
			</button>
		</div>
	</div>

	<div bind:this={inspectorEl}>
		<CoreInspectorCard bind:this={inspector} {allClusterNodes} onDownload={startDownload} />
	</div>

	<!-- Canvas-first Underline Tabs + Search -->
	<div
		class="flex flex-col justify-between gap-2.5 border-b sm:flex-row sm:items-end"
		style="border-color: color-mix(in srgb, var(--c-border) 40%, transparent)"
	>
		<div class="flex items-center gap-3.5 overflow-x-auto text-xs sm:gap-5" role="tablist" aria-label="Catalog sections">
			<button
				type="button"
				role="tab"
				aria-selected={tab === 'cores'}
				class="-mb-px shrink-0 border-b-2 pb-2.5 pt-1 font-semibold transition"
				style="
					border-color: {tab === 'cores' ? 'var(--c-accent)' : 'transparent'};
					color: {tab === 'cores' ? 'var(--c-accent)' : 'var(--c-muted)'};
				"
				onclick={() => (tab = 'cores')}
			>
				FLARE Cores <span class="tabular">({coresData?.repos?.length ?? 0})</span>
			</button>
			<button
				type="button"
				role="tab"
				aria-selected={tab === 'recipes'}
				class="-mb-px inline-flex shrink-0 items-center gap-1.5 border-b-2 pb-2.5 pt-1 font-semibold transition"
				style="
					border-color: {tab === 'recipes' ? 'var(--c-accent)' : 'transparent'};
					color: {tab === 'recipes' ? 'var(--c-accent)' : 'var(--c-muted)'};
				"
				onclick={() => (tab = 'recipes')}
			>
				<span>Ignition Recipes <span class="tabular">({recipesData?.recipes?.length ?? 0})</span></span>
				{#if ignRunning}
					<span class="h-2 w-2 animate-pulse rounded-full" style="background: var(--c-amber)"></span>
				{/if}
			</button>
			<button
				type="button"
				role="tab"
				aria-selected={tab === 'downloads'}
				class="-mb-px inline-flex shrink-0 items-center gap-1.5 border-b-2 pb-2.5 pt-1 font-semibold transition"
				style="
					border-color: {tab === 'downloads' ? 'var(--c-accent)' : 'transparent'};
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
			<div class="relative mb-2 w-full sm:w-64">
				<Search
					class="pointer-events-none absolute top-1/2 left-2.5 h-3.5 w-3.5 -translate-y-1/2"
					style="color: var(--c-muted)"
				/>
				<input
					bind:value={search}
					placeholder="Filter {tab}…"
					class="min-h-8 w-full rounded-md border pr-2.5 pl-8 text-xs outline-none"
					style="background: var(--c-surface); border-color: var(--c-border); color: var(--c-text)"
				/>
			</div>
		{/if}
	</div>

	{#if tab === 'cores'}
		<div class="flex flex-wrap items-center justify-between gap-2 text-xs">
			<div class="flex flex-wrap items-center gap-3">
				{#each [
					{ id: 'all', label: 'All Cores' },
					{ id: 'matches', label: `Matches ${coresData?.cluster_platform ?? 'Cluster'}` },
					{ id: 'local', label: 'Cached Locally' },
					{ id: 'media', label: 'Diffusion / Omni' }
				] as chip (chip.id)}
					<button
						type="button"
						aria-pressed={coreFilter === chip.id}
						class="inline-flex min-h-8 items-center border-b pb-0.5 transition"
						style="
							border-color: {coreFilter === chip.id ? 'var(--c-accent)' : 'transparent'};
							color: {coreFilter === chip.id ? 'var(--c-accent)' : 'var(--c-muted)'};
							font-weight: {coreFilter === chip.id ? 600 : 400};
						"
						onclick={() => (coreFilter = chip.id as typeof coreFilter)}
					>
						{chip.label}
					</button>
				{/each}
			</div>
			<select
				bind:value={coreSort}
				aria-label="Sort FLARE cores"
				class="min-h-8 rounded-md border px-2 text-xs outline-none"
				style="background: var(--c-surface); border-color: var(--c-border); color: var(--c-text)"
			>
				<option value="default">Sort: Catalog Order</option>
				<option value="name">Sort: Name (A–Z)</option>
				<option value="size_desc">Sort: Largest First</option>
				<option value="size_asc">Sort: Smallest First</option>
			</select>
		</div>
		{#if filteredCores.length === 0 && !loading}
			<div class="cockpit-card p-8 text-center text-sm" style="color: var(--c-muted)">
				No FLARE cores match the current filter.
			</div>
		{:else}
			<CoresTab
				repos={pagedCores}
				clusterPlatform={coresData?.cluster_platform ?? 'cluster'}
				onInspect={(repo) => void inspector?.inspect(repo)}
				onDownload={startDownload}
				onDelete={openDeleteModal}
			/>
			<PaginationBar
				bind:page={corePage}
				bind:pageSize={corePageSize}
				total={filteredCores.length}
				label="cores"
			/>
		{/if}
	{:else if tab === 'recipes'}
		{#if ignRunning}
			<div
				class="flex flex-wrap items-center justify-between gap-2 border-y border-l-2 py-2 pl-3 text-xs"
				style="border-color: color-mix(in srgb, var(--c-border) 35%, transparent); border-left-color: var(--c-amber)"
			>
				<div class="flex flex-wrap items-center gap-2">
					<Flame class="h-4 w-4 shrink-0 animate-pulse" style="color: var(--c-amber)" />
					<span style="color: var(--c-text)">
						{#if activeIgns.length === 1}
							Ignition TP{activeIgns[0].tp_size ?? 1} build <strong>#{activeIgns[0].id}</strong> running
							<strong>{activeIgns[0].model}</strong> on
							<code class="font-mono">{(activeIgns[0].nodes?.length ? activeIgns[0].nodes : [activeIgns[0].node]).join(' + ')}</code>
						{:else}
							<strong>{activeIgns.length} parallel Ignition builds</strong> running:
							{#each activeIgns as j, i (j.id)}
								{#if i > 0} · {/if}
								<strong>#{j.id}</strong> {j.model} (TP{j.tp_size ?? 1} on <code class="font-mono">{(j.nodes?.length ? j.nodes : [j.node]).join('+')}</code>)
							{/each}
						{/if}
					</span>
				</div>
				<button
					type="button"
					class="text-xs font-semibold transition hover:underline"
					style="color: var(--c-cyan)"
					onclick={openActiveIgnition}
				>
					Open Ignition Workspace
				</button>
			</div>
		{/if}
		<IgnitionValidatorCard onIgniteValidated={openIgniteForValidated} />
		<div class="flex flex-wrap items-center justify-between gap-2 text-xs">
			<div class="flex flex-wrap items-center gap-3">
				{#each [
					{ id: 'all', label: 'All Recipes' },
					{ id: 'downloaded', label: 'Downloaded' },
					{ id: 'updates', label: 'Updates' },
					{ id: 'forks', label: 'Forks' },
					{ id: 'media', label: 'Diffusion / Omni' }
				] as chip (chip.id)}
					<button
						type="button"
						aria-pressed={recipeFilter === chip.id}
						class="border-b pb-0.5 transition"
						style="
							border-color: {recipeFilter === chip.id ? 'var(--c-accent)' : 'transparent'};
							color: {recipeFilter === chip.id ? 'var(--c-accent)' : 'var(--c-muted)'};
							font-weight: {recipeFilter === chip.id ? 600 : 400};
						"
						onclick={() => (recipeFilter = chip.id as typeof recipeFilter)}
					>
						{chip.label}
					</button>
				{/each}
			</div>
			<select
				bind:value={recipeSort}
				aria-label="Sort Ignition recipes"
				class="min-h-8 rounded-md border px-2 text-xs outline-none"
				style="background: var(--c-surface); border-color: var(--c-border); color: var(--c-text)"
			>
				<option value="name">Sort: Name (A–Z)</option>
				<option value="status">Sort: Local Status</option>
				<option value="vram_desc">Sort: VRAM (High→Low)</option>
				<option value="disk_desc">Sort: Disk (High→Low)</option>
			</select>
		</div>
		{#if filteredRecipes.length === 0 && !loading}
			<div class="cockpit-card p-8 text-center text-sm" style="color: var(--c-muted)">
				No Ignition recipes match the current filter.
			</div>
		{:else}
			<RecipesTab
				recipes={pagedRecipes}
				onDownload={startDownload}
				onIgnite={openIgniteForRecipe}
				onDelete={openDeleteModal}
			/>
			<PaginationBar
				bind:page={recipePage}
				bind:pageSize={recipePageSize}
				total={filteredRecipes.length}
				label="recipes"
				pageSizes={[10, 15, 25, 50]}
			/>
		{/if}
	{:else}
		<DownloadsStorageTab
			{coresData}
			{recipesData}
			{inventoryData}
			{peerClusterNodes}
			relocateNode={effectiveRelocateNode}
			onSelectRelocateNode={(node) => (selectedRelocateNode = node)}
			bind:relocateDeleteSrc
			{relocatingDir}
			{currentDl}
			{dlRunning}
			bind:showRawLog={showDlRawLog}
			onRelocate={openRelocateModal}
			onCancelDownload={cancelDownload}
		/>
	{/if}
</div>

<!-- Confirm Delete Modal (with dry-run preview) -->
{#if deleteTarget}
	<ModalShell
		open={true}
		busy={deleting}
		onclose={closeDeleteModal}
		ariaLabel={`Delete ${deleteTarget.label}`}
		panelClass="p-5 sm:max-w-lg"
	>
		<h2 class="text-base font-bold" style="color: var(--c-text)">Delete {deleteTarget.label}?</h2>
		<p class="mt-2 text-xs leading-relaxed" style="color: var(--c-subtext)">
			This permanently removes <code class="font-mono">{deleteTarget.dir_name}</code> from
			<code class="font-mono">{deleteTarget.target === 'cores' ? 'cores_dir' : 'models_dir'}</code>.
		</p>

		{#if deletePreviewLoading}
			<div
				class="mt-3 border-t pt-3 font-mono text-[11px]"
				style="border-color: color-mix(in srgb, var(--c-border) 40%, transparent); color: var(--c-muted)"
			>
				Running dry-run preview…
			</div>
		{:else if deletePreviewError}
			<div
				class="mt-3 border-l-2 py-1 pl-3 text-xs"
				style="border-color: var(--c-crimson); color: var(--c-crimson)"
			>
				Blocked: {deletePreviewError}
			</div>
		{:else if deletePreview}
			<div
				class="mt-3 space-y-2 border-t pt-3 font-mono text-[11px]"
				style="border-color: color-mix(in srgb, var(--c-border) 40%, transparent)"
			>
				<div class="flex flex-wrap items-center justify-between gap-2">
					<span style="color: var(--c-muted)">Dry-run preview</span>
					<span class="tabular font-semibold" style="color: var(--c-ok)">
						Frees {fmtBytes(deletePreview.would_free_bytes, 1)} ({deletePreview.file_count} file{deletePreview.file_count === 1 ? '' : 's'})
					</span>
				</div>
				<div class="break-all" style="color: var(--c-text)">{deletePreview.path}</div>
				{#if deletePreview.fingerprint}
					<div style="color: var(--c-muted)">fp:{deletePreview.fingerprint.slice(0, 16)}</div>
				{/if}
				{#if deletePreview.sample_files.length > 0}
					<div class="text-[10px]" style="color: var(--c-subtext)">
						<span style="color: var(--c-muted)">Files:</span>
						{deletePreview.sample_files.join(' · ')}
					</div>
				{/if}
				{#if deletePreview.warnings.length > 0}
					<div
						class="border-l-2 py-0.5 pl-2.5 font-sans text-[11px]"
						style="border-color: var(--c-amber); color: var(--c-amber)"
					>
						{deletePreview.warnings.join(' · ')}
					</div>
				{/if}
			</div>
		{/if}

		<div
			class="pb-safe mt-5 flex justify-end gap-3 border-t pt-3"
			style="border-color: color-mix(in srgb, var(--c-border) 35%, transparent)"
		>
			<button
				type="button"
				class="min-h-9 px-3 text-xs font-medium transition hover:underline"
				style="color: var(--c-subtext)"
				onclick={closeDeleteModal}
			>
				Cancel
			</button>
			<button
				type="button"
				disabled={deleting || deletePreviewLoading || Boolean(deletePreviewError)}
				class="min-h-9 rounded-lg px-4 text-xs font-semibold disabled:opacity-45"
				style="background: var(--c-crimson); color: var(--c-bg)"
				onclick={confirmDelete}
			>
				{deleting ? 'Deleting…' : 'Confirm Delete'}
			</button>
		</div>
	</ModalShell>
{/if}

<!-- Confirm Relocate Modal (with dry-run preview) -->
{#if relocateTarget}
	<ModalShell
		open={true}
		busy={relocatingDir !== null}
		onclose={closeRelocateModal}
		ariaLabel={`Relocate ${relocateTarget.dir_name}`}
		panelClass="p-5 sm:max-w-lg"
	>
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
			<div
				class="mt-3 border-t pt-3 font-mono text-[11px]"
				style="border-color: color-mix(in srgb, var(--c-border) 40%, transparent); color: var(--c-muted)"
			>
				Running dry-run preview…
			</div>
		{:else if relocatePreviewError}
			<div
				class="mt-3 border-l-2 py-1 pl-3 text-xs"
				style="border-color: var(--c-crimson); color: var(--c-crimson)"
			>
				Blocked: {relocatePreviewError}
			</div>
		{:else if relocatePreview}
			<div
				class="mt-3 space-y-2 border-t pt-3 font-mono text-[11px]"
				style="border-color: color-mix(in srgb, var(--c-border) 40%, transparent)"
			>
				<div class="flex flex-wrap items-center justify-between gap-2">
					<span style="color: var(--c-muted)">Dry-run preview</span>
					<span class="tabular font-semibold" style="color: var(--c-cyan)">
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
					<div class="tabular" style="color: var(--c-ok)">
						Frees on rank-0: {fmtBytes(relocatePreview.would_free_source_bytes, 1)}
					</div>
				{/if}
				{#if relocatePreview.dest_free_bytes != null}
					<div class="tabular" style="color: var(--c-muted)">
						Destination free space: {fmtBytes(relocatePreview.dest_free_bytes, 1)}
					</div>
				{/if}
				{#if (relocatePreview.commands?.length ?? 0) > 0}
					<div
						class="space-y-1 border-t pt-2 text-[10px]"
						style="border-color: color-mix(in srgb, var(--c-border) 30%, transparent); color: var(--c-subtext)"
					>
						{#each relocatePreview.commands ?? [] as cmd, i (i)}
							<div class="break-all">$ {cmd}</div>
						{/each}
					</div>
				{/if}
				{#if (relocatePreview.warnings?.length ?? 0) > 0}
					<div
						class="border-l-2 py-0.5 pl-2.5 font-sans text-[11px]"
						style="border-color: var(--c-amber); color: var(--c-amber)"
					>
						{(relocatePreview.warnings ?? []).join(' · ')}
					</div>
				{/if}
			</div>
		{/if}

		<div
			class="pb-safe mt-5 flex justify-end gap-3 border-t pt-3"
			style="border-color: color-mix(in srgb, var(--c-border) 35%, transparent)"
		>
			<button
				type="button"
				class="min-h-9 px-3 text-xs font-medium transition hover:underline"
				style="color: var(--c-subtext)"
				onclick={closeRelocateModal}
			>
				Cancel
			</button>
			<button
				type="button"
				disabled={relocatingDir !== null || relocatePreviewLoading || Boolean(relocatePreviewError)}
				class="min-h-9 rounded-lg px-4 text-xs font-semibold disabled:opacity-45"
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
	</ModalShell>
{/if}

<HubSearchDrawer
	bind:open={hubSearchOpen}
	clusterPlatform={coresData?.cluster_platform ?? null}
	clusterGpus={coresData?.cluster_gpus ?? null}
	onInspect={handleHubInspect}
	onDownload={handleHubDownload}
/>

<IgniteCoreModal
	bind:open={igniteOpen}
	recipe={igniteRecipe}
	validated={igniteValidated}
	recipes={recipesData?.recipes ?? []}
	nodes={ignitionData?.nodes?.length ? ignitionData.nodes : (igniteValidated?.nodes ?? [])}
	placements={ignitionData?.placements ?? []}
	modelsDirShared={Boolean(igniteValidated?.models_dir_shared ?? recipesData?.is_network_fs)}
	activeJobs={activeIgns}
	recentJobs={recentIgns}
	onJobStarted={(job) => {
		ignRefreshSeq++;
		const prevActive = (ignitionData?.active ?? []).filter((j) => j.id !== job.id && j.state === 'running');
		const nextActive = [...prevActive, job];
		const baseNodes = ignitionData?.nodes?.length ? ignitionData.nodes : (igniteValidated?.nodes ?? []);
		const updatedNodes = reconcileIgnitionNodes(baseNodes, nextActive);
		ignitionData = {
			active: nextActive,
			current: job,
			history: ignitionData?.history ?? [],
			nodes: updatedNodes,
			placements: ignitionData?.placements ?? [],
			free_idle_nodes: updatedNodes.filter((n) => n.idle).length
		};
		void refreshIgnition();
	}}
	onCancelJob={cancelIgnition}
/>
