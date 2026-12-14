<script lang="ts">
	import { onDestroy, onMount } from 'svelte';
	import { Flame, RefreshCw, Search } from '@lucide/svelte';
	import { apiPost, fetchJsonOrNull } from '$lib/api';
	import ModalShell from '$lib/components/ModalShell.svelte';
	import CoreInspectorCard, {
		type DownloadRequest
	} from '$lib/components/catalog/CoreInspectorCard.svelte';
	import CoresTab from '$lib/components/catalog/CoresTab.svelte';
	import DownloadsStorageTab from '$lib/components/catalog/DownloadsStorageTab.svelte';
	import IgniteCoreModal from '$lib/components/catalog/IgniteCoreModal.svelte';
	import IgnitionValidatorCard from '$lib/components/catalog/IgnitionValidatorCard.svelte';
	import RecipesTab from '$lib/components/catalog/RecipesTab.svelte';
	import { fmtBytes } from '$lib/format';
	import { subscribeJobStream, type SseHandle } from '$lib/sse';
	import { cluster } from '$lib/stores/cluster.svelte';
	import type {
		CoreCatalogResponse,
		DeleteDryRunPreview,
		DownloadJob,
		DownloadsResponse,
		IgnitionJob,
		IgnitionStatusResponse,
		IgnitionValidateResponse,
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
	let ignitionData = $state<IgnitionStatusResponse | null>(null);
	let inventoryData = $state<StorageInventoryResponse | null>(null);
	let loading = $state(true);
	let igniteOpen = $state(false);
	let igniteRecipe = $state<RecipeCatalogItem | null>(null);
	let igniteValidated = $state<IgnitionValidateResponse | null>(null);
	let relocateNode = $state<string>('');
	let relocateDeleteSrc = $state<boolean>(true);
	let relocatingDir = $state<string | null>(null);
	let inspector = $state<ReturnType<typeof CoreInspectorCard> | null>(null);

	let allClusterNodes = $derived(cluster.sortedNodes.map(([n]) => n));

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

	let dlEs: SseHandle | null = null;
	let ignEs: SseHandle | null = null;

	let currentDl = $derived(downloadsData?.current ?? null);
	let dlRunning = $derived(currentDl?.state === 'running');
	let currentIgn = $derived(ignitionData?.current ?? null);
	let ignRunning = $derived(currentIgn?.state === 'running');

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

	onMount(() => {
		void loadAll(false);
		connectDownloadStream();
		connectIgnitionStream();
	});

	onDestroy(() => {
		dlEs?.close();
		dlEs = null;
		ignEs?.close();
		ignEs = null;
	});

	async function loadAll(refresh: boolean) {
		loading = true;
		const qs = refresh ? '?refresh=1' : '';
		try {
			const [cData, rData, dData, iData, ignData] = await Promise.all([
				fetchJsonOrNull<CoreCatalogResponse>(`/api/catalog/cores${qs}`),
				fetchJsonOrNull<RecipeCatalogResponse>(`/api/catalog/recipes${qs}`),
				fetchJsonOrNull<DownloadsResponse>('/api/downloads'),
				fetchJsonOrNull<StorageInventoryResponse>('/api/catalog/inventory'),
				fetchJsonOrNull<IgnitionStatusResponse>('/api/catalog/ignition')
			]);
			if (cData) coresData = cData;
			if (rData) recipesData = rData;
			if (dData) downloadsData = dData;
			if (iData) inventoryData = iData;
			if (ignData) ignitionData = ignData;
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
		dlEs = subscribeJobStream<DownloadJob>({
			url: '/api/downloads/stream',
			maxLines: 300,
			getJob: () => downloadsData?.current ?? null,
			setJob: (job) => {
				downloadsData = {
					models_dir: downloadsData?.models_dir ?? '/mnt/models',
					current: job,
					history: downloadsData?.history ?? []
				};
			},
			beforeReconnect: () => cluster.ensureSessionAlive(),
			onState: (job, prev) => {
				if (prev?.state === 'running' && job.state !== 'running') {
					void loadAll(false);
					const verb = job.mode === 'relocate' ? 'Relocate' : 'Download';
					cluster.pushToast(
						job.state === 'succeeded' ? 'ok' : job.state === 'cancelled' ? 'warn' : 'err',
						`${verb} ${job.repository} ${job.state}`
					);
				}
			}
		});
	}

	function connectIgnitionStream() {
		ignEs?.close();
		ignEs = subscribeJobStream<IgnitionJob>({
			url: '/api/catalog/ignition/stream',
			maxLines: 800,
			getJob: () => ignitionData?.current ?? null,
			setJob: (job) => {
				ignitionData = {
					current: job,
					history: ignitionData?.history ?? [],
					nodes: ignitionData?.nodes ?? []
				};
			},
			beforeReconnect: () => cluster.ensureSessionAlive(),
			onState: (job, prev) => {
				if (prev?.state === 'running' && job.state !== 'running') {
					void loadAll(false);
					cluster.pushToast(
						job.state === 'succeeded' ? 'ok' : job.state === 'cancelled' ? 'warn' : 'err',
						`Ignition ${job.model} on ${job.node} ${job.state}`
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

	async function cancelIgnition() {
		const res = await apiPost('/api/catalog/ignition/cancel', undefined, {
			fallbackError: 'Ignition cancel failed'
		});
		if (res.ok) cluster.pushToast('warn', 'Ignition cancel requested');
		else cluster.pushToast('err', res.error);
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
			downloadsData = {
				models_dir: downloadsData?.models_dir ?? '/mnt/models',
				current: res.data.job,
				history: downloadsData?.history ?? []
			};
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

	<CoreInspectorCard bind:this={inspector} {allClusterNodes} onDownload={startDownload} />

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
				class="flex items-center gap-1.5 rounded-lg px-3 py-1.5 font-semibold transition"
				style="
					background: {tab === 'recipes' ? 'var(--c-surface-alt)' : 'transparent'};
					color: {tab === 'recipes' ? 'var(--c-accent)' : 'var(--c-muted)'};
				"
				onclick={() => (tab = 'recipes')}
			>
				<span>Ignition Recipes ({recipesData?.recipes?.length ?? 0})</span>
				{#if ignRunning}
					<span class="h-2 w-2 animate-pulse rounded-full" style="background: var(--c-amber)"></span>
				{/if}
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

	{#if tab === 'cores'}
		<CoresTab
			repos={filteredCores}
			clusterPlatform={coresData?.cluster_platform ?? 'cluster'}
			onInspect={(repo) => void inspector?.inspect(repo)}
			onDownload={startDownload}
			onDelete={openDeleteModal}
		/>
	{:else if tab === 'recipes'}
		{#if ignRunning && currentIgn}
			<div
				class="cockpit-card flex flex-wrap items-center justify-between gap-2 px-3.5 py-2.5 text-xs"
				style="border-color: color-mix(in srgb, var(--c-amber) 45%, transparent)"
			>
				<div class="flex items-center gap-2">
					<Flame class="h-4 w-4 animate-pulse" style="color: var(--c-amber)" />
					<span style="color: var(--c-text)">
						Ignition build <strong>#{currentIgn.id}</strong> running <strong>{currentIgn.model}</strong> on
						<code class="font-mono">{currentIgn.node}</code>
					</span>
				</div>
				<button
					type="button"
					class="rounded-lg border px-2.5 py-1 text-[11px] font-semibold transition hover:bg-white/5"
					style="border-color: var(--c-border); color: var(--c-cyan)"
					onclick={openActiveIgnition}
				>
					View Live Logs
				</button>
			</div>
		{/if}
		<IgnitionValidatorCard onIgniteValidated={openIgniteForValidated} />
		<RecipesTab
			recipes={filteredRecipes}
			onDownload={startDownload}
			onIgnite={openIgniteForRecipe}
			onDelete={openDeleteModal}
		/>
	{:else}
		<DownloadsStorageTab
			{coresData}
			{recipesData}
			{inventoryData}
			{allClusterNodes}
			bind:relocateNode
			bind:relocateDeleteSrc
			{relocatingDir}
			{currentDl}
			{dlRunning}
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
	</ModalShell>
{/if}

<IgniteCoreModal
	bind:open={igniteOpen}
	recipe={igniteRecipe}
	validated={igniteValidated}
	nodes={ignitionData?.nodes?.length ? ignitionData.nodes : (igniteValidated?.nodes ?? [])}
	modelsDirShared={Boolean(igniteValidated?.models_dir_shared ?? recipesData?.is_network_fs)}
	currentJob={currentIgn}
	onJobStarted={(job) => {
		const baseNodes = ignitionData?.nodes?.length ? ignitionData.nodes : (igniteValidated?.nodes ?? []);
		let picked = false;
		const updatedNodes = baseNodes.map((n) => {
			const isTarget = n.name === job.node;
			const ignition_busy = isTarget ? true : n.ignition_busy;
			const idle = isTarget ? false : n.idle;
			const recommended = idle && !picked;
			if (recommended) picked = true;
			return { ...n, ignition_busy, idle, recommended };
		});
		ignitionData = {
			current: job,
			history: ignitionData?.history ?? [],
			nodes: updatedNodes
		};
	}}
	onCancelJob={cancelIgnition}
/>
