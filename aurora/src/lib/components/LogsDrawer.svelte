<script lang="ts">
	import { Copy, GripHorizontal, GripVertical, Square, Terminal, Trash2, X } from '@lucide/svelte';
	import { autoScroll } from '$lib/actions/autoScroll';
	import { cluster } from '$lib/stores/cluster.svelte';

	let followTail = $state(true);
	let logViewport = $state<HTMLDivElement | null>(null);

	// Dynamic resizable height (mobile bottom sheet, in dvh %) and width (desktop right drawer, in px)
	let mobileHeightPct = $state(52);
	let draggingMobile = $state(false);
	let draggingDesktop = $state(false);

	let activeLines = $derived(
		cluster.logsMode === 'operation'
			? cluster.operationLogLines()
			: cluster.groupLogLines
	);

	$effect(() => {
		if (cluster.logsWordWrap && logViewport) {
			logViewport.scrollLeft = 0;
		}
	});

	function startMobileDrag(e: PointerEvent) {
		draggingMobile = true;
		(e.currentTarget as HTMLElement).setPointerCapture(e.pointerId);
	}

	function moveMobileDrag(e: PointerEvent) {
		if (!draggingMobile) return;
		const vh = window.innerHeight || 800;
		const pct = ((vh - e.clientY) / vh) * 100;
		mobileHeightPct = Math.round(Math.max(24, Math.min(92, pct)));
	}

	function endMobileDrag(e: PointerEvent) {
		if (!draggingMobile) return;
		draggingMobile = false;
		try {
			(e.currentTarget as HTMLElement).releasePointerCapture(e.pointerId);
		} catch {
			// Ignore
		}
	}

	function startDesktopDrag(e: PointerEvent) {
		draggingDesktop = true;
		(e.currentTarget as HTMLElement).setPointerCapture(e.pointerId);
	}

	function moveDesktopDrag(e: PointerEvent) {
		if (!draggingDesktop) return;
		const vw = window.innerWidth || 1280;
		const px = Math.round(Math.max(320, Math.min(vw * 0.72, vw - e.clientX)));
		cluster.logsDesktopWidth = px;
	}

	function endDesktopDrag(e: PointerEvent) {
		if (!draggingDesktop) return;
		draggingDesktop = false;
		try {
			(e.currentTarget as HTMLElement).releasePointerCapture(e.pointerId);
		} catch {
			// Ignore
		}
	}

	async function copyLogs() {
		await cluster.copyText(activeLines.join('\n'), `Copied ${activeLines.length} log line(s)`);
	}
</script>

{#if cluster.logsOpen}
	<aside
		class="logs-drawer fixed inset-x-0 bottom-0 z-40 flex flex-col border-t shadow-2xl md:inset-y-0 md:right-0 md:left-auto md:h-dvh md:border-t-0 md:border-l"
		style="
			--drawer-h: {mobileHeightPct}dvh;
			--drawer-w: {cluster.logsDesktopWidth}px;
			background: var(--c-surface);
			border-color: color-mix(in srgb, var(--c-border) 60%, transparent);
		"
		aria-label="Live Logs"
	>
		<!-- Desktop Left-Edge Resize Handle -->
		<div
			class="absolute inset-y-0 left-0 z-10 hidden w-2.5 -translate-x-1/2 cursor-ew-resize items-center justify-center md:flex"
			style="touch-action: none"
			role="separator"
			aria-orientation="vertical"
			aria-label="Resize logs panel width"
			onpointerdown={startDesktopDrag}
			onpointermove={moveDesktopDrag}
			onpointerup={endDesktopDrag}
			onpointercancel={endDesktopDrag}
		>
			<div
				class="flex h-10 w-2 items-center justify-center rounded-full opacity-50 transition hover:opacity-100"
				style="background: var(--c-border)"
			>
				<GripVertical class="h-3 w-3" style="color: var(--c-bg)" />
			</div>
		</div>

		<!-- Mobile Top Drag-to-Resize Handle + Quick Height Snaps -->
		<div
			class="flex select-none items-center justify-between border-b px-3 py-1.5 md:hidden"
			style="
				touch-action: none;
				cursor: ns-resize;
				background: var(--c-surface-alt);
				border-color: color-mix(in srgb, var(--c-border) 35%, transparent);
			"
			role="separator"
			aria-orientation="horizontal"
			aria-label="Drag to resize logs height"
			onpointerdown={startMobileDrag}
			onpointermove={moveMobileDrag}
			onpointerup={endMobileDrag}
			onpointercancel={endMobileDrag}
		>
			<span class="font-mono text-[10px]" style="color: var(--c-muted)">{mobileHeightPct}%</span>
			<div class="flex items-center gap-1" style="color: var(--c-muted)">
				<GripHorizontal class="h-4 w-4" />
			</div>
			<div class="flex items-center gap-1">
				{#each [35, 60, 88] as snap (snap)}
					<button
						type="button"
						class="rounded px-1.5 py-0.5 font-mono text-[10px] font-medium transition"
						style="
							background: {Math.abs(mobileHeightPct - snap) <= 5 ? 'var(--c-accent)' : 'var(--c-bg)'};
							color: {Math.abs(mobileHeightPct - snap) <= 5 ? 'var(--c-bg)' : 'var(--c-muted)'};
						"
						onpointerdown={(e) => e.stopPropagation()}
						onclick={() => (mobileHeightPct = snap)}
					>
						{snap}%
					</button>
				{/each}
			</div>
		</div>

		<!-- Drawer Header -->
		<div
			class="flex items-center justify-between gap-2 border-b px-3.5 py-2"
			style="border-color: color-mix(in srgb, var(--c-border) 45%, transparent)"
		>
			<div class="flex min-w-0 items-center gap-2">
				<Terminal class="h-4 w-4 shrink-0" style="color: var(--c-accent)" />
				<div class="flex items-center gap-1 rounded-lg p-0.5" style="background: var(--c-bg)">
					<button
						type="button"
						class="rounded-md px-2.5 py-1 text-xs font-medium transition"
						style="
							background: {cluster.logsMode === 'group' ? 'var(--c-surface-alt)' : 'transparent'};
							color: {cluster.logsMode === 'group' ? 'var(--c-text)' : 'var(--c-muted)'};
						"
						onclick={() => cluster.openGroupLogs(cluster.logsGroup ?? cluster.activeGroupName ?? undefined)}
					>
						Model
					</button>
					<button
						type="button"
						class="rounded-md px-2.5 py-1 text-xs font-medium transition"
						style="
							background: {cluster.logsMode === 'service' ? 'var(--c-surface-alt)' : 'transparent'};
							color: {cluster.logsMode === 'service' ? 'var(--c-text)' : 'var(--c-muted)'};
						"
						onclick={() => {
							const target = cluster.logsServiceId ?? cluster.sample?.services?.[0]?.id;
							if (target) cluster.openServiceLogs(target);
							else cluster.logsMode = 'service';
						}}
					>
						Service
					</button>
					<button
						type="button"
						class="flex items-center gap-1.5 rounded-md px-2.5 py-1 text-xs font-medium transition"
						style="
							background: {cluster.logsMode === 'operation' ? 'var(--c-surface-alt)' : 'transparent'};
							color: {cluster.logsMode === 'operation' ? 'var(--c-text)' : 'var(--c-muted)'};
						"
						onclick={() => cluster.openOperationLogs()}
					>
						<span>Op</span>
						{#if cluster.operation?.state === 'running'}
							<span class="h-1.5 w-1.5 animate-pulse rounded-full" style="background: var(--c-amber)"></span>
						{/if}
					</button>
				</div>
			</div>

			<div class="flex items-center gap-1">
				<button
					type="button"
					class="rounded-lg p-1.5 transition hover:bg-[color-mix(in_srgb,var(--c-text)_8%,transparent)]"
					style="color: var(--c-subtext)"
					onclick={copyLogs}
					title="Copy logs"
					aria-label="Copy logs"
				>
					<Copy class="h-3.5 w-3.5" />
				</button>
				<button
					type="button"
					class="rounded-lg p-1.5 transition hover:bg-[color-mix(in_srgb,var(--c-text)_8%,transparent)]"
					style="color: var(--c-subtext)"
					onclick={() => cluster.closeLogs()}
					aria-label="Close logs"
				>
					<X class="h-4 w-4" />
				</button>
			</div>
		</div>

		<!-- Sub-toolbar: group selector or operation status -->
		<div
			class="flex flex-wrap items-center justify-between gap-2 border-b px-3.5 py-2 text-xs"
			style="background: color-mix(in srgb, var(--c-bg) 55%, transparent); border-color: color-mix(in srgb, var(--c-border) 35%, transparent)"
		>
			{#if cluster.logsMode === 'group'}
				<div class="flex items-center gap-2">
					<span style="color: var(--c-muted)">Group:</span>
					<select
						class="rounded-md border px-2 py-1 text-xs font-medium outline-none"
						style="background: var(--c-surface); border-color: var(--c-border); color: var(--c-text)"
						value={cluster.logsGroup ?? ''}
						onchange={(e) => {
							const val = (e.currentTarget as HTMLSelectElement).value;
							if (val) cluster.attachGroupLogs(val);
						}}
					>
						{#each cluster.groups as g (g.name)}
							<option value={g.name}>{g.name} ({g.state})</option>
						{/each}
					</select>
					<span
						class="inline-flex items-center gap-1 text-[11px]"
						style="color: {cluster.logsConnected ? 'var(--c-ok)' : 'var(--c-muted)'}"
					>
						<span
							class="h-1.5 w-1.5 rounded-full"
							style="background: {cluster.logsConnected ? 'var(--c-ok)' : 'var(--c-muted)'}"
						></span>
						{cluster.logsConnected ? 'live' : 'closed'}
					</span>
				</div>
			{:else if cluster.logsMode === 'service'}
				<div class="flex items-center gap-2">
					<span style="color: var(--c-muted)">Service:</span>
					<select
						class="rounded-md border px-2 py-1 text-xs font-medium outline-none"
						style="background: var(--c-surface); border-color: var(--c-border); color: var(--c-text)"
						value={cluster.logsServiceId ?? ''}
						onchange={(e) => {
							const val = (e.currentTarget as HTMLSelectElement).value;
							if (val) cluster.attachServiceLogs(val);
						}}
					>
						{#each cluster.sample?.services ?? [] as svc (svc.id)}
							<option value={svc.id}>{svc.name} ({svc.state})</option>
						{/each}
					</select>
					<span
						class="inline-flex items-center gap-1 text-[11px]"
						style="color: {cluster.logsConnected ? 'var(--c-ok)' : 'var(--c-muted)'}"
					>
						<span
							class="h-1.5 w-1.5 rounded-full"
							style="background: {cluster.logsConnected ? 'var(--c-ok)' : 'var(--c-muted)'}"
						></span>
						{cluster.logsConnected ? 'live' : 'closed'}
					</span>
				</div>
			{:else}
				<div class="flex items-center gap-2">
					{#if cluster.operation}
						<span class="font-semibold uppercase" style="color: var(--c-accent)">
							{cluster.operation.kind}
						</span>
						{#if cluster.operation.group}
							<span style="color: var(--c-text)">{cluster.operation.group}</span>
						{/if}
						<span
							class="rounded-full px-2 py-0.5 text-[11px] font-medium"
							style="background: var(--c-surface-alt); color: var(--c-subtext)"
						>
							{cluster.operation.phase ?? cluster.operation.state}
						</span>
					{:else}
						<span style="color: var(--c-muted)">No operations yet</span>
					{/if}
				</div>
				{#if cluster.operation?.state === 'running'}
					<button
						type="button"
						class="inline-flex items-center gap-1 rounded-md border px-2 py-1 text-[11px] font-semibold transition hover:bg-[color-mix(in_srgb,var(--c-text)_8%,transparent)]"
						style="border-color: var(--c-crimson); color: var(--c-crimson)"
						onclick={() => cluster.cancelOperation()}
					>
						<Square class="h-3 w-3" /> Cancel
					</button>
				{/if}
			{/if}

			<div class="flex items-center gap-2.5">
				<label
					class="flex cursor-pointer items-center gap-1.5 select-none"
					style="color: var(--c-muted)"
					title="Wrap long log lines (uncheck for horizontal scroll)"
				>
					<input
						type="checkbox"
						checked={cluster.logsWordWrap}
						onchange={(e) => cluster.setLogsWordWrap((e.currentTarget as HTMLInputElement).checked)}
						aria-label="Word wrap"
						class="accent-[var(--c-accent)]"
					/>
					<span>Wrap</span>
				</label>
				<label class="flex cursor-pointer items-center gap-1.5 select-none" style="color: var(--c-muted)">
					<input type="checkbox" bind:checked={followTail} class="accent-[var(--c-accent)]" />
					<span>Follow</span>
				</label>
				<button
					type="button"
					class="rounded-lg p-1.5 transition hover:bg-[color-mix(in_srgb,var(--c-text)_8%,transparent)] disabled:cursor-not-allowed disabled:opacity-35 disabled:hover:bg-transparent"
					style="color: var(--c-subtext)"
					disabled={activeLines.length === 0}
					onclick={() => cluster.clearLogBuffer()}
					title="Clear logs"
					aria-label="Clear logs"
				>
					<Trash2 class="h-3.5 w-3.5" />
				</button>
			</div>
		</div>

		<!-- Log Output -->
		<div
			bind:this={logViewport}
			use:autoScroll={{
				watch: `${activeLines.length}:${cluster.logsWordWrap ? 1 : 0}`,
				enabled: followTail,
				hasContent: activeLines.length > 0
			}}
			class="pb-safe flex-1 p-3 font-mono text-[11.5px] leading-relaxed {cluster.logsWordWrap
				? 'overflow-x-hidden overflow-y-auto'
				: 'overflow-auto'}"
			style="background: var(--c-bg); color: var(--c-subtext)"
			data-word-wrap={cluster.logsWordWrap ? 'on' : 'off'}
		>
			{#if activeLines.length === 0}
				<p class="py-8 text-center text-xs" style="color: var(--c-muted)">
					Waiting for log lines…
				</p>
			{:else if cluster.logsWordWrap}
				{#each activeLines as line, i (i)}
					<div class="grid grid-cols-[2.75rem_minmax(0,1fr)] py-0.5">
						<span class="pr-2 text-right select-none opacity-40">{i + 1}</span>
						<span class="whitespace-pre-wrap wrap-anywhere">{line}</span>
					</div>
				{/each}
			{:else}
				<div class="w-max min-w-full">
					{#each activeLines as line, i (i)}
						<div class="flex py-0.5 whitespace-pre">
							<span class="w-[2.75rem] shrink-0 pr-2 text-right select-none opacity-40">{i + 1}</span>
							<span>{line}</span>
						</div>
					{/each}
				</div>
			{/if}
		</div>
	</aside>
{/if}

<style>
	.logs-drawer {
		height: min(var(--drawer-h), calc(100dvh - env(safe-area-inset-top, 0px)));
	}
	@media (min-width: 768px) {
		.logs-drawer {
			height: 100dvh;
			width: var(--drawer-w);
		}
	}
</style>
