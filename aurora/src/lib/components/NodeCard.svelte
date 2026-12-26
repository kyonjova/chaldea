<script lang="ts">
	import { AlertTriangle, HardDrive, Network } from '@lucide/svelte';
	import { fmtBytes, fmtGib } from '$lib/format';
	import { formatRdmaLinkTooltip, summarizeNodeRdma } from '$lib/rdma';
	import { cluster } from '$lib/stores/cluster.svelte';
	import { rampTemp, rampUsage } from '$lib/themes';
	import type { NodeLive, ServiceStatus } from '$lib/types';

	let {
		name,
		node,
		services = []
	}: {
		name: string;
		node: NodeLive;
		services?: ServiceStatus[];
	} = $props();

	let gpu = $derived(node.gpus?.[0] ?? null);
	let gpuPct = $derived(Math.round(gpu?.utilization ?? node.utilization ?? 0));
	let cpuPct = $derived(Math.round(node.host?.cpu_pct ?? 0));
	let memTotal = $derived(node.memory_total ?? gpu?.memory_total ?? 0);
	let memFree = $derived(node.memory_free ?? gpu?.memory_free ?? 0);
	let memUsed = $derived(Math.max(0, memTotal - memFree));
	let memPct = $derived(memTotal > 0 ? Math.round((memUsed / memTotal) * 100) : 0);

	let gpuTemp = $derived(gpu?.temperature ?? node.temperature ?? null);
	let cpuTemp = $derived(node.host?.cpu_temp_c ?? null);
	let rdmaLinks = $derived(node.host?.rdma_links ?? []);
	let rdma = $derived(summarizeNodeRdma(rdmaLinks));

	let activeThrottle = $derived(
		(gpu?.throttle ?? []).filter((t) => !(gpuPct < 5 && t.toLowerCase().includes('idle')))
	);

	let agent = $derived(node.agent ?? null);
	let agentVersionLabel = $derived.by(() => {
		const raw = agent?.cli_version?.trim();
		if (!raw) return null;
		return raw.startsWith('v') || raw.startsWith('V') ? raw : `v${raw}`;
	});
	let agentSummary = $derived.by(() => {
		const parts: string[] = [];
		if (agentVersionLabel) parts.push(agentVersionLabel);
		if (agent?.roce_transport) parts.push('RoCE');
		return parts.join(' · ');
	});
	let agentTooltip = $derived.by(() => {
		if (!agent) return '';
		const lines: string[] = [];
		if (agent.cli_version) lines.push(`Orbit CLI: ${agent.cli_version}`);
		if (agent.os || agent.arch) {
			lines.push(`Platform: ${[agent.os, agent.arch].filter(Boolean).join('/')}`);
		}
		lines.push(`RoCE transport: ${agent.roce_transport ? 'enabled' : 'disabled'}`);
		lines.push(`Self-update: ${agent.self_update ? 'supported' : 'unsupported (pre-v0.7.11)'}`);
		if (agent.instance_id) lines.push(`Instance ID: ${agent.instance_id}`);
		return lines.join('\n');
	});

	let theme = $derived(cluster.activeTheme);
</script>

<section
	class="cockpit-card flex min-w-0 flex-col gap-2.5 overflow-hidden p-3.5 sm:p-4"
	style="border-color: {!node.reachable
		? 'var(--c-crimson)'
		: rdma.warn
			? 'var(--c-amber)'
			: 'color-mix(in srgb, var(--c-border) 50%, transparent)'}"
>
	<!-- Header -->
	<div class="flex items-center justify-between gap-2">
		<div class="flex min-w-0 items-center gap-2">
			<span
				class="h-2 w-2 shrink-0 rounded-full"
				style="background: {!node.reachable
					? 'var(--c-crimson)'
					: rdma.warn
						? 'var(--c-amber)'
						: 'var(--c-ok)'}"
				title={!node.reachable ? 'Offline' : rdma.warn ? 'RDMA warning' : 'Online'}
			></span>
			<h3 class="truncate text-sm font-bold tracking-wide" style="color: var(--c-text)">
				{name}
			</h3>
			{#if gpu}
				<span class="truncate text-xs" style="color: var(--c-muted)">
					· {gpu.revision?.toUpperCase() || gpu.name.replace('NVIDIA ', '')}
				</span>
			{/if}
			{#if agentSummary}
				<span
					class="truncate font-mono text-[11px]"
					style="color: var(--c-muted)"
					title={agentTooltip}
				>
					· {agentSummary}
				</span>
			{/if}
		</div>

		<div class="tabular flex shrink-0 items-center gap-1.5 font-mono text-[11px]">
			{#if rdmaLinks.length > 0}
				<span
					class="inline-flex items-center gap-1 font-medium"
					style="color: {rdma.warn ? 'var(--c-amber)' : 'var(--c-subtext)'}"
					title={rdmaLinks.map(formatRdmaLinkTooltip).join('\n')}
				>
					<Network class="h-3 w-3" style="color: {rdma.warn ? 'var(--c-amber)' : 'var(--c-ok)'}" />
					{rdma.active}/{rdma.total}×{rdmaLinks[0]?.rate_gbps ?? 200}G{rdma.badgeSuffix}
				</span>
			{/if}
			{#if gpu?.pstate}
				{#if rdmaLinks.length > 0}
					<span style="color: var(--c-muted)">·</span>
				{/if}
				<span style="color: var(--c-muted)">{gpu.pstate}</span>
			{/if}
			{#if !node.reachable}
				{#if rdmaLinks.length > 0 || gpu?.pstate}
					<span style="color: var(--c-muted)">·</span>
				{/if}
				<span
					class="inline-flex items-center gap-1 font-semibold"
					style="color: var(--c-crimson)"
				>
					<AlertTriangle class="h-3 w-3" /> Offline
				</span>
			{/if}
		</div>
	</div>

	<!-- Metric Bars -->
	<dl
		class="space-y-2 border-t pt-2.5 text-xs"
		style="border-color: color-mix(in srgb, var(--c-border) 28%, transparent)"
	>
		<!-- GPU Row: % · SM/Max MHz · GPU Temp -->
		<div class="grid grid-cols-[2.4rem_1fr_auto] items-center gap-2.5">
			<dt class="font-mono font-semibold" style="color: var(--c-subtext)">GPU</dt>
			<dd class="h-1.5 overflow-hidden" style="background: var(--c-bg)">
				<div
					class="h-full transition-[width] duration-300"
					style="width: {gpuPct}%; background: {rampUsage(theme, gpuPct)}"
				></div>
			</dd>
			<dd class="tabular flex items-center gap-2 font-mono text-[11.5px]">
				<span class="w-8 text-right font-semibold" style="color: {rampUsage(theme, gpuPct)}">
					{gpuPct}%
				</span>
				{#if gpu?.clock_mhz != null}
					<span class="hidden sm:inline" style="color: var(--c-muted)">
						{gpu.clock_mhz}{#if gpu.sm_max_mhz}/{gpu.sm_max_mhz}{/if} MHz
					</span>
				{/if}
				{#if gpuTemp != null}
					<span class="w-9 text-right font-semibold" style="color: {rampTemp(theme, gpuTemp)}">
						{Math.round(gpuTemp)}°C
					</span>
				{/if}
			</dd>
		</div>

		<!-- CPU Row: % · CPU Temp -->
		<div class="grid grid-cols-[2.4rem_1fr_auto] items-center gap-2.5">
			<dt class="font-mono font-semibold" style="color: var(--c-subtext)">CPU</dt>
			<dd class="h-1.5 overflow-hidden" style="background: var(--c-bg)">
				<div
					class="h-full transition-[width] duration-300"
					style="width: {cpuPct}%; background: {rampUsage(theme, cpuPct)}"
				></div>
			</dd>
			<dd class="tabular flex items-center gap-2 font-mono text-[11.5px]">
				<span class="w-8 text-right font-semibold" style="color: {rampUsage(theme, cpuPct)}">
					{cpuPct}%
				</span>
				{#if cpuTemp != null}
					<span class="w-9 text-right font-semibold" style="color: {rampTemp(theme, cpuTemp)}">
						{Math.round(cpuTemp)}°C
					</span>
				{/if}
			</dd>
		</div>

		<!-- RAM Row -->
		<div class="grid grid-cols-[2.4rem_1fr_auto] items-center gap-2.5">
			<dt class="font-mono font-semibold" style="color: var(--c-subtext)">RAM</dt>
			<dd class="h-1.5 overflow-hidden" style="background: var(--c-bg)">
				<div
					class="h-full transition-[width] duration-300"
					style="width: {memPct}%; background: {rampUsage(theme, memPct)}"
				></div>
			</dd>
			<dd class="tabular flex items-center gap-2 font-mono text-[11.5px]">
				<span class="w-8 text-right font-semibold" style="color: {rampUsage(theme, memPct)}">
					{memPct}%
				</span>
				<span style="color: var(--c-subtext)">
					{fmtGib(memUsed, 0)}/{fmtGib(memTotal, 0)}
				</span>
			</dd>
		</div>
	</dl>

	<!-- Footer: Processes, Services, Disk Free & Throttle warnings -->
	<div
		class="flex flex-wrap items-center justify-between gap-2 border-t pt-2 font-mono text-[11px]"
		style="border-color: color-mix(in srgb, var(--c-border) 28%, transparent)"
	>
		<div class="flex flex-wrap items-center gap-x-3 gap-y-1">
			{#if gpu?.procs && gpu.procs.length > 0}
				{#each gpu.procs.slice(0, 2) as proc (proc.pid)}
					<span class="inline-flex items-center gap-1" style="color: var(--c-accent)">
						<span>▸</span>
						<span class="font-semibold">{proc.name}</span>
						<span style="color: var(--c-muted)">({proc.pid})</span>
						{#if proc.mem_bytes ?? proc.used_bytes}
							<span style="color: var(--c-subtext)">{fmtBytes(proc.mem_bytes ?? proc.used_bytes, 1)}</span>
						{/if}
					</span>
				{/each}
			{:else}
				<span style="color: var(--c-muted)">idle</span>
			{/if}

			{#each services as svc (svc.id)}
				<span class="inline-flex items-center gap-1" style="color: var(--c-muted)">
					<span style="color: {svc.state === 'ready' ? 'var(--c-ok)' : 'var(--c-border)'}">•</span>
					{svc.id}
				</span>
			{/each}
		</div>

		<div class="flex items-center gap-2.5">
			{#if node.disk_free != null}
				<span
					class="tabular inline-flex items-center gap-1"
					style="color: var(--c-muted)"
					title="Free disk space"
				>
					<HardDrive class="h-3 w-3" />
					{fmtBytes(node.disk_free, 1)}
				</span>
			{/if}
			{#if activeThrottle.length > 0}
				<span class="text-[10.5px] font-semibold uppercase" style="color: var(--c-amber)">
					!{activeThrottle[0]}
				</span>
			{/if}
		</div>
	</div>
</section>
