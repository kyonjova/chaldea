<script lang="ts">
	import { AlertTriangle, HardDrive, Network } from '@lucide/svelte';
	import { fmtBytes, fmtGib } from '$lib/format';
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

	let powerW = $derived(gpu?.power_w ?? null);
	let powerScale = $derived(gpu?.power_limit_w ?? 85);
	let powerPct = $derived(
		powerW != null && powerScale > 0 ? Math.min(100, Math.round((powerW / powerScale) * 100)) : 0
	);

	let gpuTemp = $derived(gpu?.temperature ?? node.temperature ?? null);
	let cpuTemp = $derived(node.host?.cpu_temp_c ?? null);
	let rdmaLinks = $derived(node.host?.rdma_links ?? []);
	let rdmaActive = $derived(
		rdmaLinks.filter((l) => l.active ?? l.state.toUpperCase() === 'ACTIVE').length
	);
	let rdmaDegraded = $derived(rdmaLinks.length > 0 && rdmaActive < rdmaLinks.length);
	let rdmaHardErrors = $derived(
		rdmaLinks.reduce((sum, l) => {
			const e = l.errors;
			if (!e) return sum;
			return (
				sum +
				(e.port_rcv_errors ?? 0) +
				(e.port_xmit_discards ?? 0) +
				(e.link_downed ?? 0) +
				(e.symbol_error ?? 0) +
				(e.local_link_integrity_errors ?? 0)
			);
		}, 0)
	);
	let rdmaRetxErrors = $derived(
		rdmaLinks.reduce((sum, l) => {
			const e = l.errors;
			if (!e) return sum;
			return (
				sum +
				(e.out_of_sequence ?? 0) +
				(e.packet_seq_err ?? 0) +
				(e.roce_adp_retrans ?? 0)
			);
		}, 0)
	);
	let rdmaHasErrors = $derived(rdmaHardErrors > 0 || rdmaRetxErrors > 0);
	let rdmaWarn = $derived(rdmaDegraded || rdmaHasErrors);

	function formatRdmaLinkTooltip(l: (typeof rdmaLinks)[number]): string {
		const label = l.device ? `${l.device}:${l.port}` : String(l.port);
		const base = `${label} ${l.state} ${l.rate_gbps ?? '?'}G`;
		const e = l.errors;
		if (!e) return base;
		const bits: string[] = [];
		if (e.port_rcv_errors) bits.push(`rcv_err=${e.port_rcv_errors}`);
		if (e.port_xmit_discards) bits.push(`xmit_disc=${e.port_xmit_discards}`);
		if (e.link_downed) bits.push(`link_down=${e.link_downed}`);
		if (e.symbol_error) bits.push(`sym_err=${e.symbol_error}`);
		if (e.local_link_integrity_errors) bits.push(`link_integ=${e.local_link_integrity_errors}`);
		if (e.out_of_sequence) bits.push(`ooo=${e.out_of_sequence}`);
		if (e.packet_seq_err) bits.push(`pkt_seq=${e.packet_seq_err}`);
		if (e.roce_adp_retrans) bits.push(`roce_retx=${e.roce_adp_retrans}`);
		return bits.length > 0 ? `${base} · ${bits.join(', ')}` : base;
	}

	let activeThrottle = $derived(
		(gpu?.throttle ?? []).filter((t) => !(gpuPct < 5 && t.toLowerCase().includes('idle')))
	);

	let theme = $derived(cluster.activeTheme);
</script>

<section
	class="cockpit-card flex min-w-0 flex-col gap-3 overflow-hidden p-3.5 sm:p-4"
	style="border-color: {!node.reachable
		? 'var(--c-crimson)'
		: rdmaDegraded || rdmaHardErrors > 0
			? 'var(--c-amber)'
			: 'color-mix(in srgb, var(--c-border) 50%, transparent)'}"
>
	<!-- Header -->
	<div class="flex items-center justify-between gap-2">
		<div class="flex min-w-0 items-center gap-2">
			<span class="text-sm font-bold" style="color: var(--c-accent)">»</span>
			<h3 class="truncate text-sm font-bold tracking-wide" style="color: var(--c-text)">
				{name}
			</h3>
			{#if gpu}
				<span class="truncate text-xs" style="color: var(--c-muted)">
					· {gpu.revision?.toUpperCase() || gpu.name.replace('NVIDIA ', '')}
				</span>
			{/if}
		</div>

		<div class="flex shrink-0 items-center gap-1.5 text-[11px] font-medium">
			{#if rdmaLinks.length > 0}
				<span
					class="inline-flex items-center gap-1 rounded-full px-2 py-0.5 tabular"
					style="
						background: {rdmaWarn
						? 'color-mix(in srgb, var(--c-amber) 18%, transparent)'
						: 'var(--c-surface-alt)'};
						color: {rdmaWarn ? 'var(--c-amber)' : 'var(--c-ok)'};
					"
					title={rdmaLinks.map(formatRdmaLinkTooltip).join('\n')}
				>
					<Network class="h-3 w-3" />
					{rdmaActive}/{rdmaLinks.length}×{rdmaLinks[0]?.rate_gbps ?? 200}G{#if !rdmaDegraded && rdmaHardErrors > 0} · {rdmaHardErrors} err{:else if !rdmaDegraded && rdmaRetxErrors > 0} · {rdmaRetxErrors} retx{/if}
				</span>
			{/if}
			{#if gpu?.pstate}
				<span
					class="rounded-full px-2 py-0.5 font-mono text-[11px]"
					style="background: var(--c-surface-alt); color: var(--c-cyan)"
				>
					{gpu.pstate}
				</span>
			{/if}
			{#if !node.reachable}
				<span
					class="inline-flex items-center gap-1 rounded-full px-2 py-0.5"
					style="background: color-mix(in srgb, var(--c-crimson) 20%, transparent); color: var(--c-crimson)"
				>
					<AlertTriangle class="h-3 w-3" /> Offline
				</span>
			{/if}
		</div>
	</div>

	<!-- Metric Bars -->
	<div class="space-y-2 text-xs">
		<!-- GPU Row: % · SM/Max MHz · GPU Temp -->
		<div class="grid grid-cols-[2.4rem_1fr_auto] items-center gap-2.5">
			<span class="font-mono font-semibold" style="color: var(--c-subtext)">GPU</span>
			<div class="cockpit-track h-2.5 overflow-hidden rounded-full">
				<div
					class="h-full rounded-full transition-[width] duration-300"
					style="width: {gpuPct}%; background: {rampUsage(theme, gpuPct)}"
				></div>
			</div>
			<div class="tabular flex items-center gap-2 font-mono text-[11.5px]">
				<span class="w-8 text-right font-semibold" style="color: {rampUsage(theme, gpuPct)}">
					{gpuPct}%
				</span>
				{#if gpu?.sm_clock_mhz != null}
					<span class="hidden sm:inline" style="color: var(--c-muted)">
						{gpu.sm_clock_mhz}{#if gpu.sm_max_mhz}/{gpu.sm_max_mhz}{/if} MHz
					</span>
				{/if}
				{#if gpuTemp != null}
					<span class="w-9 text-right font-semibold" style="color: {rampTemp(theme, gpuTemp)}">
						{Math.round(gpuTemp)}°C
					</span>
				{/if}
			</div>
		</div>

		<!-- CPU Row: % · CPU Temp -->
		<div class="grid grid-cols-[2.4rem_1fr_auto] items-center gap-2.5">
			<span class="font-mono font-semibold" style="color: var(--c-subtext)">CPU</span>
			<div class="cockpit-track h-2.5 overflow-hidden rounded-full">
				<div
					class="h-full rounded-full transition-[width] duration-300"
					style="width: {cpuPct}%; background: {rampUsage(theme, cpuPct)}"
				></div>
			</div>
			<div class="tabular flex items-center gap-2 font-mono text-[11.5px]">
				<span class="w-8 text-right font-semibold" style="color: {rampUsage(theme, cpuPct)}">
					{cpuPct}%
				</span>
				{#if cpuTemp != null}
					<span class="w-9 text-right font-semibold" style="color: {rampTemp(theme, cpuTemp)}">
						{Math.round(cpuTemp)}°C
					</span>
				{/if}
			</div>
		</div>

		<!-- RAM Row -->
		<div class="grid grid-cols-[2.4rem_1fr_auto] items-center gap-2.5">
			<span class="font-mono font-semibold" style="color: var(--c-subtext)">RAM</span>
			<div class="cockpit-track h-2.5 overflow-hidden rounded-full">
				<div
					class="h-full rounded-full transition-[width] duration-300"
					style="width: {memPct}%; background: {rampUsage(theme, memPct)}"
				></div>
			</div>
			<div class="tabular flex items-center gap-2 font-mono text-[11.5px]">
				<span class="w-8 text-right font-semibold" style="color: {rampUsage(theme, memPct)}">
					{memPct}%
				</span>
				<span style="color: var(--c-subtext)">
					{fmtGib(memUsed, 0)}/{fmtGib(memTotal, 0)}
				</span>
			</div>
		</div>

		<!-- PWR + Disk Row -->
		<div class="grid grid-cols-[2.4rem_1fr_auto] items-center gap-2.5">
			<span class="font-mono font-semibold" style="color: var(--c-subtext)">PWR</span>
			<div class="cockpit-track h-2.5 overflow-hidden rounded-full">
				<div
					class="h-full rounded-full transition-[width] duration-300"
					style="width: {powerPct}%; background: {rampUsage(theme, powerPct)}"
				></div>
			</div>
			<div class="tabular flex items-center gap-2.5 font-mono text-[11.5px]">
				<span style="color: var(--c-text)">
					{powerW != null ? `${Math.round(powerW)}W` : '—'}
				</span>
				{#if node.disk_free != null}
					<span class="inline-flex items-center gap-1" style="color: var(--c-muted)">
						<HardDrive class="h-3 w-3" />
						{fmtBytes(node.disk_free, 1)}
					</span>
				{/if}
			</div>
		</div>
	</div>

	<!-- Footer: Processes, Services & Throttle warnings -->
	<div
		class="flex flex-wrap items-center justify-between gap-2 border-t pt-2 font-mono text-[11px]"
		style="border-color: color-mix(in srgb, var(--c-border) 30%, transparent)"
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
					<span
						class="h-1.5 w-1.5 rounded-full"
						style="background: {svc.state === 'ready' ? 'var(--c-ok)' : 'var(--c-border)'}"
					></span>
					{svc.id}
				</span>
			{/each}
		</div>

		{#if activeThrottle.length > 0}
			<span
				class="rounded px-1.5 py-0.5 text-[10px] font-semibold uppercase"
				style="background: color-mix(in srgb, var(--c-amber) 18%, transparent); color: var(--c-amber)"
			>
				!{activeThrottle[0]}
			</span>
		{/if}
	</div>
</section>
