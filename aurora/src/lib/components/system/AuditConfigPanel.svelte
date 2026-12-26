<script lang="ts">
	import { onMount, untrack } from 'svelte';
	import {
		FileCode2,
		History
	} from '@lucide/svelte';
	import { fetchJsonOrNull } from '$lib/api';
	import { createManagedEventSource, jsonEvent, type SseHandle } from '$lib/sse';
	import { cluster } from '$lib/stores/cluster.svelte';
	import type { AuditEntry } from '$lib/types';
	import { fmtTs } from '$lib/format';

	let { active = true }: { active?: boolean } = $props();

	// Audit & Config state
	let auditEntries = $state<AuditEntry[]>([]);
	let auditCategory = $state<string>('all');
	let redactedConfig = $state<Record<string, unknown> | null>(null);
	let showConfig = $state(false);

	let auditEs: SseHandle | null = null;

	const auditCategories = [
		'all',
		'auth',
		'control',
		'catalog',
		'schedule',
		'ups',
		'gateway',
		'maintenance',
		'downloads',
		'benchmarks',
		'services',
		'cores',
		'notify',
		'settings'
	];

	let categoryCounts = $derived.by(() => {
		const counts: Record<string, number> = { all: auditEntries.length };
		for (const entry of auditEntries) {
			if (entry.category) {
				counts[entry.category] = (counts[entry.category] ?? 0) + 1;
			}
		}
		return counts;
	});

	let filteredAudit = $derived(
		auditCategory === 'all'
			? auditEntries
			: auditEntries.filter((e) => e.category === auditCategory)
	);

	async function loadAuditAndConfig() {
		const [aData, cData] = await Promise.all([
			fetchJsonOrNull<{ entries?: AuditEntry[] }>('/api/audit?limit=100'),
			fetchJsonOrNull<Record<string, unknown>>('/api/config')
		]);
		if (aData) auditEntries = aData.entries ?? [];
		if (cData) redactedConfig = cData;
	}

	function connectAuditStream() {
		auditEs?.close();
		auditEs = createManagedEventSource('/api/audit/stream', {
			beforeReconnect: () => cluster.ensureSessionAlive(),
			events: {
				entry: jsonEvent<AuditEntry>((entry) => {
					auditEntries = [entry, ...auditEntries.slice(0, 199)];
				})
			}
		});
	}

	onMount(() => {
		void loadAuditAndConfig();
	});

	$effect(() => {
		if (!active) return;
		untrack(() => connectAuditStream());
		return () => {
			auditEs?.close();
			auditEs = null;
		};
	});
</script>

		<!-- TAB 3: Live Audit Timeline & Redacted Config -->
		<section class="cockpit-card overflow-hidden">
			<div class="flex flex-wrap items-center justify-between gap-2 px-4 py-3">
				<div class="flex items-center gap-2 text-xs font-bold uppercase" style="color: var(--c-accent)">
					<History class="h-4 w-4" />
					Live Activity &amp; Audit Timeline
				</div>
				<label class="inline-flex items-center gap-2 text-[11px]" style="color: var(--c-muted)">
					<span>Category</span>
					<select
						bind:value={auditCategory}
						aria-label="Filter audit category"
						class="tabular min-h-8 rounded-md border px-2 py-1 font-mono text-xs outline-none"
						style="background: var(--c-bg); border-color: var(--c-border); color: var(--c-text)"
					>
						{#each auditCategories as cat (cat)}
							<option value={cat}>
								{cat === 'all' ? 'All categories' : cat} ({categoryCounts[cat] ?? 0})
							</option>
						{/each}
					</select>
				</label>
			</div>

			<div
				class="divide-y border-t"
				style="border-color: color-mix(in srgb, var(--c-border) 35%, transparent)"
			>
				{#if filteredAudit.length === 0}
					<p class="p-6 text-center text-xs" style="color: var(--c-muted)">No audit entries in this category.</p>
				{:else}
					{#each filteredAudit as entry, idx (idx)}
						<div
							class="flex flex-wrap items-center justify-between gap-2 px-4 py-2.5 font-mono text-xs"
							style="border-color: color-mix(in srgb, var(--c-border) 25%, transparent)"
						>
							<div class="flex flex-wrap items-baseline gap-x-2.5 gap-y-0.5">
								<span class="tabular text-[11px]" style="color: var(--c-muted)">{fmtTs(entry.at)}</span>
								{#if entry.category}
									<span class="text-[11px]" style="color: var(--c-cyan)">{entry.category}</span>
								{/if}
								<span class="font-semibold" style="color: var(--c-text)">
									{entry.kind || entry.event || 'action'}
								</span>
								{#if entry.group}
									<span style="color: var(--c-accent)">{entry.group}</span>
								{/if}
								{#if entry.state}
									<span style="color: {entry.state === 'succeeded' ? 'var(--c-ok)' : 'var(--c-amber)'}">
										({entry.state})
									</span>
								{/if}
							</div>
							{#if entry.key}
								<span class="text-[11px]" style="color: var(--c-muted)">by {entry.key}</span>
							{/if}
						</div>
					{/each}
				{/if}
			</div>
		</section>

		<!-- Redacted Uplink Config -->
		<section class="cockpit-card overflow-hidden">
			<button
				type="button"
				class="flex w-full items-center justify-between px-4 py-3 text-xs font-bold uppercase"
				style="color: var(--c-subtext)"
				onclick={() => (showConfig = !showConfig)}
			>
				<span class="inline-flex items-center gap-2">
					<FileCode2 class="h-4 w-4" style="color: var(--c-cyan)" />
					Active Uplink Config (Secrets Redacted)
				</span>
				<span style="color: var(--c-muted)">{showConfig ? 'Hide' : 'Show'}</span>
			</button>
			{#if showConfig && redactedConfig}
				<pre
					class="max-h-80 overflow-auto border-t p-4 font-mono text-xs"
					style="background: var(--c-bg); border-color: color-mix(in srgb, var(--c-border) 35%, transparent); color: var(--c-subtext)"
				>{JSON.stringify(redactedConfig, null, 2)}</pre>
			{/if}
		</section>
