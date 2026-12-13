<script lang="ts">
	import StatusBadge from '$lib/components/StatusBadge.svelte';
	import type { FlareParityReport } from '$lib/types';

	let {
		parity,
		remoteMatchesTarget,
		targetChangedSummary,
		showDiffusionCol
	}: {
		parity: FlareParityReport;
		remoteMatchesTarget: boolean;
		targetChangedSummary: string;
		showDiffusionCol: boolean;
	} = $props();

	function shasMatch(a?: string | null, b?: string | null): boolean {
		const x = a?.trim() ?? '';
		const y = b?.trim() ?? '';
		if (x.length < 7 || y.length < 7) return false;
		if (!/^[0-9a-fA-F]+$/.test(x) || !/^[0-9a-fA-F]+$/.test(y)) return false;
		const len = Math.min(x.length, y.length);
		return x.slice(0, len).toLowerCase() === y.slice(0, len).toLowerCase();
	}
</script>

<!-- Fleet Parity Summary Table -->
{#if parity.remote && remoteMatchesTarget}
	{@const rem = parity.remote}
	<div
		class="flex flex-wrap items-center gap-x-4 gap-y-1.5 rounded-xl border px-3 py-2 font-mono text-[11px]"
		style="background: var(--c-bg); border-color: color-mix(in srgb, var(--c-border) 45%, transparent); color: var(--c-subtext)"
	>
		<div class="flex items-center gap-1.5">
			<span style="color: var(--c-muted)">Target ({rem.core_repo_url.replace(/^https:\/\/github\.com\//, '')}@{rem.core_branch}):</span>
			{#if rem.remote_core_sha}
				<strong style="color: var(--c-text)">{rem.remote_core_sha}</strong>
				{#if rem.core_update_available === false}
					<StatusBadge tone="ok" size="xs">Up to date</StatusBadge>
				{:else if rem.core_update_available === true}
					<StatusBadge tone="amber" size="xs">Update available</StatusBadge>
				{:else}
					<StatusBadge
						tone="muted"
						size="xs"
						title="One or more Sparks did not report a core SHA — see mismatches below"
					>
						Partial fleet data
					</StatusBadge>
				{/if}
			{:else if rem.core_remote_error}
				<span style="color: var(--c-amber)" title={rem.core_remote_error}>remote unreachable</span>
			{/if}
		</div>
		{#if rem.upstream_main_sha && !(rem.core_repo_url === rem.upstream_core_url && rem.core_branch === rem.upstream_core_branch)}
			<div class="flex items-center gap-1.5">
				<span style="color: var(--c-muted)">Upstream NVIDIA@main:</span>
				<strong style="color: var(--c-text)">{rem.upstream_main_sha}</strong>
				{#if rem.upstream_differs === true}
					<span style="color: var(--c-cyan)">(differs from fleet)</span>
				{:else if rem.upstream_differs === false}
					<span style="color: var(--c-ok)">(matches fleet)</span>
				{:else}
					<span style="color: var(--c-muted)">(partial fleet data)</span>
				{/if}
			</div>
		{/if}
		{#if rem.recipes_checked}
			<div class="flex items-center gap-1.5">
				<span style="color: var(--c-muted)">Recipes@{rem.recipes_branch}:</span>
				{#if rem.remote_recipes_sha}
					<strong style="color: var(--c-text)">{rem.remote_recipes_sha}</strong>
					{#if rem.recipes_update_available === false}
						<span style="color: var(--c-ok)">up to date</span>
					{:else if rem.recipes_update_available === true}
						<span style="color: var(--c-amber)">update available</span>
					{:else}
						<span style="color: var(--c-muted)">partial fleet data</span>
					{/if}
				{:else if rem.recipes_remote_error}
					<span style="color: var(--c-amber)" title={rem.recipes_remote_error}>remote unreachable</span>
				{/if}
			</div>
		{/if}
		{#if rem.diffusion_recipes_checked}
			<div class="flex items-center gap-1.5">
				<span style="color: var(--c-muted)">Diffusion@{rem.diffusion_recipes_branch}:</span>
				{#if rem.remote_diffusion_recipes_sha}
					<strong style="color: var(--c-text)">{rem.remote_diffusion_recipes_sha}</strong>
					{#if rem.diffusion_recipes_update_available === false}
						<span style="color: var(--c-ok)">up to date</span>
					{:else if rem.diffusion_recipes_update_available === true}
						<span style="color: var(--c-amber)">update available</span>
					{:else}
						<span style="color: var(--c-muted)">partial fleet data</span>
					{/if}
				{:else if rem.diffusion_recipes_remote_error}
					<span style="color: var(--c-amber)" title={rem.diffusion_recipes_remote_error}>remote unreachable</span>
				{/if}
			</div>
		{/if}
	</div>
{:else if parity.remote}
	<div
		class="flex flex-wrap items-center justify-between gap-2 rounded-xl border px-3 py-2 font-mono text-[11px]"
		style="background: var(--c-bg); border-color: color-mix(in srgb, var(--c-amber) 45%, transparent); color: var(--c-subtext)"
	>
		<span>
			Target changed ({targetChangedSummary}) — click <strong>Check Parity</strong> to compare against the new remote.
		</span>
	</div>
{/if}

<div class="overflow-x-auto rounded-xl border" style="border-color: color-mix(in srgb, var(--c-border) 45%, transparent)">
	<table class="w-full text-left font-mono text-[11px]">
		<thead style="background: var(--c-surface-alt); color: var(--c-muted)">
			<tr>
				<th class="px-3 py-2">Node</th>
				<th class="px-3 py-2">Core SHA</th>
				<th class="px-3 py-2">Recipes SHA</th>
				{#if showDiffusionCol}
					<th class="px-3 py-2">Diffusion SHA</th>
				{/if}
				<th class="px-3 py-2">flare --version</th>
				<th class="px-3 py-2">selene</th>
				<th class="px-3 py-2">flare-agent</th>
			</tr>
		</thead>
		<tbody class="divide-y" style="border-color: color-mix(in srgb, var(--c-border) 25%, transparent)">
			{#each parity.order as nodeName (nodeName)}
				{@const p = parity.nodes[nodeName]}
				<tr style="background: var(--c-bg); color: var(--c-text)">
					<td class="px-3 py-1.5 font-semibold">{nodeName}</td>
					<td class="px-3 py-1.5">
						{p?.core_sha ?? '—'}
						{#if p?.core_branch}<span style="color: var(--c-muted)">({p.core_branch})</span>{/if}
						{#if p?.built_core_sha && p?.core_sha && !shasMatch(p.built_core_sha, p.core_sha)}
							<span class="ml-1 rounded px-1.5 py-0.5 text-[10px]" style="background: color-mix(in srgb, var(--c-amber) 18%, var(--c-bg)); color: var(--c-amber)">built {p.built_core_sha} ≠ checkout</span>
						{/if}
					</td>
					<td class="px-3 py-1.5">{p?.recipes_sha ?? '—'}</td>
					{#if showDiffusionCol}
						<td class="px-3 py-1.5">{p?.diffusion_recipes_sha ?? '—'}</td>
					{/if}
					<td class="px-3 py-1.5">{p?.flare_version ?? '—'}</td>
					<td class="px-3 py-1.5" style="color: {p?.selene_status === 'installed' ? 'var(--c-ok)' : p?.selene_status === 'skipped' ? 'var(--c-muted)' : 'var(--c-crimson)'}">
						{p?.selene_status ?? '—'}
					</td>
					<td class="px-3 py-1.5" style="color: {p?.agent_state === 'active' ? 'var(--c-ok)' : 'var(--c-amber)'}">
						{p?.agent_state ?? '—'}
					</td>
				</tr>
			{/each}
		</tbody>
	</table>
	{#if parity.mismatches.length > 0}
		<div class="border-t px-3 py-2 text-[11px]" style="border-color: color-mix(in srgb, var(--c-amber) 40%, transparent); color: var(--c-amber)">
			{parity.mismatches.join(' · ')}
		</div>
	{/if}
</div>
