<script lang="ts">
	import { cluster } from '$lib/stores/cluster.svelte';
	import type { FlareParityReport, NodeAgentInfo } from '$lib/types';

	let {
		parity,
		targetChangedSummary,
		showDiffusionCol,
		targetVersion = null
	}: {
		parity: FlareParityReport;
		targetChangedSummary: string;
		showDiffusionCol: boolean;
		targetVersion?: string | null;
	} = $props();

	let isRelease = $derived(parity.channel === 'release');

	function shasMatch(a?: string | null, b?: string | null): boolean {
		const x = a?.trim() ?? '';
		const y = b?.trim() ?? '';
		if (x.length < 7 || y.length < 7) return false;
		if (!/^[0-9a-fA-F]+$/.test(x) || !/^[0-9a-fA-F]+$/.test(y)) return false;
		const len = Math.min(x.length, y.length);
		return x.slice(0, len).toLowerCase() === y.slice(0, len).toLowerCase();
	}

	function agentForNode(nodeName: string): NodeAgentInfo | null {
		return cluster.sample?.nodes[nodeName]?.agent ?? null;
	}

	function formatOrbitMeta(agent: NodeAgentInfo | null): string {
		if (!agent) return '—';
		const parts: string[] = [];
		if (agent.cli_version) {
			const v = agent.cli_version.trim();
			parts.push(v.startsWith('v') || v.startsWith('V') ? v : `v${v}`);
		}
		if (agent.os || agent.arch) {
			parts.push([agent.os, agent.arch].filter(Boolean).join('/'));
		}
		if (agent.roce_transport) parts.push('RoCE');
		if (agent.self_update) parts.push('self-update');
		return parts.length > 0 ? parts.join(' · ') : '—';
	}

	function orbitTooltip(agent: NodeAgentInfo | null): string {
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
	}
</script>

<!-- Fleet Parity Summary Strip (flat hairline, no nested boxes or pill confetti) -->
{#if isRelease}
	<div
		class="flex flex-wrap items-center gap-x-3 gap-y-1 border-t pt-2.5 font-mono text-[11px]"
		style="border-color: color-mix(in srgb, var(--c-border) 35%, transparent); color: var(--c-subtext)"
	>
		<span style="color: var(--c-muted)">
			Channel: <strong style="color: var(--c-text)">Release Binary (Orbit)</strong>
		</span>
		{#if targetVersion}
			<span>
				· Target: <strong style="color: var(--c-text)">{targetVersion}</strong>
			</span>
		{/if}
		<span
			class="font-semibold"
			style="color: {parity.parity_ok ? 'var(--c-ok)' : 'var(--c-amber)'}"
		>
			· {parity.parity_ok ? 'Fleet versions match' : 'Version or agent drift detected'}
		</span>
	</div>
{:else if parity.remote && !targetChangedSummary}
	{@const rem = parity.remote}
	<div
		class="flex flex-wrap items-center gap-x-3 gap-y-1 border-t pt-2.5 font-mono text-[11px]"
		style="border-color: color-mix(in srgb, var(--c-border) 35%, transparent); color: var(--c-subtext)"
	>
		<span>
			<span style="color: var(--c-muted)">
				Target ({rem.core_repo_url.replace(/^https:\/\/github\.com\//, '')}@{rem.core_branch}):
			</span>
			{#if rem.remote_core_sha}
				<strong class="ml-1" style="color: var(--c-text)">{rem.remote_core_sha}</strong>
				{#if rem.core_update_available === false}
					<span class="ml-1 font-semibold" style="color: var(--c-ok)">· Up to date</span>
				{:else if rem.core_update_available === true}
					<span class="ml-1 font-semibold" style="color: var(--c-amber)">· Update available</span>
				{:else}
					<span
						class="ml-1"
						style="color: var(--c-muted)"
						title="One or more Sparks did not report a core SHA — see mismatches below"
					>
						· Partial fleet data
					</span>
				{/if}
			{:else if rem.core_remote_error}
				<span class="ml-1" style="color: var(--c-amber)" title={rem.core_remote_error}>
					remote unreachable
				</span>
			{/if}
		</span>
		{#if rem.upstream_main_sha && !(rem.core_repo_url === rem.upstream_core_url && rem.core_branch === rem.upstream_core_branch)}
			<span>
				· <span style="color: var(--c-muted)">Upstream NVIDIA@main:</span>
				<strong class="ml-1" style="color: var(--c-text)">{rem.upstream_main_sha}</strong>
				{#if rem.upstream_differs === true}
					<span style="color: var(--c-cyan)"> (differs from fleet)</span>
				{:else if rem.upstream_differs === false}
					<span style="color: var(--c-ok)"> (matches fleet)</span>
				{:else}
					<span style="color: var(--c-muted)"> (partial fleet data)</span>
				{/if}
			</span>
		{/if}
		{#if rem.recipes_checked}
			<span>
				· <span style="color: var(--c-muted)">Recipes@{rem.recipes_branch}:</span>
				{#if rem.remote_recipes_sha}
					<strong class="ml-1" style="color: var(--c-text)">{rem.remote_recipes_sha}</strong>
					{#if rem.recipes_update_available === false}
						<span style="color: var(--c-ok)"> up to date</span>
					{:else if rem.recipes_update_available === true}
						<span style="color: var(--c-amber)"> update available</span>
					{:else}
						<span style="color: var(--c-muted)"> partial fleet data</span>
					{/if}
				{:else if rem.recipes_remote_error}
					<span style="color: var(--c-amber)" title={rem.recipes_remote_error}>
						remote unreachable
					</span>
				{/if}
			</span>
		{/if}
		{#if rem.diffusion_recipes_checked}
			<span>
				· <span style="color: var(--c-muted)">Diffusion@{rem.diffusion_recipes_branch}:</span>
				{#if rem.remote_diffusion_recipes_sha}
					<strong class="ml-1" style="color: var(--c-text)">
						{rem.remote_diffusion_recipes_sha}
					</strong>
					{#if rem.diffusion_recipes_update_available === false}
						<span style="color: var(--c-ok)"> up to date</span>
					{:else if rem.diffusion_recipes_update_available === true}
						<span style="color: var(--c-amber)"> update available</span>
					{:else}
						<span style="color: var(--c-muted)"> partial fleet data</span>
					{/if}
				{:else if rem.diffusion_recipes_remote_error}
					<span style="color: var(--c-amber)" title={rem.diffusion_recipes_remote_error}>
						remote unreachable
					</span>
				{/if}
			</span>
		{/if}
	</div>
{:else if parity.remote}
	<div
		class="border-t border-l-2 py-1.5 pl-2.5 font-mono text-[11px]"
		style="border-top-color: color-mix(in srgb, var(--c-border) 35%, transparent); border-left-color: var(--c-amber); color: var(--c-subtext)"
	>
		Target changed ({targetChangedSummary}) — click <strong>Check Parity</strong> to compare against
		the new remote.
	</div>
{/if}

<!-- Flat Hairline Parity Table -->
<div
	class="overflow-x-auto border-t"
	style="border-color: color-mix(in srgb, var(--c-border) 35%, transparent)"
>
	<table class="tabular w-full text-left font-mono text-[11px]">
		<thead
			class="border-b"
			style="border-color: color-mix(in srgb, var(--c-border) 35%, transparent); color: var(--c-muted)"
		>
			<tr>
				<th class="py-2 pr-3 font-semibold">Node</th>
				{#if isRelease}
					<th class="px-3 py-2 font-semibold">flare --version</th>
					<th class="px-3 py-2 font-semibold">Orbit Telemetry</th>
					<th class="py-2 pl-3 font-semibold">flare-agent</th>
				{:else}
					<th class="px-3 py-2 font-semibold">Core SHA</th>
					<th class="px-3 py-2 font-semibold">Recipes SHA</th>
					{#if showDiffusionCol}
						<th class="px-3 py-2 font-semibold">Diffusion SHA</th>
					{/if}
					<th class="px-3 py-2 font-semibold">flare --version</th>
					<th class="px-3 py-2 font-semibold">selene</th>
					<th class="py-2 pl-3 font-semibold">flare-agent</th>
				{/if}
			</tr>
		</thead>
		<tbody
			class="divide-y"
			style="border-color: color-mix(in srgb, var(--c-border) 22%, transparent)"
		>
			{#each parity.order as nodeName (nodeName)}
				{@const p = parity.nodes[nodeName]}
				{@const agent = agentForNode(nodeName)}
				<tr style="color: var(--c-text)">
					<td class="py-1.5 pr-3 font-semibold">{nodeName}</td>
					{#if isRelease}
						<td class="px-3 py-1.5">{p?.flare_version ?? '—'}</td>
						<td class="px-3 py-1.5" style="color: var(--c-subtext)" title={orbitTooltip(agent)}>
							{formatOrbitMeta(agent)}
						</td>
						<td
							class="py-1.5 pl-3 font-medium"
							style="color: {p?.agent_state === 'active' ? 'var(--c-ok)' : 'var(--c-amber)'}"
						>
							{p?.agent_state ?? '—'}
						</td>
					{:else}
						<td class="px-3 py-1.5">
							{p?.core_sha ?? '—'}
							{#if p?.core_branch}
								<span style="color: var(--c-muted)"> ({p.core_branch})</span>
							{/if}
							{#if p?.built_core_sha && p?.core_sha && !shasMatch(p.built_core_sha, p.core_sha)}
								<span class="ml-1 font-medium" style="color: var(--c-amber)">
									· built {p.built_core_sha} ≠ checkout
								</span>
							{/if}
						</td>
						<td class="px-3 py-1.5">{p?.recipes_sha ?? '—'}</td>
						{#if showDiffusionCol}
							<td class="px-3 py-1.5">{p?.diffusion_recipes_sha ?? '—'}</td>
						{/if}
						<td class="px-3 py-1.5" title={orbitTooltip(agent)}>
							{p?.flare_version ?? '—'}
							{#if agent?.roce_transport}
								<span style="color: var(--c-muted)"> · RoCE</span>
							{/if}
						</td>
						<td
							class="px-3 py-1.5"
							style="color: {p?.selene_status === 'installed'
								? 'var(--c-ok)'
								: p?.selene_status === 'skipped'
									? 'var(--c-muted)'
									: 'var(--c-crimson)'}"
						>
							{p?.selene_status ?? '—'}
						</td>
						<td
							class="py-1.5 pl-3 font-medium"
							style="color: {p?.agent_state === 'active' ? 'var(--c-ok)' : 'var(--c-amber)'}"
						>
							{p?.agent_state ?? '—'}
						</td>
					{/if}
				</tr>
			{/each}
		</tbody>
	</table>
	{#if parity.mismatches.length > 0}
		<div
			class="border-t border-l-2 py-1.5 pl-2.5 text-[11px]"
			style="border-top-color: color-mix(in srgb, var(--c-border) 30%, transparent); border-left-color: var(--c-amber); color: var(--c-amber)"
		>
			{parity.mismatches.join(' · ')}
		</div>
	{/if}
</div>
