<script lang="ts">
	import { onMount } from 'svelte';
	import {
		AlertTriangle,
		ArrowUpCircle,
		CheckCircle2,
		Info,
		Package,
		RefreshCw,
		ShieldCheck,
		XCircle
	} from '@lucide/svelte';
	import { apiGet, apiPost } from '$lib/api';
	import AlertBanner from '$lib/components/AlertBanner.svelte';
	import StatusBadge from '$lib/components/StatusBadge.svelte';
	import { cluster } from '$lib/stores/cluster.svelte';
	import { toolRepoUrl } from '$lib/tools';
	import type { DoctorReport, ToolStatus, ToolUpgradeResult } from '$lib/types';

	// Doctor & Tools state
	let doctor = $state<DoctorReport | null>(null);
	let tools = $state<ToolStatus[]>([]);
	let doctorError = $state<string | null>(null);
	let toolsError = $state<string | null>(null);
	let checkingUpdates = $state(false);
	let loadingDoctor = $state(false);
	let fabricMode = $state('ring');
	let upgradingTool = $state<string | null>(null);
	let toolUpgradeLogs = $state<Record<string, string>>({});
	let doctorSeq = 0;
	let toolsSeq = 0;

	async function loadDoctor(probeSsh = false) {
		const seq = ++doctorSeq;
		loadingDoctor = true;
		doctorError = null;
		try {
			const params = new URLSearchParams();
			if (probeSsh) params.set('ssh', '1');
			const query = params.toString();
			const res = await apiGet<DoctorReport>(`/api/doctor${query ? `?${query}` : ''}`, {
				fallbackError: 'Loading doctor diagnostics failed'
			});
			if (seq === doctorSeq) {
				if (res.ok) doctor = res.data;
				else doctorError = res.error;
			}
		} finally {
			if (seq === doctorSeq) {
				loadingDoctor = false;
			}
		}
	}

	async function probeFabric() {
		const seq = ++doctorSeq;
		loadingDoctor = true;
		doctorError = null;
		try {
			const res = await apiPost<DoctorReport>(
				'/api/doctor/fabric',
				{ mode: fabricMode },
				{ fallbackError: 'Orbit fabric probe failed' }
			);
			if (seq !== doctorSeq) return;
			if (res.ok) {
				doctor = res.data;
			} else {
				doctorError = res.error;
				cluster.pushToast('err', res.error);
			}
		} finally {
			if (seq === doctorSeq) loadingDoctor = false;
		}
	}

	async function loadTools(checkUpdates: boolean) {
		const seq = ++toolsSeq;
		if (checkUpdates) checkingUpdates = true;
		toolsError = null;
		try {
			const res = await apiGet<{ tools?: ToolStatus[] }>(
				`/api/tools${checkUpdates ? '?check_updates=1' : ''}`,
				{ fallbackError: 'Loading companion tools failed' }
			);
			if (seq === toolsSeq) {
				if (res.ok) tools = res.data.tools ?? [];
				else toolsError = res.error;
			}
		} finally {
			if (seq === toolsSeq) {
				checkingUpdates = false;
			}
		}
	}

	async function upgradeTool(name: string) {
		if (upgradingTool) return;
		upgradingTool = name;
		toolUpgradeLogs = { ...toolUpgradeLogs, [name]: '' };
		try {
			const res = await apiPost<ToolUpgradeResult>(
				`/api/tools/${encodeURIComponent(name)}/upgrade`,
				undefined,
				{ fallbackError: `${name} upgrade failed` }
			);
			if (!res.ok) {
				cluster.pushToast('err', res.error);
				toolUpgradeLogs = { ...toolUpgradeLogs, [name]: res.error };
				return;
			}
			const from = res.data.previous_version ?? 'none';
			const to = res.data.new_version ?? 'latest';
			cluster.pushToast(
				'ok',
				from === to ? `${name} (${to}) is already up to date` : `Upgraded ${name}: ${from} → ${to}`
			);
			if (res.data.output) {
				toolUpgradeLogs = { ...toolUpgradeLogs, [name]: res.data.output };
			}
			await loadTools(true);
		} finally {
			upgradingTool = null;
		}
	}

	onMount(() => {
		void loadDoctor(false);
		void loadTools(false);
	});
</script>

<!-- TAB 2: Doctor & Companion Tools -->
<div class="grid grid-cols-1 gap-4 lg:grid-cols-2">
	<!-- Doctor Preflight -->
	<section class="cockpit-card overflow-hidden">
		<div
			class="flex flex-wrap items-center justify-between gap-2 border-b px-4 py-3"
			style="border-color: color-mix(in srgb, var(--c-border) 35%, transparent)"
		>
			<div
				class="flex items-center gap-2 text-xs font-bold uppercase"
				style="color: var(--c-accent)"
			>
				<ShieldCheck class="h-4 w-4" />
				Chaldea Doctor ({doctor?.host ?? 'controller'})
			</div>
			<div class="flex flex-wrap items-center gap-3 text-xs">
				<button
					type="button"
					class="inline-flex min-h-8 items-center gap-1 font-medium transition hover:underline disabled:opacity-45"
					style="color: var(--c-subtext)"
					disabled={loadingDoctor}
					onclick={() => loadDoctor(false)}
				>
					<RefreshCw class="h-3 w-3 {loadingDoctor ? 'animate-spin' : ''}" />
					Re-run
				</button>
				<button
					type="button"
					class="inline-flex min-h-8 items-center gap-1 font-semibold transition hover:underline disabled:opacity-45"
					style="color: var(--c-accent)"
					disabled={loadingDoctor}
					onclick={() => loadDoctor(true)}
				>
					Probe SSH Peers
				</button>
				<div class="inline-flex items-center gap-1.5">
					<select
						bind:value={fabricMode}
						aria-label="Orbit fabric check mode"
						title="Read-only Orbit fabric check mode; Chaldea never passes --write"
						class="min-h-8 rounded-md border px-2 text-xs outline-none"
						style="background: var(--c-bg); border-color: var(--c-border); color: var(--c-text)"
					>
						<option value="ring">Fabric: ring</option>
						<option value="chain">Fabric: chain</option>
						<option value="ring,proxy">Fabric: ring + proxy</option>
						<option value="chain,proxy">Fabric: chain + proxy</option>
						<option value="ring,switch-only">Fabric: ring switch-only</option>
						<option value="chain,switch-only">Fabric: chain switch-only</option>
					</select>
					<button
						type="button"
						class="inline-flex min-h-8 items-center gap-1 font-medium transition hover:underline disabled:opacity-45"
						style="color: var(--c-cyan)"
						disabled={loadingDoctor}
						onclick={() => probeFabric()}
					>
						Probe Fabric
					</button>
				</div>
			</div>
		</div>

		{#if doctorError}
			<div class="px-4 pt-3">
				<AlertBanner tone="error" message={doctorError} ondismiss={() => (doctorError = null)} />
			</div>
		{/if}

		<div
			class="divide-y"
			style="border-color: color-mix(in srgb, var(--c-border) 30%, transparent)"
		>
			{#each doctor?.checks ?? [] as chk (chk.name)}
				<div
					class="px-4 py-2.5 text-xs"
					style="border-color: color-mix(in srgb, var(--c-border) 28%, transparent)"
				>
					<div class="flex items-start gap-2">
						{#if chk.status === 'pass'}
							<CheckCircle2 class="mt-0.5 h-4 w-4 shrink-0" style="color: var(--c-ok)" />
						{:else if chk.status === 'warn'}
							<AlertTriangle class="mt-0.5 h-4 w-4 shrink-0" style="color: var(--c-amber)" />
						{:else if chk.status === 'fail'}
							<XCircle class="mt-0.5 h-4 w-4 shrink-0" style="color: var(--c-crimson)" />
						{:else}
							<Info class="mt-0.5 h-4 w-4 shrink-0" style="color: var(--c-cyan)" />
						{/if}
						<div class="min-w-0 flex-1">
							<div class="font-mono font-semibold" style="color: var(--c-text)">{chk.name}</div>
							<div class="mt-0.5 break-words" style="color: var(--c-subtext)">{chk.detail}</div>
							{#if chk.hint}
								<div class="mt-1 font-mono text-[11px]" style="color: var(--c-amber)">
									Hint: {chk.hint}
								</div>
							{/if}
						</div>
					</div>
				</div>
			{/each}
		</div>
	</section>

	<!-- Companion Tools -->
	<section class="cockpit-card overflow-hidden">
		<div
			class="flex items-center justify-between gap-2 border-b px-4 py-3"
			style="border-color: color-mix(in srgb, var(--c-border) 35%, transparent)"
		>
			<div class="flex items-center gap-2 text-xs font-bold uppercase" style="color: var(--c-cyan)">
				<Package class="h-4 w-4" />
				Companion Tools
			</div>
			<button
				type="button"
				class="inline-flex min-h-8 items-center gap-1 text-xs font-semibold transition hover:underline disabled:opacity-45"
				style="color: var(--c-cyan)"
				disabled={checkingUpdates}
				onclick={() => loadTools(true)}
			>
				<RefreshCw class="h-3 w-3 {checkingUpdates ? 'animate-spin' : ''}" />
				{checkingUpdates ? 'Checking…' : 'Check Updates'}
			</button>
		</div>

		{#if toolsError}
			<div class="px-4 pt-3">
				<AlertBanner tone="error" message={toolsError} ondismiss={() => (toolsError = null)} />
			</div>
		{/if}

		<div
			class="divide-y"
			style="border-color: color-mix(in srgb, var(--c-border) 30%, transparent)"
		>
			{#each tools as tool (tool.name)}
				{@const repoUrl = toolRepoUrl(tool.repo)}
				<div
					class="px-4 py-3 text-xs"
					style="border-color: color-mix(in srgb, var(--c-border) 28%, transparent)"
				>
					<div class="flex flex-wrap items-center justify-between gap-2">
						<div class="flex flex-wrap items-baseline gap-x-2 gap-y-0.5">
							{#if repoUrl}
								<a
									href={repoUrl}
									target="_blank"
									rel="noopener noreferrer"
									class="font-mono text-sm font-bold underline-offset-2 transition hover:underline"
									style="color: var(--c-text)"
									title="Open {tool.name} repository"
								>
									{tool.name}
								</a>
							{:else}
								<span class="font-mono text-sm font-bold" style="color: var(--c-text)">
									{tool.name}
								</span>
							{/if}
							<span class="tabular font-mono text-[11px]" style="color: var(--c-muted)">
								{tool.installed ? tool.version || 'installed' : 'missing'}
							</span>
						</div>

						<div class="flex flex-wrap items-center gap-2.5">
							{#if tool.update_available === true}
								<StatusBadge tone="amber" size="xs" mono uppercase={false}>
									Update: {tool.latest}
								</StatusBadge>
							{:else if tool.update_available === false}
								<StatusBadge tone="ok" size="xs" mono uppercase={false}>
									Up to date ({tool.latest})
								</StatusBadge>
							{/if}
							{#if tool.upgradeable}
								{@const upToDate = tool.update_available === false}
								{@const busy = upgradingTool !== null}
								<button
									type="button"
									disabled={busy || upToDate}
									class="inline-flex min-h-7 items-center gap-1 text-[11px] font-semibold transition hover:underline disabled:cursor-not-allowed disabled:opacity-40"
									style="color: {tool.update_available === true
										? 'var(--c-amber)'
										: 'var(--c-subtext)'}"
									title={upgradingTool === tool.name
										? `${tool.name} upgrade is running`
										: upToDate
											? `${tool.name} is already up to date`
											: busy
												? 'Another upgrade is in progress'
												: tool.update_available === true
													? tool.name === 'orca-server'
														? 'Run allowlisted orca-update-server --yes (preserves stopped on-demand state or restarts cleanly if active)'
														: `Run allowlisted ${tool.name} upgrade`
													: `Run allowlisted ${tool.name} upgrade (upstream version not checked)`}
									onclick={() => upgradeTool(tool.name)}
								>
									<ArrowUpCircle
										class="h-3 w-3 {upgradingTool === tool.name ? 'animate-spin' : ''}"
									/>
									{upgradingTool === tool.name ? 'Upgrading…' : 'Upgrade'}
								</button>
							{:else if tool.update_available === true && tool.upgrade_hint}
								<code
									class="max-w-full font-mono text-[10.5px] break-all"
									style="color: var(--c-amber)"
									title="Upgrade manually with this command"
								>
									{tool.upgrade_hint}
								</code>
							{/if}
						</div>
					</div>
					<p class="mt-1 text-[11px]" style="color: var(--c-muted)">{tool.description}</p>
					{#if tool.update_error}
						<p class="mt-1 text-[11px]" style="color: var(--c-amber)">{tool.update_error}</p>
					{/if}
					{#if toolUpgradeLogs[tool.name]}
						<pre
							class="mt-2 max-h-36 overflow-auto border-t p-2 font-mono text-[10.5px] leading-relaxed whitespace-pre-wrap"
							style="border-color: color-mix(in srgb, var(--c-border) 35%, transparent); background: var(--c-bg); color: var(--c-subtext)">{toolUpgradeLogs[
								tool.name
							]}</pre>
					{/if}
				</div>
			{/each}
		</div>
	</section>
</div>
