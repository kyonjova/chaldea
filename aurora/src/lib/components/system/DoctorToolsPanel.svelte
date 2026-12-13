<script lang="ts">
	import { onMount } from 'svelte';
	import {
		AlertTriangle,
		CheckCircle2,
		Info,
		Package,
		RefreshCw,
		ShieldCheck,
		XCircle
	} from '@lucide/svelte';
	import { fetchJsonOrNull } from '$lib/api';
	import type { DoctorReport, ToolStatus } from '$lib/types';

	// Doctor & Tools state
	let doctor = $state<DoctorReport | null>(null);
	let tools = $state<ToolStatus[]>([]);
	let checkingUpdates = $state(false);
	let loadingDoctor = $state(false);

	async function loadDoctorAndTools(checkUpdates: boolean, probeSsh = false) {
		loadingDoctor = true;
		if (checkUpdates) checkingUpdates = true;
		try {
			const [dData, tData] = await Promise.all([
				fetchJsonOrNull<DoctorReport>(`/api/doctor${probeSsh ? '?ssh=1' : ''}`),
				fetchJsonOrNull<{ tools?: ToolStatus[] }>(
					`/api/tools${checkUpdates ? '?check_updates=1' : ''}`
				)
			]);
			if (dData) doctor = dData;
			if (tData) tools = tData.tools ?? [];
		} finally {
			loadingDoctor = false;
			checkingUpdates = false;
		}
	}

	onMount(() => {
		void loadDoctorAndTools(false, false);
	});
</script>

		<!-- TAB 2: Doctor & Companion Tools -->
		<div class="grid grid-cols-1 gap-4 lg:grid-cols-2">
			<!-- Doctor Preflight -->
			<section class="cockpit-card space-y-3 p-4">
				<div class="flex items-center justify-between">
					<div class="flex items-center gap-2 text-xs font-bold uppercase" style="color: var(--c-accent)">
						<ShieldCheck class="h-4 w-4" />
						Chaldea Doctor ({doctor?.host ?? 'controller'})
					</div>
					<div class="flex items-center gap-1.5">
						<button
							type="button"
							class="inline-flex min-h-8 items-center gap-1 rounded-lg border px-2.5 text-xs transition hover:bg-white/5"
							style="border-color: var(--c-border); color: var(--c-subtext)"
							disabled={loadingDoctor}
							onclick={() => loadDoctorAndTools(false, false)}
						>
							<RefreshCw class="h-3 w-3 {loadingDoctor ? 'animate-spin' : ''}" />
							Re-run
						</button>
						<button
							type="button"
							class="inline-flex min-h-8 items-center gap-1 rounded-lg border px-2.5 text-xs transition hover:bg-white/5"
							style="border-color: var(--c-border); color: var(--c-accent)"
							disabled={loadingDoctor}
							onclick={() => loadDoctorAndTools(false, true)}
						>
							Probe SSH Peers
						</button>
					</div>
				</div>

				<div class="space-y-2">
					{#each doctor?.checks ?? [] as chk (chk.name)}
						<div class="rounded-xl p-2.5 text-xs" style="background: var(--c-bg)">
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
										<div class="mt-1 font-mono text-[11px]" style="color: var(--c-amber)">Hint: {chk.hint}</div>
									{/if}
								</div>
							</div>
						</div>
					{/each}
				</div>
			</section>

			<!-- Companion Tools -->
			<section class="cockpit-card space-y-3 p-4">
				<div class="flex items-center justify-between">
					<div class="flex items-center gap-2 text-xs font-bold uppercase" style="color: var(--c-cyan)">
						<Package class="h-4 w-4" />
						Companion Tools
					</div>
					<button
						type="button"
						class="inline-flex min-h-8 items-center gap-1 rounded-lg border px-2.5 text-xs font-medium transition hover:bg-white/5"
						style="border-color: var(--c-cyan); color: var(--c-cyan)"
						disabled={checkingUpdates}
						onclick={() => loadDoctorAndTools(true)}
					>
						<RefreshCw class="h-3 w-3 {checkingUpdates ? 'animate-spin' : ''}" />
						{checkingUpdates ? 'Checking…' : 'Check Updates'}
					</button>
				</div>

				<div class="space-y-2">
					{#each tools as tool (tool.name)}
						<div class="rounded-xl p-3 text-xs" style="background: var(--c-bg)">
							<div class="flex flex-wrap items-center justify-between gap-2">
								<span class="font-mono text-sm font-bold" style="color: var(--c-text)">{tool.name}</span>
								<div class="flex items-center gap-1.5">
									{#if tool.update_available === true}
										<span
											class="rounded-full px-2 py-0.5 font-mono text-[10px] font-semibold"
											style="background: color-mix(in srgb, var(--c-amber) 18%, transparent); color: var(--c-amber)"
										>
											Update: {tool.latest}
										</span>
									{:else if tool.update_available === false}
										<span
											class="rounded-full px-2 py-0.5 font-mono text-[10px] font-semibold"
											style="background: color-mix(in srgb, var(--c-ok) 18%, transparent); color: var(--c-ok)"
										>
											Up to date ({tool.latest})
										</span>
									{/if}
									<span class="cockpit-pill px-2 py-0.5 font-mono text-[11px]" style="color: var(--c-subtext)">
										{tool.installed ? tool.version || 'installed' : 'missing'}
									</span>
								</div>
							</div>
							<p class="mt-1 text-[11px]" style="color: var(--c-muted)">{tool.description}</p>
							{#if tool.update_error}
								<p class="mt-1 text-[11px]" style="color: var(--c-amber)">{tool.update_error}</p>
							{/if}
						</div>
					{/each}
				</div>
			</section>
		</div>
