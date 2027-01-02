<script lang="ts">
	import '../app.css';
	import { onMount, untrack } from 'svelte';
	import { goto } from '$app/navigation';
	import { page } from '$app/state';
	import {
		Activity,
		Boxes,
		Cpu,
		Database,
		Download,
		ExternalLink,
		Gauge,
		KeyRound,
		LogOut,
		Menu,
		Palette,
		Terminal,
		Wrench,
		X,
		Zap
	} from '@lucide/svelte';
	import { apiPost } from '$lib/api';
	import { cluster } from '$lib/stores/cluster.svelte';
	import { fmtRateBps, fmtTps } from '$lib/format';
	import { parseDownloadProgress } from '$lib/downloadProgress';
	import { formatVersion, versionMismatch, versionTooltip } from '$lib/version';
	import ModalShell from '$lib/components/ModalShell.svelte';
	import ThemePickerModal from '$lib/components/ThemePickerModal.svelte';
	import LogsDrawer from '$lib/components/LogsDrawer.svelte';
	import ConfirmActionModal from '$lib/components/ConfirmActionModal.svelte';
	import type { Snippet } from 'svelte';
	import type { LayoutData } from './$types';

	let { data, children }: { data: LayoutData; children: Snippet } = $props();

	let isStandalonePage = $derived(
		page.url.pathname === '/login' || page.url.pathname === '/setup'
	);

	let mobileMoreOpen = $state(false);
	let auroraVersionMismatch = $derived(
		versionMismatch(data.version, cluster.health?.version)
	);

	const navItems = [
		{ href: '/', label: 'Overview', icon: Activity },
		{ href: '/models', label: 'Models', icon: Cpu },
		{ href: '/services', label: 'Services', icon: Boxes },
		{ href: '/benchmarks', label: 'Bench', icon: Gauge },
		{ href: '/catalog', label: 'Catalog', icon: Database },
		{ href: '/gateway', label: 'Gateway', icon: KeyRound },
		{ href: '/system', label: 'System', icon: Wrench }
	];

	const mobilePrimary = [
		{ href: '/', label: 'Overview', icon: Activity },
		{ href: '/models', label: 'Models', icon: Cpu },
		{ href: '/services', label: 'Services', icon: Boxes },
		{ href: '/catalog', label: 'Catalog', icon: Database }
	];

	let mobileMoreActive = $derived(
		page.url.pathname.startsWith('/gateway') ||
			page.url.pathname.startsWith('/benchmarks') ||
			page.url.pathname.startsWith('/system')
	);

	onMount(() => {
		cluster.initTheme();
		cluster.initLogsPrefs();
	});

	$effect(() => {
		if (!isStandalonePage) {
			untrack(() => cluster.start());
			return () => untrack(() => cluster.stop());
		}
	});

	$effect(() => {
		if (!mobileMoreOpen || typeof window === 'undefined') return;
		const mq = window.matchMedia('(min-width: 768px)');
		if (mq.matches) {
			mobileMoreOpen = false;
			return;
		}
		const onChange = (e: MediaQueryListEvent) => {
			if (e.matches) mobileMoreOpen = false;
		};
		mq.addEventListener('change', onChange);
		return () => mq.removeEventListener('change', onChange);
	});

	async function logout() {
		cluster.stop();
		await apiPost('/api/auth/logout');
		await goto('/login', { invalidateAll: true });
	}
</script>

{#if isStandalonePage}
	{@render children()}
{:else}
	{@const activeGroup = cluster.activeGroupMetrics}
	<div class="flex min-h-dvh flex-col md:flex-row">
		<!-- Desktop Left Sidebar -->
		<aside
			class="hidden w-56 shrink-0 flex-col border-r md:sticky md:top-0 md:flex md:h-dvh"
			style="background: color-mix(in srgb, var(--c-surface) 75%, var(--c-bg)); border-color: color-mix(in srgb, var(--c-border) 40%, transparent)"
		>
			<div
				class="pt-safe border-b"
				style="border-color: color-mix(in srgb, var(--c-border) 40%, transparent)"
			>
				<div class="flex min-h-14 items-center gap-2.5 px-4">
					<span class="text-lg leading-none" style="color: var(--c-accent)">✦</span>
					<div class="min-w-0 flex-1">
						<div class="text-sm font-bold tracking-wider uppercase" style="color: var(--c-text)">
							Chaldea
						</div>
						<div class="flex items-center gap-2">
							<div class="truncate text-[11px]" style="color: var(--c-muted)">
								{cluster.sample?.cluster ?? 'Aurora'}
							</div>
							{#if formatVersion(data.version)}
								<a
									href="https://github.com/kyonjova/chaldea/blob/main/CHANGELOG.md"
									target="_blank"
									rel="noopener noreferrer"
									class="tabular ml-auto shrink-0 text-[11px] transition hover:underline"
									style="color: {auroraVersionMismatch ? 'var(--c-crimson)' : 'var(--c-muted)'}"
									title={`${versionTooltip(data.version, cluster.health?.version)} · Open changelog`}
								>
									{formatVersion(data.version)}
								</a>
							{/if}
						</div>
					</div>
					{#if data.mockMode}
						<span
							class="ml-auto rounded-md px-1.5 py-0.5 text-[10px] font-semibold uppercase"
							style="background: color-mix(in srgb, var(--c-amber) 20%, transparent); color: var(--c-amber)"
						>
							DEMO
						</span>
					{/if}
				</div>
			</div>

			<nav class="flex-1 space-y-0.5 overflow-y-auto px-2 py-2.5" aria-label="Main navigation">
				{#each navItems as item (item.href)}
					{@const active =
						item.href === '/'
							? page.url.pathname === '/'
							: page.url.pathname.startsWith(item.href)}
					{@const Icon = item.icon}
					<a
						href={item.href}
						aria-current={active ? 'page' : undefined}
						class="flex items-center gap-2.5 border-l-2 py-2.5 pr-3 pl-2.5 text-sm transition hover:bg-[color-mix(in_srgb,var(--c-text)_6%,transparent)]"
						style="
							border-left-color: {active ? 'var(--c-accent)' : 'transparent'};
							background: {active ? 'color-mix(in srgb, var(--c-accent) 10%, transparent)' : 'transparent'};
							color: {active ? 'var(--c-accent)' : 'var(--c-subtext)'};
							font-weight: {active ? 600 : 500};
						"
					>
						<Icon class="h-4 w-4 shrink-0" />
						<span>{item.label}</span>
					</a>
				{/each}
			</nav>

			<div
				class="space-y-1.5 border-t p-2.5 text-xs"
				style="border-color: color-mix(in srgb, var(--c-border) 40%, transparent)"
			>
				<button
					type="button"
					class="flex w-full items-center justify-between rounded-md px-2.5 py-2 transition hover:bg-[color-mix(in_srgb,var(--c-text)_6%,transparent)]"
					style="color: var(--c-subtext)"
					onclick={() => cluster.openThemePicker()}
				>
					<span class="flex items-center gap-2">
						<Palette class="h-3.5 w-3.5" style="color: var(--c-accent)" />
						Theme
					</span>
					<span class="font-medium capitalize" style="color: var(--c-text)">{cluster.themeName}</span>
				</button>

				{#if data.authMode === 'authenticated' && data.user}
					<div class="flex items-center justify-between px-2.5 pt-1" style="color: var(--c-muted)">
						<span class="truncate pr-2 text-[11px]">{data.user.email}</span>
						<button
							type="button"
							class="rounded-md p-1.5 transition hover:bg-[color-mix(in_srgb,var(--c-text)_8%,transparent)]"
							onclick={logout}
							title="Sign out"
							aria-label="Sign out"
						>
							<LogOut class="h-3.5 w-3.5" />
						</button>
					</div>
				{/if}
			</div>
		</aside>

		<!-- Main Column -->
		<div class="flex min-w-0 flex-1 flex-col">
			<!-- Sticky Top Status Bar (Desktop + Mobile) -->
			<header
				class="pt-safe sticky top-0 z-30 border-b backdrop-blur-md"
				style="background: color-mix(in srgb, var(--c-bg) 88%, transparent); border-color: color-mix(in srgb, var(--c-border) 40%, transparent)"
			>
				<div class="flex min-h-14 items-center justify-between gap-2 px-3 sm:px-5">
					<!-- Mobile Brand -->
					<div class="flex shrink-0 items-center gap-1.5 md:hidden">
						<span class="text-base leading-none" style="color: var(--c-accent)">✦</span>
						<div class="flex flex-col gap-0.5">
							<span class="text-sm leading-none font-bold tracking-wide uppercase">Chaldea</span>
							{#if formatVersion(data.version) || data.mockMode}
								<div class="flex items-center gap-1 text-[11px] leading-none">
									{#if formatVersion(data.version)}
										<a
											href="https://github.com/kyonjova/chaldea/blob/main/CHANGELOG.md"
											target="_blank"
											rel="noopener noreferrer"
											class="tabular font-mono transition hover:underline"
											style="color: {auroraVersionMismatch ? 'var(--c-crimson)' : 'var(--c-muted)'}"
											title={`${versionTooltip(data.version, cluster.health?.version)} · Open changelog`}
										>
											{formatVersion(data.version)}
										</a>
									{/if}
									{#if data.mockMode}
										<span class="font-semibold uppercase" style="color: var(--c-amber)">
											{formatVersion(data.version) ? '· DEMO' : 'DEMO'}
										</span>
									{/if}
								</div>
							{/if}
						</div>
					</div>

					<!-- Live Telemetry Pill -->
					<div class="flex min-w-0 flex-1 items-center gap-2 md:flex-none">
						<div class="cockpit-pill flex min-w-0 max-w-full items-center gap-2 px-2.5 py-1 text-xs sm:px-3">
							<span
								class="h-2 w-2 shrink-0 rounded-full {cluster.reconnecting ? 'animate-pulse' : ''}"
								style="background: {cluster.connected ? 'var(--c-ok)' : 'var(--c-crimson)'}"
							></span>
							{#if activeGroup?.serving}
								<span class="truncate font-semibold" style="color: var(--c-text)">
									{cluster.activeGroupName}
								</span>
								<span class="hidden sm:inline" style="color: var(--c-muted)">·</span>
								<span class="tabular hidden font-mono sm:inline" style="color: var(--c-accent)">
									{fmtTps(activeGroup.latest?.generation_tps)} tok/s
								</span>
							{:else}
								<span class="truncate" style="color: var(--c-muted)">
									{cluster.connected ? 'Idle' : 'Offline · Reconnecting…'}
								</span>
							{/if}
						</div>

						{#if !cluster.connected}
							<a
								href="/system"
								class="cockpit-pill inline-flex items-center gap-1 px-2.5 py-1 text-xs font-semibold transition hover:brightness-110"
								style="border-color: var(--c-ok); color: var(--c-ok)"
								title="Open System → UPS Wake Fleet controls"
							>
								<Zap class="h-3 w-3" />
								<span class="hidden sm:inline">Wake Fleet</span>
							</a>
						{/if}

						{#if cluster.operation?.state === 'running'}
							<button
								type="button"
								class="cockpit-pill flex items-center gap-1.5 px-2.5 py-1 text-xs font-medium"
								style="border-color: var(--c-amber); color: var(--c-amber)"
								onclick={() => cluster.openOperationLogs()}
							>
								<span class="h-1.5 w-1.5 animate-pulse rounded-full" style="background: var(--c-amber)"></span>
								<span class="capitalize">{cluster.operation.phase ?? cluster.operation.kind}</span>
							</button>
						{/if}

						{#if cluster.activeDownload?.state === 'running'}
							{@const dl = cluster.activeDownload}
							{@const dlProgress = parseDownloadProgress(dl.log)}
							<a
								href="/catalog?tab=downloads"
								class="cockpit-pill hidden items-center gap-1.5 px-2.5 py-1 text-xs font-medium sm:inline-flex"
								style="border-color: var(--c-cyan); color: var(--c-cyan)"
								title={`Active download: ${dl.repository}@${dl.revision}${dlProgress.percent != null ? ` (${dlProgress.percent}%)` : ''}`}
							>
								<Download class="h-3 w-3" />
								<span class="max-w-[120px] truncate font-mono">{dl.repository.split('/').pop() ?? dl.repository}</span>
								{#if dlProgress.percent != null}
									<span class="tabular font-mono font-semibold">{dlProgress.percent}%</span>
								{/if}
								{#if dlProgress.rateBps}
									<span style="color: var(--c-muted)">{fmtRateBps(dlProgress.rateBps)}</span>
								{:else if dlProgress.filesPerSec}
									<span style="color: var(--c-muted)">{dlProgress.filesPerSec.toFixed(2)} files/s</span>
								{/if}
							</a>
						{/if}
					</div>

					<!-- Right Utility Controls -->
					<div class="flex shrink-0 items-center gap-1.5">
						<button
							type="button"
							class="flex h-9 items-center gap-1.5 rounded-xl border px-2.5 text-xs font-medium transition hover:bg-[color-mix(in_srgb,var(--c-text)_6%,transparent)]"
							style="
								border-color: {cluster.logsOpen ? 'var(--c-accent)' : 'color-mix(in srgb, var(--c-border) 45%, transparent)'};
								color: {cluster.logsOpen ? 'var(--c-accent)' : 'var(--c-subtext)'};
							"
							onclick={() => (cluster.logsOpen ? cluster.closeLogs() : cluster.openGroupLogs())}
							aria-label="Toggle live logs"
						>
							<Terminal class="h-4 w-4" />
							<span class="hidden sm:inline">Logs</span>
							{#if cluster.operation?.state === 'running'}
								<span class="h-1.5 w-1.5 animate-pulse rounded-full" style="background: var(--c-amber)"></span>
							{/if}
						</button>
					</div>
				</div>
			</header>

			<!-- Page Content -->
			<main
				class="main-with-logs min-w-0 flex-1 overflow-x-clip p-3 pb-24 sm:p-5 md:pb-6"
				style="--logs-w: {cluster.logsOpen ? `${cluster.logsDesktopWidth}px` : '0px'}"
			>
				{@render children()}
			</main>
		</div>

		<!-- Mobile Bottom Navigation Bar (5 roomy touch tabs) -->
		<nav
			class="pb-safe fixed inset-x-0 bottom-0 z-30 flex items-center justify-around border-t px-1 pt-1.5 backdrop-blur-md md:hidden"
			style="background: color-mix(in srgb, var(--c-surface) 94%, transparent); border-color: color-mix(in srgb, var(--c-border) 45%, transparent)"
			aria-label="Primary navigation"
		>
			{#each mobilePrimary as item (item.href)}
				{@const active =
					item.href === '/'
						? page.url.pathname === '/'
						: page.url.pathname.startsWith(item.href)}
				{@const Icon = item.icon}
				<a
					href={item.href}
					aria-current={active ? 'page' : undefined}
					class="flex min-h-11 min-w-14 flex-col items-center justify-center gap-0.5 rounded-xl px-1.5 py-1 text-[11px] font-medium transition"
					style="color: {active ? 'var(--c-accent)' : 'var(--c-muted)'}"
					onclick={() => (mobileMoreOpen = false)}
				>
					<Icon class="h-5 w-5" />
					<span>{item.label}</span>
				</a>
			{/each}

			<button
				type="button"
				class="flex min-h-11 min-w-14 flex-col items-center justify-center gap-0.5 rounded-xl px-1.5 py-1 text-[11px] font-medium transition"
				style="color: {mobileMoreActive || mobileMoreOpen ? 'var(--c-accent)' : 'var(--c-muted)'}"
				onclick={() => (mobileMoreOpen = !mobileMoreOpen)}
			>
				<Menu class="h-5 w-5" />
				<span>More</span>
			</button>
		</nav>

		<!-- Mobile "More" Drawer (Gateway, Benchmarks, System, Themes, Logout) -->
		<ModalShell
			open={mobileMoreOpen}
			onclose={() => (mobileMoreOpen = false)}
			ariaLabel="More Tools"
			backdropClass="bg-black/65 md:hidden"
			panelClass="pb-safe max-h-[88dvh] overflow-y-auto p-0"
		>
			<div
				class="flex items-center justify-between border-b px-4 py-3"
				style="border-color: color-mix(in srgb, var(--c-border) 40%, transparent)"
			>
				<span class="text-xs font-bold tracking-wider uppercase" style="color: var(--c-accent)">
					More Tools
				</span>
				<button
					type="button"
					class="rounded-lg p-1.5 transition hover:bg-[color-mix(in_srgb,var(--c-text)_8%,transparent)]"
					onclick={() => (mobileMoreOpen = false)}
					aria-label="Close"
				>
					<X class="h-4 w-4" />
				</button>
			</div>

			<div
				class="divide-y"
				style="--tw-divide-color: color-mix(in srgb, var(--c-border) 30%, transparent)"
			>
				<a
					href="/gateway"
					aria-current={page.url.pathname.startsWith('/gateway') ? 'page' : undefined}
					class="flex min-h-12 items-center gap-3 px-4 py-2.5 transition hover:bg-[color-mix(in_srgb,var(--c-text)_5%,transparent)]"
					style="color: {page.url.pathname.startsWith('/gateway') ? 'var(--c-accent)' : 'var(--c-text)'}"
					onclick={() => (mobileMoreOpen = false)}
				>
					<KeyRound class="h-4 w-4 shrink-0" style="color: var(--c-accent)" />
					<div class="min-w-0 flex-1">
						<div class="text-sm font-medium">Gateway</div>
						<div class="truncate text-[11px]" style="color: var(--c-muted)">
							Virtual Keys, Usage &amp; Requests
						</div>
					</div>
				</a>
				<a
					href="/benchmarks"
					aria-current={page.url.pathname.startsWith('/benchmarks') ? 'page' : undefined}
					class="flex min-h-12 items-center gap-3 px-4 py-2.5 transition hover:bg-[color-mix(in_srgb,var(--c-text)_5%,transparent)]"
					style="color: {page.url.pathname.startsWith('/benchmarks') ? 'var(--c-accent)' : 'var(--c-text)'}"
					onclick={() => (mobileMoreOpen = false)}
				>
					<Gauge class="h-4 w-4 shrink-0" style="color: var(--c-amber)" />
					<div class="min-w-0 flex-1">
						<div class="text-sm font-medium">Benchmarks</div>
						<div class="truncate text-[11px]" style="color: var(--c-muted)">
							Astrolabe Benchmarks &amp; SPEED-Bench
						</div>
					</div>
				</a>
				<a
					href="/system"
					aria-current={page.url.pathname.startsWith('/system') ? 'page' : undefined}
					class="flex min-h-12 items-center gap-3 px-4 py-2.5 transition hover:bg-[color-mix(in_srgb,var(--c-text)_5%,transparent)]"
					style="color: {page.url.pathname.startsWith('/system') ? 'var(--c-accent)' : 'var(--c-text)'}"
					onclick={() => (mobileMoreOpen = false)}
				>
					<Wrench class="h-4 w-4 shrink-0" style="color: var(--c-cyan)" />
					<div class="min-w-0 flex-1">
						<div class="text-sm font-medium">System</div>
						<div class="truncate text-[11px]" style="color: var(--c-muted)">
							Settings, Maintenance, Quiet Hours &amp; UPS
						</div>
					</div>
				</a>
				<button
					type="button"
					class="flex min-h-12 w-full items-center gap-3 px-4 py-2.5 text-left transition hover:bg-[color-mix(in_srgb,var(--c-text)_5%,transparent)]"
					style="color: var(--c-text)"
					onclick={() => {
						mobileMoreOpen = false;
						cluster.openThemePicker();
					}}
				>
					<Palette class="h-4 w-4 shrink-0" style="color: var(--c-violet)" />
					<div class="min-w-0 flex-1">
						<div class="text-sm font-medium">Color Themes</div>
						<div class="truncate text-[11px] capitalize" style="color: var(--c-muted)">
							{cluster.themeName}
						</div>
					</div>
				</button>
				{#if data.authMode === 'authenticated'}
					<button
						type="button"
						class="flex min-h-12 w-full items-center gap-3 px-4 py-2.5 text-left transition hover:bg-[color-mix(in_srgb,var(--c-crimson)_8%,transparent)]"
						style="color: var(--c-crimson)"
						onclick={() => {
							mobileMoreOpen = false;
							void logout();
						}}
					>
						<LogOut class="h-4 w-4 shrink-0" />
						<div class="min-w-0 flex-1">
							<div class="text-sm font-medium">Sign Out</div>
							{#if data.user?.email}
								<div class="truncate text-[11px]" style="color: var(--c-muted)">
									{data.user.email}
								</div>
							{/if}
						</div>
					</button>
				{/if}
			</div>

			{#if formatVersion(data.version)}
				<div
					class="flex items-center justify-between gap-2 border-t px-4 py-2.5 text-[11px]"
					style="border-color: color-mix(in srgb, var(--c-border) 35%, transparent)"
				>
					<span
						class="tabular truncate font-mono"
						style="color: {auroraVersionMismatch ? 'var(--c-crimson)' : 'var(--c-muted)'}"
						title={versionTooltip(data.version, cluster.health?.version)}
					>
						Aurora {formatVersion(data.version)}
						{#if auroraVersionMismatch && formatVersion(cluster.health?.version)}
							· Uplink {formatVersion(cluster.health?.version)} (mismatch)
						{/if}
					</span>
					<a
						href="https://github.com/kyonjova/chaldea/blob/main/CHANGELOG.md"
						target="_blank"
						rel="noopener noreferrer"
						class="inline-flex shrink-0 items-center gap-1 font-medium transition hover:underline"
						style="color: {auroraVersionMismatch ? 'var(--c-crimson)' : 'var(--c-subtext)'}"
						title={`${versionTooltip(data.version, cluster.health?.version)} · Open changelog`}
					>
						<span>CHANGELOG</span>
						<ExternalLink class="h-3 w-3" />
					</a>
				</div>
			{/if}
		</ModalShell>
	</div>

	<!-- Toasts -->
	{#if cluster.toasts.length > 0}
		<div class="pointer-events-none fixed right-3 bottom-20 left-3 z-50 flex flex-col gap-2 md:right-5 md:bottom-5 md:left-auto md:max-w-md">
			{#each cluster.toasts as t (t.id)}
				{@const color =
					t.kind === 'ok' ? 'var(--c-ok)' : t.kind === 'warn' ? 'var(--c-amber)' : 'var(--c-crimson)'}
				<div
					role={t.kind === 'err' || t.kind === 'warn' ? 'alert' : 'status'}
					class="cockpit-card pointer-events-auto flex items-center gap-2 px-3.5 py-2.5 text-xs font-medium shadow-xl"
					style="border-color: {color}"
					onmouseenter={() => cluster.pauseToast(t.id)}
					onmouseleave={() => cluster.resumeToast(t.id)}
					onfocusin={() => cluster.pauseToast(t.id)}
					onfocusout={(e) => {
						const currentTarget = e.currentTarget as HTMLElement | null;
						const nextTarget = e.relatedTarget as Node | null;
						if (!currentTarget || !nextTarget || !currentTarget.contains(nextTarget)) {
							cluster.resumeToast(t.id);
						}
					}}
				>
					<span class="h-2 w-2 shrink-0 rounded-full" style="background: {color}"></span>
					<span class="min-w-0 flex-1 break-words" style="color: var(--c-text)">{t.message}</span>
					<button
						type="button"
						class="inline-flex h-5 w-5 shrink-0 items-center justify-center rounded-md transition hover:bg-[color-mix(in_srgb,var(--c-text)_8%,transparent)]"
						style="color: var(--c-muted)"
						title="Dismiss"
						aria-label="Dismiss"
						onclick={() => cluster.dismissToast(t.id)}
					>
						<X class="h-3.5 w-3.5" />
					</button>
				</div>
			{/each}
		</div>
	{/if}

	<ThemePickerModal />
	<LogsDrawer />
	<ConfirmActionModal />
{/if}

<style>
	@media (min-width: 768px) {
		.main-with-logs {
			margin-right: var(--logs-w, 0px);
		}
	}
</style>
