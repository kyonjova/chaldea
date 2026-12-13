<script lang="ts">
	import { onDestroy, untrack } from 'svelte';
	import {
		Clock,
		Moon,
		Power,
		Save,
		ShieldCheck,
		SkipForward,
		Sunrise
	} from '@lucide/svelte';
	import { cluster } from '$lib/stores/cluster.svelte';
	import { fmtDateTime } from '$lib/format';
	import type {
		QuietHoursConfig,
		QuietHoursResumeMode,
		QuietHoursStatus,
		QuietHoursWeekday
	} from '$lib/types';

	let {
		qhStatus = $bindable<QuietHoursStatus | null>(null),
		active = true
	}: {
		qhStatus?: QuietHoursStatus | null;
		active?: boolean;
	} = $props();

	// Quiet Hours state
	const WEEKDAYS: { id: QuietHoursWeekday; label: string }[] = [
		{ id: 'mon', label: 'Mon' },
		{ id: 'tue', label: 'Tue' },
		{ id: 'wed', label: 'Wed' },
		{ id: 'thu', label: 'Thu' },
		{ id: 'fri', label: 'Fri' },
		{ id: 'sat', label: 'Sat' },
		{ id: 'sun', label: 'Sun' }
	];
	let qhSeeded = false;
	let qhMutationSeq = 0;
	let qhDraft = $state<QuietHoursConfig>({
		enabled: false,
		days: ['mon', 'tue', 'wed', 'thu', 'fri', 'sat', 'sun'],
		start_time: '02:00',
		end_time: '08:00',
		stop_services: true,
		purge_caches: false,
		drain_timeout_seconds: 120,
		force_after_drain: false,
		resume_mode: 'none',
		resume_groups: [],
		resume_services: false
	});
	let qhSaving = $state(false);
	let qhActionBusy = $state(false);
	let qhConfirmRunNow = $state(false);
	let qhPollTimer: ReturnType<typeof setInterval> | null = null;

	let qhDirty = $derived(
		qhStatus !== null && JSON.stringify(qhDraft) !== JSON.stringify(qhStatus.config)
	);

	let qhIsOvernight = $derived(qhDraft.start_time > qhDraft.end_time);

	let qhAvailableGroups = $derived.by(() => {
		const byName = new Map<string, { name: string; model?: string | null; nodes: string[] }>();
		for (const g of cluster.groups) {
			byName.set(g.name, { name: g.name, model: g.model, nodes: g.nodes ?? [] });
		}
		for (const name of qhDraft.resume_groups) {
			if (!byName.has(name)) {
				byName.set(name, { name, model: null, nodes: [] });
			}
		}
		return [...byName.values()].sort((a, b) => a.name.localeCompare(b.name));
	});

	function syncQhDraft(status: QuietHoursStatus) {
		qhStatus = status;
		qhDraft = {
			...status.config,
			days: [...status.config.days],
			resume_groups: [...status.config.resume_groups]
		};
		qhSeeded = true;
	}

	async function loadQuietHours(allowDraftSync = true) {
		const seq = qhMutationSeq;
		const res = await fetch('/api/quiet-hours').catch(() => null);
		if (!res?.ok) return;
		const data = (await res.json()) as QuietHoursStatus;
		if (seq !== qhMutationSeq) return;
		if (allowDraftSync && (!qhSeeded || !qhDirty)) {
			syncQhDraft(data);
		} else {
			qhStatus = data;
		}
	}

	function toggleQhDay(day: QuietHoursWeekday) {
		if (qhDraft.days.includes(day)) {
			qhDraft.days = qhDraft.days.filter((d) => d !== day);
		} else {
			const order = WEEKDAYS.map((w) => w.id);
			qhDraft.days = order.filter((d) => d === day || qhDraft.days.includes(d));
		}
	}

	function setQhDayPreset(preset: 'everyday' | 'weekdays' | 'weekends') {
		if (preset === 'everyday') {
			qhDraft.days = ['mon', 'tue', 'wed', 'thu', 'fri', 'sat', 'sun'];
		} else if (preset === 'weekdays') {
			qhDraft.days = ['mon', 'tue', 'wed', 'thu', 'fri'];
		} else {
			qhDraft.days = ['sat', 'sun'];
		}
	}

	function toggleQhResumeGroup(name: string) {
		if (qhDraft.resume_groups.includes(name)) {
			qhDraft.resume_groups = qhDraft.resume_groups.filter((g) => g !== name);
		} else {
			qhDraft.resume_groups = [...qhDraft.resume_groups, name];
		}
	}

	function setQhResumeMode(mode: QuietHoursResumeMode) {
		qhDraft.resume_mode = mode;
	}

	async function saveQuietHours() {
		qhMutationSeq += 1;
		qhSaving = true;
		try {
			const res = await fetch('/api/quiet-hours', {
				method: 'POST',
				headers: { 'Content-Type': 'application/json' },
				body: JSON.stringify(qhDraft)
			});
			const data = (await res.json().catch(() => ({}))) as Partial<QuietHoursStatus> & {
				error?: string;
			};
			if (!res.ok) {
				cluster.pushToast('err', data.error || `Failed to save Quiet Hours (${res.status})`);
				return;
			}
			syncQhDraft(data as QuietHoursStatus);
			cluster.pushToast(
				'ok',
				qhDraft.enabled
					? `Quiet Hours saved (${qhDraft.start_time}–${qhDraft.end_time})`
					: 'Quiet Hours disabled'
			);
		} finally {
			qhSaving = false;
		}
	}

	async function toggleQuietHoursSnooze() {
		if (!qhStatus) return;
		qhMutationSeq += 1;
		qhActionBusy = true;
		try {
			const action = qhStatus.snoozed ? 'clear' : 'skip_next';
			const res = await fetch('/api/quiet-hours/snooze', {
				method: 'POST',
				headers: { 'Content-Type': 'application/json' },
				body: JSON.stringify({ action })
			});
			const data = (await res.json().catch(() => ({}))) as Partial<QuietHoursStatus> & {
				error?: string;
			};
			if (!res.ok) {
				cluster.pushToast('err', data.error || `Snooze failed (${res.status})`);
				return;
			}
			qhStatus = data as QuietHoursStatus;
			cluster.pushToast(
				'ok',
				action === 'clear'
					? 'Quiet Hours snooze cleared'
					: 'Next Quiet Hours unload skipped (snoozed once)'
			);
		} finally {
			qhActionBusy = false;
		}
	}

	async function runQuietHoursNow() {
		qhActionBusy = true;
		qhConfirmRunNow = false;
		try {
			const res = await fetch('/api/quiet-hours/run-now', { method: 'POST' });
			const data = (await res.json().catch(() => ({}))) as { error?: string };
			if (!res.ok) {
				cluster.pushToast('err', data.error || `Unload refused (${res.status})`);
				return;
			}
			cluster.pushToast('ok', 'Quiet Hours unload started (runtime stop only)');
			await loadQuietHours(false);
			if (qhPollTimer) clearInterval(qhPollTimer);
			let ticks = 0;
			qhPollTimer = setInterval(async () => {
				ticks += 1;
				await loadQuietHours(false);
				if ((!qhStatus?.running && ticks >= 2) || ticks >= 20) {
					if (qhPollTimer) {
						clearInterval(qhPollTimer);
						qhPollTimer = null;
					}
				}
			}, 1500);
		} finally {
			qhActionBusy = false;
		}
	}

	$effect(() => {
		if (!active) return;
		untrack(() => {
			if (qhStatus && !qhSeeded) syncQhDraft(qhStatus);
			void loadQuietHours(true);
		});
	});

	onDestroy(() => {
		if (qhPollTimer) {
			clearInterval(qhPollTimer);
			qhPollTimer = null;
		}
	});
</script>

		<!-- TAB 2: Scheduled Quiet Hours (Off-Hours Unload & Optional Auto-Resume) -->
		<section class="cockpit-card space-y-4 p-4">
			<div class="flex flex-col justify-between gap-3 sm:flex-row sm:items-start">
				<div class="space-y-1.5">
					<div class="flex flex-wrap items-center gap-2">
						<Moon class="h-4 w-4" style="color: var(--c-cyan)" />
						<span class="text-xs font-bold tracking-wider uppercase" style="color: var(--c-accent)">
							Scheduled Quiet Hours
						</span>
						{#if qhStatus}
							{#if qhStatus.running}
								<span
									class="rounded-full px-2.5 py-0.5 font-mono text-[11px] font-semibold uppercase"
									style="background: color-mix(in srgb, var(--c-amber) 18%, transparent); color: var(--c-amber)"
								>
									Unloading…
								</span>
							{:else if qhStatus.snoozed}
								<span
									class="rounded-full px-2.5 py-0.5 font-mono text-[11px] font-semibold uppercase"
									style="background: color-mix(in srgb, var(--c-amber) 18%, transparent); color: var(--c-amber)"
								>
									Snoozed once
								</span>
							{:else if qhStatus.in_window}
								<span
									class="rounded-full px-2.5 py-0.5 font-mono text-[11px] font-semibold uppercase"
									style="background: color-mix(in srgb, var(--c-cyan) 18%, transparent); color: var(--c-cyan)"
								>
									Active now
								</span>
							{:else if qhStatus.config.enabled}
								<span
									class="rounded-full px-2.5 py-0.5 font-mono text-[11px] font-semibold uppercase"
									style="background: color-mix(in srgb, var(--c-ok) 18%, transparent); color: var(--c-ok)"
								>
									Scheduled
								</span>
							{:else}
								<span
									class="rounded-full px-2.5 py-0.5 font-mono text-[11px] font-semibold uppercase"
									style="background: var(--c-surface-alt); color: var(--c-muted)"
								>
									Disabled
								</span>
							{/if}
						{/if}
					</div>
					<p class="text-xs" style="color: var(--c-muted)">
						Automatically drains and stops running models &amp; AI services during off-hours to free unified RAM and lower Spark idle power draw.
					</p>
					{#if qhStatus}
						<div class="flex flex-wrap items-center gap-x-4 gap-y-1 font-mono text-[11px]" style="color: var(--c-subtext)">
							<span class="inline-flex items-center gap-1">
								<Clock class="h-3 w-3" style="color: var(--c-muted)" />
								Host clock: {qhStatus.local_time}
							</span>
							{#if qhStatus.next_window_label}
								<span>Next window: <strong style="color: var(--c-text)">{qhStatus.next_window_label}</strong></span>
							{/if}
						</div>
					{/if}
				</div>

				<div class="flex flex-wrap items-center gap-2">
					{#if qhStatus?.config.enabled || qhStatus?.snoozed}
						<button
							type="button"
							class="inline-flex min-h-9 items-center gap-1.5 rounded-xl border px-3 text-xs font-semibold transition hover:bg-white/5 disabled:opacity-45"
							style="
								border-color: {qhStatus?.snoozed ? 'var(--c-amber)' : 'var(--c-border)'};
								color: {qhStatus?.snoozed ? 'var(--c-amber)' : 'var(--c-text)'};
							"
							disabled={qhActionBusy}
							onclick={toggleQuietHoursSnooze}
						>
							<SkipForward class="h-3.5 w-3.5" />
							{qhStatus?.snoozed ? 'Clear Snooze' : 'Skip Next Window'}
						</button>
					{/if}

					{#if qhConfirmRunNow}
						<button
							type="button"
							class="inline-flex min-h-9 items-center gap-1.5 rounded-xl px-3 text-xs font-semibold transition hover:brightness-110 disabled:opacity-45"
							style="background: var(--c-amber); color: var(--c-bg)"
							disabled={qhActionBusy}
							onclick={runQuietHoursNow}
						>
							<Power class="h-3.5 w-3.5" />
							Confirm Unload Now
						</button>
						<button
							type="button"
							class="min-h-9 rounded-xl border px-3 text-xs font-medium"
							style="border-color: var(--c-border); color: var(--c-muted)"
							onclick={() => (qhConfirmRunNow = false)}
						>
							Cancel
						</button>
					{:else}
						<button
							type="button"
							class="inline-flex min-h-9 items-center gap-1.5 rounded-xl border px-3 text-xs font-semibold transition hover:bg-white/5 disabled:opacity-45"
							style="border-color: var(--c-border); color: var(--c-subtext)"
							disabled={qhActionBusy || qhStatus?.running}
							onclick={() => (qhConfirmRunNow = true)}
						>
							<Power class="h-3.5 w-3.5" />
							Unload Now
						</button>
					{/if}
				</div>
			</div>

			<!-- Explicit runtime-only safety callout -->
			<div
				class="flex items-start gap-2.5 rounded-xl border p-3 text-xs"
				style="background: var(--c-bg); border-color: color-mix(in srgb, var(--c-cyan) 35%, transparent)"
			>
				<ShieldCheck class="mt-0.5 h-4 w-4 shrink-0" style="color: var(--c-cyan)" />
				<div style="color: var(--c-subtext)">
					<strong style="color: var(--c-text)">Runtime unload only — non-destructive.</strong>
					Quiet Hours gracefully drains and stops running Flare groups and optional AI services, and can optionally drop OS page caches. It
					<strong style="color: var(--c-text)">never</strong> deletes model weights, prepared FLARE cores, or saved group definitions on disk.
				</div>
			</div>
		</section>

		<div class="grid grid-cols-1 gap-4 lg:grid-cols-2">
			<!-- Schedule & Unload Options -->
			<section class="cockpit-card space-y-4 p-4">
				<div class="flex items-center justify-between">
					<span class="text-xs font-bold tracking-wider uppercase" style="color: var(--c-accent)">
						Schedule &amp; Unload Behavior
					</span>
					<label class="flex cursor-pointer items-center gap-2 text-xs font-semibold select-none" style="color: var(--c-text)">
						<input
							type="checkbox"
							bind:checked={qhDraft.enabled}
							class="h-4 w-4 accent-[var(--c-accent)]"
						/>
						<span>Enable Quiet Hours</span>
					</label>
				</div>

				<!-- Days selector -->
				<div class="space-y-2">
					<div class="flex flex-wrap items-center justify-between gap-2 text-xs">
						<span class="font-medium" style="color: var(--c-subtext)">Active Days (window start day)</span>
						<div class="flex gap-1 text-[11px]">
							<button
								type="button"
								class="rounded-md px-2 py-0.5 transition hover:bg-white/5"
								style="color: var(--c-muted)"
								onclick={() => setQhDayPreset('everyday')}
							>
								Every day
							</button>
							<button
								type="button"
								class="rounded-md px-2 py-0.5 transition hover:bg-white/5"
								style="color: var(--c-muted)"
								onclick={() => setQhDayPreset('weekdays')}
							>
								Weekdays
							</button>
							<button
								type="button"
								class="rounded-md px-2 py-0.5 transition hover:bg-white/5"
								style="color: var(--c-muted)"
								onclick={() => setQhDayPreset('weekends')}
							>
								Weekends
							</button>
						</div>
					</div>
					<div class="grid grid-cols-7 gap-1.5">
						{#each WEEKDAYS as day (day.id)}
							{@const active = qhDraft.days.includes(day.id)}
							<button
								type="button"
								class="min-h-9 rounded-lg border text-xs font-semibold transition"
								style="
									background: {active ? 'color-mix(in srgb, var(--c-accent) 18%, var(--c-bg))' : 'var(--c-bg)'};
									border-color: {active ? 'var(--c-accent)' : 'color-mix(in srgb, var(--c-border) 50%, transparent)'};
									color: {active ? 'var(--c-accent)' : 'var(--c-muted)'};
								"
								onclick={() => toggleQhDay(day.id)}
							>
								{day.label}
							</button>
						{/each}
					</div>
				</div>

				<!-- Start / End times -->
				<div class="grid grid-cols-2 gap-3">
					<label class="space-y-1 text-xs">
						<span class="block font-medium" style="color: var(--c-subtext)">Unload Start (24h local)</span>
						<input
							type="time"
							bind:value={qhDraft.start_time}
							class="w-full rounded-xl border px-3 py-2 font-mono text-xs"
							style="background: var(--c-bg); border-color: var(--c-border); color: var(--c-text)"
						/>
					</label>
					<label class="space-y-1 text-xs">
						<span class="block font-medium" style="color: var(--c-subtext)">Quiet Window End (24h local)</span>
						<input
							type="time"
							bind:value={qhDraft.end_time}
							class="w-full rounded-xl border px-3 py-2 font-mono text-xs"
							style="background: var(--c-bg); border-color: var(--c-border); color: var(--c-text)"
						/>
					</label>
				</div>
				{#if qhDraft.start_time === qhDraft.end_time}
					<p class="text-[11px]" style="color: var(--c-crimson)">
						Start time and end time must be different.
					</p>
				{:else if qhIsOvernight}
					<p class="text-[11px]" style="color: var(--c-cyan)">
						Overnight window: starts at {qhDraft.start_time} on selected days and ends at {qhDraft.end_time} the following morning.
					</p>
				{:else}
					<p class="text-[11px]" style="color: var(--c-muted)">
						Same-day window: {qhDraft.start_time} → {qhDraft.end_time} ({qhStatus?.timezone ?? 'host local time'}).
					</p>
				{/if}

				<!-- Unload toggles -->
				<div class="space-y-2.5 border-t pt-3 text-xs" style="border-color: color-mix(in srgb, var(--c-border) 35%, transparent)">
					<label class="flex cursor-pointer items-start gap-2.5 select-none">
						<input
							type="checkbox"
							bind:checked={qhDraft.stop_services}
							class="mt-0.5 accent-[var(--c-accent)]"
						/>
						<div>
							<div class="font-medium" style="color: var(--c-text)">Stop auxiliary AI services</div>
							<div class="text-[11px]" style="color: var(--c-muted)">
								Also stops ComfyUI and registered controllable services (monitor-only entries are untouched).
							</div>
						</div>
					</label>

					<label class="flex cursor-pointer items-start gap-2.5 select-none">
						<input
							type="checkbox"
							bind:checked={qhDraft.purge_caches}
							class="mt-0.5 accent-[var(--c-accent)]"
						/>
						<div>
							<div class="font-medium" style="color: var(--c-text)">Drop OS page caches after unload</div>
							<div class="text-[11px]" style="color: var(--c-muted)">
								Runs the configured cluster <code class="font-mono">pre_start</code> cache drop once workloads finish stopping.
							</div>
						</div>
					</label>

					<div class="grid grid-cols-1 gap-2.5 pt-1 sm:grid-cols-2">
						<label class="space-y-1">
							<span class="block font-medium" style="color: var(--c-subtext)">Graceful drain timeout (s)</span>
							<input
								type="number"
								min={5}
								max={1800}
								bind:value={qhDraft.drain_timeout_seconds}
								class="w-full rounded-xl border px-3 py-1.5 font-mono text-xs"
								style="background: var(--c-bg); border-color: var(--c-border); color: var(--c-text)"
							/>
						</label>
						<label class="flex cursor-pointer items-start gap-2 pt-4 select-none">
							<input
								type="checkbox"
								bind:checked={qhDraft.force_after_drain}
								class="mt-0.5 accent-[var(--c-accent)]"
							/>
							<div>
								<div class="font-medium" style="color: var(--c-text)">Force stop on timeout</div>
								<div class="text-[11px]" style="color: var(--c-muted)">
									Unchecked: defer &amp; retry in 5m while busy.
								</div>
							</div>
						</label>
					</div>
				</div>
			</section>

			<!-- Auto-Resume & Last Activity -->
			<section class="cockpit-card flex flex-col justify-between space-y-4 p-4">
				<div class="space-y-4">
					<div class="flex items-center gap-2">
						<Sunrise class="h-4 w-4" style="color: var(--c-amber)" />
						<span class="text-xs font-bold tracking-wider uppercase" style="color: var(--c-accent)">
							Auto-Resume at Window End ({qhDraft.end_time})
						</span>
					</div>

					<div class="space-y-2 text-xs">
						{#each [
							{
								id: 'none' as QuietHoursResumeMode,
								title: 'Off — stay unloaded',
								desc: 'Keep Sparks cool and RAM free until you manually start a model.'
							},
							{
								id: 'last_running' as QuietHoursResumeMode,
								title: 'Resume last running group(s)',
								desc: 'Automatically restart whichever saved group(s) were running right before unload.'
							},
							{
								id: 'saved_groups' as QuietHoursResumeMode,
								title: 'Start selected saved group(s)',
								desc: 'Always wake up a specific set of saved group(s) when Quiet Hours end.'
							}
						] as opt (opt.id)}
							{@const selected = qhDraft.resume_mode === opt.id}
							<button
								type="button"
								class="flex w-full items-start gap-2.5 rounded-xl border p-3 text-left transition"
								style="
									background: {selected ? 'color-mix(in srgb, var(--c-accent) 10%, var(--c-bg))' : 'var(--c-bg)'};
									border-color: {selected ? 'var(--c-accent)' : 'color-mix(in srgb, var(--c-border) 45%, transparent)'};
								"
								onclick={() => setQhResumeMode(opt.id)}
							>
								<span
									class="mt-0.5 flex h-4 w-4 shrink-0 items-center justify-center rounded-full border"
									style="border-color: {selected ? 'var(--c-accent)' : 'var(--c-muted)'}"
								>
									{#if selected}
										<span class="h-2 w-2 rounded-full" style="background: var(--c-accent)"></span>
									{/if}
								</span>
								<div>
									<div class="font-semibold" style="color: var(--c-text)">{opt.title}</div>
									<div class="mt-0.5 text-[11px]" style="color: var(--c-muted)">{opt.desc}</div>
								</div>
							</button>
						{/each}
					</div>

					{#if qhDraft.resume_mode === 'saved_groups'}
						<div class="space-y-2 rounded-xl border p-3" style="background: var(--c-bg); border-color: color-mix(in srgb, var(--c-border) 40%, transparent)">
							<div class="text-xs font-semibold" style="color: var(--c-subtext)">
								Select Saved Group(s) to Start at {qhDraft.end_time}
							</div>
							{#if qhAvailableGroups.length === 0}
								<p class="text-[11px]" style="color: var(--c-muted)">
									No saved groups found yet. Save a group in Models first.
								</p>
							{:else}
								<div class="grid grid-cols-1 gap-1.5 sm:grid-cols-2">
									{#each qhAvailableGroups as grp (grp.name)}
										{@const checked = qhDraft.resume_groups.includes(grp.name)}
										<label
											class="flex cursor-pointer items-start gap-2 rounded-lg border p-2 text-xs transition select-none"
											style="
												background: {checked ? 'color-mix(in srgb, var(--c-cyan) 12%, var(--c-surface))' : 'var(--c-surface)'};
												border-color: {checked ? 'var(--c-cyan)' : 'color-mix(in srgb, var(--c-border) 40%, transparent)'};
											"
										>
											<input
												type="checkbox"
												checked={checked}
												onchange={() => toggleQhResumeGroup(grp.name)}
												class="mt-0.5 accent-[var(--c-cyan)]"
											/>
											<div class="min-w-0">
												<div class="truncate font-mono font-semibold" style="color: var(--c-text)">{grp.name}</div>
												{#if grp.model}
													<div class="truncate text-[10px]" style="color: var(--c-muted)">{grp.model}</div>
												{/if}
											</div>
										</label>
									{/each}
								</div>
							{/if}
						</div>
					{/if}

					{#if qhDraft.resume_mode !== 'none'}
						<label class="flex cursor-pointer items-start gap-2.5 text-xs select-none">
							<input
								type="checkbox"
								bind:checked={qhDraft.resume_services}
								class="mt-0.5 accent-[var(--c-accent)]"
							/>
							<div>
								<div class="font-medium" style="color: var(--c-text)">Also resume stopped AI services</div>
								<div class="text-[11px]" style="color: var(--c-muted)">
									Restarts any auxiliary services that Quiet Hours stopped at unload time.
								</div>
							</div>
						</label>
						<p class="text-[11px]" style="color: var(--c-muted)">
							Auto-resume skips any group whose nodes are already occupied by a manually started model.
						</p>
					{/if}
				</div>

				<!-- Save + Last Activity Footer -->
				<div class="space-y-3 border-t pt-3" style="border-color: color-mix(in srgb, var(--c-border) 35%, transparent)">
					<div class="flex flex-wrap items-center justify-between gap-2">
						<div class="text-[11px]" style="color: var(--c-muted)">
							{#if qhDirty}
								<span style="color: var(--c-amber)">Unsaved changes</span>
							{:else}
								Saved in Uplink state
							{/if}
						</div>
						<div class="flex items-center gap-2">
							{#if qhDirty && qhStatus}
								<button
									type="button"
									class="min-h-9 rounded-xl border px-3 text-xs font-medium"
									style="border-color: var(--c-border); color: var(--c-muted)"
									onclick={() => qhStatus && syncQhDraft(qhStatus)}
								>
									Reset
								</button>
							{/if}
							<button
								type="button"
								class="inline-flex min-h-9 items-center gap-1.5 rounded-xl px-4 text-xs font-semibold transition hover:brightness-110 disabled:opacity-45"
								style="background: var(--c-accent); color: var(--c-bg)"
								disabled={qhSaving || qhDraft.start_time === qhDraft.end_time}
								onclick={saveQuietHours}
							>
								<Save class="h-3.5 w-3.5" />
								{qhSaving ? 'Saving…' : 'Save Schedule'}
							</button>
						</div>
					</div>

					{#if qhStatus && (qhStatus.last_event || qhStatus.last_unloaded_at || qhStatus.last_resumed_at || qhStatus.last_error)}
						<div class="space-y-1 rounded-xl p-3 font-mono text-[11px]" style="background: var(--c-bg); color: var(--c-subtext)">
							{#if qhStatus.last_event}
								<div><span style="color: var(--c-muted)">Last event:</span> {qhStatus.last_event}</div>
							{/if}
							{#if qhStatus.last_unloaded_at}
								<div>
									<span style="color: var(--c-muted)">Last unload:</span> {fmtDateTime(qhStatus.last_unloaded_at)}
									{#if qhStatus.last_unloaded_groups.length > 0}
										· groups: {qhStatus.last_unloaded_groups.join(', ')}
									{/if}
									{#if qhStatus.last_unloaded_services.length > 0}
										· services: {qhStatus.last_unloaded_services.join(', ')}
									{/if}
								</div>
							{/if}
							{#if qhStatus.last_resumed_at}
								<div><span style="color: var(--c-muted)">Last wake:</span> {fmtDateTime(qhStatus.last_resumed_at)}</div>
							{/if}
							{#if qhStatus.last_error}
								<div style="color: var(--c-crimson)">Error: {qhStatus.last_error}</div>
							{/if}
						</div>
					{/if}
				</div>
			</section>
		</div>
