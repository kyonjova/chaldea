import type { QuietHoursConfig, QuietHoursStatus, QuietHoursWeekday } from '$lib/types';

export function buildQuietHoursStatus(params: {
	quietHours: QuietHoursConfig;
	snoozedWindow: string | null;
	lastUnloadedAt: number | null;
	lastUnloadedGroups: string[];
	lastUnloadedServices: string[];
	lastResumedAt: number | null;
	lastEvent: string | null;
	lastError: string | null;
}): QuietHoursStatus {
	const {
		quietHours,
		snoozedWindow,
		lastUnloadedAt,
		lastUnloadedGroups,
		lastUnloadedServices,
		lastResumedAt,
		lastEvent,
		lastError
	} = params;
	const now = new Date();
	const tz = Intl.DateTimeFormat().resolvedOptions().timeZone || 'Local';
	const pad = (n: number) => String(n).padStart(2, '0');
	const localTime = `${now.getFullYear()}-${pad(now.getMonth() + 1)}-${pad(now.getDate())} ${pad(now.getHours())}:${pad(now.getMinutes())} ${tz}`;
	const dayMap: QuietHoursWeekday[] = ['sun', 'mon', 'tue', 'wed', 'thu', 'fri', 'sat'];
	const dayLabel: Record<QuietHoursWeekday, string> = {
		mon: 'Mon',
		tue: 'Tue',
		wed: 'Wed',
		thu: 'Thu',
		fri: 'Fri',
		sat: 'Sat',
		sun: 'Sun'
	};
	const toMin = (hhmm: string) => {
		const [h, m] = hhmm.split(':').map(Number);
		return h * 60 + m;
	};
	const startMin = toMin(quietHours.start_time);
	const endMin = toMin(quietHours.end_time);
	const nowMin = now.getHours() * 60 + now.getMinutes();
	const todayWd = dayMap[now.getDay()];
	const yest = new Date(now.getTime() - 86_400_000);
	const yestWd = dayMap[yest.getDay()];

	let inWindow = false;
	let activeWindowId: string | null = null;
	let nextWindowId: string | null = null;
	let nextWindowLabel: string | null = null;

	if (quietHours.enabled && quietHours.days.length > 0 && startMin !== endMin) {
		const fmtId = (d: Date) =>
			`${d.getFullYear()}-${pad(d.getMonth() + 1)}-${pad(d.getDate())}@${quietHours.start_time}-${quietHours.end_time}`;
		if (startMin < endMin) {
			if (quietHours.days.includes(todayWd) && nowMin >= startMin && nowMin < endMin) {
				inWindow = true;
				activeWindowId = fmtId(now);
			}
		} else if (nowMin >= startMin && quietHours.days.includes(todayWd)) {
			inWindow = true;
			activeWindowId = fmtId(now);
		} else if (nowMin < endMin && quietHours.days.includes(yestWd)) {
			inWindow = true;
			activeWindowId = fmtId(yest);
		}

		for (let offset = 0; offset <= 7; offset++) {
			const cand = new Date(now.getTime() + offset * 86_400_000);
			const cwd = dayMap[cand.getDay()];
			if (quietHours.days.includes(cwd) && (offset > 0 || nowMin < startMin)) {
				nextWindowId = fmtId(cand);
				const prefix = offset === 0 ? 'Today' : offset === 1 ? 'Tomorrow' : dayLabel[cwd];
				nextWindowLabel = `${prefix} ${quietHours.start_time}–${quietHours.end_time} (${tz})`;
				break;
			}
		}
	}

	const target = activeWindowId ?? nextWindowId;
	const snoozed = Boolean(target && snoozedWindow === target);

	return {
		config: { ...quietHours, days: [...quietHours.days], resume_groups: [...quietHours.resume_groups] },
		timezone: tz,
		local_time: localTime,
		in_window: inWindow,
		active_window_id: activeWindowId,
		next_window_id: nextWindowId,
		next_window_label: nextWindowLabel,
		snoozed,
		snoozed_window_id: snoozedWindow,
		running: false,
		last_unloaded_window_id: null,
		last_unloaded_at: lastUnloadedAt,
		last_unloaded_groups: [...lastUnloadedGroups],
		last_unloaded_services: [...lastUnloadedServices],
		last_resumed_window_id: null,
		last_resumed_at: lastResumedAt,
		last_event: lastEvent,
		last_error: lastError
	};
}
