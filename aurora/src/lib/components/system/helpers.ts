export function statusColor(status: string): string {
	if (
		status === 'upgraded' ||
		status === 'rebooted' ||
		status === 'shutdown' ||
		status === 'verified' ||
		status === 'built' ||
		status === 'installed' ||
		status === 'pass'
	)
		return 'var(--c-ok)';
	if (
		status === 'upgrading' ||
		status === 'rebooting' ||
		status === 'shutting_down' ||
		status === 'building' ||
		status === 'installing' ||
		status === 'verifying' ||
		status === 'warn'
	)
		return 'var(--c-amber)';
	if (status === 'failed' || status === 'fail') return 'var(--c-crimson)';
	return 'var(--c-muted)';
}

export function fmtTs(ms?: number | null): string {
	if (!ms) return '—';
	return new Date(ms).toLocaleTimeString([], {
		hour: '2-digit',
		minute: '2-digit',
		second: '2-digit'
	});
}

export function fmtDateTime(ms?: number | null): string {
	if (!ms) return '—';
	return new Date(ms).toLocaleString([], {
		month: 'short',
		day: 'numeric',
		hour: '2-digit',
		minute: '2-digit'
	});
}
