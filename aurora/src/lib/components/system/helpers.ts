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
