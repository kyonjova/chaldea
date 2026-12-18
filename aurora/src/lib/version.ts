/** Normalize a version string for comparison by trimming and removing a leading `v`. */
export function normalizeVersion(raw: string | null | undefined): string {
	return (raw ?? '').trim().replace(/^v/i, '');
}

/** Format a version for display as `vX.Y.Z`; returns an empty string for blank input. */
export function formatVersion(raw: string | null | undefined): string {
	const normalized = normalizeVersion(raw);
	return normalized ? `v${normalized}` : '';
}

/** True when both Aurora and Uplink report versions and those versions differ. */
export function versionMismatch(
	aurora: string | null | undefined,
	uplink: string | null | undefined
): boolean {
	const local = normalizeVersion(aurora);
	const remote = normalizeVersion(uplink);
	return Boolean(local && remote && local !== remote);
}

/** Hover tooltip showing both the Aurora and Uplink versions. */
export function versionTooltip(
	aurora: string | null | undefined,
	uplink: string | null | undefined
): string {
	const local = formatVersion(aurora) || 'unknown';
	const remote = formatVersion(uplink) || 'unavailable';
	return `Aurora ${local} · Uplink ${remote}`;
}
