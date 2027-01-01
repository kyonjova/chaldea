export type CoreCardTone = 'ok' | 'amber' | 'default';

export interface CoreVariantState {
	local_status: string;
	matches_cluster?: boolean;
	local_status_verified: boolean;
}

/** Border tone for a FLARE core variant card: green up-to-date, amber update, else cluster match. */
export function coreCardTone(variant: CoreVariantState): CoreCardTone {
	if (variant.local_status === 'up_to_date') return 'ok';
	if (variant.local_status === 'update_available') return 'amber';
	return variant.matches_cluster ? 'ok' : 'default';
}

/**
 * Primary action for a FLARE core variant: `Update` for stale local copies, `Re-download` when
 * `up_to_date` was inferred without a commit comparison, `Download` otherwise.
 */
export function corePrimaryAction(
	variant: CoreVariantState
): 'download' | 'update' | 'redownload' | 'none' {
	if (variant.local_status === 'up_to_date') {
		return variant.local_status_verified ? 'none' : 'redownload';
	}
	if (variant.local_status === 'update_available') return 'update';
	return 'download';
}

export function coreLocalStatusLabel(status: string): string {
	switch (status) {
		case 'up_to_date':
			return 'up to date';
		case 'update_available':
			return 'update available';
		case 'present_unverified':
			return 'present (unverified)';
		case 'not_downloaded':
			return 'not downloaded';
		default:
			return status.replaceAll('_', ' ');
	}
}

export interface DirectStageReport {
	fits_disk?: boolean | null;
	publisher_warning?: string | null;
	recommended_revision?: string | null;
	suggested_tp?: number | null;
	suggested_nodes?: string[] | null;
}

/**
 * Return true only when an inspect report has a safe, non-warning revision, confirmed disk fit,
 * and a full suggested node set covering the required tensor-parallel size.
 */
export function canStageDirectly(report: DirectStageReport): boolean {
	if (report.fits_disk !== true) return false;
	if (report.publisher_warning) return false;
	if (!report.recommended_revision) return false;
	if (!Array.isArray(report.suggested_nodes) || report.suggested_nodes.length === 0) return false;
	return report.suggested_nodes.length >= (report.suggested_tp ?? 1);
}
