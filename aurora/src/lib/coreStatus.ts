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
