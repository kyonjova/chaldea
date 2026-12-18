/** Build the external project URL for a companion tool `repo` (`owner/name` or full https URL). */
export function toolRepoUrl(repo: string | null | undefined): string | null {
	const trimmed = (repo ?? '').trim();
	if (!trimmed) return null;
	if (/^https:\/\//i.test(trimmed)) return trimmed;
	if (/^[a-z0-9_.-]+\/[a-z0-9_.-]+$/i.test(trimmed)) {
		return `https://github.com/${trimmed}`;
	}
	return null;
}
