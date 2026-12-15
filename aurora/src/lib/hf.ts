/** Return the validated Hugging Face repo card URL when `repo` looks like `owner/name`. */
export function hfRepoUrl(repo?: string | null): string | null {
	if (!repo) return null;
	const trimmed = repo.trim();
	const parts = trimmed.split('/');
	if (parts.length !== 2) return null;
	const [owner, name] = parts;
	const segmentOk = (s: string) =>
		s.length > 0 &&
		s.length <= 96 &&
		!s.startsWith('-') &&
		!s.startsWith('.') &&
		!s.includes('..') &&
		/^[A-Za-z0-9][A-Za-z0-9._-]*$/.test(s);
	if (!segmentOk(owner) || !segmentOk(name)) return null;
	return `https://huggingface.co/${encodeURIComponent(owner)}/${encodeURIComponent(name)}`;
}
