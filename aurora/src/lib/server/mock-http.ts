export function jsonRes(body: unknown, status = 200): Response {
	return new Response(JSON.stringify(body), {
		status,
		headers: { 'Content-Type': 'application/json', 'Cache-Control': 'no-store' }
	});
}

export function sseRes(stream: ReadableStream): Response {
	return new Response(stream, {
		status: 200,
		headers: {
			'Content-Type': 'text/event-stream',
			'Cache-Control': 'no-cache, no-transform',
			Connection: 'keep-alive',
			'X-Accel-Buffering': 'no'
		}
	});
}

export async function safeJson(req: Request): Promise<Record<string, unknown>> {
	try {
		const text = await req.text();
		return text.trim() ? (JSON.parse(text) as Record<string, unknown>) : {};
	} catch {
		return {};
	}
}

