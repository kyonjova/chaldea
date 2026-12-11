import type { RdmaErrorCounters, RdmaLink } from './types';

/**
 * Canonical active-link rule matching Uplink's `is_rdma_link_active`:
 * explicit `active` boolean wins when present, falling back to `state === 'ACTIVE'`.
 */
export function isRdmaLinkActive(link: RdmaLink): boolean {
	return link.active ?? (link.state.toUpperCase() === 'ACTIVE');
}

/**
 * Physical / link-layer errors (cable, transceiver, symbol, link flaps).
 * Excludes `port_xmit_discards` (congestion/backpressure).
 */
export function rdmaPhysicalErrors(e?: RdmaErrorCounters | null): number {
	if (!e) return 0;
	return (
		(e.port_rcv_errors ?? 0) +
		(e.link_downed ?? 0) +
		(e.symbol_error ?? 0) +
		(e.local_link_integrity_errors ?? 0)
	);
}

/**
 * Congestion & RoCE retransmission counters (`port_xmit_discards`, `out_of_sequence`,
 * `packet_seq_err`, `roce_adp_retrans`).
 */
export function rdmaCongestionErrors(e?: RdmaErrorCounters | null): number {
	if (!e) return 0;
	return (
		(e.port_xmit_discards ?? 0) +
		(e.out_of_sequence ?? 0) +
		(e.packet_seq_err ?? 0) +
		(e.roce_adp_retrans ?? 0)
	);
}

/**
 * Compact `label=value` list for non-zero counters:
 * `port_rcv_errors` -> `rcv_err`, `link_downed` -> `link_down`,
 * `symbol_error` -> `sym_err`, `local_link_integrity_errors` -> `link_integ`,
 * `port_xmit_discards` -> `xmit_disc`, `out_of_sequence` -> `ooo`,
 * `packet_seq_err` -> `pkt_seq`, `roce_adp_retrans` -> `roce_retx`.
 */
export function formatRdmaCounterBits(e?: RdmaErrorCounters | null): string[] {
	if (!e) return [];
	const bits: string[] = [];
	if (e.port_rcv_errors) bits.push(`rcv_err=${e.port_rcv_errors}`);
	if (e.link_downed) bits.push(`link_down=${e.link_downed}`);
	if (e.symbol_error) bits.push(`sym_err=${e.symbol_error}`);
	if (e.local_link_integrity_errors) bits.push(`link_integ=${e.local_link_integrity_errors}`);
	if (e.port_xmit_discards) bits.push(`xmit_disc=${e.port_xmit_discards}`);
	if (e.out_of_sequence) bits.push(`ooo=${e.out_of_sequence}`);
	if (e.packet_seq_err) bits.push(`pkt_seq=${e.packet_seq_err}`);
	if (e.roce_adp_retrans) bits.push(`roce_retx=${e.roce_adp_retrans}`);
	return bits;
}

export interface NodeRdmaSummary {
	total: number;
	active: number;
	degraded: boolean;
	/** Active physical/link errors over the trailing 5-minute window (`errors_delta`). */
	physicalDelta: number;
	/** Active congestion/retrans errors over the trailing 5-minute window (`errors_delta`). */
	congestionDelta: number;
	/** True when any link is down OR has active trailing-window error deltas. */
	warn: boolean;
	/** Compact non-exclusive suffix for active-link pills, e.g. `" · +2 err / +900 retx"`. */
	badgeSuffix: string;
}

export function summarizeNodeRdma(links: RdmaLink[]): NodeRdmaSummary {
	const total = links.length;
	const active = links.filter(isRdmaLinkActive).length;
	const degraded = total > 0 && active < total;
	const physicalDelta = links.reduce((sum, l) => sum + rdmaPhysicalErrors(l.errors_delta), 0);
	const congestionDelta = links.reduce((sum, l) => sum + rdmaCongestionErrors(l.errors_delta), 0);
	const warn = degraded || physicalDelta > 0 || congestionDelta > 0;

	let badgeSuffix = '';
	if (!degraded) {
		const parts: string[] = [];
		if (physicalDelta > 0) parts.push(`+${physicalDelta} err`);
		if (congestionDelta > 0) parts.push(`+${congestionDelta} retx`);
		if (parts.length > 0) badgeSuffix = ` · ${parts.join(' / ')}`;
	}

	return { total, active, degraded, physicalDelta, congestionDelta, warn, badgeSuffix };
}

export function formatRdmaLinkTooltip(link: RdmaLink): string {
	const label = link.device ? `${link.device}:${link.port}` : String(link.port);
	const base = `${label} ${link.state} ${link.rate_gbps ?? '?'}G`;
	const deltaBits = formatRdmaCounterBits(link.errors_delta);
	const lifeBits = formatRdmaCounterBits(link.errors);
	const sections = [base];
	if (deltaBits.length > 0) sections.push(`5m: +${deltaBits.join(', +')}`);
	if (lifeBits.length > 0) sections.push(`lifetime: ${lifeBits.join(', ')}`);
	return sections.join(' · ');
}
