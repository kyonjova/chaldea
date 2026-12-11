import assert from 'node:assert/strict';
import test from 'node:test';

import {
	formatRdmaLinkTooltip,
	isRdmaLinkActive,
	summarizeNodeRdma
} from '../rdma.ts';
import type { RdmaLink } from '../types.ts';

test('RDMA summary ignores stale lifetime counters, separates congestion, and never hides retx behind hard errors', () => {
	// 1. Historical lifetime errors with 0 trailing delta stay healthy (no alert fatigue).
	const staleOnly: RdmaLink[] = [
		{
			port: 'rocep1s0f0:1',
			state: 'ACTIVE',
			active: true,
			rate_gbps: 200,
			errors: { port_rcv_errors: 12, link_downed: 2 },
			errors_delta: { port_rcv_errors: 0, link_downed: 0 }
		}
	];
	const sStale = summarizeNodeRdma(staleOnly);
	assert.equal(sStale.warn, false);
	assert.equal(sStale.badgeSuffix, '');
	assert.match(formatRdmaLinkTooltip(staleOnly[0]), /lifetime: rcv_err=12, link_down=2/);
	assert.doesNotMatch(formatRdmaLinkTooltip(staleOnly[0]), /5m:/);

	// 2. Congestion-only (`port_xmit_discards` + `roce_adp_retrans`) reports retx, never physical err.
	const congOnly: RdmaLink[] = [
		{
			port: 'rocep1s0f0:1',
			state: 'ACTIVE',
			active: true,
			rate_gbps: 200,
			errors: { port_xmit_discards: 500, roce_adp_retrans: 20 },
			errors_delta: { port_xmit_discards: 500, roce_adp_retrans: 20 }
		}
	];
	const sCong = summarizeNodeRdma(congOnly);
	assert.equal(sCong.warn, true);
	assert.equal(sCong.physicalDelta, 0);
	assert.equal(sCong.congestionDelta, 520);
	assert.equal(sCong.badgeSuffix, ' · +520 retx');

	// 3. Simultaneous physical + congestion deltas render BOTH (non-exclusive M-2 fix).
	const both: RdmaLink[] = [
		{
			port: 'rocep1s0f0:1',
			state: 'ACTIVE',
			active: true,
			rate_gbps: 200,
			errors: { symbol_error: 2, roce_adp_retrans: 900 },
			errors_delta: { symbol_error: 1, roce_adp_retrans: 900 }
		}
	];
	const sBoth = summarizeNodeRdma(both);
	assert.equal(sBoth.warn, true);
	assert.equal(sBoth.physicalDelta, 1);
	assert.equal(sBoth.congestionDelta, 900);
	assert.equal(sBoth.badgeSuffix, ' · +1 err / +900 retx');
	assert.match(formatRdmaLinkTooltip(both[0]), /5m: \+sym_err=1, \+roce_retx=900/);

	// 4. Unified active precedence: explicit `active: false` wins over `state: 'ACTIVE'`.
	assert.equal(isRdmaLinkActive({ port: 'rocep1s0f0:1', state: 'ACTIVE', active: false }), false);
	assert.equal(isRdmaLinkActive({ port: 'rocep1s0f0:1', state: 'ACTIVE' }), true);
	assert.equal(isRdmaLinkActive({ port: 'rocep1s0f0:1', state: 'DOWN' }), false);
});
