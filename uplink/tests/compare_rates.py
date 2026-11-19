#!/usr/bin/env python3
"""Compare the rates Uplink reports with rates recomputed from raw `flare orbit metrics`.

Reads a directory written by compare-load.sh:

  flare-metrics.jsonl   `flare orbit metrics --watch`, recorded beside Uplink
  uplink-stream.sse     Uplink's GET /api/metrics/stream over the same period
  uplink-metrics.json   Uplink's GET /api/metrics after the period

For the group named on the command line it recomputes prefill and generation rates from rank
zero's counters with the rule Uplink and the Flare dashboard use (change over the most recent
window of up to two seconds) and prints both side by side. The two recordings come from
separate watchers, which do not always see the same reads of the counters, so the rates are
compared where both saw a read with the same timestamp and the totals are compared over the
whole period.
"""

import json
import sys
from pathlib import Path

WINDOW_MS = 2000


def raw_counters(path, group):
    """(metrics_at, counters) of the group's rank zero, in order, without repeated reads."""
    reads = []
    for line in path.read_text().splitlines():
        if not line.strip():
            continue
        sample = json.loads(line)
        for node in sample.get("nodes", []):
            for entry in node.get("groups", []):
                if entry.get("name") != group or entry.get("rank") != 0 or not entry.get("running"):
                    continue
                at, counters = entry.get("metrics_at"), entry.get("metrics")
                if at is None or counters is None or (reads and at <= reads[-1][0]):
                    continue
                reads.append((at, counters))
    return reads


def recompute(reads):
    """Rates per read, by the two-second window rule."""
    window, rates = [], {}
    for at, counters in reads:
        while len(window) > 1 and at - window[1][0] >= WINDOW_MS:
            window.pop(0)
        then, before = window[0] if window else (at, counters)
        elapsed = (at - then) / 1000

        def per_second(field):
            return max(counters[field] - before[field], 0) / elapsed if elapsed > 0 else 0.0

        rates[at] = {
            "prefill_tps": per_second("prefill_tokens"),
            "generation_tps": per_second("generated_tokens"),
        }
        window.append((at, counters))
    return rates


def uplink_points(path, group):
    """The group's latest point from every event of the stream, keyed by its read time."""
    points = {}
    for line in path.read_text().splitlines():
        if not line.startswith("data:"):
            continue
        try:
            event = json.loads(line[5:])
        except json.JSONDecodeError:
            continue  # the recording was cut inside an event
        latest = event.get("groups", {}).get(group, {}).get("latest")
        if latest:
            points[latest["at"]] = latest
    return points


def main():
    if len(sys.argv) != 3:
        sys.exit("usage: compare_rates.py DIRECTORY GROUP")
    directory, group = Path(sys.argv[1]), sys.argv[2]
    reads = raw_counters(directory / "flare-metrics.jsonl", group)
    if len(reads) < 3:
        sys.exit(f"flare-metrics.jsonl has {len(reads)} reads of {group}'s rank zero; need 3")
    expected = recompute(reads)
    points = uplink_points(directory / "uplink-stream.sse", group)
    if not points:
        sys.exit(f"uplink-stream.sse has no point for {group}")

    first, last = reads[0], reads[-1]
    seconds = (last[0] - first[0]) / 1000
    print(f"group {group}: {len(reads)} raw reads over {seconds:.1f} s, {len(points)} Uplink points")
    for field, label in (("prefill_tokens", "prompt tokens prefilled"),
                         ("generated_tokens", "tokens generated"),
                         ("completed", "requests completed")):
        print(f"  {label}: {last[1][field] - first[1][field]}")

    common = sorted(set(expected) & set(points))
    print(f"reads seen by both watchers: {len(common)}")
    worst = 0.0
    for name in ("prefill_tps", "generation_tps"):
        raw_peak = max(rate[name] for rate in expected.values())
        uplink_peak = max(point[name] for point in points.values())
        print(f"{name}: peak {raw_peak:.1f} recomputed, {uplink_peak:.1f} from Uplink")
        differences = []
        for at in common:
            want, got = expected[at][name], points[at][name]
            # A watcher that missed a read measures over a different span; allow for it.
            differences.append(abs(want - got) / max(want, got, 1.0))
        if differences:
            exact = sum(1 for d in differences if d < 1e-6)
            worst = max(worst, sorted(differences)[int(len(differences) * 0.9) - 1])
            print(f"  same value at {exact} of {len(differences)} common reads; "
                  f"largest relative difference {max(differences):.1%}")

    after = directory / "uplink-metrics.json"
    if after.exists():
        peaks = json.loads(after.read_text()).get("groups", {}).get(group, {}).get("peaks", {})
        for name in ("prefill_tps", "generation_tps"):
            peak = peaks.get(name)
            print(f"Uplink peak for the launch, {name}: "
                  f"{'none' if not peak else format(peak['value'], '.1f')}")

    if not common:
        print("RESULT: no common reads to compare; record again")
    elif worst < 0.02:
        print("RESULT: Uplink's rates agree with the recomputed rates")
    else:
        print("RESULT: Uplink's rates differ from the recomputed rates; send this directory")


if __name__ == "__main__":
    main()
