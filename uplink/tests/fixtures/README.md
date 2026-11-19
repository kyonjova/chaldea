# Recorded `flare orbit` output

Output of the `flare orbit` commands Uplink runs, recorded on the two-Spark
cluster `sparks` on 2026-11-18 with the `flare` built from the fork branch
`sparks-integration`, while group `glm53f` served. The tests parse these files
and `../fake-flare` replays them.

| File | Command | Notes |
|---|---|---|
| `ls.json` | `flare orbit ls --json` | As printed |
| `status.json` | `flare orbit status --json` | As printed, except the two node fingerprints, which are replaced by zeros and ones |
| `cores.json` | `flare orbit cores --json` | As printed |
| `metrics-watch.jsonl` | `flare orbit metrics --watch` | Fifteen consecutive lines spanning idle, a prefill burst and decoding. Rebuilt from the terminal capture: the fields that changed between lines carry the recorded values, and the fields that were constant are repeated |

`captures/` holds directories written on the cluster by the two scripts,
unchanged: `flare-20261119T035209Z` from `capture.sh` (listings, 30 s of
metrics while a launch started with `--memory-limit 117G` served, a refused
start of `mimo26f`, a stop, 20 s stopped, and a start followed until it
served) and `compare-20261119T035745Z` from `../compare-load.sh` (four chat
requests against the serving group). The tests read them.

`capture.sh` records all of them again on the controller host, byte for byte.
Given a running group it also records the output and exit status of a start
and a stop, and given a second group, of a start while the GPUs are held.

`../compare-load.sh` is a different check, for a running Uplink: it records
`flare orbit metrics --watch` beside Uplink's event stream while it sends a
few chat requests to the serving model, and `../compare_rates.py` reports
whether Uplink's rates match rates recomputed from the raw counters.
