#!/bin/sh
# Record the `flare orbit` output Uplink consumes into a new directory, for use as test
# fixtures. Run on the Orbit controller host. With a group name as the second argument it also
# stops that group, starts it again detached and records what both commands print and return;
# without one it only reads. GROUP should be running when the script starts. With a third
# argument, another saved group that needs the same GPUs, it first records how Orbit refuses to
# start that one while GROUP holds them.
#
#   capture.sh [CLUSTER] [GROUP] [OTHER_GROUP]
set -u
cluster=${1:-sparks}
group=${2:-}
other=${3:-}
out=flare-capture-$(date -u +%Y%m%dT%H%M%SZ)
mkdir "$out" || exit 1
# The script prints what it is doing: the metrics steps are silent for up to two minutes.
say() { echo "capture: $*" >&2; }
say "listings into $out"
flare --version > "$out/version.txt" 2>&1
flare orbit ls --cluster "$cluster" --json > "$out/ls.json"
flare orbit status --cluster "$cluster" --json > "$out/status.json"
flare orbit cores --cluster "$cluster" --json > "$out/cores.json"
say "30 s of metrics"
timeout 30 flare orbit metrics --cluster "$cluster" --watch > "$out/metrics-watch.jsonl"
if [ -n "$group" ] && [ -n "$other" ]; then
  say "starting $other while $group holds the GPUs (expected to be refused)"
  flare orbit run --name "$other" --cluster "$cluster" --detach \
    > "$out/run-while-held.stdout" 2> "$out/run-while-held.stderr"
  echo $? > "$out/run-while-held.exit"
  flare orbit ls --cluster "$cluster" --json > "$out/ls-after-run-while-held.json"
fi
if [ -n "$group" ]; then
  say "starting $group while it runs (expected to be refused)"
  flare orbit run --name "$group" --cluster "$cluster" --detach \
    > "$out/run-while-running.stdout" 2> "$out/run-while-running.stderr"
  echo $? > "$out/run-while-running.exit"
  say "stopping $group"
  flare orbit stop "$group" --cluster "$cluster" > "$out/stop.stdout" 2> "$out/stop.stderr"
  echo $? > "$out/stop.exit"
  flare orbit stop "$group" --cluster "$cluster" \
    > "$out/stop-when-stopped.stdout" 2> "$out/stop-when-stopped.stderr"
  echo $? > "$out/stop-when-stopped.exit"
  flare orbit ls --cluster "$cluster" --json > "$out/ls-stopped.json"
  # How long the nodes take to get their memory back after a stop: a start that follows a
  # stop at once has been seen to size a smaller KV cache.
  say "20 s of metrics after the stop"
  timeout 20 flare orbit metrics --cluster "$cluster" --watch > "$out/metrics-watch-after-stop.jsonl"
  say "starting $group"
  flare orbit run --name "$group" --cluster "$cluster" --detach \
    > "$out/run.stdout" 2> "$out/run.stderr"
  echo $? > "$out/run.exit"
  say "120 s of metrics across the start"
  timeout 120 flare orbit metrics --cluster "$cluster" --watch > "$out/metrics-watch-start.jsonl"
  timeout 5 flare orbit attach "$group" --cluster "$cluster" > "$out/attach.log" 2>&1
fi
say "done: $out"
