#!/bin/sh
# Check Uplink's rates against raw `flare orbit metrics` while the serving group is under load.
# Run on the Orbit controller host with Uplink running and one group serving.
#
#   UPLINK_API_KEY=chu_... compare-load.sh [SECONDS]
#
# The key must be on the command line as above or exported (`export UPLINK_API_KEY=chu_...`).
# It records `flare orbit metrics --watch` and Uplink's event stream side by side for SECONDS
# (default 45), sends a few chat requests to the model five seconds in, and prints how the two
# compare. Everything is kept in a new uplink-compare-<time> directory.
#
#   UPLINK_URL       Uplink's address              [http://127.0.0.1:7575]
#   CLUSTER          Orbit cluster                 [sparks]
#   LOAD             concurrent requests to send; 0 sends none, for your own load  [4]
#   MAX_TOKENS       tokens to generate per request [300]
#   MODEL_URL        the model server              [the URL Uplink reports for the group]
#   MODEL_API_KEY    the model server's key, when it has one
set -u
seconds=${1:-45}
uplink=${UPLINK_URL:-http://127.0.0.1:7575}
cluster=${CLUSTER:-sparks}
load=${LOAD:-4}
max_tokens=${MAX_TOKENS:-300}
here=$(cd "$(dirname "$0")" && pwd)
say() { echo "compare: $*" >&2; }
if [ -z "${UPLINK_API_KEY:-}" ]; then
  say "UPLINK_API_KEY is not set in this script's environment."
  say "A variable assigned on its own line stays in the shell; export it, or put it on the"
  say "command line:  UPLINK_API_KEY=chu_... $0"
  exit 1
fi

out=uplink-compare-$(date -u +%Y%m%dT%H%M%SZ)
mkdir "$out" || exit 1
if ! curl -sf -H "Authorization: Bearer $UPLINK_API_KEY" "$uplink/api/groups" > "$out/groups.json"; then
  say "cannot read $uplink/api/groups; is Uplink running and the key right?"
  exit 1
fi
# The serving group: its name, served model name and URL.
set -- $(python3 - "$out/groups.json" <<'PY'
import json, sys
for group in json.load(open(sys.argv[1]))["groups"]:
    launch = group.get("launch")
    if launch and launch.get("serving"):
        print(group["name"], group.get("model") or "-", group.get("url") or "-")
        break
PY
)
if [ $# -lt 3 ]; then
  say "no group is serving according to Uplink"
  exit 1
fi
group=$1 model=$2 url=${MODEL_URL:-$3}
say "group $group serves $model at $url; recording $seconds s into $out"

timeout "$seconds" flare orbit metrics --cluster "$cluster" --watch > "$out/flare-metrics.jsonl" 2> "$out/flare-metrics.stderr" &
watch=$!
curl -sN --max-time "$seconds" -H "Authorization: Bearer $UPLINK_API_KEY" \
  "$uplink/api/metrics/stream" > "$out/uplink-stream.sse" &
stream=$!

sleep 5
if [ "$load" -gt 0 ]; then
  say "sending $load requests of $max_tokens tokens"
  i=1
  while [ "$i" -le "$load" ]; do
    # Each prompt is different text of a few thousand tokens, so prefill is not served from
    # the prefix cache.
    python3 - "$model" "$max_tokens" "$i" > "$out/request-$i.json" <<'PY'
import json, random, sys
model, max_tokens, seed = sys.argv[1], int(sys.argv[2]), int(sys.argv[3])
random.seed(seed * 7919 + 13)
rows = "\n".join(
    f"{n}. part {random.randrange(10**6)} weighs {random.randrange(1, 900)} g, "
    f"shelf {random.choice('ABCDEFGH')}{random.randrange(1, 60)}"
    for n in range(1, 301)
)
prompt = f"Inventory list:\n{rows}\n\nDescribe in detail what stands out in this list."
print(json.dumps({"model": model, "max_tokens": max_tokens, "temperature": 0.7,
                  "messages": [{"role": "user", "content": prompt}]}))
PY
    (
      if [ -n "${MODEL_API_KEY:-}" ]; then
        curl -s -o "$out/response-$i.json" -w '%{http_code} %{time_total}s\n' \
          -H 'Content-Type: application/json' -H "Authorization: Bearer $MODEL_API_KEY" \
          -d @"$out/request-$i.json" "$url/v1/chat/completions"
      else
        curl -s -o "$out/response-$i.json" -w '%{http_code} %{time_total}s\n' \
          -H 'Content-Type: application/json' \
          -d @"$out/request-$i.json" "$url/v1/chat/completions"
      fi > "$out/response-$i.status"
    ) &
    i=$((i + 1))
  done
else
  say "sending nothing; run your own load now"
fi

wait "$watch" "$stream"
wait
curl -s -H "Authorization: Bearer $UPLINK_API_KEY" \
  "$uplink/api/metrics?group=$group&window=$((seconds + 10))" > "$out/uplink-metrics.json"
if [ "$load" -gt 0 ]; then
  say "request results (HTTP status, time): $(cat "$out"/response-*.status | tr '\n' ' ')"
fi
python3 "$here/compare_rates.py" "$out" "$group" | tee "$out/summary.txt"
say "done: $out"
