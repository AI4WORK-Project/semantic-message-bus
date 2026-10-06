#!/usr/bin/env bash
# SPDX-FileCopyrightText: 2026 Unparallel Innovation, Lda.
# SPDX-License-Identifier: MIT
# Pre-demo check against the deployed console (port-forwarded, see README):
# plan -> published; each ready-made message -> its expected outcome; a message
# sent with Kafka's own console producer -> shown as external, with its outcome.
#   demo/smoke.sh [http://localhost:8088]
set -euo pipefail
URL="${1:-http://localhost:8088}"
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
KUBECTL=(kubectl --context docker-desktop -n sembus)
EVENTS="$(mktemp)"; trap 'kill "$SSE" 2>/dev/null || true; rm -f "$EVENTS"' EXIT
failed=0

for i in $(seq 1 30); do curl -sf "$URL/api/ready" >/dev/null && break; sleep 1; done
curl -sN "$URL/api/events" > "$EVENTS" & SSE=$!; disown
sleep 1

# outcome KEY EXPECTED [ORIGIN]: waits up to 15 s for the outcome of message KEY
outcome() {
  local key="$1" expected="$2" origin="${3:-}" got="" i
  for i in $(seq 1 30); do
    got="$(python3 - "$EVENTS" "$key" "$origin" <<'PY'
import json, sys
path, key, origin = sys.argv[1:]
outcome = seen_origin = ""
for line in open(path):
    if not line.startswith("data: "): continue
    e = json.loads(line[6:])
    if e["key"] != key: continue
    if e["type"] == "input": seen_origin = e["origin"]
    else: outcome = e["outcome"] + ("/" + e["stage"] if e.get("stage") else "")
print(outcome if outcome and (not origin or seen_origin == origin) else "")
PY
)"
    [[ -n "$got" ]] && break
    sleep 0.5
  done
  if [[ "$got" == "$expected" ]]; then echo "  ok   $4 -> $got"; else echo "  FAIL $4 -> '${got:-nothing within 15 s}', expected $expected"; failed=1; fi
}
key_of() { python3 -c 'import json,sys; print(json.load(sys.stdin)["key"])'; }

echo "== status: $(curl -sf "$URL/api/status")"
echo "== plan with Human-aware Task Planning"
outcome "$(curl -sf -X POST "$URL/api/plan" | key_of)" published "" "plan"

echo "== ready-made messages"
for pair in pre-planned:published broken:quarantined/validation corrected:published not-json:quarantined/mapping; do
  id="${pair%%:*}"; expected="${pair#*:}"
  payload="$(curl -sf "$URL/api/presets" | python3 -c "import json,sys; print(next(p['payload'] for p in json.load(sys.stdin) if p['id']=='$id'))")"
  outcome "$(curl -sf -X POST --data-binary "$payload" "$URL/api/send" | key_of)" "$expected" "" "$id"
done

echo "== external message (kafka-console-producer)"
before="$(grep -c '"origin": "external"' "$EVENTS" || true)"
tr -d '\n' < "$ROOT/artefacts/tests/manufacturing/valid-schedule.json" | "${KUBECTL[@]}" exec -i kafka-0 -- \
  /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server kafka:9092 --topic mfg.schedule.output
for i in $(seq 1 30); do
  key="$(python3 - "$EVENTS" "$before" <<'PY'
import json, sys
seen = [json.loads(l[6:]) for l in open(sys.argv[1]) if l.startswith("data: ")]
ext = [e for e in seen if e["type"] == "input" and e["origin"] == "external"]
print(ext[-1]["key"] if len(ext) > int(sys.argv[2]) else "")
PY
)"
  [[ -n "$key" ]] && break; sleep 0.5
done
if [[ -z "$key" ]]; then echo "  FAIL external message not shown"; failed=1; else outcome "$key" published external "external"; fi

curl -sf -X POST "$URL/api/clear" >/dev/null   # the page starts the demo with an empty timeline
[[ $failed -eq 0 ]] && echo "Demo smoke test passed" || { echo "Demo smoke test FAILED" >&2; exit 1; }
