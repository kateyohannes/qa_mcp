#!/usr/bin/env bash
# Register (or update) a Debezium connector and wait until it is RUNNING.
# Usage: register.sh <connect-url> <name> <config.json>
set -euo pipefail
url="$1"; name="$2"; config="$3"
for _ in $(seq 1 60); do
  if curl -sf "$url/" >/dev/null; then break; fi
  sleep 2
done
curl -sf -X PUT -H 'Content-Type: application/json' --data @"$config" "$url/connectors/$name/config" >/dev/null
# A connector that failed earlier (e.g. before a Postgres config fix) stays FAILED until restarted.
curl -sf -X POST "$url/connectors/$name/restart?includeTasks=true&onlyFailed=true" >/dev/null || true
for _ in $(seq 1 60); do
  state=$(curl -sf "$url/connectors/$name/status" | python3 -c 'import json,sys; d=json.load(sys.stdin); t=d.get("tasks") or [{}]; print(d["connector"]["state"], t[0].get("state","NONE"))' 2>/dev/null || echo "UNKNOWN NONE")
  if [ "$state" = "RUNNING RUNNING" ]; then echo "$name RUNNING"; exit 0; fi
  sleep 2
done
echo "$name did not reach RUNNING: $state" >&2
curl -s "$url/connectors/$name/status" >&2 || true
exit 1
