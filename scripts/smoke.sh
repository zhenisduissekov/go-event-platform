#!/usr/bin/env bash
# End-to-end smoke test for the event platform. Exercises the happy path,
# idempotency, transient-retry-then-success, permanent dead-letter, retry
# exhaustion, scheduled delivery, and cancellation against a running stack.
#
# Usage: API=http://localhost:8088 ./scripts/smoke.sh
set -euo pipefail

API="${API:-http://localhost:8088}"
PASS=0
FAIL=0

# jq-free JSON field extraction via python3.
field() { python3 -c "import sys,json;print(json.load(sys.stdin).get('$1',''))"; }

create() { # $1=json body ; optional $2=Idempotency-Key
  if [ $# -ge 2 ]; then
    curl -s -X POST "$API/events" -H 'Content-Type: application/json' -H "Idempotency-Key: $2" -d "$1"
  else
    curl -s -X POST "$API/events" -H 'Content-Type: application/json' -d "$1"
  fi
}

status_of() { curl -s "$API/events/$1" | field status; }

# wait_status <id> <want> <timeout_s>
wait_status() {
  local id="$1" want="$2" timeout="${3:-30}" waited=0
  while [ "$waited" -lt "$timeout" ]; do
    local s; s="$(status_of "$id")"
    [ "$s" = "$want" ] && return 0
    sleep 1; waited=$((waited+1))
  done
  return 1
}

check() { # $1=name $2=actual $3=expected
  if [ "$2" = "$3" ]; then
    echo "  ✅ $1: $2"; PASS=$((PASS+1))
  else
    echo "  ❌ $1: got '$2', want '$3'"; FAIL=$((FAIL+1))
  fi
}

echo "== Smoke test against $API =="

echo "[1] Happy path — immediate event is processed"
id=$(create '{"type":"email.notification","payload":{"to":"a@example.com","subject":"Hi"}}' | field id)
wait_status "$id" processed 30 || true
check "final status" "$(status_of "$id")" processed

echo "[2] Idempotency — same key returns same event"
key="smoke-$(date +%s)-$RANDOM"
id1=$(create '{"type":"email.notification","payload":{"to":"b@example.com"}}' "$key" | field id)
id2=$(create '{"type":"email.notification","payload":{"to":"b@example.com"}}' "$key" | field id)
check "same id returned" "$id1" "$id2"

echo "[3] Transient failure retries then succeeds (fail_times=1)"
id=$(create '{"type":"email.notification","payload":{"to":"c@example.com","fail":"transient","fail_times":1}}' | field id)
# attempt 1 fails -> retry in 5s -> attempt 2 succeeds
wait_status "$id" processed 40 || true
check "final status" "$(status_of "$id")" processed
rc=$(curl -s "$API/events/$id" | field retry_count)
check "retry_count" "$rc" 1

echo "[4] Permanent failure goes straight to dead_letter"
id=$(create '{"type":"email.notification","payload":{"to":"d@example.com","fail":"permanent"}}' | field id)
wait_status "$id" dead_letter 30 || true
check "final status" "$(status_of "$id")" dead_letter

echo "[5] Retry exhaustion -> dead_letter (max_retries=1, always fails)"
id=$(create '{"type":"email.notification","payload":{"to":"e@example.com","fail":"transient","fail_times":99},"max_retries":1}' | field id)
# attempt1 fail -> retry(5s) -> attempt2 fail -> exhausted -> dead_letter
wait_status "$id" dead_letter 45 || true
check "final status" "$(status_of "$id")" dead_letter

echo "[6] Scheduled event stays scheduled, then processes when due (~8s)"
future=$(python3 -c "import datetime;print((datetime.datetime.utcnow()+datetime.timedelta(seconds=8)).strftime('%Y-%m-%dT%H:%M:%SZ'))")
id=$(create "{\"type\":\"email.notification\",\"payload\":{\"to\":\"f@example.com\"},\"scheduled_at\":\"$future\"}" | field id)
sleep 2
check "still scheduled" "$(status_of "$id")" scheduled
wait_status "$id" processed 40 || true
check "processed after due" "$(status_of "$id")" processed

echo "[7] Cancel a scheduled (future) event"
future=$(python3 -c "import datetime;print((datetime.datetime.utcnow()+datetime.timedelta(hours=1)).strftime('%Y-%m-%dT%H:%M:%SZ'))")
id=$(create "{\"type\":\"email.notification\",\"payload\":{\"to\":\"g@example.com\"},\"scheduled_at\":\"$future\"}" | field id)
curl -s -X POST "$API/events/$id/cancel" >/dev/null
check "cancelled" "$(status_of "$id")" cancelled

echo "[8] Validation — unknown type is rejected with 400"
code=$(curl -s -o /dev/null -w '%{http_code}' -X POST "$API/events" -H 'Content-Type: application/json' -d '{"type":"bogus.type","payload":{}}')
check "http status" "$code" 400

echo
echo "== Results: $PASS passed, $FAIL failed =="
[ "$FAIL" -eq 0 ]
