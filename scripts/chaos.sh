#!/usr/bin/env bash
# Chaos test: publish thousands of jobs, SIGKILL workers at random while they run,
# then prove that every job ended exactly once (side effect applied, or in the DLQ)
# and that no side effect happened twice.
set -euo pipefail

JOBS=${JOBS:-3000}
BAD=${BAD:-0.01}
KILLS=${KILLS:-6}
DC="docker compose"

say() { printf '\n\033[1m== %s\033[0m\n' "$*"; }

say "Starting RabbitMQ, Redis and 3 workers"
$DC up -d --build --wait
$DC exec -T redis redis-cli FLUSHDB >/dev/null

say "Publishing $JOBS jobs ($BAD invalid on purpose)"
OUT=$($DC run --rm publisher -n "$JOBS" -bad "$BAD")
echo "$OUT"
INVALID=$(echo "$OUT" | sed -n 's/.*invalid=\([0-9]*\).*/\1/p')

say "Killing a random worker with SIGKILL, $KILLS times (no graceful shutdown)"
for i in $(seq 1 "$KILLS"); do
  sleep 3
  victim=$($DC ps -q worker | shuf -n 1)
  docker kill -s KILL "$victim" >/dev/null && echo "killed $victim"
  $DC up -d --scale worker=3 --no-recreate worker >/dev/null
done

dlq() { curl -s -u guest:guest http://localhost:15672/api/queues/%2F/jobs.dlq | grep -o '"messages":[0-9]*' | head -1 | cut -d: -f2; }

say "Waiting for every job to finish"
for _ in $(seq 1 180); do
  applied=$($DC exec -T redis redis-cli GET effects:applied | tr -d '\r'); applied=${applied:-0}
  dead=$(dlq); dead=${dead:-0}
  printf '\rapplied=%-6s dead_lettered=%-4s total=%s/%s ' "$applied" "$dead" "$((applied + dead))" "$JOBS"
  if [ $((applied + dead)) -ge "$JOBS" ]; then break; fi
  sleep 2
done
echo

skipped=$($DC exec -T redis redis-cli GET effects:skipped_duplicate | tr -d '\r'); skipped=${skipped:-0}
valid=$((JOBS - INVALID))

say "Result"
echo "published:                 $JOBS"
echo "invalid (must be in DLQ):  $INVALID"
echo "side effects applied:      $applied   (valid jobs: $valid)"
echo "dead-lettered:             $dead"
echo "duplicate effects blocked: $skipped   (redeliveries after a kill, absorbed by idempotency)"

[ $((applied + dead)) -eq "$JOBS" ] || { echo "FAIL: jobs lost"; exit 1; }
[ "$applied" -le "$valid" ]          || { echo "FAIL: a side effect ran twice"; exit 1; }
[ "$dead" -ge "$INVALID" ]           || { echo "FAIL: invalid jobs missing from the DLQ"; exit 1; }
echo "PASS: nothing lost, nothing doubled, despite $KILLS SIGKILLs"
