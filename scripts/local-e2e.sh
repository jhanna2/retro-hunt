#!/usr/bin/env bash
# Local end-to-end test, no Kubernetes: real Redis 7, all five programs,
# EDR throttled hard so 429s happen, and one worker killed with SIGKILL while
# it holds a batch. Expect the aggregator to print RESULT: PASS.
set -euo pipefail
cd "$(dirname "$0")/.."

OUT=$(mktemp -d)
BIN=$OUT/bin
mkdir -p "$BIN"
for cmd in mock-tip mock-edr fetcher worker aggregator; do
  CGO_ENABLED=0 go build -o "$BIN/$cmd" "./cmd/$cmd"
done

PORT=6399
redis-server --port $PORT --save "" --appendonly no --daemonize yes --logfile "$OUT/redis.log"
export REDIS_ADDR=127.0.0.1:$PORT
export TIP_URL=http://127.0.0.1:18081 EDR_URL=http://127.0.0.1:18082
export CLAIM_IDLE=8s HEARTBEAT_EVERY=2s

cleanup() { kill $(jobs -p) 2>/dev/null || true; redis-cli -p $PORT shutdown nosave >/dev/null 2>&1 || true; }
trap cleanup EXIT

"$BIN/mock-tip" -listen :18081 -duplicates 37 >"$OUT/tip.log" 2>&1 &
"$BIN/mock-edr" -listen :18082 -rps 3 -burst 2 -min-latency 200ms -max-latency 600ms >"$OUT/edr.log" 2>&1 &
sleep 1

"$BIN/fetcher" | tee "$OUT/fetcher.log"

# The victim: holds its first batch for 30s, so it is killed while holding one.
CONSUMER=victim PROCESS_DELAY=30s "$BIN/worker" >"$OUT/victim.log" 2>&1 &
VICTIM=$!
sleep 2
for num in 1 2 3; do CONSUMER=worker-$num "$BIN/worker" >"$OUT/worker-$num.log" 2>&1 & done
sleep 1
kill -9 $VICTIM
echo "killed victim (SIGKILL) while it held:"; grep "picked up" "$OUT/victim.log"

# Wait for the queue to drain (lag 0 and pending 0).
for _ in $(seq 1 120); do
  info=$(redis-cli -p $PORT --raw XINFO GROUPS hunt-batches)
  pending=$(echo "$info" | awk '/^pending$/{getline; print}')
  lag=$(echo "$info" | awk '/^lag$/{getline; print}')
  [ "$pending" = "0" ] && [ "$lag" = "0" ] && break
  sleep 1
done

echo; echo "--- reclaim evidence ---"
grep -h "RECLAIMED" "$OUT"/worker-*.log || echo "(no reclaim seen)"
echo "--- 429s absorbed by workers ---"
grep -h "429 from EDR" "$OUT"/worker-*.log | wc -l
"$BIN/aggregator"
echo "logs in $OUT"
