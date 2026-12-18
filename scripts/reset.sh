#!/usr/bin/env bash
# Clear the queue, results and dead-letter streams between runs, and recreate
# the consumer group so KEDA's scaler has something to read.
set -euo pipefail
kubectl exec -n hunt deploy/redis -- sh -c '
  redis-cli DEL hunt-batches hunt-results hunt-dlq hunt:current-run >/dev/null
  redis-cli --scan --pattern "hunt:run:*" | xargs -r redis-cli DEL >/dev/null
  redis-cli XGROUP CREATE hunt-batches hunt-workers \$ MKSTREAM'
echo "reset done"
