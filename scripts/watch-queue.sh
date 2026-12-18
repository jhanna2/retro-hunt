#!/usr/bin/env bash
# Print the queue's state every 2 seconds: lag (waiting), pending (in flight),
# results written, dead-lettered, and worker pods.
while true; do
  stats=$(kubectl exec -n hunt deploy/redis -- sh -c '
    redis-cli --raw XINFO GROUPS hunt-batches 2>/dev/null | awk "/^pending\$/{getline;p=\$0} /^lag\$/{getline;l=\$0} END{printf \"lag=%s pending=%s\", l, p}"
    printf " results=%s dlq=%s" "$(redis-cli XLEN hunt-results)" "$(redis-cli XLEN hunt-dlq)"')
  pods=$(kubectl get pods -n hunt -l app=worker --no-headers 2>/dev/null | grep -c Running)
  echo "$(date +%T) $stats workers_running=$pods"
  sleep 2
done
