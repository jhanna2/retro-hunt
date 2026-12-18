#!/usr/bin/env bash
# Follow the logs of every worker pod as it appears, into one file.
# Needed because KEDA scales the workers back to zero, and a deleted pod's
# logs are gone with it (in production these would be shipped centrally).
# Usage: scripts/capture-worker-logs.sh proofs/worker-logs.txt   (Ctrl+C to stop)
set -u
OUT=${1:-proofs/worker-logs.txt}
mkdir -p "$(dirname "$OUT")"
declare -A seen
trap 'kill $(jobs -p) 2>/dev/null; exit 0' INT TERM
echo "capturing worker logs to $OUT"
while true; do
  for pod in $(kubectl get pods -n hunt -l app=worker -o name 2>/dev/null); do
    if [ -z "${seen[$pod]:-}" ]; then
      seen[$pod]=1
      kubectl logs -n hunt -f "$pod" >>"$OUT" 2>/dev/null &
    fi
  done
  sleep 1
done
