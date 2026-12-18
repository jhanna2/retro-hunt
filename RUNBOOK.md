# Runbook: build, deploy, and capture the four proofs

All `kubectl` and `scripts/` commands run from WSL in the repo folder. Outputs go to `proofs/`.

## 0. Build and get the image onto the nodes

```
./scripts/build.sh                      # tests, 6 static binaries, image hunt:0.2.0, hunt-0.2.0.tar
scp hunt-0.2.0.tar <user>@<proxmox-host>:/tmp/
```
On the Proxmox host (k3s nodes are LXC containers 200-202 in this lab):
```
for ct in 200 201 202; do sudo pct push $ct /tmp/hunt-0.2.0.tar /tmp/hunt-0.2.0.tar && sudo pct exec $ct -- /usr/local/bin/k3s ctr images import /tmp/hunt-0.2.0.tar; done
```

## 1. Deploy

```
kubectl get pods -A | grep keda-operator     # namespace must be "keda", else edit redis-from-keda in k8s/hunt.yaml
kubectl apply -f k8s/hunt.yaml
kubectl delete networkpolicy -n hunt same-namespace-only redis-from-keda --ignore-not-found   # replaced by default-deny + per-connection rules
kubectl rollout status -n hunt deploy/redis deploy/mock-tip deploy/mock-edr
./scripts/reset.sh                           # creates the stream and consumer group
kubectl apply -f k8s/scaledobject.yaml
kubectl get scaledobject -n hunt             # READY True, ACTIVE False, 0 workers
mkdir -p proofs
```

## Proofs 1, 3 and 4: one clean run

Three terminals.

- A: `kubectl get pods -n hunt -l app=worker -w | tee proofs/1-scaling-pods.txt`
- B: `./scripts/watch-queue.sh | tee proofs/1-scaling-queue.txt`
- C: `./scripts/capture-worker-logs.sh proofs/run1-worker-logs.txt`

Then start the run:
```
kubectl delete -f k8s/fetcher-job.yaml --ignore-not-found && kubectl apply -f k8s/fetcher-job.yaml
kubectl wait -n hunt --for=condition=complete job/fetcher && kubectl logs -n hunt job/fetcher | tee proofs/4-fetcher.txt
```
Watch B go `lag=50` → workers 0 → up to 10 → `lag=0 pending=0 results=50` → workers back to 0 (about a minute after the queue drains). Then:
```
kubectl delete -f k8s/aggregator-job.yaml --ignore-not-found && kubectl apply -f k8s/aggregator-job.yaml
kubectl wait -n hunt --for=condition=complete job/aggregator; kubectl logs -n hunt job/aggregator | tee proofs/4-reconcile.txt
kubectl describe scaledobject -n hunt worker | tail -20 > proofs/1-keda-events.txt
grep -c "429 from EDR" proofs/run1-worker-logs.txt
kubectl logs -n hunt deploy/mock-edr | tee proofs/3-edr.txt
```
**Proof 3:** if that run saw few 429s, force them and rerun the block above:
```
kubectl set env -n hunt deploy/mock-edr EDR_RPS=2 EDR_BURST=2     # restarts EDR, so its counters start at 0
./scripts/reset.sh
```
The aggregator's "429s absorbed by workers" should equal EDR's "throttled (429)", with the reconciliation still PASS: every 429 was retried and nothing was lost.

## Proof 2: kill a worker mid-batch

```
kubectl set env -n hunt deploy/mock-edr EDR_RPS=5 EDR_BURST=5
kubectl set env -n hunt deploy/worker PROCESS_DELAY=20s    # every batch now takes 20s+, easy to catch one in flight
./scripts/reset.sh
./scripts/capture-worker-logs.sh proofs/2-worker-logs.txt   # terminal C
kubectl delete -f k8s/fetcher-job.yaml --ignore-not-found && kubectl apply -f k8s/fetcher-job.yaml
```
When a worker logs `picked up`, kill it before it acks:
```
grep "picked up" proofs/2-worker-logs.txt | tail -3
kubectl delete pod -n hunt <that-worker-pod> --grace-period=1   # SIGTERM, then SIGKILL 1s later: a crash, mid-batch
```
About 30 seconds later another worker takes it over:
```
grep -E "RECLAIMED|<that batch id>" proofs/2-worker-logs.txt
```
Let the run finish, run the aggregator (`proofs/2-reconcile.txt`): "batches finished after a redelivery" is 1 or more, and the result is still PASS. Afterwards: `kubectl set env -n hunt deploy/worker PROCESS_DELAY=0s`.

Note: a normal delete (45s grace) lets the worker finish its batch and ack before exiting. That is the scale-down path working as designed, not a failure; `--grace-period=1` is what simulates a crash.

## Local version (no cluster)

`./scripts/local-e2e.sh` runs everything against a local Redis 7 with throttling forced and a SIGKILLed worker. Ends with `RESULT: PASS`.
