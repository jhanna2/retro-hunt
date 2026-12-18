# Retro-hunt fan-out on k3s: queue, stateless workers, autoscaling on queue depth

A minimal version of my retro-hunt pipeline: thousands of threat intel indicators searched against an EDR API that limits batch size and request rate. Built to show a queue, stateless workers that can die at any point, and scaling on queue depth. Go, one dependency (go-redis).

```
 mock-tip ──GET──► fetcher (Job) ──XADD──► hunt-batches (Redis Stream, group hunt-workers)
 5,000 IOCs        dedupe, 100/batch        │  XREADGROUP (new)   XAUTOCLAIM (idle > 30s: owner died)
                                            ▼
   KEDA ──lag + pending──► worker × 0..10 ──POST /search──► mock-edr
                           stateless         ◄── 429 + Retry-After   (1,000/query, ~5 req/s, 1-3s)
                            │ XADD result, THEN XACK
            hunt-dlq ◄──────┤ after 3 deliveries, or a 400
                            ▼
                      hunt-results ──► aggregator (Job): hits by endpoint + reconciliation
```

## The guarantees, and how each one is kept

| Guarantee | Mechanism |
| --- | --- |
| No batch is lost if a worker dies | A batch stays in the group's pending list until acked. Any worker reclaims it after 30s idle (`XAUTOCLAIM`). |
| A slow batch is not stolen | While waiting on 429s the worker refreshes its claim (`XCLAIM JUSTID`), so idle time only grows if it is really dead. |
| A poison batch cannot loop forever | Delivery count is checked on reclaim; over 3, or rejected by EDR with a 400, it goes to `hunt-dlq` with the reason. |
| No hit is lost | Result is written before the ack. A crash between the two means the batch is redone, so delivery is at least once and the aggregator drops the duplicate by batch ID (idempotent consumer). |
| The API limit is respected | 429s are retried after `Retry-After` plus jitter, counted per batch, and reconciled against EDR's own counter. |
| Workers scale to zero and back | KEDA, two triggers: `lagCount` (batches never handed out) wakes workers from zero; `pendingEntriesCount` keeps them alive while batches are in flight. |
| The run is provably complete | The fetcher records expected counts; the aggregator checks batches, indicators searched, pending, lag and dead letters, and exits non-zero on a mismatch. |

## What the build taught me

**Where I started:** I pictured scaling like my home server: workers on EC2 or ECS sharing one machine's memory and an EBS volume, with the data moved through that storage. I saw a queue as something that gets clogged. But scaled-out workers share nothing. Each instance has its own memory, and an EBS volume attaches to one instance in one zone. Work has to be handed out and tracked outside the workers, and that's what the queue does. The backlog I worried about is the signal: it's what the autoscaler acts on (KEDA here, or ECS service scaling on SQS depth), it absorbs the API's throttling, and it keeps unfinished work safe when a worker dies.

**What building it taught me:**
- Scaling on pending entries alone cannot start from zero. With no workers, nothing has been handed out, so pending is 0 forever. The wake-up signal is lag (waiting work); pending is the keep-alive signal. You need both.
- "Ack after write" is a choice of at-least-once. It only works if the consumer of the results is idempotent.
- Graceful shutdown and a crash are different tests. On SIGTERM a worker finishes its batch; only a hard kill exercises the reclaim path.
- Scale-to-zero deletes the evidence: worker logs vanish with the pods unless they are shipped somewhere first.
- Small things decide whether autoscaling works at all: KEDA's operator needs a network path to Redis (my namespace policy blocked it by default), and the HPA's default 5-minute scale-down window hides the "back to zero".

## What the cluster run proved (2026-12-17, k3s, KEDA 2.19, Redis 7.4)

| Proof | Result | Evidence |
| --- | --- | --- |
| Scale on backlog | Workers 0 → 1 → 5 within 10s of the fetcher; lag 48 → 0 in about 23s; back to 0 after the 30s window and cooldown | `proofs/1-queue.txt` |
| Throttling, no loss | EDR at 2 req/s: 73 requests, 50 ok, 23 throttled; workers absorbed exactly 23 and the run still reconciled | `proofs/3-reconcile.txt` |
| A pod can die | Worker killed while holding batch 8 (20s processing delay, `--grace-period=1`); batch redone by another worker; 1 batch finished after a redelivery; PASS | `proofs/2-victim.txt`, `proofs/2-reconcile.txt` |
| Counts reconcile | 5,000 indicators, 50 batches, 50 acked, 5,000 searched, 0 pending, 0 lag, 0 dead-lettered; 86 hits on 66 endpoints (same as the local run, since hits are deterministic) | `proofs/4-reconcile.txt` |

Captured output; the mock was renamed from S1 to EDR after capture.

The aggregator also failed correctly when run too early (7 of 50 done, lag 38, pending 5): the reconciliation reports an unfinished run instead of a partial answer.

**Found only on the real cluster:**
- **NetworkPolicy is applied asynchronously, in both directions.** A new pod's IP is added to Redis's allow-list a second or two after the pod starts, so the fetcher and aggregator, which connect immediately, were refused, and new workers crashed once and recovered on restart. (Earlier in the same lab, the opposite: a new pod got out before its egress policy existed.) Stopgap: a 5-second init container on the Jobs. Real fix: retry the connection with a deadline.
- **Autoscaling has its own rate limit.** KEDA asked for 10 workers (lag 48 ÷ 5), but the HPA's default scale-up policy adds at most 4 pods (or doubles) per 15 seconds, so the run peaked at 5 and drained before the next step. For bursty work, tune the HPA scale-up behaviour, not just the target.
- **Reclaim time is the idle timeout plus the time until a worker is free.** Workers only look for abandoned batches between batches, so with every worker busy, an abandoned batch waits longer than 30s.

## Dashboard

`queue-collector` writes the pipeline's state to Elasticsearch: a snapshot every 2s into `hunt-metrics-*`, and one record per finished batch into `hunt-batches-*`. The Kibana dashboard shows queue depth (waiting vs in flight), KEDA scaling vs ready pods, throughput, EDR backpressure (requests vs 429s), time in system, and fan-out across workers. (Setup notes are not included.)

![Dashboard: queue depth, workers, throughput and EDR backpressure](docs/images/dashboard-queue-and-scaling.png)

_One run of 5,000 indicators with the mock EDR limited to 2 requests a second. The queue jumps to 50 and drains in about 40 seconds while in-flight work stays at one batch per worker. KEDA scales workers 0 → 1 → 5 (the HPA's scale-up step), holds through the 30-second scale-down window, then returns to 0. About a third of EDR requests were throttled (429) once all five workers were running; every one was retried._

![Dashboard: time in system, fan-out per worker, run summary and dead letters](docs/images/dashboard-latency-and-fanout.png)

_Time in system rises steadily from 7 to 40 seconds: later batches waited longer in the queue, which is the backlog showing up as latency. Work spread unevenly across workers (8 to 11 batches each). The run reconciles: 50 batches, 5,000 indicators, 86 hits, 23 throttled requests, nothing redelivered, nothing dead-lettered._

## The same design on AWS

| Here | AWS |
| --- | --- |
| Redis Stream + consumer group | SQS queue |
| Reclaim after 30s idle (`XAUTOCLAIM`) | Visibility timeout: an unacked message reappears |
| Claim refresh while throttled (`XCLAIM JUSTID`) | `ChangeMessageVisibility` |
| Delivery count, dead-letter stream after 3 | `ApproximateReceiveCount` and a redrive policy with `maxReceiveCount: 3` to a DLQ |
| `XACK` | `DeleteMessage` |
| KEDA on lag and pending | KEDA's SQS scaler on EKS (queue length), or no cluster at all: |
| | SQS → Lambda, with the event source's maximum concurrency as the brake on the EDR rate limit, and partial batch responses so one bad message does not retry the batch |
| | Step Functions distributed map over the indicator list, with `MaxConcurrency`, batching and a failure tolerance |
| Results stream, dedupe by batch ID | S3 or DynamoDB with a conditional write keyed on batch ID |

## Security model and known gaps

This is a one-time build, for learning, on a home lab. It is hardened where that was cheap, and the gaps are listed rather than hidden.

**In place:**
- Pod Security Admission enforces the `restricted` profile on the namespace: every container runs as non-root, with a read-only root filesystem, no capabilities, no privilege escalation and the RuntimeDefault seccomp profile.
- One `FROM scratch` image of static binaries: no shell, no package manager.
- Service account tokens are off everywhere except the collector, whose Role can only `get` the one `worker` Deployment.
- NetworkPolicy denies everything in both directions, then allows each real connection by itself. Redis accepts only the four components that use it and the KEDA operator, and has no egress at all.
- The collector's Elasticsearch password comes from a mounted Secret, and TLS is verified against a pinned CA.

**Known gaps:**
- **Redis has no password or TLS.** Anything allowed to reach it can read or write every stream. The sharpest consequence for a hunting pipeline: a forged "no hits" result written before the real one would hide a hit, and the reconciliation would still pass, because the counts match. The fix is a Redis ACL user per component from a Secret, TLS, a KEDA `TriggerAuthentication`, and results the aggregator can verify came from a worker.
- The collector's egress is limited by port (9200, 443, 6443), not address, so no addresses live in the repo. Narrow it with `ipBlock` in a real environment.
- Images are pinned by tag rather than digest, imported straight into the nodes, and not signed.
- The Jobs have no resource limits, and Redis keeps everything in memory.

## What I'd add for production

- **A shared rate limiter** (a token bucket in Redis or DynamoDB) so workers stay under the EDR limit instead of discovering it through 429s; adaptive concurrency.
- **Durable, authenticated queue:** Redis with ACLs, TLS and persistence or replication, or a managed queue. Stream trimming and retention.
- **Metrics and alerts, especially for silence:** lag, oldest pending age, 429 rate, DLQ depth, batches per run. A run that never finishes and a DLQ that grows are both alerts.
- **A DLQ replay tool** and a per-run report, so dead letters get handled rather than collected.
- **Results into the SIEM** (Elasticsearch `findings-*`) with the run ID, so a hit becomes a finding with endpoint context.
- **Priority:** high-confidence indicators first; per-source fairness so one big feed cannot starve the rest.
- **Consumer cleanup** in a scheduled job (the aggregator already prunes idle consumers left by scaled-down pods).
- **Connection retries with a deadline** in every component instead of the init-container sleep, and HPA scale-up behaviour tuned for bursts.

See `RUNBOOK.md` for build, deploy and the proof steps; `proofs/` for captured output.
