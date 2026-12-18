// Command worker is a stateless retro-hunt worker (a Deployment scaled by KEDA).
//
// Loop:
//  1. Reclaim a batch another worker left unacknowledged for longer than
//     CLAIM_IDLE (XAUTOCLAIM). That is how a dead worker's batch gets redone.
//  2. Otherwise read a new batch for the group (XREADGROUP).
//  3. A batch delivered more than MAX_DELIVERIES times goes to the dead-letter
//     stream instead of being tried again (a poison batch cannot loop forever).
//  4. Search it in EDR, backing off on 429 using Retry-After.
//  5. Write the result to hunt-results, and only then XACK. If the worker dies
//     between the two, the batch is redone and the aggregator drops the
//     duplicate result: at-least-once delivery, idempotent consumer.
//
// While a batch is in progress the worker refreshes its claim (XCLAIM JUSTID)
// so a long run of 429 back-offs is not mistaken for a dead worker.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"math/rand"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/redis/go-redis/v9"

	"retrohunt/internal/hunt"
)

type config struct {
	consumer       string
	edrURL         string
	claimIdle      time.Duration
	maxDeliveries  int64
	maxAttempts    int // non-429 failures before giving up on this delivery
	processDelay   time.Duration
	heartbeatEvery time.Duration
}

type worker struct {
	cfg    config
	rdb    *redis.Client
	http   *http.Client
	logger *log.Logger

	processed, reclaimed, deadLettered, throttled int
}

// errPoison means EDR rejected the batch itself (400): retrying will not help.
var errPoison = errors.New("batch rejected by EDR")

// next returns the next batch to work on: a reclaimed one first, else a new one.
func (wkr *worker) next(ctx context.Context) (msg redis.XMessage, deliveries int64, reclaimed bool, err error) {
	claimed, _, err := wkr.rdb.XAutoClaim(ctx, &redis.XAutoClaimArgs{
		Stream: hunt.StreamBatches, Group: hunt.Group, Consumer: wkr.cfg.consumer,
		MinIdle: wkr.cfg.claimIdle, Start: "0-0", Count: 1,
	}).Result()
	if err != nil {
		return msg, 0, false, fmt.Errorf("xautoclaim: %w", err)
	}
	if len(claimed) > 0 {
		msg = claimed[0]
		pend, err := wkr.rdb.XPendingExt(ctx, &redis.XPendingExtArgs{
			Stream: hunt.StreamBatches, Group: hunt.Group, Start: msg.ID, End: msg.ID, Count: 1,
		}).Result()
		if err != nil || len(pend) == 0 {
			return msg, 0, true, fmt.Errorf("xpending %s: %v", msg.ID, err)
		}
		return msg, pend[0].RetryCount, true, nil
	}

	streams, err := wkr.rdb.XReadGroup(ctx, &redis.XReadGroupArgs{
		Group: hunt.Group, Consumer: wkr.cfg.consumer,
		Streams: []string{hunt.StreamBatches, ">"}, Count: 1, Block: 5 * time.Second,
	}).Result()
	if err != nil {
		return msg, 0, false, err // redis.Nil when nothing arrived within the block time
	}
	if len(streams) == 0 || len(streams[0].Messages) == 0 {
		return msg, 0, false, redis.Nil
	}
	return streams[0].Messages[0], 1, false, nil
}

// heartbeat resets the idle time of our pending entry so nobody reclaims it.
// JUSTID does not increase the delivery count.
func (wkr *worker) heartbeat(ctx context.Context, msgID string) {
	_ = wkr.rdb.XClaimJustID(ctx, &redis.XClaimArgs{
		Stream: hunt.StreamBatches, Group: hunt.Group, Consumer: wkr.cfg.consumer,
		MinIdle: 0, Messages: []string{msgID},
	}).Err()
}

// sleep waits, refreshing the claim on msgID while it does.
func (wkr *worker) sleep(ctx context.Context, msgID string, dur time.Duration) {
	deadline := time.Now().Add(dur)
	for time.Now().Before(deadline) {
		step := min(wkr.cfg.heartbeatEvery, time.Until(deadline))
		time.Sleep(step)
		wkr.heartbeat(ctx, msgID)
	}
}

// search calls EDR for one batch, retrying 429s for as long as it takes and
// other failures up to maxAttempts. Returns hits and the number of 429s seen.
func (wkr *worker) search(ctx context.Context, msgID string, batch []hunt.Indicator) ([]hunt.Hit, int, error) {
	body, err := json.Marshal(hunt.SearchRequest{Indicators: batch})
	if err != nil {
		return nil, 0, err
	}
	throttled, failures := 0, 0
	for {
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, wkr.cfg.edrURL+"/search", bytes.NewReader(body))
		if err != nil {
			return nil, throttled, err
		}
		req.Header.Set("Content-Type", "application/json")
		resp, err := wkr.http.Do(req)
		if err == nil {
			switch resp.StatusCode {
			case http.StatusOK:
				var out hunt.SearchResponse
				err = json.NewDecoder(resp.Body).Decode(&out)
				resp.Body.Close()
				if err == nil {
					return out.Hits, throttled, nil
				}
			case http.StatusTooManyRequests:
				secs, _ := strconv.Atoi(resp.Header.Get("Retry-After"))
				resp.Body.Close()
				if secs < 1 {
					secs = 1
				}
				throttled++
				// Jitter so workers throttled together do not all retry together.
				wait := time.Duration(secs)*time.Second + time.Duration(rand.Intn(1000))*time.Millisecond
				wkr.logger.Printf("batch %s: 429 from EDR, retrying in %s (429s on this batch: %d)", msgID, wait.Round(100*time.Millisecond), throttled)
				wkr.sleep(ctx, msgID, wait)
				continue
			case http.StatusBadRequest:
				msg, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
				resp.Body.Close()
				return nil, throttled, fmt.Errorf("%w: %s", errPoison, bytes.TrimSpace(msg))
			default:
				resp.Body.Close()
				err = fmt.Errorf("EDR HTTP %d", resp.StatusCode)
			}
		}
		failures++
		if failures >= wkr.cfg.maxAttempts {
			return nil, throttled, fmt.Errorf("giving up after %d failures: %w", failures, err)
		}
		backoff := time.Duration(1<<failures) * time.Second
		wkr.logger.Printf("batch %s: %v, retrying in %s", msgID, err, backoff)
		wkr.sleep(ctx, msgID, backoff)
	}
}

// deadLetter copies the batch to the DLQ with the reason, then acknowledges it.
func (wkr *worker) deadLetter(ctx context.Context, msg redis.XMessage, deliveries int64, reason string) error {
	values := map[string]interface{}{
		"original_id": msg.ID, "reason": reason, "deliveries": strconv.FormatInt(deliveries, 10),
		"consumer": wkr.cfg.consumer, "dead_lettered_at": time.Now().UTC().Format(time.RFC3339),
	}
	for key, val := range msg.Values {
		values[key] = val
	}
	if err := wkr.rdb.XAdd(ctx, &redis.XAddArgs{Stream: hunt.StreamDLQ, Values: values}).Err(); err != nil {
		return err
	}
	wkr.deadLettered++
	wkr.logger.Printf("batch %s (run %s, batch %s): DEAD-LETTERED after %d deliveries: %s",
		msg.ID, hunt.Str(msg.Values, "run_id"), hunt.Str(msg.Values, "batch_id"), deliveries, reason)
	return wkr.rdb.XAck(ctx, hunt.StreamBatches, hunt.Group, msg.ID).Err()
}

func (wkr *worker) handle(ctx context.Context, msg redis.XMessage, deliveries int64, reclaimed bool) error {
	runID, batchID := hunt.Str(msg.Values, "run_id"), hunt.Str(msg.Values, "batch_id")
	if reclaimed {
		wkr.reclaimed++
		wkr.logger.Printf("batch %s (run %s, batch %s): RECLAIMED from an idle consumer, delivery %d", msg.ID, runID, batchID, deliveries)
	} else {
		wkr.logger.Printf("batch %s (run %s, batch %s): picked up", msg.ID, runID, batchID)
	}

	if deliveries > wkr.cfg.maxDeliveries {
		return wkr.deadLetter(ctx, msg, deliveries, fmt.Sprintf("delivered %d times (max %d)", deliveries, wkr.cfg.maxDeliveries))
	}

	var batch []hunt.Indicator
	if err := json.Unmarshal([]byte(hunt.Str(msg.Values, "indicators")), &batch); err != nil {
		return wkr.deadLetter(ctx, msg, deliveries, "unreadable batch: "+err.Error())
	}

	if wkr.cfg.processDelay > 0 { // demo knob: makes "kill a worker mid-batch" easy to time
		wkr.logger.Printf("batch %s: extra processing delay %s (PROCESS_DELAY)", msg.ID, wkr.cfg.processDelay)
		wkr.sleep(ctx, msg.ID, wkr.cfg.processDelay)
	}

	hits, throttled, err := wkr.search(ctx, msg.ID, batch)
	wkr.throttled += throttled
	if errors.Is(err, errPoison) {
		return wkr.deadLetter(ctx, msg, deliveries, err.Error())
	}
	if err != nil {
		// Leave it unacknowledged: it will be reclaimed after CLAIM_IDLE and
		// retried, up to MAX_DELIVERIES.
		wkr.logger.Printf("batch %s: FAILED this delivery, leaving it pending for retry: %v", msg.ID, err)
		return nil
	}

	hitsJSON, _ := json.Marshal(hits)
	if err := wkr.rdb.XAdd(ctx, &redis.XAddArgs{
		Stream: hunt.StreamResults,
		Values: map[string]interface{}{
			"run_id": runID, "batch_id": batchID, "batch_msg_id": msg.ID,
			"size": hunt.Str(msg.Values, "size"), "hit_count": strconv.Itoa(len(hits)), "hits": string(hitsJSON),
			"throttled_429": strconv.Itoa(throttled), "deliveries": strconv.FormatInt(deliveries, 10),
			"consumer": wkr.cfg.consumer, "finished_at": time.Now().UTC().Format(time.RFC3339Nano),
		},
	}).Err(); err != nil {
		return fmt.Errorf("write result for %s: %w", msg.ID, err) // not acked: will be redone
	}
	// Result first, ack second.
	if err := wkr.rdb.XAck(ctx, hunt.StreamBatches, hunt.Group, msg.ID).Err(); err != nil {
		return fmt.Errorf("ack %s: %w", msg.ID, err)
	}
	wkr.processed++
	wkr.logger.Printf("batch %s (run %s, batch %s): done, %d indicators, %d hits, %d 429s, ACKED", msg.ID, runID, batchID, len(batch), len(hits), throttled)
	return nil
}

func main() {
	host, _ := os.Hostname()
	cfg := config{
		consumer:       hunt.Env("CONSUMER", host),
		edrURL:         hunt.Env("EDR_URL", "http://mock-edr:8080"),
		claimIdle:      hunt.EnvDuration("CLAIM_IDLE", 30*time.Second),
		maxDeliveries:  int64(hunt.EnvInt("MAX_DELIVERIES", 3)),
		maxAttempts:    hunt.EnvInt("MAX_ATTEMPTS", 4),
		processDelay:   hunt.EnvDuration("PROCESS_DELAY", 0),
		heartbeatEvery: hunt.EnvDuration("HEARTBEAT_EVERY", 10*time.Second),
	}
	logger := hunt.NewLogger("worker[" + cfg.consumer + "]")

	// stop: no new batches after SIGTERM. The batch in hand finishes on its own
	// context (Kubernetes gives terminationGracePeriodSeconds). SIGKILL (a crash,
	// or kubectl delete --force) skips this, and the batch is reclaimed instead.
	stop, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer cancel()
	work := context.Background()

	rdb, err := hunt.Redis(work)
	if err != nil {
		logger.Fatal(err)
	}
	if err := hunt.EnsureGroup(work, rdb); err != nil {
		logger.Fatal(err)
	}
	wkr := &worker{cfg: cfg, rdb: rdb, http: &http.Client{Timeout: 30 * time.Second}, logger: logger}
	logger.Printf("started: claim idle %s, max deliveries %d, EDR %s", cfg.claimIdle, cfg.maxDeliveries, cfg.edrURL)

	for stop.Err() == nil {
		msg, deliveries, reclaimed, err := wkr.next(stop)
		if hunt.IsNil(err) || errors.Is(err, context.Canceled) {
			continue
		}
		if err != nil {
			logger.Printf("read: %v", err)
			if strings.Contains(err.Error(), "NOGROUP") { // stream was reset between runs
				_ = hunt.EnsureGroup(work, rdb)
			}
			time.Sleep(time.Second)
			continue
		}
		if err := wkr.handle(work, msg, deliveries, reclaimed); err != nil {
			logger.Printf("error: %v", err)
		}
	}
	logger.Printf("stopping: %d batches done, %d reclaimed, %d dead-lettered, %d 429s", wkr.processed, wkr.reclaimed, wkr.deadLettered, wkr.throttled)
}
