// Command fetcher runs once (a Kubernetes Job): pull indicators from the TIP,
// dedupe, split into batches and queue each batch on the hunt-batches stream.
// It records the run's counts in Redis so the aggregator can reconcile.
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"

	"retrohunt/internal/hunt"
)

func fetch(ctx context.Context, url string) ([]hunt.Indicator, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, err
	}
	resp, err := (&http.Client{Timeout: 30 * time.Second}).Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("GET %s: HTTP %d", url, resp.StatusCode)
	}
	var out []hunt.Indicator
	return out, json.NewDecoder(resp.Body).Decode(&out)
}

// dedupe keeps the first copy of each type+value.
func dedupe(in []hunt.Indicator) []hunt.Indicator {
	seen := make(map[string]bool, len(in))
	out := make([]hunt.Indicator, 0, len(in))
	for _, ind := range in {
		if seen[ind.Key()] {
			continue
		}
		seen[ind.Key()] = true
		out = append(out, ind)
	}
	return out
}

// chunk splits indicators into batches of at most size.
func chunk(in []hunt.Indicator, size int) [][]hunt.Indicator {
	var out [][]hunt.Indicator
	for start := 0; start < len(in); start += size {
		end := min(start+size, len(in))
		out = append(out, in[start:end])
	}
	return out
}

func main() {
	logger := hunt.NewLogger("fetcher")
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	tipURL := hunt.Env("TIP_URL", "http://mock-tip:8080") + "/indicators"
	batchSize := hunt.EnvInt("BATCH_SIZE", 100)
	runID := hunt.Env("RUN_ID", "run-"+time.Now().UTC().Format("20060102T150405Z"))

	rdb, err := hunt.Redis(ctx)
	if err != nil {
		logger.Fatal(err)
	}
	raw, err := fetch(ctx, tipURL)
	if err != nil {
		logger.Fatal(err)
	}
	unique := dedupe(raw)
	batches := chunk(unique, batchSize)
	logger.Printf("run %s: fetched %d indicators, removed %d duplicates, %d unique", runID, len(raw), len(raw)-len(unique), len(unique))

	if err := hunt.EnsureGroup(ctx, rdb); err != nil {
		logger.Fatal(err)
	}

	// Record the expected totals first, so a partial queue is visible as a mismatch.
	runKey := hunt.RunKeyPrefix + runID
	if err := rdb.HSet(ctx, runKey, map[string]interface{}{
		"indicators_fetched": len(raw),
		"duplicates_removed": len(raw) - len(unique),
		"unique_indicators":  len(unique),
		"batches":            len(batches),
		"batch_size":         batchSize,
		"queued_at":          time.Now().UTC().Format(time.RFC3339),
	}).Err(); err != nil {
		logger.Fatal(err)
	}
	if err := rdb.Set(ctx, hunt.CurrentRunKey, runID, 0).Err(); err != nil {
		logger.Fatal(err)
	}

	for num, batch := range batches {
		payload, err := json.Marshal(batch)
		if err != nil {
			logger.Fatal(err)
		}
		if err := rdb.XAdd(ctx, &redis.XAddArgs{
			Stream: hunt.StreamBatches,
			Values: map[string]interface{}{
				"run_id":     runID,
				"batch_id":   strconv.Itoa(num + 1),
				"size":       strconv.Itoa(len(batch)),
				"indicators": string(payload),
			},
		}).Err(); err != nil {
			logger.Fatalf("queue batch %d: %v", num+1, err)
		}
	}
	logger.Printf("run %s: queued %d batches of up to %d on %s (group %s)", runID, len(batches), batchSize, hunt.StreamBatches, hunt.Group)
	os.Exit(0)
}
