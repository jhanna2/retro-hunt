// Command aggregator runs once (a Kubernetes Job): read hunt-results for a
// run, drop duplicate results (a batch redone after a reclaim), group hits by
// endpoint, and reconcile every count against what the fetcher queued.
// Exits non-zero if the run does not reconcile.
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"sort"
	"strconv"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/redis/go-redis/v9"

	"retrohunt/internal/hunt"
)

// readAll pages through a stream (XRANGE, 1,000 at a time).
func readAll(ctx context.Context, rdb *redis.Client, stream string) ([]redis.XMessage, error) {
	var out []redis.XMessage
	start := "-"
	for {
		page, err := rdb.XRangeN(ctx, stream, start, "+", 1000).Result()
		if err != nil {
			return nil, err
		}
		out = append(out, page...)
		if len(page) < 1000 {
			return out, nil
		}
		start = "(" + page[len(page)-1].ID
	}
}

func edrStats(url string) map[string]int64 {
	resp, err := (&http.Client{Timeout: 5 * time.Second}).Get(url + "/stats")
	if err != nil {
		return nil
	}
	defer resp.Body.Close()
	var out map[string]int64
	if json.NewDecoder(resp.Body).Decode(&out) != nil {
		return nil
	}
	return out
}

func main() {
	logger := hunt.NewLogger("aggregator")
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	rdb, err := hunt.Redis(ctx)
	if err != nil {
		logger.Fatal(err)
	}

	runID := hunt.Env("RUN_ID", "")
	if runID == "" {
		if runID, err = rdb.Get(ctx, hunt.CurrentRunKey).Result(); err != nil {
			logger.Fatalf("no RUN_ID and no %s: %v", hunt.CurrentRunKey, err)
		}
	}
	run, err := rdb.HGetAll(ctx, hunt.RunKeyPrefix+runID).Result()
	if err != nil || len(run) == 0 {
		logger.Fatalf("run %s not found", runID)
	}
	expected := func(key string) int { num, _ := strconv.Atoi(run[key]); return num }

	results, err := readAll(ctx, rdb, hunt.StreamResults)
	if err != nil {
		logger.Fatal(err)
	}
	dlq, err := readAll(ctx, rdb, hunt.StreamDLQ)
	if err != nil {
		logger.Fatal(err)
	}

	// Results for this run, first result per batch wins.
	seenBatch := map[string]bool{}
	duplicates, searched, workerThrottled, redelivered := 0, 0, 0, 0
	byEndpoint := map[string]map[string]bool{} // endpoint -> set of indicators
	indicatorsHit := map[string]bool{}
	hitTotal := 0
	for _, entry := range results {
		if hunt.Str(entry.Values, "run_id") != runID {
			continue
		}
		batchID := hunt.Str(entry.Values, "batch_id")
		throttledHere, _ := strconv.Atoi(hunt.Str(entry.Values, "throttled_429"))
		workerThrottled += throttledHere
		if seenBatch[batchID] {
			duplicates++
			continue
		}
		seenBatch[batchID] = true
		size, _ := strconv.Atoi(hunt.Str(entry.Values, "size"))
		searched += size
		if deliveries, _ := strconv.Atoi(hunt.Str(entry.Values, "deliveries")); deliveries > 1 {
			redelivered++
		}
		var hits []hunt.Hit
		_ = json.Unmarshal([]byte(hunt.Str(entry.Values, "hits")), &hits)
		for _, hit := range hits {
			hitTotal++
			key := hit.IndicatorType + ":" + hit.IndicatorValue
			indicatorsHit[key] = true
			if byEndpoint[hit.EndpointID] == nil {
				byEndpoint[hit.EndpointID] = map[string]bool{}
			}
			byEndpoint[hit.EndpointID][key] = true
		}
	}
	dlqForRun := 0
	for _, entry := range dlq {
		if hunt.Str(entry.Values, "run_id") == runID {
			dlqForRun++
		}
	}

	var pending int64 = -1
	var lag int64 = -1
	if groups, err := rdb.XInfoGroups(ctx, hunt.StreamBatches).Result(); err == nil {
		for _, grp := range groups {
			if grp.Name == hunt.Group {
				pending, lag = grp.Pending, grp.Lag
			}
		}
	}

	// Housekeeping: KEDA churn leaves consumers named after dead pods.
	// Remove the ones with nothing pending that have been idle a while.
	pruned := 0
	if consumers, err := rdb.XInfoConsumers(ctx, hunt.StreamBatches, hunt.Group).Result(); err == nil {
		for _, cons := range consumers {
			if cons.Pending == 0 && cons.Idle > 5*time.Minute {
				if rdb.XGroupDelConsumer(ctx, hunt.StreamBatches, hunt.Group, cons.Name).Err() == nil {
					pruned++
				}
			}
		}
	}

	// Hits grouped by endpoint.
	type row struct {
		endpoint string
		count    int
		sample   []string
	}
	var rows []row
	for endpoint, set := range byEndpoint {
		var keys []string
		for key := range set {
			keys = append(keys, key)
		}
		sort.Strings(keys)
		rows = append(rows, row{endpoint, len(keys), keys[:min(2, len(keys))]})
	}
	sort.Slice(rows, func(x, y int) bool {
		if rows[x].count != rows[y].count {
			return rows[x].count > rows[y].count
		}
		return rows[x].endpoint < rows[y].endpoint
	})

	fmt.Printf("\nRetro-hunt run %s\n\n", runID)
	fmt.Printf("Hits by endpoint (top 15 of %d endpoints, %d indicators seen):\n", len(rows), len(indicatorsHit))
	tw := tabwriter.NewWriter(os.Stdout, 0, 0, 2, ' ', 0)
	fmt.Fprintln(tw, "  ENDPOINT\tINDICATORS\tEXAMPLES")
	for _, rec := range rows[:min(15, len(rows))] {
		fmt.Fprintf(tw, "  %s\t%d\t%s\n", rec.endpoint, rec.count, strings.Join(rec.sample, ", "))
	}
	tw.Flush()

	stats := edrStats(hunt.Env("EDR_URL", "http://mock-edr:8080"))

	type check struct {
		name     string
		got      int
		want     int
		enforced bool
	}
	checks := []check{
		{"indicators fetched from TIP", expected("indicators_fetched"), expected("indicators_fetched"), false},
		{"unique after dedupe", expected("unique_indicators"), expected("unique_indicators"), false},
		{"batches queued", expected("batches"), expected("batches"), false},
		{"batches with a result (acked work)", len(seenBatch), expected("batches"), true},
		{"indicators searched", searched, expected("unique_indicators"), true},
		{"dead-lettered batches", dlqForRun, 0, true},
		{"pending (delivered, not acked)", int(pending), 0, true},
		{"lag (never delivered)", int(lag), 0, true},
	}
	fmt.Printf("\nReconciliation:\n")
	tw = tabwriter.NewWriter(os.Stdout, 0, 0, 2, ' ', 0)
	fmt.Fprintln(tw, "  CHECK\tGOT\tWANT\t")
	ok := true
	for _, chk := range checks {
		status := ""
		if chk.enforced {
			status = "PASS"
			if chk.got != chk.want {
				status, ok = "FAIL", false
			}
			fmt.Fprintf(tw, "  %s\t%d\t%d\t%s\n", chk.name, chk.got, chk.want, status)
		} else {
			fmt.Fprintf(tw, "  %s\t%d\t\t\n", chk.name, chk.got)
		}
	}
	tw.Flush()

	fmt.Printf("\nOther counts:\n")
	fmt.Printf("  hits: %d (on %d endpoints)\n", hitTotal, len(rows))
	fmt.Printf("  batches finished after a redelivery: %d\n", redelivered)
	fmt.Printf("  duplicate results dropped (batch finished twice): %d\n", duplicates)
	fmt.Printf("  429s absorbed by workers this run: %d\n", workerThrottled)
	if stats != nil {
		fmt.Printf("  EDR since it started: %d requests, %d ok, %d throttled (429), %d rejected (400)\n",
			stats["requests"], stats["ok"], stats["throttled_429"], stats["rejected_400"])
	}
	if pruned > 0 {
		fmt.Printf("  idle consumers pruned from the group: %d\n", pruned)
	}
	if ok {
		fmt.Printf("\nRESULT: PASS, every batch was searched exactly once in the output, nothing pending, nothing lost.\n")
		return
	}
	fmt.Printf("\nRESULT: FAIL, the run does not reconcile (still running, or work was lost).\n")
	os.Exit(1)
}
