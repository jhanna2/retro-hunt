// Command mock-edr is a fake EDR search API with the limits that make a real
// retro-hunt hard:
//
//   - at most 1,000 indicators per query (400 otherwise)
//   - a global rate limit (default 5 requests a second); 429 with Retry-After when exceeded
//   - 1 to 3 seconds of latency per query
//
// Hits are deterministic (about 2% of indicators, on fake endpoint IDs), so a
// run's total can be reconciled. GET /stats exposes counters for the proofs.
// Run exactly one replica: the rate limit is global.
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"hash/fnv"
	"math"
	"math/rand"
	"net/http"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"retrohunt/internal/hunt"
)

// bucket is a token bucket: rate tokens a second, up to burst.
type bucket struct {
	mu     sync.Mutex
	rate   float64
	burst  float64
	tokens float64
	last   time.Time
}

// take returns true if a request may proceed, or how long until one could.
func (bkt *bucket) take(now time.Time) (bool, time.Duration) {
	bkt.mu.Lock()
	defer bkt.mu.Unlock()
	bkt.tokens = math.Min(bkt.burst, bkt.tokens+now.Sub(bkt.last).Seconds()*bkt.rate)
	bkt.last = now
	if bkt.tokens >= 1 {
		bkt.tokens--
		return true, 0
	}
	wait := time.Duration((1 - bkt.tokens) / bkt.rate * float64(time.Second))
	return false, wait
}

type stats struct {
	Requests           atomic.Int64
	OK                 atomic.Int64
	Throttled429       atomic.Int64
	Rejected400        atomic.Int64
	IndicatorsSearched atomic.Int64
	HitsReturned       atomic.Int64
}

// hitFor decides deterministically whether an indicator is "seen", and where.
func hitFor(ind hunt.Indicator, hitMod, endpoints uint32) (string, bool) {
	hasher := fnv.New32a()
	_, _ = hasher.Write([]byte(ind.Key()))
	sum := hasher.Sum32()
	if sum%hitMod != 0 {
		return "", false
	}
	return fmt.Sprintf("ep-%03d", (sum/hitMod)%endpoints), true
}

func main() {
	addr := flag.String("listen", ":8080", "listen address")
	rps := flag.Float64("rps", float64(hunt.EnvInt("EDR_RPS", 5)), "global requests per second")
	burst := flag.Float64("burst", float64(hunt.EnvInt("EDR_BURST", 5)), "token bucket burst")
	maxBatch := flag.Int("max-batch", 1000, "max indicators per query")
	minLat := flag.Duration("min-latency", hunt.EnvDuration("EDR_MIN_LATENCY", time.Second), "minimum latency")
	maxLat := flag.Duration("max-latency", hunt.EnvDuration("EDR_MAX_LATENCY", 3*time.Second), "maximum latency")
	hitMod := flag.Int("hit-mod", 50, "1 in N indicators is a hit (50 = 2%)")
	endpoints := flag.Int("endpoints", 120, "number of fake endpoints hits land on")
	flag.Parse()
	logger := hunt.NewLogger("mock-edr")

	limiter := &bucket{rate: *rps, burst: *burst, tokens: *burst, last: time.Now()}
	var counters stats
	rng := rand.New(rand.NewSource(time.Now().UnixNano()))
	var rngMu sync.Mutex

	mux := http.NewServeMux()
	mux.HandleFunc("POST /search", func(resp http.ResponseWriter, req *http.Request) {
		counters.Requests.Add(1)
		ok, wait := limiter.take(time.Now())
		if !ok {
			counters.Throttled429.Add(1)
			secs := int(math.Ceil(wait.Seconds()))
			if secs < 1 {
				secs = 1
			}
			resp.Header().Set("Retry-After", strconv.Itoa(secs))
			http.Error(resp, "rate limit exceeded", http.StatusTooManyRequests)
			return
		}
		var body hunt.SearchRequest
		if err := json.NewDecoder(http.MaxBytesReader(resp, req.Body, 8<<20)).Decode(&body); err != nil {
			counters.Rejected400.Add(1)
			http.Error(resp, "bad request body", http.StatusBadRequest)
			return
		}
		if len(body.Indicators) > *maxBatch {
			counters.Rejected400.Add(1)
			http.Error(resp, fmt.Sprintf("too many indicators: %d > %d", len(body.Indicators), *maxBatch), http.StatusBadRequest)
			return
		}

		rngMu.Lock()
		delay := *minLat + time.Duration(rng.Int63n(int64(*maxLat-*minLat)+1))
		rngMu.Unlock()
		time.Sleep(delay)

		out := hunt.SearchResponse{Searched: len(body.Indicators), Hits: []hunt.Hit{}}
		for _, ind := range body.Indicators {
			if endpoint, hit := hitFor(ind, uint32(*hitMod), uint32(*endpoints)); hit {
				out.Hits = append(out.Hits, hunt.Hit{IndicatorType: ind.Type, IndicatorValue: ind.Value, EndpointID: endpoint})
			}
		}
		counters.OK.Add(1)
		counters.IndicatorsSearched.Add(int64(out.Searched))
		counters.HitsReturned.Add(int64(len(out.Hits)))
		resp.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(resp).Encode(out)
	})
	mux.HandleFunc("GET /stats", func(resp http.ResponseWriter, _ *http.Request) {
		resp.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(resp).Encode(map[string]int64{
			"requests":            counters.Requests.Load(),
			"ok":                  counters.OK.Load(),
			"throttled_429":       counters.Throttled429.Load(),
			"rejected_400":        counters.Rejected400.Load(),
			"indicators_searched": counters.IndicatorsSearched.Load(),
			"hits_returned":       counters.HitsReturned.Load(),
		})
	})
	mux.HandleFunc("GET /healthz", func(resp http.ResponseWriter, _ *http.Request) { _, _ = resp.Write([]byte("ok")) })

	go func() {
		var lastReq, last429 int64
		for range time.Tick(10 * time.Second) {
			reqs, thr := counters.Requests.Load(), counters.Throttled429.Load()
			if reqs != lastReq {
				logger.Printf("last 10s: %d requests, %d throttled (totals: %d ok, %d 429, %d 400)",
					reqs-lastReq, thr-last429, counters.OK.Load(), thr, counters.Rejected400.Load())
				lastReq, last429 = reqs, thr
			}
		}
	}()

	logger.Printf("listening on %s: %.0f rps (burst %.0f), max %d per query, latency %s-%s", *addr, *rps, *burst, *maxBatch, *minLat, *maxLat)
	logger.Fatal(http.ListenAndServe(*addr, mux))
}
