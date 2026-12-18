// Command mock-tip is a fake threat intel platform. GET /indicators returns a
// fixed, deterministic list of indicators (5,000 by default), so every run
// can be reconciled against the same numbers.
package main

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"math/rand"
	"net/http"

	"retrohunt/internal/hunt"
)

func generate(count, duplicates int) []hunt.Indicator {
	rng := rand.New(rand.NewSource(42))
	sources := []string{"vendor-a", "vendor-b", "osint-feed"}
	out := make([]hunt.Indicator, 0, count+duplicates)
	for n := 0; n < count; n++ {
		var ind hunt.Indicator
		switch n % 4 {
		case 0:
			ind = hunt.Indicator{Type: "ip", Value: fmt.Sprintf("198.18.%d.%d", (n/250)%256, n%250+1)}
		case 1:
			ind = hunt.Indicator{Type: "domain", Value: fmt.Sprintf("c2-%05d.bad-example.test", n)}
		case 2:
			sum := sha256.Sum256([]byte(fmt.Sprintf("payload-%d", n)))
			ind = hunt.Indicator{Type: "sha256", Value: hex.EncodeToString(sum[:])}
		default:
			ind = hunt.Indicator{Type: "url", Value: fmt.Sprintf("http://cdn-%05d.bad-example.test/stage2", n)}
		}
		ind.Confidence = 30 + rng.Intn(66)
		ind.Source = sources[rng.Intn(len(sources))]
		out = append(out, ind)
	}
	// Optional exact repeats (different source), so the fetcher's dedupe has work to do.
	for x := 0; x < duplicates && x < count; x++ {
		dup := out[x]
		dup.Source = "re-reported"
		out = append(out, dup)
	}
	return out
}

func main() {
	addr := flag.String("listen", ":8080", "listen address")
	count := flag.Int("count", hunt.EnvInt("TIP_COUNT", 5000), "unique indicators to serve")
	dups := flag.Int("duplicates", hunt.EnvInt("TIP_DUPLICATES", 0), "extra duplicate indicators to include")
	flag.Parse()
	logger := hunt.NewLogger("mock-tip")

	indicators := generate(*count, *dups)
	body, err := json.Marshal(indicators)
	if err != nil {
		logger.Fatal(err)
	}

	mux := http.NewServeMux()
	mux.HandleFunc("GET /indicators", func(resp http.ResponseWriter, req *http.Request) {
		resp.Header().Set("Content-Type", "application/json")
		_, _ = resp.Write(body)
		logger.Printf("served %d indicators to %s", len(indicators), req.RemoteAddr)
	})
	mux.HandleFunc("GET /healthz", func(resp http.ResponseWriter, _ *http.Request) { _, _ = resp.Write([]byte("ok")) })

	logger.Printf("serving %d indicators (%d unique, %d duplicates) on %s", len(indicators), *count, *dups, *addr)
	logger.Fatal(http.ListenAndServe(*addr, mux))
}
