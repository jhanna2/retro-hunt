// Package hunt holds what the retro-hunt components share: stream names,
// message shapes and small helpers.
package hunt

import (
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
)

// Redis keys.
const (
	StreamBatches = "hunt-batches" // work queue: one entry per batch of indicators
	Group         = "hunt-workers" // consumer group the workers share
	StreamResults = "hunt-results" // one entry per finished batch
	StreamDLQ     = "hunt-dlq"     // batches that failed too many times, or were rejected
	CurrentRunKey = "hunt:current-run"
	RunKeyPrefix  = "hunt:run:" // hash with the fetcher's counts for a run
)

// Indicator is one IOC from the threat intel platform.
type Indicator struct {
	Type       string `json:"type"`
	Value      string `json:"value"`
	Confidence int    `json:"confidence"`
	Source     string `json:"source"`
}

// Key identifies an indicator for dedupe and matching.
func (ind Indicator) Key() string {
	return strings.ToLower(ind.Type) + ":" + strings.ToLower(strings.TrimSpace(ind.Value))
}

// Hit is one indicator seen on one endpoint.
type Hit struct {
	IndicatorType  string `json:"indicator_type"`
	IndicatorValue string `json:"indicator_value"`
	EndpointID     string `json:"endpoint_id"`
}

// SearchRequest and SearchResponse are the mock EDR API.
type SearchRequest struct {
	Indicators []Indicator `json:"indicators"`
}

type SearchResponse struct {
	Searched int   `json:"searched"`
	Hits     []Hit `json:"hits"`
}

// Env returns an environment variable or a default.
func Env(key, fallback string) string {
	if val := os.Getenv(key); val != "" {
		return val
	}
	return fallback
}

// EnvInt returns an integer environment variable or a default.
func EnvInt(key string, fallback int) int {
	if num, err := strconv.Atoi(os.Getenv(key)); err == nil {
		return num
	}
	return fallback
}

// EnvDuration returns a duration environment variable ("30s") or a default.
func EnvDuration(key string, fallback time.Duration) time.Duration {
	if dur, err := time.ParseDuration(os.Getenv(key)); err == nil {
		return dur
	}
	return fallback
}

// NewLogger prefixes every line with the component name, for kubectl logs.
func NewLogger(component string) *log.Logger {
	return log.New(os.Stdout, component+" ", log.LstdFlags|log.Lmicroseconds|log.LUTC)
}

// Redis connects to REDIS_ADDR (default redis:6379) and checks the connection,
// retrying for up to REDIS_CONNECT_WAIT (default 30s). A new pod is often
// refused for its first second or two, because NetworkPolicy adds its IP to
// Redis's allow-list asynchronously; retrying replaces the init-container sleep.
func Redis(ctx context.Context) (*redis.Client, error) {
	addr := Env("REDIS_ADDR", "redis:6379")
	rdb := redis.NewClient(&redis.Options{Addr: addr})
	deadline := time.Now().Add(EnvDuration("REDIS_CONNECT_WAIT", 30*time.Second))
	for attempt := 1; ; attempt++ {
		pctx, cancel := context.WithTimeout(ctx, 3*time.Second)
		err := rdb.Ping(pctx).Err()
		cancel()
		if err == nil {
			if attempt > 1 {
				log.Printf("redis %s: connected on attempt %d", addr, attempt)
			}
			return rdb, nil
		}
		if time.Now().After(deadline) || ctx.Err() != nil {
			return nil, fmt.Errorf("redis %s after %d attempts: %w", addr, attempt, err)
		}
		log.Printf("redis %s: attempt %d failed (%v), retrying", addr, attempt, err)
		time.Sleep(time.Second)
	}
}

// EnsureGroup creates the batches stream and the worker group if missing.
// "$" means the group only sees batches added after it exists.
func EnsureGroup(ctx context.Context, rdb *redis.Client) error {
	err := rdb.XGroupCreateMkStream(ctx, StreamBatches, Group, "$").Err()
	if err != nil && !strings.HasPrefix(err.Error(), "BUSYGROUP") {
		return err
	}
	return nil
}

// Str reads a string field from a stream entry.
func Str(values map[string]interface{}, key string) string {
	if raw, ok := values[key]; ok {
		if text, ok := raw.(string); ok {
			return text
		}
		return fmt.Sprint(raw)
	}
	return ""
}

// IsNil reports whether err is redis's "no data" (for example a blocking read timing out).
func IsNil(err error) bool { return errors.Is(err, redis.Nil) }
