// Command queue-collector turns the retro-hunt pipeline's state into
// Elasticsearch documents for a dashboard. Two outputs:
//
//	hunt-metrics-YYYY.MM.DD  one snapshot every INTERVAL (default 2s): queue lag
//	                         and pending, results and dead letters so far, worker
//	                         replicas (from the Kubernetes API) and active consumers
//	                         (from Redis), EDR requests and 429s in the interval.
//	hunt-batches-YYYY.MM.DD  one document per finished batch, copied from the
//	                         hunt-results stream: worker, deliveries, 429s, hits,
//	                         and time in system (enqueue to done).
//
// It only reads the pipeline and only creates documents. Standard library plus
// go-redis.
package main

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"log"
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

// ---------- documents ----------

type Queue struct {
	Lag         int64 `json:"lag"`
	Pending     int64 `json:"pending"`
	EntriesRead int64 `json:"entries_read"`
	Length      int64 `json:"length"`
}

type Workers struct {
	Desired         *int64 `json:"desired,omitempty"` // Deployment spec.replicas (what KEDA asked for)
	Ready           *int64 `json:"ready,omitempty"`   // ready pods
	ActiveConsumers int64  `json:"active_consumers"`  // consumers that talked to Redis in the last 15s
	Holding         int64  `json:"holding"`           // consumers holding at least one batch
}

type EDR struct {
	RequestsTotal  int64 `json:"requests_total"`
	ThrottledTotal int64 `json:"throttled_total"`
	Requests       int64 `json:"requests"`  // in this interval
	Throttled      int64 `json:"throttled"` // 429s in this interval
	OK             int64 `json:"ok"`
}

type Metric struct {
	Timestamp string  `json:"@timestamp"`
	IntervalS float64 `json:"interval_s"`
	RunID     string  `json:"run_id,omitempty"`
	Queue     Queue   `json:"queue"`
	Results   int64   `json:"results_total"`
	DLQ       int64   `json:"dlq_total"`
	Workers   Workers `json:"workers"`
	EDR       *EDR    `json:"edr,omitempty"`
}

type Batch struct {
	Timestamp    string  `json:"@timestamp"` // finished
	EnqueuedAt   string  `json:"enqueued_at,omitempty"`
	RunID        string  `json:"run_id"`
	BatchID      int     `json:"batch_id"`
	Consumer     string  `json:"consumer"`
	Deliveries   int     `json:"deliveries"`
	Redelivered  bool    `json:"redelivered"`
	Throttled429 int     `json:"throttled_429"`
	Size         int     `json:"size"`
	HitCount     int     `json:"hit_count"`
	TimeInSystem float64 `json:"time_in_system_s,omitempty"`
}

// ---------- pure helpers (unit tested) ----------

func atoi(text string) int { num, _ := strconv.Atoi(text); return num }

// streamIDTime returns the time encoded in a Redis stream ID ("<ms>-<seq>").
func streamIDTime(id string) (time.Time, bool) {
	msText, _, found := strings.Cut(id, "-")
	if !found {
		return time.Time{}, false
	}
	ms, err := strconv.ParseInt(msText, 10, 64)
	if err != nil {
		return time.Time{}, false
	}
	return time.UnixMilli(ms).UTC(), true
}

// batchFromResult converts one hunt-results entry into a dashboard document.
func batchFromResult(entry redis.XMessage) Batch {
	vals := entry.Values
	doc := Batch{
		RunID:        hunt.Str(vals, "run_id"),
		BatchID:      atoi(hunt.Str(vals, "batch_id")),
		Consumer:     hunt.Str(vals, "consumer"),
		Deliveries:   atoi(hunt.Str(vals, "deliveries")),
		Throttled429: atoi(hunt.Str(vals, "throttled_429")),
		Size:         atoi(hunt.Str(vals, "size")),
		HitCount:     atoi(hunt.Str(vals, "hit_count")),
	}
	doc.Redelivered = doc.Deliveries > 1
	finished, err := time.Parse(time.RFC3339Nano, hunt.Str(vals, "finished_at"))
	if err != nil {
		finished, _ = streamIDTime(entry.ID) // result entry ID = when it was written
	}
	doc.Timestamp = finished.UTC().Format(time.RFC3339Nano)
	if enq, ok := streamIDTime(hunt.Str(vals, "batch_msg_id")); ok {
		doc.EnqueuedAt = enq.Format(time.RFC3339Nano)
		doc.TimeInSystem = finished.Sub(enq).Seconds()
	}
	return doc
}

// delta is the increase of a counter between two readings; a counter that went
// down (the EDR mock restarted) counts from zero.
func delta(prev, cur int64) int64 {
	if cur < prev {
		return cur
	}
	return cur - prev
}

// ---------- sources ----------

func edrStats(client *http.Client, base string) (map[string]int64, error) {
	resp, err := client.Get(base + "/stats")
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("stats: HTTP %d", resp.StatusCode)
	}
	var out map[string]int64
	return out, json.NewDecoder(resp.Body).Decode(&out)
}

// kube reads the worker Deployment's replica counts with the pod's own service
// account (RBAC: get on this one Deployment). Disabled outside a cluster.
type kube struct {
	client    *http.Client
	host      string
	token     string
	namespace string
}

func newKube() *kube {
	host, port := os.Getenv("KUBERNETES_SERVICE_HOST"), os.Getenv("KUBERNETES_SERVICE_PORT")
	const saDir = "/var/run/secrets/kubernetes.io/serviceaccount/"
	token, err := os.ReadFile(saDir + "token")
	if host == "" || err != nil {
		return nil
	}
	caPEM, err := os.ReadFile(saDir + "ca.crt")
	if err != nil {
		return nil
	}
	pool := x509.NewCertPool()
	pool.AppendCertsFromPEM(caPEM)
	nsBytes, _ := os.ReadFile(saDir + "namespace")
	return &kube{
		client:    &http.Client{Timeout: 5 * time.Second, Transport: &http.Transport{TLSClientConfig: &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12}}},
		host:      "https://" + host + ":" + port,
		token:     strings.TrimSpace(string(token)),
		namespace: strings.TrimSpace(string(nsBytes)),
	}
}

func (kc *kube) replicas(ctx context.Context, deployment string) (desired, ready int64, err error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet,
		kc.host+"/apis/apps/v1/namespaces/"+kc.namespace+"/deployments/"+deployment, nil)
	if err != nil {
		return 0, 0, err
	}
	req.Header.Set("Authorization", "Bearer "+kc.token)
	resp, err := kc.client.Do(req)
	if err != nil {
		return 0, 0, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return 0, 0, fmt.Errorf("deployment %s: HTTP %d", deployment, resp.StatusCode)
	}
	var dep struct {
		Spec   struct{ Replicas int64 } `json:"spec"`
		Status struct {
			ReadyReplicas int64 `json:"readyReplicas"`
		} `json:"status"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&dep); err != nil {
		return 0, 0, err
	}
	return dep.Spec.Replicas, dep.Status.ReadyReplicas, nil
}

// ---------- Elasticsearch ----------

type esClient struct {
	base, user, pass string
	http             *http.Client
}

func newES(base, user, passFile, caFile string) (*esClient, error) {
	raw, err := os.ReadFile(passFile)
	if err != nil {
		return nil, fmt.Errorf("password: %w", err)
	}
	caPEM, err := os.ReadFile(caFile)
	if err != nil {
		return nil, fmt.Errorf("CA: %w", err)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(caPEM) {
		return nil, errors.New("CA file has no certificates")
	}
	return &esClient{
		base: strings.TrimRight(base, "/"), user: user, pass: strings.TrimSpace(string(raw)),
		http: &http.Client{Timeout: 10 * time.Second, Transport: &http.Transport{TLSClientConfig: &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12}}},
	}, nil
}

type bulkDoc struct {
	index string
	id    string // optional; with "create", a repeat is rejected (409), not duplicated
	body  any
}

// bulk creates documents. 409 (already exists) counts as success.
func (es *esClient) bulk(ctx context.Context, docs []bulkDoc) (created int, err error) {
	if len(docs) == 0 {
		return 0, nil
	}
	var body bytes.Buffer
	enc := json.NewEncoder(&body)
	for _, doc := range docs {
		meta := map[string]string{"_index": doc.index}
		if doc.id != "" {
			meta["_id"] = doc.id
		}
		if err := enc.Encode(map[string]any{"create": meta}); err != nil {
			return 0, err
		}
		if err := enc.Encode(doc.body); err != nil {
			return 0, err
		}
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, es.base+"/_bulk", &body)
	if err != nil {
		return 0, err
	}
	req.SetBasicAuth(es.user, es.pass)
	req.Header.Set("Content-Type", "application/x-ndjson")
	resp, err := es.http.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		return 0, fmt.Errorf("bulk: HTTP %d", resp.StatusCode)
	}
	var result struct {
		Items []map[string]struct {
			Status int `json:"status"`
			Error  any `json:"error"`
		} `json:"items"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
		return 0, err
	}
	for _, item := range result.Items {
		for _, outcome := range item {
			switch {
			case outcome.Status == http.StatusCreated:
				created++
			case outcome.Status == http.StatusConflict:
			default:
				return created, fmt.Errorf("bulk item %d: %v", outcome.Status, outcome.Error)
			}
		}
	}
	return created, nil
}

// ---------- collector ----------

type collector struct {
	rdb      *redis.Client
	es       *esClient
	kc       *kube
	http     *http.Client
	edrURL   string
	logger   *log.Logger
	lastEDR  map[string]int64
	lastTick time.Time
	cursor   string // last hunt-results entry exported
}

func (col *collector) snapshot(ctx context.Context, now time.Time) Metric {
	doc := Metric{Timestamp: now.UTC().Format(time.RFC3339Nano), IntervalS: now.Sub(col.lastTick).Seconds()}
	doc.RunID, _ = col.rdb.Get(ctx, hunt.CurrentRunKey).Result()
	if groups, err := col.rdb.XInfoGroups(ctx, hunt.StreamBatches).Result(); err == nil {
		for _, grp := range groups {
			if grp.Name == hunt.Group {
				doc.Queue.Lag, doc.Queue.Pending, doc.Queue.EntriesRead = grp.Lag, grp.Pending, grp.EntriesRead
			}
		}
	}
	doc.Queue.Length, _ = col.rdb.XLen(ctx, hunt.StreamBatches).Result()
	doc.Results, _ = col.rdb.XLen(ctx, hunt.StreamResults).Result()
	doc.DLQ, _ = col.rdb.XLen(ctx, hunt.StreamDLQ).Result()
	if consumers, err := col.rdb.XInfoConsumers(ctx, hunt.StreamBatches, hunt.Group).Result(); err == nil {
		for _, cons := range consumers {
			if cons.Idle < 15*time.Second {
				doc.Workers.ActiveConsumers++
			}
			if cons.Pending > 0 {
				doc.Workers.Holding++
			}
		}
	}
	if col.kc != nil {
		if desired, ready, err := col.kc.replicas(ctx, "worker"); err == nil {
			doc.Workers.Desired, doc.Workers.Ready = &desired, &ready
		} else {
			col.logger.Printf("worker replicas: %v", err)
		}
	}
	if stats, err := edrStats(col.http, col.edrURL); err == nil {
		edr := &EDR{RequestsTotal: stats["requests"], ThrottledTotal: stats["throttled_429"]}
		if col.lastEDR != nil {
			edr.Requests = delta(col.lastEDR["requests"], stats["requests"])
			edr.Throttled = delta(col.lastEDR["throttled_429"], stats["throttled_429"])
			edr.OK = delta(col.lastEDR["ok"], stats["ok"])
		}
		col.lastEDR = stats
		doc.EDR = edr
	}
	col.lastTick = now
	return doc
}

// newBatches returns result entries written since the last call.
func (col *collector) newBatches(ctx context.Context) ([]bulkDoc, string, error) {
	start := "-"
	if col.cursor != "" {
		start = "(" + col.cursor
	}
	entries, err := col.rdb.XRangeN(ctx, hunt.StreamResults, start, "+", 500).Result()
	if err != nil {
		return nil, col.cursor, err
	}
	var docs []bulkDoc
	cursor := col.cursor
	for _, entry := range entries {
		doc := batchFromResult(entry)
		docs = append(docs, bulkDoc{index: "hunt-batches-" + doc.Timestamp[:10], id: "result-" + entry.ID, body: doc})
		cursor = entry.ID
	}
	return docs, cursor, nil
}

func (col *collector) tick(ctx context.Context, now time.Time) error {
	metric := col.snapshot(ctx, now)
	docs := []bulkDoc{{index: "hunt-metrics-" + now.UTC().Format("2006.01.02"), body: metric}}
	batches, cursor, err := col.newBatches(ctx)
	if err != nil {
		col.logger.Printf("read results: %v", err)
	}
	docs = append(docs, batches...)
	created, err := col.es.bulk(ctx, docs)
	if err != nil {
		return err
	}
	col.cursor = cursor // only advance once written
	if len(batches) > 0 {
		col.logger.Printf("lag=%d pending=%d results=%d workers=%v: wrote %d batch records (%d new)",
			metric.Queue.Lag, metric.Queue.Pending, metric.Results, ptrText(metric.Workers.Desired), len(batches), created-1)
	}
	return nil
}

func ptrText(val *int64) string {
	if val == nil {
		return "n/a"
	}
	return strconv.FormatInt(*val, 10)
}

func main() {
	logger := hunt.NewLogger("queue-collector")
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	rdb, err := hunt.Redis(ctx)
	if err != nil {
		logger.Fatal(err)
	}
	es, err := newES(hunt.Env("ES_URL", "https://elasticsearch:9200"), hunt.Env("ES_USER", "hunt_collector"),
		hunt.Env("ES_PASSWORD_FILE", "/secrets/es/password"), hunt.Env("ES_CA", "/ca/http_ca.crt"))
	if err != nil {
		logger.Fatal(err)
	}
	col := &collector{
		rdb: rdb, es: es, kc: newKube(), logger: logger,
		http:     &http.Client{Timeout: 3 * time.Second},
		edrURL:   hunt.Env("EDR_URL", "http://mock-edr:8080"),
		lastTick: time.Now(),
	}
	interval := hunt.EnvDuration("INTERVAL", 2*time.Second)
	logger.Printf("every %s: queue snapshot to hunt-metrics-*, finished batches to hunt-batches-* (kubernetes replicas: %v, EDR %s)",
		interval, col.kc != nil, col.edrURL)

	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	failures := 0
	for {
		select {
		case <-ctx.Done():
			logger.Printf("stopping")
			return
		case now := <-ticker.C:
			tctx, cancel := context.WithTimeout(ctx, interval*3)
			if err := col.tick(tctx, now); err != nil {
				failures++
				logger.Printf("write failed (%d so far): %v", failures, err)
			}
			cancel()
		}
	}
}
