package main

import (
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

func TestStreamIDTime(t *testing.T) {
	got, ok := streamIDTime("1797541903297-4")
	if !ok || got.UnixMilli() != 1797541903297 {
		t.Fatalf("got %v %v", got, ok)
	}
	if _, ok := streamIDTime("garbage"); ok {
		t.Fatal("garbage should not parse")
	}
}

func TestBatchFromResult(t *testing.T) {
	enq := time.UnixMilli(1797541903297).UTC()
	fin := enq.Add(23500 * time.Millisecond)
	doc := batchFromResult(redis.XMessage{ID: "1797541926797-0", Values: map[string]interface{}{
		"run_id": "run-x", "batch_id": "8", "batch_msg_id": "1797541903297-4", "consumer": "worker-abc",
		"deliveries": "2", "throttled_429": "3", "size": "100", "hit_count": "1",
		"finished_at": fin.Format(time.RFC3339Nano),
	}})
	if doc.BatchID != 8 || doc.Consumer != "worker-abc" || !doc.Redelivered || doc.Throttled429 != 3 {
		t.Fatalf("fields wrong: %+v", doc)
	}
	if doc.TimeInSystem < 23.4 || doc.TimeInSystem > 23.6 {
		t.Fatalf("time in system %v, want 23.5", doc.TimeInSystem)
	}
}

func TestDelta(t *testing.T) {
	if delta(10, 15) != 5 || delta(10, 3) != 3 {
		t.Fatal("delta wrong")
	}
}
