package main

import (
	"testing"
	"time"

	"retrohunt/internal/hunt"
)

func TestBucketLimits(t *testing.T) {
	now := time.Now()
	bkt := &bucket{rate: 5, burst: 5, tokens: 5, last: now}
	for x := 0; x < 5; x++ {
		if ok, _ := bkt.take(now); !ok {
			t.Fatalf("request %d should pass within burst", x)
		}
	}
	ok, wait := bkt.take(now)
	if ok || wait <= 0 || wait > 250*time.Millisecond {
		t.Fatalf("6th request should wait about 200ms, got ok=%v wait=%v", ok, wait)
	}
	if ok, _ := bkt.take(now.Add(time.Second)); !ok {
		t.Fatal("should refill after a second")
	}
}

func TestHitRateAboutTwoPercent(t *testing.T) {
	hits := 0
	for x := 0; x < 5000; x++ {
		if _, hit := hitFor(hunt.Indicator{Type: "ip", Value: string(rune(x)) + "x"}, 50, 120); hit {
			hits++
		}
	}
	if hits < 50 || hits > 160 {
		t.Fatalf("hits %d not near 2%% of 5000", hits)
	}
}
