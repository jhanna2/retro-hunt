package main

import (
	"testing"

	"retrohunt/internal/hunt"
)

func TestDedupeAndChunk(t *testing.T) {
	in := []hunt.Indicator{
		{Type: "ip", Value: "1.2.3.4"}, {Type: "IP", Value: " 1.2.3.4 "}, {Type: "domain", Value: "a.test"},
	}
	if got := dedupe(in); len(got) != 2 {
		t.Fatalf("dedupe kept %d, want 2", len(got))
	}
	many := make([]hunt.Indicator, 5000)
	batches := chunk(many, 100)
	if len(batches) != 50 || len(batches[49]) != 100 {
		t.Fatalf("got %d batches", len(batches))
	}
	if got := chunk(make([]hunt.Indicator, 250), 100); len(got) != 3 || len(got[2]) != 50 {
		t.Fatalf("uneven split wrong: %d", len(got))
	}
}
