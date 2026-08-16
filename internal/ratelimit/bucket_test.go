package ratelimit

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestRefillAndCapacity(t *testing.T) {
	now := time.Unix(0, 0)
	b := newWithClock(10, time.Second, 2, func() time.Time { return now })
	if !b.Allow() || !b.Allow() || b.Allow() {
		t.Fatal("initial burst was not enforced")
	}
	now = now.Add(100 * time.Millisecond)
	if !b.Allow() || b.Allow() {
		t.Fatal("one token should have refilled")
	}
	now = now.Add(time.Hour)
	if !b.Allow() || !b.Allow() || b.Allow() {
		t.Fatal("refill exceeded burst capacity")
	}
}

func TestContentionNeverExceedsBurst(t *testing.T) {
	b := New(1, time.Hour, 25)
	var allowed atomic.Int64
	var wg sync.WaitGroup
	for range 200 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if b.Allow() {
				allowed.Add(1)
			}
		}()
	}
	wg.Wait()
	if got := allowed.Load(); got != 25 {
		t.Fatalf("allowed = %d, want 25", got)
	}
}
