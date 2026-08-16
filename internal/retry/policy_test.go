package retry

import (
	"context"
	"net/http"
	"testing"
	"time"
)

func TestMethodSafety(t *testing.T) {
	p := Policy{}
	for _, method := range []string{http.MethodGet, http.MethodHead, http.MethodOptions} {
		if !p.AllowsMethod(method) {
			t.Errorf("%s should be retryable", method)
		}
	}
	for _, method := range []string{http.MethodPost, http.MethodPut, http.MethodDelete} {
		if p.AllowsMethod(method) {
			t.Errorf("%s should not be retried", method)
		}
	}
	p.RetryUnsafe = true
	if !p.AllowsMethod(http.MethodPost) {
		t.Fatal("unsafe opt-in ignored")
	}
}

func TestBackoffBounds(t *testing.T) {
	p := Policy{Backoff: "exponential", InitialDelay: 10 * time.Millisecond, MaxDelay: 25 * time.Millisecond}
	for attempt, want := range []time.Duration{10 * time.Millisecond, 20 * time.Millisecond, 25 * time.Millisecond, 25 * time.Millisecond} {
		if got := p.Delay(attempt + 1); got != want {
			t.Fatalf("Delay(%d) = %v, want %v", attempt+1, got, want)
		}
	}
	p.Backoff = "exponential-jitter"
	p.Jitter = .2
	for range 100 {
		if got := p.Delay(1); got < 8*time.Millisecond || got > 12*time.Millisecond {
			t.Fatalf("jitter delay = %v", got)
		}
	}
	for range 100 {
		if got := p.Delay(20); got > p.MaxDelay {
			t.Fatalf("jitter exceeded maxDelay: %v", got)
		}
	}
}

func TestSleepCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := Sleep(ctx, time.Hour); err != context.Canceled {
		t.Fatalf("error = %v", err)
	}
}
