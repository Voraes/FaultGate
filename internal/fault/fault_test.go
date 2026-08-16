package fault

import (
	"context"
	"net/http/httptest"
	"reflect"
	"testing"
	"time"

	"github.com/faultgate/faultgate/internal/config"
)

func TestProbabilityBoundariesAndScope(t *testing.T) {
	e := New(config.Fault{Seed: 1, Match: config.FaultMatch{Methods: []string{"GET"}, PathPrefix: "/api", Header: config.HeaderMatch{Name: "X-Test", Value: "yes"}}, Latency: config.FaultLatency{Probability: 1, Delay: time.Second}, Error: config.FaultError{Probability: 0, Status: 503}})
	req := httptest.NewRequest("GET", "/api/orders", nil)
	req.Header.Set("X-Test", "yes")
	if got := e.Decide(req); got.Latency != time.Second || got.Status != 0 {
		t.Fatalf("outcome=%+v", got)
	}
	req.Method = "POST"
	if got := e.Decide(req); got != (Outcome{}) {
		t.Fatalf("out-of-scope outcome=%+v", got)
	}
}

func TestConnectionLikeFailureBoundary(t *testing.T) {
	e := New(config.Fault{Seed: 1, Connection: config.FaultConnection{Probability: 1}})
	if outcome := e.Decide(httptest.NewRequest("GET", "/", nil)); !outcome.ConnectionFailure {
		t.Fatalf("outcome=%+v", outcome)
	}
}

func TestSeedIsDeterministic(t *testing.T) {
	cfg := config.Fault{Seed: 42, Latency: config.FaultLatency{Probability: .4, Delay: time.Millisecond}, Error: config.FaultError{Probability: .3, Status: 503}}
	a, b := New(cfg), New(cfg)
	req := httptest.NewRequest("GET", "/", nil)
	for range 100 {
		if left, right := a.Decide(req), b.Decide(req); !reflect.DeepEqual(left, right) {
			t.Fatalf("sequences differ: %+v != %+v", left, right)
		}
	}
}

func TestWaitCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := New(config.Fault{}).Wait(ctx, time.Hour); err != context.Canceled {
		t.Fatalf("error=%v", err)
	}
}
