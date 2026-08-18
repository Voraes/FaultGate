package health

import (
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/faultgate/faultgate/internal/config"
	"github.com/faultgate/faultgate/internal/routing"
)

func TestHealthTransitionsAndRecovery(t *testing.T) {
	var healthy atomic.Bool
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if !healthy.Load() {
			http.Error(w, "down", http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()
	router, err := routing.New([]config.Route{{
		Name: "api", Match: config.Match{PathPrefix: "/"},
		Upstreams:     []config.Upstream{{Name: "one", URL: server.URL, Weight: 1}},
		LoadBalancing: config.LoadBalancing{Strategy: "round-robin"},
		HealthCheck:   config.HealthCheck{Enabled: true, Path: "/health", Interval: 5 * time.Millisecond, Timeout: 50 * time.Millisecond, HealthyThreshold: 2, UnhealthyThreshold: 2},
	}})
	if err != nil {
		t.Fatal(err)
	}
	transitions := make(chan bool, 2)
	m := New(router.Routes(), time.Second, slog.New(slog.NewTextHandler(io.Discard, nil)), func(route, upstream string, state bool) {
		if route != "api" || upstream != "one" {
			t.Errorf("unexpected health event %s/%s", route, upstream)
		}
		transitions <- state
	})
	m.Start(t.Context())
	defer m.Close()
	upstream := router.Routes()[0].Upstreams[0]
	waitFor(t, func() bool { return !upstream.Healthy() })
	healthy.Store(true)
	waitFor(t, upstream.Healthy)
	if first, second := <-transitions, <-transitions; first || !second {
		t.Fatalf("health transitions=%v,%v", first, second)
	}
}

func waitFor(t *testing.T, condition func() bool) {
	t.Helper()
	deadline := time.Now().Add(time.Second)
	for !condition() {
		if time.Now().After(deadline) {
			t.Fatal("condition was not reached")
		}
		time.Sleep(time.Millisecond)
	}
}

func TestCloseCancelsInFlightCheck(t *testing.T) {
	started := make(chan struct{})
	upstreamServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(started)
		<-r.Context().Done()
	}))
	defer upstreamServer.Close()
	router, err := routing.New([]config.Route{{
		Name: "api", Match: config.Match{PathPrefix: "/"},
		Upstreams:     []config.Upstream{{Name: "one", URL: upstreamServer.URL, Weight: 1}},
		LoadBalancing: config.LoadBalancing{Strategy: "round-robin"},
		HealthCheck:   config.HealthCheck{Enabled: true, Path: "/health", Interval: time.Hour, Timeout: time.Hour, HealthyThreshold: 1, UnhealthyThreshold: 1},
	}})
	if err != nil {
		t.Fatal(err)
	}
	m := New(router.Routes(), time.Second, slog.New(slog.NewTextHandler(io.Discard, nil)))
	m.Start(t.Context())
	<-started
	done := make(chan struct{})
	go func() { m.Close(); close(done) }()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("Close did not cancel health check")
	}
}
