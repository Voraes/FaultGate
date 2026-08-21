package dashboard

import (
	"bufio"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/faultgate/faultgate/internal/config"
	"github.com/faultgate/faultgate/internal/observe"
	"github.com/faultgate/faultgate/internal/routing"
)

func testDashboard(t *testing.T) (*Server, *routing.Router, *observe.Hub) {
	t.Helper()
	router, err := routing.New([]config.Route{{
		Name: "api", Match: config.Match{PathPrefix: "/"},
		Upstreams:     []config.Upstream{{Name: "one", URL: "http://127.0.0.1:9000", Weight: 1}},
		LoadBalancing: config.LoadBalancing{Strategy: "round-robin"},
		Retry:         config.Retry{Attempts: 1, Backoff: "fixed"},
	}})
	if err != nil {
		t.Fatal(err)
	}
	hub, err := observe.New(100)
	if err != nil {
		t.Fatal(err)
	}
	server := New(config.Observability{Listen: "127.0.0.1:9090", EventCapacity: 100}, router, hub, slog.New(slog.NewTextHandler(io.Discard, nil)))
	return server, router, hub
}

func TestSnapshotAndStaticDashboard(t *testing.T) {
	server, router, hub := testDashboard(t)
	route := router.Routes()[0]
	route.StartRequest()
	route.FinishRequest(true, 20*time.Millisecond)
	hub.Publish(observe.Event{Type: observe.RequestCompleted, RequestID: 1, Route: "api", Status: 200, DurationMS: 20})

	request := httptest.NewRequest(http.MethodGet, "/api/snapshot", nil)
	response := httptest.NewRecorder()
	server.Handler().ServeHTTP(response, request)
	if response.Code != http.StatusOK || response.Header().Get("Content-Security-Policy") == "" {
		t.Fatalf("snapshot response=%d headers=%v", response.Code, response.Header())
	}
	var snapshot Snapshot
	if err := json.Unmarshal(response.Body.Bytes(), &snapshot); err != nil {
		t.Fatal(err)
	}
	if snapshot.Summary.Requests != 1 || snapshot.Summary.P95MS != 20 || len(snapshot.Routes) != 1 {
		t.Fatalf("snapshot=%+v", snapshot)
	}

	request = httptest.NewRequest(http.MethodGet, "/", nil)
	response = httptest.NewRecorder()
	server.Handler().ServeHTTP(response, request)
	if response.Code != http.StatusOK || !strings.Contains(response.Body.String(), "FaultGate / Live") {
		t.Fatalf("dashboard response=%d body=%q", response.Code, response.Body.String())
	}
}

func TestPrometheusMetricsHaveBoundedConfiguredLabels(t *testing.T) {
	server, router, _ := testDashboard(t)
	router.Routes()[0].StartRequest()
	request := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	response := httptest.NewRecorder()
	server.Handler().ServeHTTP(response, request)
	body := response.Body.String()
	if strings.Contains(body, "path=") || strings.Contains(body, "requestId=") {
		t.Fatalf("request-level labels leaked into metrics:\n%s", body)
	}
	for _, expected := range []string{
		`faultgate_route_requests_total{route="api"} 1`,
		`faultgate_route_active_requests{route="api"} 1`,
		`faultgate_upstream_healthy{route="api",upstream="one"} 1`,
		`faultgate_upstream_circuit_state{route="api",upstream="one",state="disabled"} 1`,
	} {
		if !strings.Contains(body, expected) {
			t.Fatalf("metrics missing %q:\n%s", expected, body)
		}
	}
}

func TestServerSentEventsStreamsPublishedEvent(t *testing.T) {
	server, _, hub := testDashboard(t)
	httpServer := httptest.NewServer(server.Handler())
	defer httpServer.Close()
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, httpServer.URL+"/api/events", nil)
	if err != nil {
		t.Fatal(err)
	}
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	hub.Publish(observe.Event{Type: observe.FaultInjected, RequestID: 7, Route: "api", Detail: "latency"})
	scanner := bufio.NewScanner(response.Body)
	found := false
	for scanner.Scan() {
		if strings.Contains(scanner.Text(), `"type":"fault_injected"`) {
			found = true
			break
		}
	}
	if !found {
		t.Fatalf("event not streamed: %v", scanner.Err())
	}
}

func TestPprofIsOptIn(t *testing.T) {
	server, router, hub := testDashboard(t)
	request := httptest.NewRequest(http.MethodGet, "/debug/pprof/", nil)
	response := httptest.NewRecorder()
	server.Handler().ServeHTTP(response, request)
	if response.Code != http.StatusNotFound {
		t.Fatalf("pprof enabled by default: status=%d", response.Code)
	}

	enabled := New(config.Observability{Listen: "127.0.0.1:9090", EventCapacity: 100, Pprof: true}, router, hub, slog.New(slog.NewTextHandler(io.Discard, nil)))
	response = httptest.NewRecorder()
	enabled.Handler().ServeHTTP(response, request)
	if response.Code != http.StatusOK || !strings.Contains(response.Body.String(), "Profile Descriptions") {
		t.Fatalf("pprof response=%d body=%q", response.Code, response.Body.String())
	}
}
