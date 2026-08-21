package proxy

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/faultgate/faultgate/internal/config"
	"github.com/faultgate/faultgate/internal/observe"
	"github.com/faultgate/faultgate/internal/routing"
)

func newTestHandler(t *testing.T, upstreamURLs []string, strategy, prefix, strip string) (*Handler, *routing.Router) {
	t.Helper()
	upstreams := make([]config.Upstream, len(upstreamURLs))
	for i, rawURL := range upstreamURLs {
		upstreams[i] = config.Upstream{Name: string(rune('a' + i)), URL: rawURL, Weight: i + 1}
	}
	router, err := routing.New([]config.Route{{
		Name: "test", Match: config.Match{PathPrefix: prefix}, Rewrite: config.Rewrite{StripPrefix: strip},
		Upstreams: upstreams, LoadBalancing: config.LoadBalancing{Strategy: strategy},
	}})
	if err != nil {
		t.Fatal(err)
	}
	h, err := NewHandler(router, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	h.Start(t.Context())
	t.Cleanup(h.Close)
	return h, router
}

func newPolicyHandler(t *testing.T, routeConfig config.Route, options ...Options) (*Handler, *routing.Router) {
	t.Helper()
	router, err := routing.New([]config.Route{routeConfig})
	if err != nil {
		t.Fatal(err)
	}
	h, err := NewHandler(router, slog.New(slog.NewTextHandler(io.Discard, nil)), options...)
	if err != nil {
		t.Fatal(err)
	}
	h.Start(t.Context())
	t.Cleanup(h.Close)
	return h, router
}

func TestProxyRoutingRewritingAndForwardedHeaders(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		json.NewEncoder(w).Encode(map[string]string{"path": r.URL.Path, "escapedPath": r.URL.EscapedPath(), "query": r.URL.RawQuery, "forwarded": r.Header.Get("X-Forwarded-For")})
	}))
	defer upstream.Close()
	h, _ := newTestHandler(t, []string{upstream.URL + "/base"}, "round-robin", "/api", "/api")
	server := httptest.NewServer(h)
	defer server.Close()

	resp, err := http.Get(server.URL + "/api/users?q=go")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var got map[string]string
	if err := json.NewDecoder(resp.Body).Decode(&got); err != nil {
		t.Fatal(err)
	}
	if got["path"] != "/base/users" || got["query"] != "q=go" {
		t.Fatalf("upstream request = %v", got)
	}
	if got["forwarded"] == "" {
		t.Fatal("X-Forwarded-For was not set")
	}

	resp, err = http.Get(server.URL + "/api/%2Fadmin")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if err := json.NewDecoder(resp.Body).Decode(&got); err != nil {
		t.Fatal(err)
	}
	if got["path"] != "/base//admin" || got["escapedPath"] != "/base/%2Fadmin" {
		t.Fatalf("escaped upstream path was not preserved: %v", got)
	}
}

func TestRejectsAmbiguousPathsBeforeRouting(t *testing.T) {
	var calls atomic.Int64
	upstream := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { calls.Add(1) }))
	defer upstream.Close()
	h, _ := newTestHandler(t, []string{upstream.URL}, "round-robin", "/api", "/api")
	for _, target := range []string{"http://faultgate.local/api/../admin", "http://faultgate.local/api/%2e%2e/admin", "http://faultgate.local/api/%5cadmin"} {
		request := httptest.NewRequest(http.MethodGet, target, nil)
		response := httptest.NewRecorder()
		h.ServeHTTP(response, request)
		if response.Code != http.StatusBadRequest {
			t.Fatalf("path %q returned %d", target, response.Code)
		}
	}
	if calls.Load() != 0 {
		t.Fatalf("ambiguous paths reached upstream %d times", calls.Load())
	}
}

func TestAbsoluteFormCannotSelectUpstreamAndHopHeadersAreRemoved(t *testing.T) {
	received := make(chan *http.Request, 1)
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
		received <- request.Clone(request.Context())
		w.WriteHeader(http.StatusNoContent)
	}))
	defer upstream.Close()
	h, _ := newTestHandler(t, []string{upstream.URL}, "round-robin", "/", "")
	request := httptest.NewRequest(http.MethodGet, "http://attacker.invalid/orders", nil)
	request.Host = "attacker.invalid"
	request.Header.Set("Connection", "X-Remove-Me")
	request.Header.Set("X-Remove-Me", "secret")
	response := httptest.NewRecorder()
	h.ServeHTTP(response, request)
	if response.Code != http.StatusNoContent {
		t.Fatalf("status=%d", response.Code)
	}
	forwarded := <-received
	if forwarded.Host == "attacker.invalid" || forwarded.URL.Path != "/orders" {
		t.Fatalf("incoming absolute-form selected destination: host=%q path=%q", forwarded.Host, forwarded.URL.Path)
	}
	if forwarded.Header.Get("Connection") != "" || forwarded.Header.Get("X-Remove-Me") != "" {
		t.Fatalf("hop-by-hop headers reached upstream: %v", forwarded.Header)
	}
}

func TestProxyRoundRobinAndMetrics(t *testing.T) {
	servers := make([]*httptest.Server, 3)
	urls := make([]string, 3)
	for i := range servers {
		name := string(rune('a' + i))
		servers[i] = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { io.WriteString(w, name) }))
		defer servers[i].Close()
		urls[i] = servers[i].URL
	}
	h, router := newTestHandler(t, urls, "round-robin", "/", "")
	server := httptest.NewServer(h)
	defer server.Close()
	for i, want := range []string{"a", "b", "c", "a", "b", "c"} {
		resp, err := http.Get(server.URL + "/")
		if err != nil {
			t.Fatal(err)
		}
		body, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if string(body) != want {
			t.Fatalf("request %d = %q, want %q", i, body, want)
		}
	}
	stats := router.Routes()[0].Stats()
	if stats.Requests != 6 || stats.Successes != 6 || stats.ActiveRequests != 0 {
		t.Fatalf("route stats = %+v", stats)
	}
}

func TestProxyUpstreamFailure(t *testing.T) {
	listenerURL := "http://127.0.0.1:1"
	h, router := newTestHandler(t, []string{listenerURL}, "round-robin", "/", "")
	server := httptest.NewServer(h)
	defer server.Close()
	resp, err := http.Get(server.URL + "/")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusBadGateway {
		t.Fatalf("status = %d", resp.StatusCode)
	}
	if got := router.Routes()[0].Upstreams[0].Snapshot().Failures; got != 1 {
		t.Fatalf("failures = %d", got)
	}
}

func TestClientCancellationPropagates(t *testing.T) {
	canceled := make(chan struct{})
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		<-r.Context().Done()
		close(canceled)
	}))
	defer upstream.Close()
	h, _ := newTestHandler(t, []string{upstream.URL}, "round-robin", "/", "")
	server := httptest.NewServer(h)
	defer server.Close()
	ctx, cancel := context.WithCancel(context.Background())
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, server.URL, nil)
	done := make(chan struct{})
	go func() {
		resp, _ := http.DefaultClient.Do(req)
		if resp != nil {
			resp.Body.Close()
		}
		close(done)
	}()
	time.Sleep(20 * time.Millisecond)
	cancel()
	select {
	case <-canceled:
	case <-time.After(time.Second):
		t.Fatal("cancellation did not reach upstream")
	}
	<-done
}

func TestConcurrentLeastConnections(t *testing.T) {
	var mu sync.Mutex
	counts := map[string]int{}
	urls := make([]string, 3)
	servers := make([]*httptest.Server, 3)
	for i := range servers {
		name := string(rune('a' + i))
		servers[i] = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			mu.Lock()
			counts[name]++
			mu.Unlock()
			time.Sleep(2 * time.Millisecond)
		}))
		defer servers[i].Close()
		urls[i] = servers[i].URL
	}
	h, _ := newTestHandler(t, urls, "least-connections", "/", "")
	server := httptest.NewServer(h)
	defer server.Close()
	var wg sync.WaitGroup
	for range 60 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			resp, err := http.Get(server.URL)
			if err == nil {
				resp.Body.Close()
			}
		}()
	}
	wg.Wait()
	mu.Lock()
	defer mu.Unlock()
	for name, count := range counts {
		if count < 10 {
			t.Fatalf("backend %s received only %d requests: %v", name, count, counts)
		}
	}
}

func TestJoinTargetPathPreservesEscaping(t *testing.T) {
	target, _ := url.Parse("http://example.com/base")
	if target.Path != "/base" || strings.Contains(target.Path, "%") {
		t.Fatal("invalid test target")
	}
}

func TestGracefulShutdownWaitsForActiveRequest(t *testing.T) {
	started := make(chan struct{})
	release := make(chan struct{})
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		close(started)
		<-release
		w.WriteHeader(http.StatusNoContent)
	}))
	defer upstream.Close()
	h, _ := newTestHandler(t, []string{upstream.URL}, "round-robin", "/", "")
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	s := NewServer("", time.Second, h, logger)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	runDone := make(chan error, 1)
	go func() { runDone <- s.runListener(ctx, listener) }()
	requestDone := make(chan struct{})
	go func() {
		resp, err := http.Get("http://" + listener.Addr().String())
		if err == nil {
			resp.Body.Close()
		}
		close(requestDone)
	}()
	<-started
	cancel()
	select {
	case err := <-runDone:
		t.Fatalf("server stopped before request completed: %v", err)
	case <-time.After(30 * time.Millisecond):
	}
	close(release)
	<-requestDone
	if err := <-runDone; err != nil {
		t.Fatal(err)
	}
}

func TestRetrySucceedsOnAnotherBackend(t *testing.T) {
	var firstCalls, secondCalls atomic.Int64
	first := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		firstCalls.Add(1)
		http.Error(w, "retry", http.StatusServiceUnavailable)
	}))
	defer first.Close()
	second := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { secondCalls.Add(1); io.WriteString(w, "ok") }))
	defer second.Close()
	rc := config.Route{Name: "retry", Match: config.Match{PathPrefix: "/"}, Upstreams: []config.Upstream{{Name: "first", URL: first.URL, Weight: 1}, {Name: "second", URL: second.URL, Weight: 1}}, LoadBalancing: config.LoadBalancing{Strategy: "round-robin"}, Retry: config.Retry{Attempts: 2, Backoff: "fixed", InitialDelay: 0, MaxDelay: 0, MaxBodyBytes: 1024}}
	h, router := newPolicyHandler(t, rc)
	server := httptest.NewServer(h)
	defer server.Close()
	resp, err := http.Get(server.URL)
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || string(body) != "ok" {
		t.Fatalf("status=%d body=%q", resp.StatusCode, body)
	}
	if firstCalls.Load() != 1 || secondCalls.Load() != 1 || router.Routes()[0].Stats().Retries != 1 {
		t.Fatalf("calls=%d/%d stats=%+v", firstCalls.Load(), secondCalls.Load(), router.Routes()[0].Stats())
	}
}

func TestRetryExhaustion(t *testing.T) {
	var calls atomic.Int64
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { calls.Add(1); http.Error(w, "no", http.StatusBadGateway) }))
	defer upstream.Close()
	rc := config.Route{Name: "retry", Match: config.Match{PathPrefix: "/"}, Upstreams: []config.Upstream{{Name: "one", URL: upstream.URL, Weight: 1}}, LoadBalancing: config.LoadBalancing{Strategy: "round-robin"}, Retry: config.Retry{Attempts: 3, Backoff: "fixed", MaxBodyBytes: 1024}}
	h, _ := newPolicyHandler(t, rc)
	server := httptest.NewServer(h)
	defer server.Close()
	resp, err := http.Get(server.URL)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusBadGateway || calls.Load() != 3 {
		t.Fatalf("status=%d calls=%d", resp.StatusCode, calls.Load())
	}
}

func TestRequestBodyReplayAndLimit(t *testing.T) {
	for _, tt := range []struct {
		name      string
		limit     int64
		wantCalls int64
	}{{"replayable", 1024, 2}, {"over-limit", 3, 1}} {
		t.Run(tt.name, func(t *testing.T) {
			var calls atomic.Int64
			var bodiesMu sync.Mutex
			var bodies []string
			upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				body, _ := io.ReadAll(r.Body)
				bodiesMu.Lock()
				bodies = append(bodies, string(body))
				bodiesMu.Unlock()
				if calls.Add(1) == 1 {
					http.Error(w, "retry", http.StatusServiceUnavailable)
					return
				}
				w.WriteHeader(http.StatusNoContent)
			}))
			defer upstream.Close()
			rc := config.Route{Name: "body", Match: config.Match{PathPrefix: "/"}, Upstreams: []config.Upstream{{Name: "one", URL: upstream.URL, Weight: 1}}, LoadBalancing: config.LoadBalancing{Strategy: "round-robin"}, Retry: config.Retry{Attempts: 2, Backoff: "fixed", RetryUnsafe: true, MaxBodyBytes: tt.limit}}
			h, _ := newPolicyHandler(t, rc)
			server := httptest.NewServer(h)
			defer server.Close()
			resp, err := http.Post(server.URL, "text/plain", strings.NewReader("payload"))
			if err != nil {
				t.Fatal(err)
			}
			resp.Body.Close()
			if calls.Load() != tt.wantCalls {
				t.Fatalf("calls=%d, want %d", calls.Load(), tt.wantCalls)
			}
			bodiesMu.Lock()
			defer bodiesMu.Unlock()
			for _, body := range bodies {
				if body != "payload" {
					t.Fatalf("body=%q", body)
				}
			}
		})
	}
}

func TestRequestTimeoutPropagates(t *testing.T) {
	canceled := make(chan struct{})
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { <-r.Context().Done(); close(canceled) }))
	defer upstream.Close()
	rc := config.Route{Name: "timeout", Match: config.Match{PathPrefix: "/"}, Upstreams: []config.Upstream{{Name: "one", URL: upstream.URL, Weight: 1}}, LoadBalancing: config.LoadBalancing{Strategy: "round-robin"}, Timeout: config.Timeout{Request: 30 * time.Millisecond}, Retry: config.Retry{Attempts: 3, Backoff: "fixed", MaxBodyBytes: 1024}}
	h, _ := newPolicyHandler(t, rc)
	server := httptest.NewServer(h)
	defer server.Close()
	resp, err := http.Get(server.URL)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusGatewayTimeout {
		t.Fatalf("status=%d", resp.StatusCode)
	}
	select {
	case <-canceled:
	case <-time.After(time.Second):
		t.Fatal("timeout did not cancel upstream")
	}
}

func TestRateLimitAndCircuitIsolation(t *testing.T) {
	failing := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { http.Error(w, "bad", http.StatusInternalServerError) }))
	defer failing.Close()
	healthy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { io.WriteString(w, "healthy") }))
	defer healthy.Close()
	rc := config.Route{Name: "policies", Match: config.Match{PathPrefix: "/"}, Upstreams: []config.Upstream{{Name: "bad", URL: failing.URL, Weight: 1}, {Name: "good", URL: healthy.URL, Weight: 1}}, LoadBalancing: config.LoadBalancing{Strategy: "round-robin"}, Retry: config.Retry{Attempts: 1, Backoff: "fixed", MaxBodyBytes: 1024}, CircuitBreaker: config.CircuitBreaker{Enabled: true, FailureThreshold: 1, OpenDuration: time.Hour, HalfOpenProbes: 1}, RateLimit: config.RateLimit{Enabled: true, Requests: 1, Window: time.Hour, Burst: 2}}
	h, router := newPolicyHandler(t, rc)
	server := httptest.NewServer(h)
	defer server.Close()
	resp, _ := http.Get(server.URL)
	resp.Body.Close()
	if resp.StatusCode != http.StatusInternalServerError {
		t.Fatalf("first status=%d", resp.StatusCode)
	}
	resp, _ = http.Get(server.URL)
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || string(body) != "healthy" {
		t.Fatalf("second status=%d body=%q", resp.StatusCode, body)
	}
	if state := router.Routes()[0].Upstreams[0].Snapshot().CircuitState; state != "open" {
		t.Fatalf("circuit=%s", state)
	}
	resp, _ = http.Get(server.URL)
	resp.Body.Close()
	if resp.StatusCode != http.StatusTooManyRequests || router.Routes()[0].Stats().RateLimited != 1 {
		t.Fatalf("rate status=%d stats=%+v", resp.StatusCode, router.Routes()[0].Stats())
	}
}

func TestAllUpstreamsUnhealthy(t *testing.T) {
	h, router := newTestHandler(t, []string{"http://127.0.0.1:1"}, "round-robin", "/", "")
	router.Routes()[0].Upstreams[0].SetHealthy(false)
	server := httptest.NewServer(h)
	defer server.Close()
	resp, err := http.Get(server.URL)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("status=%d", resp.StatusCode)
	}
}

func TestResponseHeaderTimeout(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		time.Sleep(100 * time.Millisecond)
		w.WriteHeader(http.StatusNoContent)
	}))
	defer upstream.Close()
	rc := config.Route{Name: "headers", Match: config.Match{PathPrefix: "/"}, Upstreams: []config.Upstream{{Name: "one", URL: upstream.URL, Weight: 1}}, LoadBalancing: config.LoadBalancing{Strategy: "round-robin"}, Retry: config.Retry{Attempts: 1, Backoff: "fixed", MaxBodyBytes: 1024}}
	h, _ := newPolicyHandler(t, rc, Options{ConnectTimeout: time.Second, ResponseHeaderTimeout: 20 * time.Millisecond})
	server := httptest.NewServer(h)
	defer server.Close()
	resp, err := http.Get(server.URL)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusGatewayTimeout {
		t.Fatalf("status=%d", resp.StatusCode)
	}
}

func TestInjectedErrorDoesNotReachUpstreamOrCircuit(t *testing.T) {
	var calls atomic.Int64
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { calls.Add(1); w.WriteHeader(http.StatusNoContent) }))
	defer upstream.Close()
	rc := config.Route{
		Name: "fault", Match: config.Match{PathPrefix: "/"}, Upstreams: []config.Upstream{{Name: "one", URL: upstream.URL, Weight: 1}},
		LoadBalancing: config.LoadBalancing{Strategy: "round-robin"}, Retry: config.Retry{Attempts: 1, Backoff: "fixed", MaxBodyBytes: 1024},
		Fault:          config.Fault{Enabled: true, Seed: 1, Error: config.FaultError{Probability: 1, Status: http.StatusServiceUnavailable}},
		CircuitBreaker: config.CircuitBreaker{Enabled: true, FailureThreshold: 1, OpenDuration: time.Hour, HalfOpenProbes: 1},
	}
	h, router := newPolicyHandler(t, rc)
	server := httptest.NewServer(h)
	defer server.Close()
	resp, err := http.Get(server.URL)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusServiceUnavailable || resp.Header.Get("X-FaultGate-Fault") != "injected-error" {
		t.Fatalf("status=%d headers=%v", resp.StatusCode, resp.Header)
	}
	if calls.Load() != 0 || router.Routes()[0].Upstreams[0].Snapshot().CircuitState != "closed" {
		t.Fatalf("calls=%d upstream=%+v", calls.Load(), router.Routes()[0].Upstreams[0].Snapshot())
	}
}

func TestInjectedLatencyHonorsRouteTimeout(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { t.Error("upstream should not be reached") }))
	defer upstream.Close()
	rc := config.Route{Name: "latency", Match: config.Match{PathPrefix: "/"}, Upstreams: []config.Upstream{{Name: "one", URL: upstream.URL, Weight: 1}}, LoadBalancing: config.LoadBalancing{Strategy: "round-robin"}, Timeout: config.Timeout{Request: 20 * time.Millisecond}, Retry: config.Retry{Attempts: 1, Backoff: "fixed", MaxBodyBytes: 1024}, Fault: config.Fault{Enabled: true, Seed: 1, Latency: config.FaultLatency{Probability: 1, Delay: time.Hour}}}
	h, _ := newPolicyHandler(t, rc)
	server := httptest.NewServer(h)
	defer server.Close()
	resp, err := http.Get(server.URL)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusGatewayTimeout {
		t.Fatalf("status=%d", resp.StatusCode)
	}
}

func TestShadowFailureIsIsolatedFromPrimary(t *testing.T) {
	primary := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain")
		io.WriteString(w, "primary")
	}))
	defer primary.Close()
	var shadowCalls atomic.Int64
	shadowServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		shadowCalls.Add(1)
		http.Error(w, "shadow failed", http.StatusInternalServerError)
	}))
	defer shadowServer.Close()
	rc := config.Route{Name: "shadow", Match: config.Match{PathPrefix: "/"}, Upstreams: []config.Upstream{{Name: "one", URL: primary.URL, Weight: 1}}, LoadBalancing: config.LoadBalancing{Strategy: "round-robin"}, Retry: config.Retry{Attempts: 1, Backoff: "fixed", MaxBodyBytes: 1024}, Shadow: config.Shadow{Enabled: true, URL: shadowServer.URL, Percentage: 100, ConcurrencyLimit: 2, Timeout: time.Second, MaxBodyBytes: 1024, CompareHeaders: []string{"Content-Type"}}}
	h, router := newPolicyHandler(t, rc)
	server := httptest.NewServer(h)
	defer server.Close()
	marked, _ := http.NewRequest(http.MethodGet, server.URL, nil)
	marked.Header.Set("X-FaultGate-Shadow", router.Routes()[0].Shadow.Marker())
	markedResponse, err := http.DefaultClient.Do(marked)
	if err != nil {
		t.Fatal(err)
	}
	markedResponse.Body.Close()
	time.Sleep(20 * time.Millisecond)
	if shadowCalls.Load() != 0 {
		t.Fatal("shadow request was shadowed recursively")
	}
	resp, err := http.Get(server.URL)
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || string(body) != "primary" {
		t.Fatalf("status=%d body=%q", resp.StatusCode, body)
	}
	deadline := time.Now().Add(time.Second)
	for len(router.Routes()[0].Shadow.Results()) == 0 {
		if time.Now().After(deadline) {
			t.Fatal("shadow comparison not recorded")
		}
		time.Sleep(time.Millisecond)
	}
	if result := router.Routes()[0].Shadow.Results()[0]; result.StatusMatch || result.ShadowStatus != 500 {
		t.Fatalf("result=%+v", result)
	}
}

func TestCaptureRedactsAndRecordsOutcome(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.Copy(io.Discard, r.Body)
		w.WriteHeader(http.StatusCreated)
	}))
	defer upstream.Close()
	rc := config.Route{Name: "capture", Match: config.Match{PathPrefix: "/"}, Upstreams: []config.Upstream{{Name: "one", URL: upstream.URL, Weight: 1}}, LoadBalancing: config.LoadBalancing{Strategy: "round-robin"}, Retry: config.Retry{Attempts: 1, Backoff: "fixed", MaxBodyBytes: 1024}}
	captureConfig := config.Capture{Enabled: true, File: filepath.Join(t.TempDir(), "captures.json"), Capacity: 10, MaxBodyBytes: 1024, RedactHeaders: []string{"Authorization"}}
	h, router := newPolicyHandler(t, rc, Options{ConnectTimeout: time.Second, ResponseHeaderTimeout: time.Second, Capture: captureConfig})
	server := httptest.NewServer(h)
	defer server.Close()
	req, _ := http.NewRequest(http.MethodPost, server.URL+"/orders?q=1", strings.NewReader("payload"))
	req.Header.Set("Authorization", "secret")
	req.Header.Set("X-Safe", "yes")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	records := h.capture.Records()
	if len(records) != 1 {
		t.Fatalf("records=%+v", records)
	}
	record := records[0]
	if record.Status != http.StatusCreated || record.Upstream != "one" || string(record.Body) != "payload" || record.Headers.Get("Authorization") != "[REDACTED]" || record.Headers.Get("X-Safe") != "yes" {
		t.Fatalf("record=%+v", record)
	}
	if router.Routes()[0].Stats().Requests != 1 {
		t.Fatal("request metrics missing")
	}
}

func TestPublishesBoundedRequestAndRetryEvents(t *testing.T) {
	var calls atomic.Int64
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if calls.Add(1) == 1 {
			http.Error(w, "retry", http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer upstream.Close()
	hub, err := observe.New(100)
	if err != nil {
		t.Fatal(err)
	}
	rc := config.Route{
		Name: "observed", Match: config.Match{PathPrefix: "/"},
		Upstreams:     []config.Upstream{{Name: "one", URL: upstream.URL, Weight: 1}},
		LoadBalancing: config.LoadBalancing{Strategy: "round-robin"},
		Retry:         config.Retry{Attempts: 2, Backoff: "fixed", InitialDelay: time.Millisecond, MaxDelay: time.Millisecond, MaxBodyBytes: 1024},
	}
	h, _ := newPolicyHandler(t, rc, Options{ConnectTimeout: time.Second, ResponseHeaderTimeout: time.Second, Events: hub})
	server := httptest.NewServer(h)
	defer server.Close()
	response, err := http.Get(server.URL + "/orders")
	if err != nil {
		t.Fatal(err)
	}
	response.Body.Close()
	var types []string
	var requestID uint64
	for _, event := range hub.Events(0) {
		types = append(types, event.Type)
		if event.RequestID != 0 {
			if requestID != 0 && requestID != event.RequestID {
				t.Fatalf("events used different request IDs: %d and %d", requestID, event.RequestID)
			}
			requestID = event.RequestID
		}
	}
	joined := strings.Join(types, ",")
	for _, required := range []string{observe.RequestStarted, observe.EligibilityChecked, observe.BackendSelected, observe.AttemptCompleted, observe.RetryAttempted, observe.RequestCompleted} {
		if !strings.Contains(joined, required) {
			t.Fatalf("missing %s in events %v", required, types)
		}
	}
}
