package dashboard

import (
	"context"
	"embed"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"net"
	"net/http"
	"net/http/pprof"
	"strconv"
	"strings"
	"time"

	"github.com/faultgate/faultgate/internal/config"
	"github.com/faultgate/faultgate/internal/observe"
	"github.com/faultgate/faultgate/internal/routing"
)

//go:embed web/*
var webAssets embed.FS

type Server struct {
	config config.Observability
	router *routing.Router
	hub    *observe.Hub
	logger *slog.Logger
	server *http.Server
}

func New(cfg config.Observability, router *routing.Router, hub *observe.Hub, logger *slog.Logger) *Server {
	server := &Server{config: cfg, router: router, hub: hub, logger: logger}
	server.server = &http.Server{
		Addr: cfg.Listen, Handler: server.Handler(), ReadHeaderTimeout: 5 * time.Second,
		IdleTimeout: 30 * time.Second, MaxHeaderBytes: 32 << 10,
	}
	return server
}

func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/snapshot", s.snapshot)
	mux.HandleFunc("GET /api/events", s.events)
	mux.HandleFunc("GET /metrics", s.metrics)
	if s.config.Pprof {
		mux.HandleFunc("GET /debug/pprof/", pprof.Index)
		mux.HandleFunc("GET /debug/pprof/cmdline", pprof.Cmdline)
		mux.HandleFunc("GET /debug/pprof/profile", pprof.Profile)
		mux.HandleFunc("GET /debug/pprof/symbol", pprof.Symbol)
		mux.HandleFunc("GET /debug/pprof/trace", pprof.Trace)
	}
	assets, err := fs.Sub(webAssets, "web")
	if err != nil {
		mux.HandleFunc("GET /", func(w http.ResponseWriter, _ *http.Request) {
			http.Error(w, "dashboard assets unavailable", http.StatusInternalServerError)
		})
		return securityHeaders(mux)
	}
	mux.Handle("GET /", http.FileServer(http.FS(assets)))
	return securityHeaders(mux)
}

func (s *Server) Run(ctx context.Context) error {
	listener, err := net.Listen("tcp", s.config.Listen)
	if err != nil {
		return fmt.Errorf("dashboard listen on %s: %w", s.config.Listen, err)
	}
	s.logger.Info("dashboard listening", "address", listener.Addr().String(), "url", "http://"+listener.Addr().String())
	errCh := make(chan error, 1)
	go func() { errCh <- s.server.Serve(listener) }()
	select {
	case err := <-errCh:
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return err
	case <-ctx.Done():
	}
	shutdownCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	if err := s.server.Shutdown(shutdownCtx); err != nil {
		s.server.Close()
		<-errCh
		return fmt.Errorf("dashboard shutdown: %w", err)
	}
	err = <-errCh
	if err != nil && !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}

func (s *Server) snapshot(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	if err := json.NewEncoder(w).Encode(BuildSnapshot(s.router, s.hub)); err != nil {
		s.logger.Debug("write dashboard snapshot", "error", err)
	}
}

func (s *Server) events(w http.ResponseWriter, r *http.Request) {
	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "streaming unsupported", http.StatusInternalServerError)
		return
	}
	stream, cancel, ok := s.hub.Subscribe()
	if !ok {
		http.Error(w, "event stream capacity reached", http.StatusServiceUnavailable)
		return
	}
	defer cancel()
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache, no-store")
	w.Header().Set("Connection", "keep-alive")
	w.WriteHeader(http.StatusOK)
	fmt.Fprint(w, ": connected\n\n")
	flusher.Flush()
	heartbeat := time.NewTicker(15 * time.Second)
	defer heartbeat.Stop()
	for {
		select {
		case event, open := <-stream:
			if !open {
				return
			}
			data, err := json.Marshal(event)
			if err != nil {
				continue
			}
			if _, err := fmt.Fprintf(w, "id: %d\nevent: update\ndata: %s\n\n", event.Sequence, data); err != nil {
				return
			}
			flusher.Flush()
		case <-heartbeat.C:
			if _, err := fmt.Fprint(w, ": heartbeat\n\n"); err != nil {
				return
			}
			flusher.Flush()
		case <-r.Context().Done():
			return
		}
	}
}

func (s *Server) metrics(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	snapshot := BuildSnapshot(s.router, s.hub)
	fmt.Fprintln(w, "# HELP faultgate_requests_per_second Recently completed requests per second.")
	fmt.Fprintln(w, "# TYPE faultgate_requests_per_second gauge")
	fmt.Fprintf(w, "faultgate_requests_per_second %s\n", strconv.FormatFloat(snapshot.Summary.RequestsPerSecond, 'g', -1, 64))
	fmt.Fprintln(w, "# HELP faultgate_error_ratio Ratio of recent completed requests with a 5xx or transport failure.")
	fmt.Fprintln(w, "# TYPE faultgate_error_ratio gauge")
	fmt.Fprintf(w, "faultgate_error_ratio %s\n", strconv.FormatFloat(snapshot.Summary.ErrorRate, 'g', -1, 64))
	fmt.Fprintln(w, "# HELP faultgate_observability_dropped_events_total Event notifications dropped for slow dashboard subscribers.")
	fmt.Fprintln(w, "# TYPE faultgate_observability_dropped_events_total counter")
	fmt.Fprintf(w, "faultgate_observability_dropped_events_total %d\n", snapshot.Summary.DroppedEvents)
	fmt.Fprintln(w, "# HELP faultgate_route_requests_total Requests accepted by a route.")
	fmt.Fprintln(w, "# TYPE faultgate_route_requests_total counter")
	for _, route := range s.router.Routes() {
		stats := route.Stats()
		label := prometheusLabel(route.Name)
		fmt.Fprintf(w, "faultgate_route_requests_total{route=\"%s\"} %d\n", label, stats.Requests)
		fmt.Fprintf(w, "faultgate_route_active_requests{route=\"%s\"} %d\n", label, stats.ActiveRequests)
		fmt.Fprintf(w, "faultgate_route_failures_total{route=\"%s\"} %d\n", label, stats.Failures)
		fmt.Fprintf(w, "faultgate_route_latency_seconds_sum{route=\"%s\"} %s\n", label, strconv.FormatFloat(stats.TotalLatency.Seconds(), 'g', -1, 64))
		fmt.Fprintf(w, "faultgate_route_latency_seconds_count{route=\"%s\"} %d\n", label, stats.Successes+stats.Failures)
		fmt.Fprintf(w, "faultgate_route_retries_total{route=\"%s\"} %d\n", label, stats.Retries)
		fmt.Fprintf(w, "faultgate_route_rate_limited_total{route=\"%s\"} %d\n", label, stats.RateLimited)
		fmt.Fprintf(w, "faultgate_route_fault_injections_total{route=\"%s\"} %d\n", label, stats.FaultInjected)
		fmt.Fprintf(w, "faultgate_route_shadow_requests_total{route=\"%s\"} %d\n", label, stats.Shadowed)
		if route.Shadow != nil {
			fmt.Fprintf(w, "faultgate_route_shadow_dropped_total{route=\"%s\"} %d\n", label, route.Shadow.Dropped())
		}
		for _, upstream := range route.Upstreams {
			state := upstream.Snapshot()
			upstreamLabel := prometheusLabel(state.Name)
			healthy := 0
			if state.Healthy {
				healthy = 1
			}
			fmt.Fprintf(w, "faultgate_upstream_healthy{route=\"%s\",upstream=\"%s\"} %d\n", label, upstreamLabel, healthy)
			fmt.Fprintf(w, "faultgate_upstream_circuit_state{route=\"%s\",upstream=\"%s\",state=\"%s\"} 1\n", label, upstreamLabel, prometheusLabel(state.CircuitState))
			fmt.Fprintf(w, "faultgate_upstream_requests_total{route=\"%s\",upstream=\"%s\"} %d\n", label, upstreamLabel, state.Requests)
			fmt.Fprintf(w, "faultgate_upstream_active_requests{route=\"%s\",upstream=\"%s\"} %d\n", label, upstreamLabel, state.ActiveRequests)
			fmt.Fprintf(w, "faultgate_upstream_failures_total{route=\"%s\",upstream=\"%s\"} %d\n", label, upstreamLabel, state.Failures)
		}
	}
}

func securityHeaders(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Security-Policy", "default-src 'self'; connect-src 'self'; script-src 'self'; style-src 'self'; img-src 'self' data:")
		w.Header().Set("Referrer-Policy", "no-referrer")
		w.Header().Set("X-Content-Type-Options", "nosniff")
		w.Header().Set("X-Frame-Options", "DENY")
		next.ServeHTTP(w, r)
	})
}

func prometheusLabel(value string) string {
	value = strings.ReplaceAll(value, "\\", "\\\\")
	value = strings.ReplaceAll(value, "\r", "\\n")
	value = strings.ReplaceAll(value, "\n", "\\n")
	return strings.ReplaceAll(value, "\"", "\\\"")
}
