package dashboard

import (
	"math"
	"sort"
	"time"

	"github.com/faultgate/faultgate/internal/observe"
	"github.com/faultgate/faultgate/internal/routing"
)

const rateWindow = 10 * time.Second

type Snapshot struct {
	GeneratedAt time.Time       `json:"generatedAt"`
	Uptime      float64         `json:"uptimeSeconds"`
	Summary     Summary         `json:"summary"`
	Routes      []RouteView     `json:"routes"`
	Events      []observe.Event `json:"events"`
}

type Summary struct {
	RequestsPerSecond float64 `json:"requestsPerSecond"`
	ActiveRequests    int64   `json:"activeRequests"`
	P50MS             float64 `json:"p50Ms"`
	P95MS             float64 `json:"p95Ms"`
	P99MS             float64 `json:"p99Ms"`
	ErrorRate         float64 `json:"errorRate"`
	Requests          uint64  `json:"requests"`
	Retries           uint64  `json:"retries"`
	RateLimited       uint64  `json:"rateLimited"`
	FaultInjections   uint64  `json:"faultInjections"`
	ShadowRequests    uint64  `json:"shadowRequests"`
	DroppedEvents     uint64  `json:"droppedEvents"`
}

type RouteView struct {
	Name              string         `json:"name"`
	Strategy          string         `json:"strategy"`
	RequestsPerSecond float64        `json:"requestsPerSecond"`
	ActiveRequests    int64          `json:"activeRequests"`
	Requests          uint64         `json:"requests"`
	Failures          uint64         `json:"failures"`
	Retries           uint64         `json:"retries"`
	RateLimited       uint64         `json:"rateLimited"`
	FaultInjections   uint64         `json:"faultInjections"`
	ShadowRequests    uint64         `json:"shadowRequests"`
	P95MS             float64        `json:"p95Ms"`
	Upstreams         []UpstreamView `json:"upstreams"`
}

type UpstreamView struct {
	Name              string  `json:"name"`
	URL               string  `json:"url"`
	Healthy           bool    `json:"healthy"`
	CircuitState      string  `json:"circuitState"`
	RequestsPerSecond float64 `json:"requestsPerSecond"`
	Requests          uint64  `json:"requests"`
	ActiveRequests    int64   `json:"activeRequests"`
	Successes         uint64  `json:"successes"`
	Failures          uint64  `json:"failures"`
	P95MS             float64 `json:"p95Ms"`
	Distribution      float64 `json:"distribution"`
}

func BuildSnapshot(router *routing.Router, hub *observe.Hub) Snapshot {
	now := time.Now().UTC()
	uptime := now.Sub(hub.StartedAt())
	rates := hub.Rates(now, rateWindow)
	denominator := rates.Seconds
	events := hub.Events(250)
	allEvents := hub.Events(0)
	latencies := make([]float64, 0, len(allEvents))
	routeLatencies := make(map[string][]float64)
	upstreamLatencies := make(map[string][]float64)
	for _, event := range allEvents {
		switch event.Type {
		case observe.RequestCompleted:
			latencies = append(latencies, event.DurationMS)
			routeLatencies[event.Route] = append(routeLatencies[event.Route], event.DurationMS)
		case observe.AttemptCompleted:
			key := event.Route + "\x00" + event.Upstream
			upstreamLatencies[key] = append(upstreamLatencies[key], event.DurationMS)
		}
	}
	snapshot := Snapshot{GeneratedAt: now, Uptime: uptime.Seconds(), Events: events}
	snapshot.Summary.RequestsPerSecond = float64(rates.Completed) / denominator
	snapshot.Summary.P50MS = percentile(latencies, 0.50)
	snapshot.Summary.P95MS = percentile(latencies, 0.95)
	snapshot.Summary.P99MS = percentile(latencies, 0.99)
	snapshot.Summary.DroppedEvents = hub.Dropped()
	if rates.Completed > 0 {
		snapshot.Summary.ErrorRate = float64(rates.Errors) / float64(rates.Completed)
	}
	for _, route := range router.Routes() {
		stats := route.Stats()
		view := RouteView{
			Name: route.Name, Strategy: route.Strategy,
			RequestsPerSecond: float64(rates.Routes[route.Name]) / denominator,
			ActiveRequests:    stats.ActiveRequests, Requests: stats.Requests, Failures: stats.Failures,
			Retries: stats.Retries, RateLimited: stats.RateLimited,
			FaultInjections: stats.FaultInjected, ShadowRequests: stats.Shadowed,
			P95MS: percentile(routeLatencies[route.Name], 0.95),
		}
		var routeUpstreamRequests uint64
		for _, upstream := range route.Upstreams {
			routeUpstreamRequests += upstream.Snapshot().Requests
		}
		for _, upstream := range route.Upstreams {
			state := upstream.Snapshot()
			key := route.Name + "\x00" + state.Name
			upstreamView := UpstreamView{
				Name: state.Name, URL: state.URL, Healthy: state.Healthy, CircuitState: state.CircuitState,
				RequestsPerSecond: float64(rates.Upstreams[key]) / denominator,
				Requests:          state.Requests, ActiveRequests: state.ActiveRequests,
				Successes: state.Successes, Failures: state.Failures,
				P95MS: percentile(upstreamLatencies[key], 0.95),
			}
			if routeUpstreamRequests > 0 {
				upstreamView.Distribution = float64(state.Requests) / float64(routeUpstreamRequests)
			}
			view.Upstreams = append(view.Upstreams, upstreamView)
		}
		snapshot.Routes = append(snapshot.Routes, view)
		snapshot.Summary.ActiveRequests += stats.ActiveRequests
		snapshot.Summary.Requests += stats.Requests
		snapshot.Summary.Retries += stats.Retries
		snapshot.Summary.RateLimited += stats.RateLimited
		snapshot.Summary.FaultInjections += stats.FaultInjected
		snapshot.Summary.ShadowRequests += stats.Shadowed
	}
	return snapshot
}

func percentile(values []float64, quantile float64) float64 {
	if len(values) == 0 {
		return 0
	}
	ordered := append([]float64(nil), values...)
	sort.Float64s(ordered)
	index := int(math.Ceil(quantile*float64(len(ordered)))) - 1
	if index < 0 {
		index = 0
	}
	return ordered[index]
}
