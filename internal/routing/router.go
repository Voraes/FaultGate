package routing

import (
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"sync/atomic"
	"time"

	"github.com/faultgate/faultgate/internal/balancer"
	"github.com/faultgate/faultgate/internal/circuitbreaker"
	"github.com/faultgate/faultgate/internal/config"
	"github.com/faultgate/faultgate/internal/fault"
	"github.com/faultgate/faultgate/internal/ratelimit"
	"github.com/faultgate/faultgate/internal/retry"
	"github.com/faultgate/faultgate/internal/shadow"
)

type Stats struct {
	Requests       uint64        `json:"requests"`
	ActiveRequests int64         `json:"activeRequests"`
	Successes      uint64        `json:"successes"`
	Failures       uint64        `json:"failures"`
	TotalLatency   time.Duration `json:"totalLatency"`
	Retries        uint64        `json:"retries"`
	RateLimited    uint64        `json:"rateLimited"`
	FaultInjected  uint64        `json:"faultInjected"`
	Shadowed       uint64        `json:"shadowed"`
}

type counters struct {
	requests      atomic.Uint64
	active        atomic.Int64
	successes     atomic.Uint64
	failures      atomic.Uint64
	latencyNanos  atomic.Uint64
	retries       atomic.Uint64
	rateLimited   atomic.Uint64
	faultInjected atomic.Uint64
	shadowed      atomic.Uint64
}

func (c *counters) start() { c.requests.Add(1); c.active.Add(1) }
func (c *counters) finish(success bool, latency time.Duration) {
	c.active.Add(-1)
	if success {
		c.successes.Add(1)
	} else {
		c.failures.Add(1)
	}
	if latency > 0 {
		c.latencyNanos.Add(uint64(latency))
	}
}
func (c *counters) snapshot() Stats {
	return Stats{
		Requests: c.requests.Load(), ActiveRequests: c.active.Load(),
		Successes: c.successes.Load(), Failures: c.failures.Load(),
		TotalLatency: time.Duration(c.latencyNanos.Load()), Retries: c.retries.Load(),
		RateLimited:   c.rateLimited.Load(),
		FaultInjected: c.faultInjected.Load(), Shadowed: c.shadowed.Load(),
	}
}

type Route struct {
	Name           string
	Path           string
	PathPrefix     string
	StripPrefix    string
	Methods        map[string]struct{}
	Balancer       balancer.Balancer
	Upstreams      []*balancer.Upstream
	Strategy       string
	RequestTimeout time.Duration
	Retry          retry.Policy
	MaxBodyBytes   int64
	Limiter        *ratelimit.Bucket
	HealthCheck    config.HealthCheck
	Fault          *fault.Engine
	Shadow         *shadow.Dispatcher
	metrics        counters
}

func (r *Route) Matches(req *http.Request) bool {
	if len(r.Methods) > 0 {
		if _, ok := r.Methods[req.Method]; !ok {
			return false
		}
	}
	if r.Path != "" {
		return req.URL.Path == r.Path
	}
	return pathPrefixMatch(req.URL.Path, r.PathPrefix)
}

func pathPrefixMatch(path, prefix string) bool {
	if prefix == "/" {
		return strings.HasPrefix(path, "/")
	}
	return path == prefix || strings.HasPrefix(path, strings.TrimSuffix(prefix, "/")+"/")
}

func (r *Route) RewritePath(path string) string {
	return rewritePath(path, r.StripPrefix)
}

func (r *Route) RewriteRawPath(rawPath string) string {
	if rawPath == "" {
		return ""
	}
	escapedPrefix := (&url.URL{Path: r.StripPrefix}).EscapedPath()
	return rewritePath(rawPath, escapedPrefix)
}

func rewritePath(path, prefix string) string {
	if prefix == "" || !pathPrefixMatch(path, prefix) {
		return path
	}
	result := strings.TrimPrefix(path, strings.TrimSuffix(prefix, "/"))
	if result == "" {
		return "/"
	}
	if result[0] != '/' {
		return "/" + result
	}
	return result
}

func (r *Route) StartRequest() { r.metrics.start() }
func (r *Route) FinishRequest(success bool, latency time.Duration) {
	r.metrics.finish(success, latency)
}
func (r *Route) Stats() Stats       { return r.metrics.snapshot() }
func (r *Route) RecordRetry()       { r.metrics.retries.Add(1) }
func (r *Route) RecordRateLimited() { r.metrics.rateLimited.Add(1) }
func (r *Route) RecordFault()       { r.metrics.faultInjected.Add(1) }
func (r *Route) RecordShadow()      { r.metrics.shadowed.Add(1) }

type Router struct{ routes []*Route }

func New(routeConfigs []config.Route) (*Router, error) {
	router := &Router{routes: make([]*Route, 0, len(routeConfigs))}
	for _, rc := range routeConfigs {
		route := &Route{
			Name: rc.Name, Path: rc.Match.Path, PathPrefix: rc.Match.PathPrefix,
			StripPrefix: rc.Rewrite.StripPrefix, Strategy: rc.LoadBalancing.Strategy,
			Methods:        make(map[string]struct{}, len(rc.Match.Methods)),
			RequestTimeout: rc.Timeout.Request,
			Retry:          retry.Policy{Attempts: rc.Retry.Attempts, Backoff: rc.Retry.Backoff, InitialDelay: rc.Retry.InitialDelay, MaxDelay: rc.Retry.MaxDelay, Jitter: rc.Retry.Jitter, RetryUnsafe: rc.Retry.RetryUnsafe},
			MaxBodyBytes:   rc.Retry.MaxBodyBytes, HealthCheck: rc.HealthCheck,
		}
		for _, method := range rc.Match.Methods {
			route.Methods[method] = struct{}{}
		}
		for _, uc := range rc.Upstreams {
			target, err := url.Parse(uc.URL)
			if err != nil {
				return nil, fmt.Errorf("route %q upstream %q: %w", rc.Name, uc.Name, err)
			}
			route.Upstreams = append(route.Upstreams, balancer.NewUpstream(uc.Name, target, uc.Weight))
		}
		if rc.CircuitBreaker.Enabled {
			for _, upstream := range route.Upstreams {
				upstream.SetGate(circuitbreaker.New(rc.CircuitBreaker.FailureThreshold, rc.CircuitBreaker.OpenDuration, rc.CircuitBreaker.HalfOpenProbes))
			}
		}
		if rc.RateLimit.Enabled {
			route.Limiter = ratelimit.New(rc.RateLimit.Requests, rc.RateLimit.Window, rc.RateLimit.Burst)
		}
		if rc.Fault.Enabled {
			route.Fault = fault.New(rc.Fault)
		}
		if rc.Shadow.Enabled {
			dispatcher, err := shadow.New(rc.Shadow)
			if err != nil {
				return nil, fmt.Errorf("route %q shadow: %w", rc.Name, err)
			}
			route.Shadow = dispatcher
		}
		switch rc.LoadBalancing.Strategy {
		case "round-robin":
			route.Balancer = balancer.NewRoundRobin(route.Upstreams)
		case "random":
			route.Balancer = balancer.NewRandom(route.Upstreams)
		case "least-connections":
			route.Balancer = balancer.NewLeastConnections(route.Upstreams)
		case "weighted-round-robin":
			route.Balancer = balancer.NewSmoothWeighted(route.Upstreams)
		default:
			return nil, fmt.Errorf("route %q: unsupported strategy %q", rc.Name, rc.LoadBalancing.Strategy)
		}
		router.routes = append(router.routes, route)
	}
	return router, nil
}

func (r *Router) Match(req *http.Request) *Route {
	for _, route := range r.routes {
		if route.Matches(req) {
			return route
		}
	}
	return nil
}

func (r *Router) Routes() []*Route { return r.routes }
