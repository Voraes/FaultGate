package health

import (
	"context"
	"io"
	"log/slog"
	"net"
	"net/http"
	"sync"
	"time"

	"github.com/faultgate/faultgate/internal/balancer"
	"github.com/faultgate/faultgate/internal/config"
	"github.com/faultgate/faultgate/internal/routing"
)

type target struct {
	routeName string
	upstream  *balancer.Upstream
	config    config.HealthCheck
}

type Manager struct {
	targets   []target
	client    *http.Client
	transport *http.Transport
	logger    *slog.Logger
	observer  func(route, upstream string, healthy bool)

	mu      sync.Mutex
	cancel  context.CancelFunc
	started bool
	wg      sync.WaitGroup
}

func New(routes []*routing.Route, connectTimeout time.Duration, logger *slog.Logger, observers ...func(route, upstream string, healthy bool)) *Manager {
	var targets []target
	for _, route := range routes {
		if !route.HealthCheck.Enabled {
			continue
		}
		for _, upstream := range route.Upstreams {
			targets = append(targets, target{routeName: route.Name, upstream: upstream, config: route.HealthCheck})
		}
	}
	transport := &http.Transport{
		Proxy:             http.ProxyFromEnvironment,
		DialContext:       (&net.Dialer{Timeout: connectTimeout, KeepAlive: 30 * time.Second}).DialContext,
		ForceAttemptHTTP2: true, MaxIdleConns: 32, MaxIdleConnsPerHost: 2,
		IdleConnTimeout: 30 * time.Second, TLSHandshakeTimeout: 5 * time.Second,
	}
	manager := &Manager{
		targets: targets, transport: transport, logger: logger,
		client: &http.Client{Transport: transport, CheckRedirect: func(_ *http.Request, _ []*http.Request) error { return http.ErrUseLastResponse }},
	}
	if len(observers) > 0 {
		manager.observer = observers[0]
	}
	return manager
}

func (m *Manager) Start(parent context.Context) {
	m.mu.Lock()
	if m.started {
		m.mu.Unlock()
		return
	}
	ctx, cancel := context.WithCancel(parent)
	m.cancel = cancel
	m.started = true
	for _, item := range m.targets {
		m.wg.Add(1)
		go m.run(ctx, item)
	}
	m.mu.Unlock()
}

func (m *Manager) Close() {
	m.mu.Lock()
	if !m.started {
		m.mu.Unlock()
		m.transport.CloseIdleConnections()
		return
	}
	cancel := m.cancel
	m.mu.Unlock()
	cancel()
	m.wg.Wait()
	m.transport.CloseIdleConnections()
}

func (m *Manager) run(ctx context.Context, item target) {
	defer m.wg.Done()
	ticker := time.NewTicker(item.config.Interval)
	defer ticker.Stop()
	healthySuccesses, unhealthyFailures := 0, 0
	for {
		healthy := m.check(ctx, item)
		if healthy {
			unhealthyFailures = 0
			if healthySuccesses < item.config.HealthyThreshold {
				healthySuccesses++
			}
			if !item.upstream.Healthy() && healthySuccesses >= item.config.HealthyThreshold {
				item.upstream.SetHealthy(true)
				m.logger.Info("upstream recovered", "route", item.routeName, "upstream", item.upstream.Name)
				if m.observer != nil {
					m.observer(item.routeName, item.upstream.Name, true)
				}
			}
		} else if ctx.Err() == nil {
			healthySuccesses = 0
			if unhealthyFailures < item.config.UnhealthyThreshold {
				unhealthyFailures++
			}
			if item.upstream.Healthy() && unhealthyFailures >= item.config.UnhealthyThreshold {
				item.upstream.SetHealthy(false)
				m.logger.Warn("upstream became unhealthy", "route", item.routeName, "upstream", item.upstream.Name)
				if m.observer != nil {
					m.observer(item.routeName, item.upstream.Name, false)
				}
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (m *Manager) check(parent context.Context, item target) bool {
	ctx, cancel := context.WithTimeout(parent, item.config.Timeout)
	defer cancel()
	targetURL := *item.upstream.URL
	targetURL.Path, targetURL.RawPath, targetURL.RawQuery, targetURL.Fragment = item.config.Path, "", "", ""
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, targetURL.String(), nil)
	if err != nil {
		return false
	}
	req.Header.Set("User-Agent", "FaultGate-HealthCheck/1")
	resp, err := m.client.Do(req)
	if err != nil {
		return false
	}
	io.Copy(io.Discard, io.LimitReader(resp.Body, 4<<10))
	resp.Body.Close()
	return resp.StatusCode >= 200 && resp.StatusCode < 400
}
