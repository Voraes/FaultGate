package balancer

import (
	"errors"
	"math/rand/v2"
	"net/url"
	"sync"
	"sync/atomic"
	"time"
)

var ErrNoUpstream = errors.New("no healthy upstream available")

type Snapshot struct {
	Name           string        `json:"name"`
	URL            string        `json:"url"`
	Healthy        bool          `json:"healthy"`
	Requests       uint64        `json:"requests"`
	ActiveRequests int64         `json:"activeRequests"`
	Successes      uint64        `json:"successes"`
	Failures       uint64        `json:"failures"`
	TotalLatency   time.Duration `json:"totalLatency"`
	CircuitState   string        `json:"circuitState"`
}

type Gate interface {
	Available() bool
	Allow() bool
	Done(success bool)
	State() string
}

type Upstream struct {
	Name   string
	URL    *url.URL
	Weight int

	healthy      atomic.Bool
	requests     atomic.Uint64
	active       atomic.Int64
	successes    atomic.Uint64
	failures     atomic.Uint64
	latencyNanos atomic.Uint64
	gate         Gate
}

func NewUpstream(name string, target *url.URL, weight int) *Upstream {
	u := &Upstream{Name: name, URL: target, Weight: weight}
	u.healthy.Store(true)
	return u
}

func (u *Upstream) Healthy() bool { return u.healthy.Load() }

func (u *Upstream) SetHealthy(healthy bool) { u.healthy.Store(healthy) }

func (u *Upstream) SetGate(gate Gate) { u.gate = gate }

func (u *Upstream) ObserveCircuit(observer func(from, to string)) {
	if gate, ok := u.gate.(interface{ SetObserver(func(string, string)) }); ok {
		gate.SetObserver(observer)
	}
}

func (u *Upstream) Eligible() bool {
	return u.Healthy() && (u.gate == nil || u.gate.Available())
}

func (u *Upstream) acquire() bool {
	if !u.Healthy() || (u.gate != nil && !u.gate.Allow()) {
		return false
	}
	u.requests.Add(1)
	u.active.Add(1)
	return true
}

func (u *Upstream) Release(success bool, latency time.Duration) {
	u.active.Add(-1)
	if success {
		u.successes.Add(1)
	} else {
		u.failures.Add(1)
	}
	if latency > 0 {
		u.latencyNanos.Add(uint64(latency))
	}
	if u.gate != nil {
		u.gate.Done(success)
	}
}

func (u *Upstream) Active() int64 { return u.active.Load() }

func (u *Upstream) Snapshot() Snapshot {
	snapshot := Snapshot{
		Name: u.Name, URL: u.URL.String(), Healthy: u.Healthy(),
		Requests: u.requests.Load(), ActiveRequests: u.active.Load(),
		Successes: u.successes.Load(), Failures: u.failures.Load(),
		TotalLatency: time.Duration(u.latencyNanos.Load()),
	}
	if u.gate != nil {
		snapshot.CircuitState = u.gate.State()
	} else {
		snapshot.CircuitState = "disabled"
	}
	return snapshot
}

type Balancer interface {
	Pick() (*Upstream, error)
}

type roundRobin struct {
	upstreams []*Upstream
	next      atomic.Uint64
}

func NewRoundRobin(upstreams []*Upstream) Balancer {
	return &roundRobin{upstreams: upstreams}
}

func (b *roundRobin) Pick() (*Upstream, error) {
	n := uint64(len(b.upstreams))
	if n == 0 {
		return nil, ErrNoUpstream
	}
	for {
		start := b.next.Load()
		var selected *Upstream
		var selectedIndex uint64
		for i := uint64(0); i < n; i++ {
			index := (start + i) % n
			u := b.upstreams[index]
			if u.Eligible() {
				selected = u
				selectedIndex = index
				break
			}
		}
		if selected == nil {
			return nil, ErrNoUpstream
		}
		if b.next.CompareAndSwap(start, (selectedIndex+1)%n) {
			if selected.acquire() {
				return selected, nil
			}
		}
	}
}

type random struct{ upstreams []*Upstream }

func NewRandom(upstreams []*Upstream) Balancer { return &random{upstreams: upstreams} }

func (b *random) Pick() (*Upstream, error) {
	if len(b.upstreams) == 0 {
		return nil, ErrNoUpstream
	}
	for attempts := 0; attempts <= len(b.upstreams); attempts++ {
		var selected *Upstream
		healthy := 0
		for _, upstream := range b.upstreams {
			if upstream.Eligible() {
				healthy++
				if rand.IntN(healthy) == 0 {
					selected = upstream
				}
			}
		}
		if selected == nil {
			return nil, ErrNoUpstream
		}
		if selected.acquire() {
			return selected, nil
		}
	}
	return nil, ErrNoUpstream
}

type leastConnections struct {
	mu        sync.Mutex
	upstreams []*Upstream
	tie       uint64
}

func NewLeastConnections(upstreams []*Upstream) Balancer {
	return &leastConnections{upstreams: upstreams}
}

func (b *leastConnections) Pick() (*Upstream, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if len(b.upstreams) == 0 {
		return nil, ErrNoUpstream
	}
	for attempts := 0; attempts <= len(b.upstreams); attempts++ {
		start := int(b.tie % uint64(len(b.upstreams)))
		var selected *Upstream
		for i := range b.upstreams {
			u := b.upstreams[(start+i)%len(b.upstreams)]
			if !u.Eligible() {
				continue
			}
			if selected == nil || u.Active() < selected.Active() {
				selected = u
			}
		}
		if selected == nil {
			return nil, ErrNoUpstream
		}
		b.tie++
		if selected.acquire() {
			return selected, nil
		}
	}
	return nil, ErrNoUpstream
}

type weightedNode struct {
	upstream *Upstream
	current  int64
}

type smoothWeighted struct {
	mu    sync.Mutex
	nodes []weightedNode
}

func NewSmoothWeighted(upstreams []*Upstream) Balancer {
	nodes := make([]weightedNode, len(upstreams))
	for i, upstream := range upstreams {
		nodes[i].upstream = upstream
	}
	return &smoothWeighted{nodes: nodes}
}

func (b *smoothWeighted) Pick() (*Upstream, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	for attempts := 0; attempts <= len(b.nodes); attempts++ {
		var selected *weightedNode
		var total int64
		for i := range b.nodes {
			node := &b.nodes[i]
			if !node.upstream.Eligible() {
				node.current = 0
				continue
			}
			weight := int64(node.upstream.Weight)
			node.current += weight
			total += weight
			if selected == nil || node.current > selected.current {
				selected = node
			}
		}
		if selected == nil {
			return nil, ErrNoUpstream
		}
		selected.current -= total
		if selected.upstream.acquire() {
			return selected.upstream, nil
		}
	}
	return nil, ErrNoUpstream
}
