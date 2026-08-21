package observe

import (
	"errors"
	"sync"
	"sync/atomic"
	"time"
)

const (
	RequestStarted     = "request_started"
	BackendSelected    = "backend_selected"
	AttemptCompleted   = "attempt_completed"
	RetryAttempted     = "retry_attempted"
	RateLimitPassed    = "rate_limit_passed"
	RequestRateLimited = "request_rate_limited"
	EligibilityChecked = "eligibility_checked"
	CircuitChanged     = "circuit_changed"
	HealthChanged      = "health_changed"
	FaultInjected      = "fault_injected"
	ShadowStarted      = "shadow_started"
	ShadowCompared     = "shadow_compared"
	RequestCompleted   = "request_completed"
)

const (
	maxSubscribers  = 32
	subscriberDepth = 64
	rateBucketCount = 60
)

type rateBucket struct {
	second    int64
	completed uint64
	errors    uint64
	routes    map[string]uint64
	upstreams map[string]uint64
}

type Rates struct {
	Seconds   float64
	Completed uint64
	Errors    uint64
	Routes    map[string]uint64
	Upstreams map[string]uint64
}

type ShadowComparison struct {
	PrimaryStatus  int     `json:"primaryStatus"`
	ShadowStatus   int     `json:"shadowStatus"`
	PrimaryMS      float64 `json:"primaryMs"`
	ShadowMS       float64 `json:"shadowMs"`
	StatusMatch    bool    `json:"statusMatch"`
	BodyHashMatch  *bool   `json:"bodyHashMatch,omitempty"`
	HeadersMatched bool    `json:"headersMatched"`
	Error          string  `json:"error,omitempty"`
}

type Event struct {
	Sequence   uint64            `json:"sequence"`
	Timestamp  time.Time         `json:"timestamp"`
	Type       string            `json:"type"`
	RequestID  uint64            `json:"requestId,omitempty"`
	Route      string            `json:"route,omitempty"`
	Method     string            `json:"method,omitempty"`
	Path       string            `json:"path,omitempty"`
	Upstream   string            `json:"upstream,omitempty"`
	Attempt    int               `json:"attempt,omitempty"`
	Status     int               `json:"status,omitempty"`
	DurationMS float64           `json:"durationMs,omitempty"`
	Detail     string            `json:"detail,omitempty"`
	From       string            `json:"from,omitempty"`
	To         string            `json:"to,omitempty"`
	Shadow     *ShadowComparison `json:"shadow,omitempty"`
}

type Hub struct {
	capacity int
	started  time.Time
	nextID   atomic.Uint64
	nextSeq  atomic.Uint64
	dropped  atomic.Uint64

	mu          sync.RWMutex
	events      []Event
	eventStart  int
	eventCount  int
	rates       [rateBucketCount]rateBucket
	subscribers map[uint64]chan Event
	nextSub     uint64
	closed      bool
}

func New(capacity int) (*Hub, error) {
	if capacity < 100 || capacity > 10_000 {
		return nil, errors.New("event capacity must be between 100 and 10000")
	}
	return &Hub{capacity: capacity, started: time.Now(), events: make([]Event, capacity), subscribers: make(map[uint64]chan Event)}, nil
}

func (h *Hub) NewRequestID() uint64 { return h.nextID.Add(1) }

func (h *Hub) StartedAt() time.Time { return h.started }

func (h *Hub) Dropped() uint64 { return h.dropped.Load() }

func (h *Hub) Publish(event Event) {
	if event.Timestamp.IsZero() {
		event.Timestamp = time.Now().UTC()
	}
	event.Sequence = h.nextSeq.Add(1)
	h.mu.Lock()
	if h.closed {
		h.mu.Unlock()
		return
	}
	if h.eventCount == h.capacity {
		h.events[h.eventStart] = event
		h.eventStart = (h.eventStart + 1) % h.capacity
	} else {
		index := (h.eventStart + h.eventCount) % h.capacity
		h.events[index] = event
		h.eventCount++
	}
	h.recordRate(event)
	for _, subscriber := range h.subscribers {
		select {
		case subscriber <- event:
		default:
			h.dropped.Add(1)
		}
	}
	h.mu.Unlock()
}

func (h *Hub) Rates(now time.Time, window time.Duration) Rates {
	if window <= 0 || window > rateBucketCount*time.Second {
		window = rateBucketCount * time.Second
	}
	elapsed := now.Sub(h.started).Seconds()
	seconds := window.Seconds()
	if elapsed < seconds {
		seconds = elapsed
	}
	if seconds < 1 {
		seconds = 1
	}
	cutoff := now.Add(-window).Unix()
	result := Rates{Seconds: seconds, Routes: make(map[string]uint64), Upstreams: make(map[string]uint64)}
	h.mu.RLock()
	defer h.mu.RUnlock()
	for i := range h.rates {
		bucket := &h.rates[i]
		if bucket.second <= cutoff {
			continue
		}
		result.Completed += bucket.completed
		result.Errors += bucket.errors
		for route, count := range bucket.routes {
			result.Routes[route] += count
		}
		for upstream, count := range bucket.upstreams {
			result.Upstreams[upstream] += count
		}
	}
	return result
}

func (h *Hub) recordRate(event Event) {
	if event.Type != RequestCompleted && event.Type != AttemptCompleted {
		return
	}
	second := event.Timestamp.Unix()
	bucket := &h.rates[second%rateBucketCount]
	if bucket.second != second {
		*bucket = rateBucket{second: second, routes: make(map[string]uint64), upstreams: make(map[string]uint64)}
	}
	if event.Type == RequestCompleted {
		bucket.completed++
		bucket.routes[event.Route]++
		if event.Status >= 500 || event.Status == 0 {
			bucket.errors++
		}
		return
	}
	bucket.upstreams[event.Route+"\x00"+event.Upstream]++
}

func (h *Hub) Events(limit int) []Event {
	h.mu.RLock()
	defer h.mu.RUnlock()
	if limit <= 0 || limit > h.eventCount {
		limit = h.eventCount
	}
	result := make([]Event, limit)
	start := (h.eventStart + h.eventCount - limit) % h.capacity
	for i := range result {
		result[i] = h.events[(start+i)%h.capacity]
	}
	return result
}

func (h *Hub) Subscribe() (<-chan Event, func(), bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed || len(h.subscribers) >= maxSubscribers {
		return nil, func() {}, false
	}
	h.nextSub++
	id := h.nextSub
	stream := make(chan Event, subscriberDepth)
	h.subscribers[id] = stream
	var once sync.Once
	cancel := func() {
		once.Do(func() {
			h.mu.Lock()
			if existing, ok := h.subscribers[id]; ok {
				delete(h.subscribers, id)
				close(existing)
			}
			h.mu.Unlock()
		})
	}
	return stream, cancel, true
}

func (h *Hub) Close() {
	h.mu.Lock()
	if h.closed {
		h.mu.Unlock()
		return
	}
	h.closed = true
	for id, subscriber := range h.subscribers {
		delete(h.subscribers, id)
		close(subscriber)
	}
	h.mu.Unlock()
}
