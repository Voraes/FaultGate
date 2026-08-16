package ratelimit

import (
	"sync"
	"time"
)

type Bucket struct {
	mu       sync.Mutex
	capacity float64
	tokens   float64
	perNano  float64
	last     time.Time
	now      func() time.Time
}

func New(requests int, window time.Duration, burst int) *Bucket {
	return newWithClock(requests, window, burst, time.Now)
}

func newWithClock(requests int, window time.Duration, burst int, now func() time.Time) *Bucket {
	current := now()
	return &Bucket{capacity: float64(burst), tokens: float64(burst), perNano: float64(requests) / float64(window), last: current, now: now}
}

func (b *Bucket) Allow() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	now := b.now()
	if elapsed := now.Sub(b.last); elapsed > 0 {
		b.tokens += float64(elapsed) * b.perNano
		if b.tokens > b.capacity {
			b.tokens = b.capacity
		}
		b.last = now
	}
	if b.tokens < 1 {
		return false
	}
	b.tokens--
	return true
}
