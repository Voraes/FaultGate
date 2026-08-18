package circuitbreaker

import (
	"sync"
	"time"
)

type State uint8

const (
	Closed State = iota
	Open
	HalfOpen
)

func (s State) String() string {
	switch s {
	case Open:
		return "open"
	case HalfOpen:
		return "half-open"
	default:
		return "closed"
	}
}

type Breaker struct {
	mu               sync.Mutex
	failureThreshold int
	openDuration     time.Duration
	halfOpenLimit    int
	now              func() time.Time

	state             State
	failures          int
	openedAt          time.Time
	halfOpenActive    int
	halfOpenSuccesses int
	observer          func(from, to string)
}

func New(failureThreshold int, openDuration time.Duration, halfOpenLimit int) *Breaker {
	return newWithClock(failureThreshold, openDuration, halfOpenLimit, time.Now)
}

func newWithClock(failureThreshold int, openDuration time.Duration, halfOpenLimit int, now func() time.Time) *Breaker {
	return &Breaker{failureThreshold: failureThreshold, openDuration: openDuration, halfOpenLimit: halfOpenLimit, now: now}
}

func (b *Breaker) Available() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.advance()
	return b.state == Closed || (b.state == HalfOpen && b.halfOpenActive < b.halfOpenLimit)
}

func (b *Breaker) Allow() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.advance()
	switch b.state {
	case Closed:
		return true
	case HalfOpen:
		if b.halfOpenActive >= b.halfOpenLimit {
			return false
		}
		b.halfOpenActive++
		return true
	default:
		return false
	}
}

func (b *Breaker) Done(success bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	switch b.state {
	case Closed:
		if success {
			b.failures = 0
			return
		}
		b.failures++
		if b.failures >= b.failureThreshold {
			b.open()
		}
	case HalfOpen:
		if b.halfOpenActive > 0 {
			b.halfOpenActive--
		}
		if !success {
			b.open()
			return
		}
		b.halfOpenSuccesses++
		if b.halfOpenActive == 0 {
			b.transition(Closed)
			b.failures = 0
			b.halfOpenSuccesses = 0
		}
	}
}

func (b *Breaker) SetObserver(observer func(from, to string)) {
	b.mu.Lock()
	b.observer = observer
	b.mu.Unlock()
}

func (b *Breaker) State() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.advance()
	return b.state.String()
}

func (b *Breaker) advance() {
	if b.state == Open && b.now().Sub(b.openedAt) >= b.openDuration {
		b.transition(HalfOpen)
		b.halfOpenActive = 0
		b.halfOpenSuccesses = 0
	}
}

func (b *Breaker) open() {
	b.transition(Open)
	b.openedAt = b.now()
	b.halfOpenActive = 0
	b.halfOpenSuccesses = 0
}

func (b *Breaker) transition(next State) {
	if b.state == next {
		return
	}
	previous := b.state
	b.state = next
	if b.observer != nil {
		b.observer(previous.String(), next.String())
	}
}
