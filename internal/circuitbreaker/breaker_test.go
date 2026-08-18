package circuitbreaker

import (
	"sync"
	"testing"
	"time"
)

func TestTransitions(t *testing.T) {
	now := time.Unix(0, 0)
	b := newWithClock(2, time.Second, 1, func() time.Time { return now })
	var transitions []string
	b.SetObserver(func(from, to string) { transitions = append(transitions, from+">"+to) })
	if !b.Allow() {
		t.Fatal("closed breaker rejected request")
	}
	b.Done(false)
	if b.State() != "closed" {
		t.Fatalf("state = %s", b.State())
	}
	if !b.Allow() {
		t.Fatal("closed breaker rejected second request")
	}
	b.Done(false)
	if b.State() != "open" || b.Allow() {
		t.Fatalf("open breaker state=%s allow=%v", b.State(), b.Allow())
	}
	now = now.Add(time.Second)
	if !b.Allow() || b.State() != "half-open" {
		t.Fatalf("half-open state=%s", b.State())
	}
	if b.Allow() {
		t.Fatal("half-open probe limit was not enforced")
	}
	b.Done(true)
	if b.State() != "closed" {
		t.Fatalf("state after probe = %s", b.State())
	}
	if got := len(transitions); got != 3 || transitions[0] != "closed>open" || transitions[1] != "open>half-open" || transitions[2] != "half-open>closed" {
		t.Fatalf("transitions=%v", transitions)
	}
}

func TestHalfOpenFailureReopens(t *testing.T) {
	now := time.Unix(0, 0)
	b := newWithClock(1, time.Second, 2, func() time.Time { return now })
	b.Allow()
	b.Done(false)
	now = now.Add(time.Second)
	if !b.Allow() {
		t.Fatal("probe rejected")
	}
	b.Done(false)
	if b.State() != "open" {
		t.Fatalf("state = %s", b.State())
	}
}

func TestConcurrentAccess(t *testing.T) {
	b := New(20, time.Millisecond, 2)
	var wg sync.WaitGroup
	for i := 0; i < 32; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for j := 0; j < 1000; j++ {
				if b.Available() && b.Allow() {
					b.Done((id+j)%7 != 0)
				}
				_ = b.State()
			}
		}(i)
	}
	wg.Wait()
}
