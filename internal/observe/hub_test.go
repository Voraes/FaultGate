package observe

import (
	"testing"
	"time"
)

func TestHubIsBoundedAndCopiesEvents(t *testing.T) {
	hub, err := New(100)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 120; i++ {
		hub.Publish(Event{Type: RequestCompleted, Status: i})
	}
	events := hub.Events(0)
	if len(events) != 100 || events[0].Status != 20 || events[99].Status != 119 {
		t.Fatalf("unexpected bounded events: len=%d first=%d last=%d", len(events), events[0].Status, events[99].Status)
	}
	events[0].Status = -1
	if hub.Events(1)[0].Status != 119 {
		t.Fatal("Events returned aliased storage")
	}
}

func TestHubSubscriptionDoesNotBlockPublish(t *testing.T) {
	hub, _ := New(100)
	stream, cancel, ok := hub.Subscribe()
	if !ok {
		t.Fatal("subscription refused")
	}
	defer cancel()
	for i := 0; i < subscriberDepth+20; i++ {
		hub.Publish(Event{Type: RequestStarted})
	}
	if len(stream) != subscriberDepth {
		t.Fatalf("subscriber buffer=%d", len(stream))
	}
}

func TestHubCloseClosesSubscribers(t *testing.T) {
	hub, _ := New(100)
	stream, _, _ := hub.Subscribe()
	hub.Close()
	if _, open := <-stream; open {
		t.Fatal("subscriber remained open")
	}
	if _, _, ok := hub.Subscribe(); ok {
		t.Fatal("closed hub accepted subscriber")
	}
}

func TestRatesAreIndependentFromEventRingCapacity(t *testing.T) {
	hub, _ := New(100)
	now := time.Now().UTC()
	for i := 0; i < 250; i++ {
		hub.Publish(Event{Timestamp: now, Type: RequestCompleted, Route: "api", Status: 200})
		hub.Publish(Event{Timestamp: now, Type: AttemptCompleted, Route: "api", Upstream: "one", Status: 200})
	}
	rates := hub.Rates(now, 10*time.Second)
	if rates.Completed != 250 || rates.Routes["api"] != 250 || rates.Upstreams["api\x00one"] != 250 {
		t.Fatalf("rates=%+v", rates)
	}
	if len(hub.Events(0)) != 100 {
		t.Fatalf("event ring length=%d", len(hub.Events(0)))
	}
}
