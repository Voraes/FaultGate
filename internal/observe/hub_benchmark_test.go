package observe

import "testing"

func BenchmarkEventPipeline(b *testing.B) {
	hub, err := New(1000)
	if err != nil {
		b.Fatal(err)
	}
	event := Event{Type: RequestCompleted, Route: "payments", Upstream: "payment-1", Status: 200, DurationMS: 3.2}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		hub.Publish(event)
	}
}

func BenchmarkEventBroadcastEightSubscribers(b *testing.B) {
	hub, err := New(1000)
	if err != nil {
		b.Fatal(err)
	}
	for i := 0; i < 8; i++ {
		_, _, ok := hub.Subscribe()
		if !ok {
			b.Fatal("subscription refused")
		}
	}
	event := Event{Type: BackendSelected, Route: "payments", Upstream: "payment-1"}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		hub.Publish(event)
	}
}
