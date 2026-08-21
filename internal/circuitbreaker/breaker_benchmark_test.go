package circuitbreaker

import (
	"testing"
	"time"
)

func BenchmarkCircuitBreakerClosed(b *testing.B) {
	breaker := New(1000, time.Second, 1)
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			if breaker.Allow() {
				breaker.Done(true)
			}
		}
	})
}
