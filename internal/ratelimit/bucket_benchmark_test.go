package ratelimit

import (
	"testing"
	"time"
)

func BenchmarkTokenBucketAllow(b *testing.B) {
	bucket := New(1_000_000_000, time.Second, 1_000_000_000)
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			bucket.Allow()
		}
	})
}
