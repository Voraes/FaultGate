package balancer

import (
	"net/url"
	"testing"
)

func benchmarkUpstreams(count int) []*Upstream {
	result := make([]*Upstream, count)
	for i := range result {
		result[i] = NewUpstream("backend", &url.URL{Scheme: "http", Host: "127.0.0.1:9000"}, i+1)
	}
	return result
}

func benchmarkBalancer(b *testing.B, balancer Balancer) {
	b.Helper()
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			upstream, err := balancer.Pick()
			if err != nil {
				b.Error(err)
				return
			}
			upstream.Release(true, 0)
		}
	})
}

func BenchmarkRoundRobin(b *testing.B) {
	benchmarkBalancer(b, NewRoundRobin(benchmarkUpstreams(8)))
}

func BenchmarkSmoothWeightedRoundRobin(b *testing.B) {
	benchmarkBalancer(b, NewSmoothWeighted(benchmarkUpstreams(8)))
}

func BenchmarkLeastConnections(b *testing.B) {
	benchmarkBalancer(b, NewLeastConnections(benchmarkUpstreams(8)))
}
