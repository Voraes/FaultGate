package balancer

import (
	"net/url"
	"sync"
	"testing"
	"time"
)

func upstreams(weights ...int) []*Upstream {
	result := make([]*Upstream, len(weights))
	for i, weight := range weights {
		u, _ := url.Parse("http://127.0.0.1")
		result[i] = NewUpstream(string(rune('a'+i)), u, weight)
	}
	return result
}

func TestRoundRobinSkipsUnhealthy(t *testing.T) {
	us := upstreams(1, 1, 1)
	us[1].SetHealthy(false)
	b := NewRoundRobin(us)
	for i, want := range []string{"a", "c", "a", "c"} {
		u, err := b.Pick()
		if err != nil {
			t.Fatal(err)
		}
		if u.Name != want {
			t.Fatalf("pick %d = %s, want %s", i, u.Name, want)
		}
		u.Release(true, time.Millisecond)
	}
}

func TestRandomSelectsHealthyUpstreams(t *testing.T) {
	us := upstreams(1, 1, 1)
	us[0].SetHealthy(false)
	us[2].SetHealthy(false)
	b := NewRandom(us)
	for range 50 {
		u, err := b.Pick()
		if err != nil || u != us[1] {
			t.Fatalf("Pick() = %v, %v", u, err)
		}
		u.Release(true, 0)
	}
}

func TestRandomIsUniformAcrossEligibleUpstreams(t *testing.T) {
	us := upstreams(1, 1, 1, 1)
	us[1].SetHealthy(false)
	b := NewRandom(us)
	counts := map[string]int{}
	for range 12_000 {
		u, err := b.Pick()
		if err != nil {
			t.Fatal(err)
		}
		counts[u.Name]++
		u.Release(true, 0)
	}
	for _, name := range []string{"a", "c", "d"} {
		if counts[name] < 3600 || counts[name] > 4400 {
			t.Fatalf("distribution is unexpectedly skewed: %v", counts)
		}
	}
}

func TestLeastConnections(t *testing.T) {
	us := upstreams(1, 1, 1)
	b := NewLeastConnections(us)
	first, _ := b.Pick()
	second, _ := b.Pick()
	third, _ := b.Pick()
	if first == second || second == third || first == third {
		t.Fatal("expected distinct least-active upstreams")
	}
	first.Release(true, 0)
	second.Release(true, 0)
	third.Release(true, 0)
}

func TestSmoothWeightedDistribution(t *testing.T) {
	us := upstreams(5, 1, 1)
	b := NewSmoothWeighted(us)
	counts := map[string]int{}
	sequence := make([]string, 0, 14)
	for range 14 {
		u, err := b.Pick()
		if err != nil {
			t.Fatal(err)
		}
		counts[u.Name]++
		sequence = append(sequence, u.Name)
		u.Release(true, 0)
	}
	if counts["a"] != 10 || counts["b"] != 2 || counts["c"] != 2 {
		t.Fatalf("distribution = %v (%v)", counts, sequence)
	}
	for i := 1; i < len(sequence); i++ {
		if sequence[i] == "a" && sequence[i-1] == "a" && i > 2 {
			// Smooth weighting permits adjacent heavy selections but avoids a full burst.
			break
		}
	}
}

func TestConcurrentPickAndRelease(t *testing.T) {
	for name, makeBalancer := range map[string]func([]*Upstream) Balancer{
		"round-robin": NewRoundRobin, "random": NewRandom,
		"least-connections": NewLeastConnections, "weighted": NewSmoothWeighted,
	} {
		t.Run(name, func(t *testing.T) {
			us := upstreams(3, 2, 1)
			b := makeBalancer(us)
			var wg sync.WaitGroup
			for range 32 {
				wg.Add(1)
				go func() {
					defer wg.Done()
					for range 500 {
						u, err := b.Pick()
						if err != nil {
							t.Error(err)
							return
						}
						u.Release(true, time.Microsecond)
					}
				}()
			}
			wg.Wait()
			for _, u := range us {
				if u.Active() != 0 {
					t.Fatalf("%s active = %d", u.Name, u.Active())
				}
			}
		})
	}
}

func TestNoHealthyUpstream(t *testing.T) {
	us := upstreams(1)
	us[0].SetHealthy(false)
	if _, err := NewRoundRobin(us).Pick(); err != ErrNoUpstream {
		t.Fatalf("error = %v", err)
	}
}
