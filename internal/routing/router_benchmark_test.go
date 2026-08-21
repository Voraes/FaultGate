package routing

import (
	"fmt"
	"net/http/httptest"
	"testing"

	"github.com/faultgate/faultgate/internal/config"
)

func BenchmarkRouteMatch(b *testing.B) {
	routes := make([]config.Route, 32)
	for i := range routes {
		routes[i] = config.Route{
			Name: fmt.Sprintf("route-%d", i), Match: config.Match{PathPrefix: fmt.Sprintf("/service-%d", i)},
			Upstreams:     []config.Upstream{{Name: "backend", URL: "http://127.0.0.1:9000", Weight: 1}},
			LoadBalancing: config.LoadBalancing{Strategy: "round-robin"},
		}
	}
	router, err := New(routes)
	if err != nil {
		b.Fatal(err)
	}
	request := httptest.NewRequest("GET", "/service-31/orders/42", nil)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if router.Match(request) == nil {
			b.Fatal("route did not match")
		}
	}
}
