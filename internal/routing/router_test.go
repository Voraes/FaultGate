package routing

import (
	"net/http/httptest"
	"testing"

	"github.com/faultgate/faultgate/internal/config"
)

func testRouter(t *testing.T) *Router {
	t.Helper()
	r, err := New([]config.Route{
		{Name: "exact", Match: config.Match{Path: "/health", Methods: []string{"GET"}}, Upstreams: []config.Upstream{{Name: "a", URL: "http://localhost", Weight: 1}}, LoadBalancing: config.LoadBalancing{Strategy: "round-robin"}},
		{Name: "api", Match: config.Match{PathPrefix: "/api"}, Rewrite: config.Rewrite{StripPrefix: "/api"}, Upstreams: []config.Upstream{{Name: "b", URL: "http://localhost", Weight: 1}}, LoadBalancing: config.LoadBalancing{Strategy: "round-robin"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func TestRouterMatchesPathPrefixAndMethod(t *testing.T) {
	r := testRouter(t)
	tests := []struct{ method, path, want string }{
		{"GET", "/health", "exact"}, {"POST", "/health", ""},
		{"GET", "/api", "api"}, {"GET", "/api/users", "api"},
		{"GET", "/apix", ""},
	}
	for _, tt := range tests {
		req := httptest.NewRequest(tt.method, tt.path, nil)
		got := r.Match(req)
		if got == nil && tt.want != "" {
			t.Fatalf("%s %s did not match", tt.method, tt.path)
		}
		if got != nil && got.Name != tt.want {
			t.Fatalf("%s %s = %q, want %q", tt.method, tt.path, got.Name, tt.want)
		}
	}
}

func TestRewritePath(t *testing.T) {
	r := testRouter(t).routes[1]
	for input, want := range map[string]string{"/api": "/", "/api/": "/", "/api/users": "/users", "/other": "/other"} {
		if got := r.RewritePath(input); got != want {
			t.Errorf("RewritePath(%q) = %q, want %q", input, got, want)
		}
	}
}
