package routing

import (
	"net/http"
	"net/url"
	"strings"
	"testing"
)

func FuzzPathPrefixMatching(f *testing.F) {
	f.Add("/api/orders", "/api")
	f.Add("/apix", "/api")
	f.Add("/", "/")
	f.Fuzz(func(t *testing.T, path, prefix string) {
		if len(path) > 4096 || len(prefix) > 4096 {
			t.Skip()
		}
		matched := pathPrefixMatch(path, prefix)
		if matched && prefix != "/" {
			normalized := strings.TrimSuffix(prefix, "/")
			if path != prefix && !strings.HasPrefix(path, normalized+"/") {
				t.Fatalf("segment boundary bypass: path=%q prefix=%q", path, prefix)
			}
		}
	})
}

func FuzzRouteMatchAndRewrite(f *testing.F) {
	f.Add("/api/orders", "/api", "/api")
	f.Add("/api/%2Fadmin", "/api", "/api")
	f.Fuzz(func(t *testing.T, target, prefix, strip string) {
		if len(target)+len(prefix)+len(strip) > 8192 || !strings.HasPrefix(target, "/") || !strings.HasPrefix(prefix, "/") || !strings.HasPrefix(strip, "/") {
			t.Skip()
		}
		parsed, err := url.ParseRequestURI(target)
		if err != nil {
			return
		}
		request := &http.Request{Method: http.MethodGet, URL: parsed}
		route := &Route{PathPrefix: prefix, StripPrefix: strip}
		if !route.Matches(request) {
			return
		}
		rewritten := route.RewritePath(request.URL.Path)
		if rewritten == "" || rewritten[0] != '/' {
			t.Fatalf("rewrite produced non-absolute path %q", rewritten)
		}
	})
}
