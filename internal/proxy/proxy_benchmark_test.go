package proxy

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/faultgate/faultgate/internal/config"
	"github.com/faultgate/faultgate/internal/routing"
)

func BenchmarkProxyEndToEnd(b *testing.B) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain")
		io.WriteString(w, "faultgate benchmark payload")
	}))
	defer upstream.Close()
	router, err := routing.New([]config.Route{{
		Name: "benchmark", Match: config.Match{PathPrefix: "/api"}, Rewrite: config.Rewrite{StripPrefix: "/api"},
		Upstreams:     []config.Upstream{{Name: "backend", URL: upstream.URL, Weight: 1}},
		LoadBalancing: config.LoadBalancing{Strategy: "round-robin"},
		Retry:         config.Retry{Attempts: 1, Backoff: "fixed", MaxBodyBytes: 1 << 20},
	}})
	if err != nil {
		b.Fatal(err)
	}
	handler, err := NewHandler(router, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		b.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	handler.Start(ctx)
	defer func() { cancel(); handler.Close() }()
	server := httptest.NewServer(handler)
	defer server.Close()
	client := server.Client()
	b.ReportAllocs()
	b.SetBytes(int64(len("faultgate benchmark payload")))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		response, err := client.Get(server.URL + "/api/orders")
		if err != nil {
			b.Fatal(err)
		}
		if _, err := io.Copy(io.Discard, response.Body); err != nil {
			response.Body.Close()
			b.Fatal(err)
		}
		if err := response.Body.Close(); err != nil {
			b.Fatal(err)
		}
	}
}
