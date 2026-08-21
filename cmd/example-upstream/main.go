package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"sync/atomic"
	"time"
)

func main() {
	listen := flag.String("listen", ":9001", "listen address")
	name := flag.String("name", "payment-1", "name returned in responses")
	failAfter := flag.Int64("fail-after", 0, "return failure-status after this many application requests (0 disables)")
	failureStatus := flag.Int("failure-status", http.StatusServiceUnavailable, "status returned after fail-after is reached")
	flag.Parse()
	if *failAfter < 0 || *failureStatus < 400 || *failureStatus > 599 {
		fmt.Fprintln(os.Stderr, "fail-after must be non-negative and failure-status must be between 400 and 599")
		os.Exit(2)
	}
	var requests atomic.Int64
	mux := http.NewServeMux()
	mux.HandleFunc("/health", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) })
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		requestNumber := requests.Add(1)
		if *failAfter > 0 && requestNumber > *failAfter {
			http.Error(w, http.StatusText(*failureStatus), *failureStatus)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]any{"upstream": *name, "method": r.Method, "path": r.URL.Path, "time": time.Now().UTC()})
	})
	slog.Info("example upstream listening", "name", *name, "address", *listen)
	server := &http.Server{Addr: *listen, Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	if err := server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
