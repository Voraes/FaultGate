package shadow

import (
	"crypto/sha256"
	"encoding/hex"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/faultgate/faultgate/internal/config"
)

func TestDispatchCopiesAndCompares(t *testing.T) {
	received := make(chan string, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		received <- r.URL.Path + ":" + string(body) + ":" + strconv.FormatBool(r.Header.Get("X-FaultGate-Shadow") != "")
		w.Header().Set("Content-Type", "application/json")
		io.WriteString(w, "same")
	}))
	defer server.Close()
	d, err := New(config.Shadow{URL: server.URL + "/base", Percentage: 100, ConcurrencyLimit: 2, Timeout: time.Second, MaxBodyBytes: 1024, CompareHeaders: []string{"Content-Type"}})
	if err != nil {
		t.Fatal(err)
	}
	d.Start(t.Context())
	defer d.Close()
	primary, ok := d.Dispatch(Request{Method: http.MethodPost, Path: "/orders", Header: make(http.Header), Body: []byte("payload"), BodyComplete: true})
	if !ok {
		t.Fatal("dispatch rejected")
	}
	primary <- Primary{Status: 200, Headers: http.Header{"Content-Type": []string{"application/json"}}, BodyHash: hashString("same")}
	select {
	case got := <-received:
		if got != "/base/orders:payload:true" {
			t.Fatalf("shadow request=%q", got)
		}
	case <-time.After(time.Second):
		t.Fatal("shadow not received")
	}
	waitResults(t, d, 1)
	result := d.Results()[0]
	if !result.StatusMatch || result.BodyHashMatch == nil || !*result.BodyHashMatch || !result.HeaderMatches["Content-Type"] {
		t.Fatalf("result=%+v", result)
	}
}

func TestBoundedConcurrencyAndTimeout(t *testing.T) {
	started := make(chan struct{}, 1)
	release := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		started <- struct{}{}
		select {
		case <-release:
		case <-r.Context().Done():
		}
	}))
	defer server.Close()
	d, _ := New(config.Shadow{URL: server.URL, Percentage: 100, ConcurrencyLimit: 1, Timeout: 30 * time.Millisecond, MaxBodyBytes: 8})
	d.Start(t.Context())
	defer d.Close()
	primary, ok := d.Dispatch(Request{Method: http.MethodGet, Path: "/", Header: make(http.Header), BodyComplete: true})
	if !ok {
		t.Fatal("first dispatch rejected")
	}
	<-started
	if _, ok := d.Dispatch(Request{Method: http.MethodGet, Path: "/", Header: make(http.Header), BodyComplete: true}); ok {
		t.Fatal("second dispatch exceeded concurrency")
	}
	primary <- Primary{Status: 200}
	waitResults(t, d, 1)
	if d.Results()[0].Error == "" || d.Dropped() != 1 {
		t.Fatalf("results=%+v dropped=%d", d.Results(), d.Dropped())
	}
	close(release)
}

func TestBodyLimitSkipsWithoutGoroutine(t *testing.T) {
	d, _ := New(config.Shadow{URL: "http://127.0.0.1:1", Percentage: 100, ConcurrencyLimit: 1, Timeout: time.Second, MaxBodyBytes: 2})
	d.Start(t.Context())
	defer d.Close()
	if _, ok := d.Dispatch(Request{Method: http.MethodPost, Path: "/", Header: make(http.Header), Body: []byte("large"), BodyComplete: true}); ok {
		t.Fatal("oversized body was dispatched")
	}
	if d.Dropped() != 1 {
		t.Fatalf("dropped=%d", d.Dropped())
	}
}

func TestNewRejectsLimitsOutsideValidatedConfiguration(t *testing.T) {
	valid := config.Shadow{URL: "http://127.0.0.1", Percentage: 100, ConcurrencyLimit: 1, Timeout: time.Second, MaxBodyBytes: 1}
	tests := []config.Shadow{
		{URL: valid.URL, Percentage: valid.Percentage, ConcurrencyLimit: maxConcurrency + 1, Timeout: valid.Timeout, MaxBodyBytes: valid.MaxBodyBytes},
		{URL: valid.URL, Percentage: valid.Percentage, ConcurrencyLimit: valid.ConcurrencyLimit, Timeout: valid.Timeout, MaxBodyBytes: maxRequestBodySize + 1},
		{URL: valid.URL, Percentage: math.NaN(), ConcurrencyLimit: valid.ConcurrencyLimit, Timeout: valid.Timeout, MaxBodyBytes: valid.MaxBodyBytes},
		{URL: valid.URL + "#fragment", Percentage: valid.Percentage, ConcurrencyLimit: valid.ConcurrencyLimit, Timeout: valid.Timeout, MaxBodyBytes: valid.MaxBodyBytes},
	}
	for _, cfg := range tests {
		if _, err := New(cfg); err == nil {
			t.Fatalf("accepted invalid shadow configuration: %+v", cfg)
		}
	}
}

func TestConcurrentDispatchNeverExceedsLimit(t *testing.T) {
	var active atomic.Int64
	var maximum atomic.Int64
	release := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		current := active.Add(1)
		for previous := maximum.Load(); current > previous && !maximum.CompareAndSwap(previous, current); previous = maximum.Load() {
		}
		<-release
		active.Add(-1)
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()
	dispatcher, err := New(config.Shadow{URL: server.URL, Percentage: 100, ConcurrencyLimit: 4, Timeout: time.Second, MaxBodyBytes: 1024})
	if err != nil {
		t.Fatal(err)
	}
	dispatcher.Start(t.Context())
	defer dispatcher.Close()
	var wg sync.WaitGroup
	var channelsMu sync.Mutex
	var accepted []chan<- Primary
	for i := 0; i < 100; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			primary, ok := dispatcher.Dispatch(Request{Method: http.MethodGet, Path: "/", Header: make(http.Header), BodyComplete: true})
			if ok {
				channelsMu.Lock()
				accepted = append(accepted, primary)
				channelsMu.Unlock()
			}
		}()
	}
	wg.Wait()
	if len(accepted) == 0 || len(accepted) > 4 {
		t.Fatalf("accepted=%d, want between 1 and 4", len(accepted))
	}
	close(release)
	for _, primary := range accepted {
		primary <- Primary{Status: http.StatusNoContent}
	}
	waitResults(t, dispatcher, len(accepted))
	if got := maximum.Load(); got > 4 {
		t.Fatalf("maximum concurrent requests=%d", got)
	}
}

func waitResults(t *testing.T, d *Dispatcher, count int) {
	t.Helper()
	deadline := time.Now().Add(time.Second)
	for len(d.Results()) < count {
		if time.Now().After(deadline) {
			t.Fatal("result not recorded")
		}
		time.Sleep(time.Millisecond)
	}
}

func hashString(value string) string {
	h := sha256.Sum256([]byte(value))
	return hex.EncodeToString(h[:])
}
