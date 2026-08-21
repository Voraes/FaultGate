package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestLoadAppliesDefaults(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.yaml")
	data := "routes:\n  - name: api\n    match:\n      pathPrefix: /api\n    upstreams:\n      - url: http://localhost:9000\n"
	if err := os.WriteFile(path, []byte(data), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg, err := Load(path)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Server.Listen != ":8080" || cfg.Server.ShutdownTimeout != 10*time.Second {
		t.Fatalf("unexpected server defaults: %+v", cfg.Server)
	}
	if got := cfg.Routes[0].LoadBalancing.Strategy; got != "round-robin" {
		t.Fatalf("strategy = %q", got)
	}
	if got := cfg.Routes[0].Upstreams[0].Weight; got != 1 {
		t.Fatalf("weight = %d", got)
	}
	if cfg.Transport.ConnectTimeout != 5*time.Second || cfg.Transport.ResponseHeaderTimeout != 30*time.Second {
		t.Fatalf("transport defaults = %+v", cfg.Transport)
	}
	if cfg.Routes[0].Retry.Attempts != 1 || cfg.Routes[0].Retry.MaxBodyBytes != 1<<20 {
		t.Fatalf("retry defaults = %+v", cfg.Routes[0].Retry)
	}
}

func TestLoadRejectsUnknownAndInvalidFields(t *testing.T) {
	tests := []struct{ yaml, want string }{
		{"server:\n  mystery: true\nroutes: []\n", "field mystery not found"},
		{"routes:\n- name: bad\n  match:\n    pathPrefix: api\n  upstreams: []\n", `route "bad": match.pathPrefix must start with /`},
		{"routes:\n- name: bad\n  match:\n    path: /\n  upstreams:\n  - url: ftp://example.com\n", "invalid HTTP URL"},
		{"routes:\n- name: bad\n  match:\n    path: /\n  upstreams:\n  - url: http://example.com\n  loadBalancing:\n    strategy: randomest\n", `unknown load balancing strategy "randomest"`},
		{"server:\n  listen: localhost\nroutes:\n- name: bad\n  match:\n    path: /\n  upstreams:\n  - url: http://example.com\n", "invalid listen address"},
		{"routes:\n- name: bad\n  match:\n    path: /\n    methods: ['BAD METHOD']\n  upstreams:\n  - url: http://example.com\n", "invalid HTTP method"},
		{"routes:\n- name: one\n  match: {path: /}\n  upstreams: [{url: http://example.com}]\n---\nroutes: []\n", "multiple YAML documents"},
		{"routes:\n- name: bad\n  match: {path: /}\n  upstreams: [{url: http://example.com}]\n  retry: {attempts: -1}\n", "retry attempts must be at least 1"},
		{"routes:\n- name: bad\n  match: {path: /}\n  upstreams: [{url: http://example.com}]\n  circuitBreaker: {failureThreshold: 2, openDuration: nope}\n", "circuitBreaker.openDuration"},
		{"routes:\n- name: bad\n  match: {path: /}\n  upstreams: [{url: http://example.com}]\n  rateLimit: {requests: 10, window: 0s}\n", "rateLimit.window"},
		{"routes:\n- name: bad\n  match: {path: /}\n  upstreams: [{url: http://example.com}]\n  retry: {maxBodyBytes: 70000000}\n", "cannot exceed"},
		{"routes:\n- name: bad\n  match: {path: /}\n  upstreams: [{url: http://example.com}]\n  retry: {attempts: 11}\n", "attempts cannot exceed"},
		{"routes:\n- name: bad\n  match: {path: /}\n  upstreams: [{url: http://example.com}]\n  fault:\n    error: {probability: 1.1, status: 503}\n", "fault.error probability"},
		{"routes:\n- name: bad\n  match: {path: /}\n  upstreams: [{url: http://example.com}]\n  shadow: {url: file:///tmp/x}\n", "invalid HTTP URL"},
		{"capture: {enabled: true, capacity: 10001}\nroutes:\n- name: bad\n  match: {path: /}\n  upstreams: [{url: http://example.com}]\n", "capture: capacity"},
	}
	for _, tt := range tests {
		path := filepath.Join(t.TempDir(), "config.yaml")
		if err := os.WriteFile(path, []byte(tt.yaml), 0o600); err != nil {
			t.Fatal(err)
		}
		_, err := Load(path)
		if err == nil || !strings.Contains(err.Error(), tt.want) {
			t.Fatalf("Load() error = %v, want containing %q", err, tt.want)
		}
	}
}

func TestPhase3Defaults(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.yaml")
	data := "capture:\n  enabled: true\n  file: " + filepath.Join(t.TempDir(), "captures.json") + "\nroutes:\n- name: api\n  match: {pathPrefix: /}\n  upstreams: [{url: http://example.com}]\n  fault:\n    seed: 42\n    latency: {probability: 1, delay: 10ms}\n  shadow:\n    url: http://shadow.example.com\n"
	if err := os.WriteFile(path, []byte(data), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg, err := Load(path)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Capture.Capacity != 1000 || cfg.Capture.MaxBodyBytes != 64<<10 {
		t.Fatalf("capture defaults=%+v", cfg.Capture)
	}
	route := cfg.Routes[0]
	if !route.Fault.Enabled || route.Fault.Latency.Delay != 10*time.Millisecond {
		t.Fatalf("fault=%+v", route.Fault)
	}
	if !route.Shadow.Enabled || route.Shadow.Percentage != 100 || route.Shadow.ConcurrencyLimit != 10 || route.Shadow.Timeout != time.Second {
		t.Fatalf("shadow=%+v", route.Shadow)
	}
}

func TestObservabilityDefaults(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.yaml")
	data := "routes:\n- name: api\n  match: {pathPrefix: /}\n  upstreams: [{url: http://127.0.0.1:9000}]\n"
	if err := os.WriteFile(path, []byte(data), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg, err := Load(path)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Observability.Listen != "127.0.0.1:9090" || cfg.Observability.EventCapacity != 1000 {
		t.Fatalf("observability defaults=%+v", cfg.Observability)
	}
}

func TestObservabilityRejectsPublicListen(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.yaml")
	data := "observability:\n  listen: 0.0.0.0:9090\nroutes:\n- name: api\n  match: {pathPrefix: /}\n  upstreams: [{url: http://127.0.0.1:9000}]\n"
	if err := os.WriteFile(path, []byte(data), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := Load(path); err == nil || !strings.Contains(err.Error(), "loopback") {
		t.Fatalf("expected loopback validation error, got %v", err)
	}
}

func TestObservabilityRejectsProxyPortCollision(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.yaml")
	data := "server:\n  listen: :9090\nobservability:\n  listen: 127.0.0.1:9090\nroutes:\n- name: api\n  match: {pathPrefix: /}\n  upstreams: [{url: http://127.0.0.1:9000}]\n"
	if err := os.WriteFile(path, []byte(data), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := Load(path); err == nil || !strings.Contains(err.Error(), "must differ") {
		t.Fatalf("expected port collision error, got %v", err)
	}
}

func TestLoadRejectsOversizedConfiguration(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(path, []byte(strings.Repeat("#", maxConfigBytes+1)), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := Load(path); err == nil || !strings.Contains(err.Error(), "file exceeds") {
		t.Fatalf("expected size error, got %v", err)
	}
}
