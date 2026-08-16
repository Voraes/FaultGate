package main

import (
	"bytes"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/faultgate/faultgate/internal/capture"
	"github.com/faultgate/faultgate/internal/config"
)

func TestValidateCommand(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(path, []byte("routes:\n- name: api\n  match:\n    pathPrefix: /\n  upstreams:\n  - url: http://127.0.0.1:9000\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	var stdout, stderr bytes.Buffer
	if code := run([]string{"validate", path}, &stdout, &stderr); code != 0 {
		t.Fatalf("code = %d, stderr = %s", code, stderr.String())
	}
	if !strings.Contains(stdout.String(), "is valid") {
		t.Fatalf("stdout = %q", stdout.String())
	}
}

func TestInvalidCommand(t *testing.T) {
	var stdout, stderr bytes.Buffer
	if code := run([]string{"wat"}, &stdout, &stderr); code != 2 {
		t.Fatalf("code = %d", code)
	}
	if !strings.Contains(stderr.String(), "unknown command") {
		t.Fatalf("stderr = %q", stderr.String())
	}
}

func TestReplayRequiresConfirmation(t *testing.T) {
	var stdout, stderr bytes.Buffer
	code := run([]string{"replay", "--to", "http://127.0.0.1:8080", "config.yaml", "id"}, &stdout, &stderr)
	if code != 2 || !strings.Contains(stderr.String(), "--confirm") {
		t.Fatalf("code=%d stderr=%q", code, stderr.String())
	}
}

func TestReplayCapturedRequest(t *testing.T) {
	directory := t.TempDir()
	capturePath := filepath.Join(directory, "captures.json")
	configPath := filepath.Join(directory, "config.yaml")
	yaml := "capture:\n  enabled: true\n  file: " + capturePath + "\n  capacity: 10\n  maxBodyBytes: 1024\nroutes:\n- name: api\n  match: {pathPrefix: /}\n  upstreams: [{url: http://127.0.0.1:9000}]\n"
	if err := os.WriteFile(configPath, []byte(yaml), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg, err := config.Load(configPath)
	if err != nil {
		t.Fatal(err)
	}
	store, err := capture.New(cfg.Capture, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	store.Start()
	_, err = store.Add(capture.Record{ID: "request-1", Method: http.MethodPost, Path: "/orders", RawQuery: "dry=true", Headers: http.Header{"Authorization": []string{"secret"}, "X-Safe": []string{"yes"}, "Connection": []string{"X-Hop"}, "X-Hop": []string{"secret"}}, Body: []byte("payload"), BodyCaptured: true})
	if err != nil {
		t.Fatal(err)
	}
	store.Close()
	received := make(chan *http.Request, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		r.Body = io.NopCloser(bytes.NewReader(body))
		received <- r
		io.WriteString(w, "replayed")
	}))
	defer server.Close()
	var stdout, stderr bytes.Buffer
	code := run([]string{"replay", "--to", server.URL, "--confirm", configPath, "request-1"}, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("code=%d stderr=%q", code, stderr.String())
	}
	request := <-received
	body, _ := io.ReadAll(request.Body)
	if request.Method != http.MethodPost || request.URL.RequestURI() != "/orders?dry=true" || string(body) != "payload" {
		t.Fatalf("request=%s %s body=%q", request.Method, request.URL.RequestURI(), body)
	}
	if request.Header.Get("Authorization") != "" || request.Header.Get("X-Hop") != "" || request.Header.Get("X-Safe") != "yes" || request.Header.Get("X-FaultGate-Replay") != "request-1" {
		t.Fatalf("headers=%v", request.Header)
	}
	if !strings.Contains(stdout.String(), "HTTP 200") || !strings.Contains(stdout.String(), "replayed") {
		t.Fatalf("stdout=%q", stdout.String())
	}
	secondStore, err := capture.New(cfg.Capture, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	secondStore.Start()
	if _, err := secondStore.Add(capture.Record{ID: "incomplete", Method: http.MethodPost, Path: "/orders", BodyCaptured: false}); err != nil {
		t.Fatal(err)
	}
	secondStore.Close()
	stdout.Reset()
	stderr.Reset()
	code = run([]string{"replay", "--to", server.URL, "--confirm", configPath, "incomplete"}, &stdout, &stderr)
	if code != 1 || !strings.Contains(stderr.String(), "not captured completely") {
		t.Fatalf("code=%d stderr=%q", code, stderr.String())
	}
}
