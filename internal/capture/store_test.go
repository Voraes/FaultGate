package capture

import (
	"io"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/faultgate/faultgate/internal/config"
)

func TestBoundedPersistenceAndRedaction(t *testing.T) {
	path := filepath.Join(t.TempDir(), "captures.json")
	cfg := config.Capture{Enabled: true, File: path, Capacity: 2, MaxBodyBytes: 4, RedactHeaders: []string{"Authorization", "Cookie"}}
	store, err := New(cfg, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	store.Start()
	for i := 0; i < 3; i++ {
		_, err := store.Add(Record{ID: string(rune('a' + i)), Method: "GET", Path: "/", Headers: http.Header{"Authorization": []string{"secret"}, "X-Safe": []string{"yes"}}, Body: []byte("body"), BodyCaptured: true})
		if err != nil {
			t.Fatal(err)
		}
	}
	store.Close()
	reloaded, err := New(cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	records := reloaded.Records()
	if len(records) != 2 || records[0].ID != "b" || records[1].ID != "c" {
		t.Fatalf("records=%+v", records)
	}
	if records[0].Headers.Get("Authorization") != "[REDACTED]" || records[0].Headers.Get("X-Safe") != "yes" {
		t.Fatalf("headers=%v", records[0].Headers)
	}
	records[0].Headers.Set("X-Safe", "changed")
	if got, _ := reloaded.Find("b"); got.Headers.Get("X-Safe") != "yes" {
		t.Fatal("Find returned aliased headers")
	}
}

func TestBodyLimitAndClosedStore(t *testing.T) {
	cfg := config.Capture{Enabled: true, File: filepath.Join(t.TempDir(), "captures.json"), Capacity: 1, MaxBodyBytes: 2}
	store, err := New(cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.Add(Record{ID: "one", Headers: http.Header{"X-Large": []string{strings.Repeat("x", 40<<10)}}, Body: []byte("large"), BodyCaptured: true}); err != nil {
		t.Fatal(err)
	}
	record, _ := store.Find("one")
	if record.BodyCaptured || record.Body != nil {
		t.Fatalf("body should not be captured: %+v", record)
	}
	if !record.HeadersTruncated {
		t.Fatal("oversized headers were not marked truncated")
	}
	store.Close()
	if _, err := store.Add(Record{}); err == nil {
		t.Fatal("closed store accepted record")
	}
}

func TestNewRejectsLimitsOutsideValidatedConfiguration(t *testing.T) {
	path := filepath.Join(t.TempDir(), "captures.json")
	for _, cfg := range []config.Capture{
		{File: path, Capacity: 0, MaxBodyBytes: 1},
		{File: path, Capacity: maxCaptureCapacity + 1, MaxBodyBytes: 1},
		{File: path, Capacity: 1, MaxBodyBytes: maxCapturedBodyBytes + 1},
		{File: path, Capacity: maxCaptureCapacity, MaxBodyBytes: maxCapturedBodyBytes},
	} {
		if _, err := New(cfg, nil); err == nil {
			t.Fatalf("accepted invalid capture limits: %+v", cfg)
		}
	}
}

func TestNewRejectsSymbolicLinkStore(t *testing.T) {
	directory := t.TempDir()
	target := filepath.Join(directory, "target.json")
	if err := os.WriteFile(target, []byte("[]"), 0o600); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(directory, "captures.json")
	if err := os.Symlink(target, link); err != nil {
		t.Skipf("symbolic links unavailable: %v", err)
	}
	_, err := New(config.Capture{File: link, Capacity: 1, MaxBodyBytes: 1}, nil)
	if err == nil || !strings.Contains(err.Error(), "symbolic link") {
		t.Fatalf("expected symbolic-link rejection, got %v", err)
	}
}
