package capture

import (
	cryptorand "crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"time"

	"github.com/faultgate/faultgate/internal/config"
)

const (
	maxStoreFileBytes      = 160 << 20
	maxCapturedHeaderBytes = 32 << 10
	maxCaptureCapacity     = 10_000
	maxCapturedBodyBytes   = 1 << 20
	maxCaptureBodyBudget   = 64 << 20
	maxCaptureMemoryBudget = 128 << 20
)

type Record struct {
	ID               string        `json:"id"`
	Timestamp        time.Time     `json:"timestamp"`
	Method           string        `json:"method"`
	Path             string        `json:"path"`
	RawPath          string        `json:"rawPath,omitempty"`
	RawQuery         string        `json:"rawQuery,omitempty"`
	Headers          http.Header   `json:"headers,omitempty"`
	HeadersTruncated bool          `json:"headersTruncated,omitempty"`
	Body             []byte        `json:"body,omitempty"`
	BodyCaptured     bool          `json:"bodyCaptured"`
	Route            string        `json:"route"`
	Upstream         string        `json:"upstream,omitempty"`
	Status           int           `json:"status"`
	Latency          time.Duration `json:"latency"`
	RetryCount       int           `json:"retryCount"`
	FaultInjected    bool          `json:"faultInjected,omitempty"`
}

type Store struct {
	path     string
	capacity int
	maxBody  int64
	redact   map[string]struct{}
	logger   *slog.Logger

	recordsMu sync.RWMutex
	records   []Record
	lifeMu    sync.Mutex
	started   bool
	closed    bool
	signal    chan struct{}
	wg        sync.WaitGroup
}

func New(cfg config.Capture, logger *slog.Logger) (*Store, error) {
	if cfg.File == "" || cfg.Capacity < 1 || cfg.Capacity > maxCaptureCapacity || cfg.MaxBodyBytes < 0 || cfg.MaxBodyBytes > maxCapturedBodyBytes ||
		int64(cfg.Capacity)*cfg.MaxBodyBytes > maxCaptureBodyBudget ||
		int64(cfg.Capacity)*(cfg.MaxBodyBytes+maxCapturedHeaderBytes) > maxCaptureMemoryBudget {
		return nil, errors.New("invalid capture limits")
	}
	if logger == nil {
		logger = slog.Default()
	}
	redact := make(map[string]struct{}, len(cfg.RedactHeaders))
	for _, header := range cfg.RedactHeaders {
		redact[http.CanonicalHeaderKey(header)] = struct{}{}
	}
	store := &Store{path: cfg.File, capacity: cfg.Capacity, maxBody: cfg.MaxBodyBytes, redact: redact, logger: logger, signal: make(chan struct{}, 1)}
	if err := store.load(); err != nil {
		return nil, err
	}
	return store, nil
}

func (s *Store) Start() {
	s.lifeMu.Lock()
	defer s.lifeMu.Unlock()
	if s.started || s.closed {
		return
	}
	s.started = true
	s.wg.Add(1)
	go s.run()
}

func (s *Store) Close() {
	s.lifeMu.Lock()
	if s.closed {
		s.lifeMu.Unlock()
		return
	}
	s.closed = true
	if s.started {
		close(s.signal)
	}
	s.lifeMu.Unlock()
	s.wg.Wait()
}

func (s *Store) Add(record Record) (string, error) {
	s.lifeMu.Lock()
	defer s.lifeMu.Unlock()
	if s.closed {
		return "", errors.New("capture store is closed")
	}
	if record.ID == "" {
		id, err := newID()
		if err != nil {
			return "", err
		}
		record.ID = id
	}
	if record.Timestamp.IsZero() {
		record.Timestamp = time.Now().UTC()
	}
	var headersTruncated bool
	record.Headers, headersTruncated = boundedHeaders(s.redacted(record.Headers), maxCapturedHeaderBytes)
	record.HeadersTruncated = record.HeadersTruncated || headersTruncated
	if !record.BodyCaptured || int64(len(record.Body)) > s.maxBody {
		record.Body = nil
		record.BodyCaptured = false
	} else {
		record.Body = append([]byte(nil), record.Body...)
	}
	s.recordsMu.Lock()
	if len(s.records) == s.capacity {
		copy(s.records, s.records[1:])
		s.records[len(s.records)-1] = record
	} else {
		s.records = append(s.records, record)
	}
	s.recordsMu.Unlock()
	if s.started && !s.closed {
		select {
		case s.signal <- struct{}{}:
		default:
		}
	}
	return record.ID, nil
}

func (s *Store) Find(id string) (Record, bool) {
	s.recordsMu.RLock()
	defer s.recordsMu.RUnlock()
	for i := len(s.records) - 1; i >= 0; i-- {
		if s.records[i].ID == id {
			return cloneRecord(s.records[i]), true
		}
	}
	return Record{}, false
}

func (s *Store) Records() []Record {
	s.recordsMu.RLock()
	defer s.recordsMu.RUnlock()
	result := make([]Record, len(s.records))
	for i := range s.records {
		result[i] = cloneRecord(s.records[i])
	}
	return result
}

func (s *Store) MaxBodyBytes() int64 { return s.maxBody }

func (s *Store) run() {
	defer s.wg.Done()
	for {
		if _, open := <-s.signal; !open {
			s.persistLogged("during shutdown")
			return
		}
		timer := time.NewTimer(100 * time.Millisecond)
	coalesce:
		for {
			select {
			case _, open := <-s.signal:
				if !open {
					if !timer.Stop() {
						<-timer.C
					}
					s.persistLogged("during shutdown")
					return
				}
			case <-timer.C:
				s.persistLogged("")
				break coalesce
			}
		}
	}
}

func (s *Store) persistLogged(stage string) {
	if err := s.persist(); err != nil {
		s.logger.Error("persist request captures", "stage", stage, "file", s.path, "error", err)
	}
}

func (s *Store) load() error {
	info, statErr := os.Lstat(s.path)
	if statErr == nil && info.Mode()&os.ModeSymlink != 0 {
		return errors.New("capture store must not be a symbolic link")
	}
	if statErr != nil && !errors.Is(statErr, os.ErrNotExist) {
		return fmt.Errorf("inspect capture store: %w", statErr)
	}
	file, err := os.Open(s.path)
	if errors.Is(err, os.ErrNotExist) {
		directory := filepath.Dir(s.path)
		if info, statErr := os.Stat(directory); statErr != nil || !info.IsDir() {
			return fmt.Errorf("capture directory %q is unavailable", directory)
		}
		return nil
	}
	if err != nil {
		return fmt.Errorf("open capture store: %w", err)
	}
	defer file.Close()
	if err := file.Chmod(0o600); err != nil {
		return fmt.Errorf("secure capture store permissions: %w", err)
	}
	data, err := io.ReadAll(io.LimitReader(file, maxStoreFileBytes+1))
	if err != nil {
		return fmt.Errorf("read capture store: %w", err)
	}
	if len(data) > maxStoreFileBytes {
		return fmt.Errorf("capture store exceeds %d bytes", maxStoreFileBytes)
	}
	if len(data) == 0 {
		return nil
	}
	if err := json.Unmarshal(data, &s.records); err != nil {
		return fmt.Errorf("parse capture store: %w", err)
	}
	for i := range s.records {
		var truncated bool
		s.records[i].Headers, truncated = boundedHeaders(s.redacted(s.records[i].Headers), maxCapturedHeaderBytes)
		s.records[i].HeadersTruncated = s.records[i].HeadersTruncated || truncated
		if int64(len(s.records[i].Body)) > s.maxBody {
			s.records[i].Body = nil
			s.records[i].BodyCaptured = false
		}
	}
	if len(s.records) > s.capacity {
		s.records = append([]Record(nil), s.records[len(s.records)-s.capacity:]...)
	}
	return nil
}

func (s *Store) persist() error {
	s.recordsMu.RLock()
	data, err := json.MarshalIndent(s.records, "", "  ")
	s.recordsMu.RUnlock()
	if err != nil {
		return err
	}
	if len(data) > maxStoreFileBytes {
		return fmt.Errorf("serialized capture store exceeds %d bytes", maxStoreFileBytes)
	}
	temporary, err := os.CreateTemp(filepath.Dir(s.path), "."+filepath.Base(s.path)+".tmp-*")
	if err != nil {
		return err
	}
	temporaryName := temporary.Name()
	removeTemporary := true
	defer func() {
		if removeTemporary {
			_ = os.Remove(temporaryName)
		}
	}()
	if err := temporary.Chmod(0o600); err != nil {
		temporary.Close()
		return err
	}
	if _, err := temporary.Write(data); err != nil {
		temporary.Close()
		return err
	}
	if err := temporary.Sync(); err != nil {
		temporary.Close()
		return err
	}
	if err := temporary.Close(); err != nil {
		return err
	}
	if err := os.Rename(temporaryName, s.path); err != nil {
		return err
	}
	removeTemporary = false
	return nil
}

func (s *Store) redacted(headers http.Header) http.Header {
	result := headers.Clone()
	for name := range s.redact {
		if _, exists := result[name]; exists {
			result[name] = []string{"[REDACTED]"}
		}
	}
	return result
}

func newID() (string, error) {
	var bytes [16]byte
	if _, err := cryptorand.Read(bytes[:]); err != nil {
		return "", fmt.Errorf("generate capture ID: %w", err)
	}
	return hex.EncodeToString(bytes[:]), nil
}

func cloneRecord(record Record) Record {
	record.Headers = record.Headers.Clone()
	record.Body = append([]byte(nil), record.Body...)
	return record
}

func boundedHeaders(headers http.Header, limit int) (http.Header, bool) {
	names := make([]string, 0, len(headers))
	for name := range headers {
		names = append(names, name)
	}
	sort.Strings(names)
	result := make(http.Header, len(headers))
	used := 0
	for _, name := range names {
		for _, value := range headers.Values(name) {
			size := len(name) + len(value)
			if used+size > limit {
				return result, true
			}
			result.Add(name, value)
			used += size
		}
	}
	return result, false
}
