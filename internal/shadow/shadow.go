package shadow

import (
	"bytes"
	"context"
	cryptorand "crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"math"
	"math/rand/v2"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/faultgate/faultgate/internal/config"
)

const (
	maxResponseBytes   = 1 << 20
	maxConcurrency     = 1_000
	maxRequestBodySize = 16 << 20
)

type Request struct {
	Method, Path, RawPath, RawQuery string
	Header                          http.Header
	Body                            []byte
	BodyComplete                    bool
	RequestID                       uint64
}

type Primary struct {
	Status   int
	Latency  time.Duration
	Headers  http.Header
	BodyHash string
}

type Result struct {
	RequestID      uint64          `json:"requestId,omitempty"`
	Timestamp      time.Time       `json:"timestamp"`
	PrimaryStatus  int             `json:"primaryStatus"`
	ShadowStatus   int             `json:"shadowStatus"`
	PrimaryLatency time.Duration   `json:"primaryLatency"`
	ShadowLatency  time.Duration   `json:"shadowLatency"`
	StatusMatch    bool            `json:"statusMatch"`
	BodyHashMatch  *bool           `json:"bodyHashMatch,omitempty"`
	HeaderMatches  map[string]bool `json:"headerMatches,omitempty"`
	Error          string          `json:"error,omitempty"`
}

type shadowResponse struct {
	status    int
	latency   time.Duration
	headers   http.Header
	bodyHash  string
	truncated bool
	err       error
}

type Dispatcher struct {
	target    *url.URL
	config    config.Shadow
	client    *http.Client
	transport *http.Transport
	sem       chan struct{}
	dropped   atomic.Uint64
	marker    string

	mu             sync.Mutex
	ctx            context.Context
	cancel         context.CancelFunc
	started        bool
	closed         bool
	wg             sync.WaitGroup
	resultsMu      sync.Mutex
	results        []Result
	resultCapacity int
	observer       func(Result)
}

func New(cfg config.Shadow) (*Dispatcher, error) {
	if cfg.ConcurrencyLimit < 1 || cfg.ConcurrencyLimit > maxConcurrency || cfg.Timeout <= 0 || cfg.MaxBodyBytes < 0 || cfg.MaxBodyBytes > maxRequestBodySize || math.IsNaN(cfg.Percentage) {
		return nil, errors.New("invalid shadow limits")
	}
	var markerBytes [16]byte
	if _, err := cryptorand.Read(markerBytes[:]); err != nil {
		return nil, fmt.Errorf("generate shadow marker: %w", err)
	}
	target, err := url.Parse(cfg.URL)
	if err != nil || (target.Scheme != "http" && target.Scheme != "https") || target.Host == "" || target.User != nil || target.Fragment != "" || cfg.Percentage <= 0 || cfg.Percentage > 100 {
		if err == nil {
			err = errors.New("invalid shadow target or percentage")
		}
		return nil, err
	}
	transport := &http.Transport{
		Proxy:             http.ProxyFromEnvironment,
		DialContext:       (&net.Dialer{Timeout: cfg.Timeout, KeepAlive: 30 * time.Second}).DialContext,
		ForceAttemptHTTP2: true, MaxIdleConns: cfg.ConcurrencyLimit,
		MaxIdleConnsPerHost: cfg.ConcurrencyLimit, IdleConnTimeout: 30 * time.Second,
		TLSHandshakeTimeout:    cfg.Timeout,
		MaxResponseHeaderBytes: 1 << 20,
	}
	return &Dispatcher{
		target: target, config: cfg, transport: transport,
		client: &http.Client{Transport: transport, CheckRedirect: func(_ *http.Request, _ []*http.Request) error { return http.ErrUseLastResponse }},
		sem:    make(chan struct{}, cfg.ConcurrencyLimit), resultCapacity: 100,
		marker: hex.EncodeToString(markerBytes[:]),
	}, nil
}

func (d *Dispatcher) Start(parent context.Context) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.started {
		return
	}
	d.ctx, d.cancel = context.WithCancel(parent)
	d.started = true
}

func (d *Dispatcher) Close() {
	d.mu.Lock()
	if !d.started || d.closed {
		d.mu.Unlock()
		d.transport.CloseIdleConnections()
		return
	}
	d.closed = true
	d.cancel()
	d.mu.Unlock()
	d.wg.Wait()
	d.transport.CloseIdleConnections()
}

func (d *Dispatcher) Dispatch(request Request) (chan<- Primary, bool) {
	if rand.Float64()*100 >= d.config.Percentage {
		return nil, false
	}
	if !request.BodyComplete || int64(len(request.Body)) > d.config.MaxBodyBytes {
		d.dropped.Add(1)
		return nil, false
	}
	select {
	case d.sem <- struct{}{}:
	default:
		d.dropped.Add(1)
		return nil, false
	}
	d.mu.Lock()
	if !d.started || d.closed {
		d.mu.Unlock()
		<-d.sem
		return nil, false
	}
	ctx := d.ctx
	d.wg.Add(1)
	d.mu.Unlock()
	primary := make(chan Primary, 1)
	go d.run(ctx, request, primary)
	return primary, true
}

func (d *Dispatcher) run(lifecycle context.Context, request Request, primary <-chan Primary) {
	defer d.wg.Done()
	defer func() { <-d.sem }()
	shadow := d.send(lifecycle, request)
	select {
	case observed := <-primary:
		d.record(compare(request.RequestID, observed, shadow, d.config.CompareHeaders))
	case <-lifecycle.Done():
	}
}

func (d *Dispatcher) send(lifecycle context.Context, request Request) shadowResponse {
	ctx, cancel := context.WithTimeout(lifecycle, d.config.Timeout)
	defer cancel()
	outURL := &url.URL{Scheme: d.target.Scheme, Host: d.target.Host, Path: request.Path, RawPath: request.RawPath, RawQuery: request.RawQuery}
	out := &http.Request{Method: request.Method, URL: outURL, Header: request.Header.Clone(), Host: "", Body: http.NoBody}
	proxyRequest := httputil.ProxyRequest{In: out, Out: out}
	proxyRequest.SetURL(d.target)
	out = out.WithContext(ctx)
	if request.Body != nil {
		out.Body = io.NopCloser(bytes.NewReader(request.Body))
		out.ContentLength = int64(len(request.Body))
	}
	removeHopHeaders(out.Header)
	out.Header.Set("X-FaultGate-Shadow", d.marker)
	started := time.Now()
	resp, err := d.client.Do(out)
	result := shadowResponse{latency: time.Since(started), err: err}
	if err != nil {
		return result
	}
	defer resp.Body.Close()
	result.status, result.headers = resp.StatusCode, selectHeaders(resp.Header, d.config.CompareHeaders)
	body, readErr := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes+1))
	if readErr != nil {
		result.err = readErr
		return result
	}
	if len(body) > maxResponseBytes {
		result.truncated = true
		return result
	}
	sum := sha256.Sum256(body)
	result.bodyHash = hex.EncodeToString(sum[:])
	return result
}

func compare(requestID uint64, primary Primary, shadow shadowResponse, headers []string) Result {
	result := Result{RequestID: requestID, Timestamp: time.Now().UTC(), PrimaryStatus: primary.Status, ShadowStatus: shadow.status, PrimaryLatency: primary.Latency, ShadowLatency: shadow.latency, StatusMatch: shadow.err == nil && primary.Status == shadow.status, HeaderMatches: make(map[string]bool, len(headers))}
	if shadow.err != nil {
		result.Error = shadow.err.Error()
	}
	if !shadow.truncated && shadow.err == nil && primary.BodyHash != "" {
		match := primary.BodyHash == shadow.bodyHash
		result.BodyHashMatch = &match
	}
	for _, header := range headers {
		result.HeaderMatches[http.CanonicalHeaderKey(header)] = primary.Headers.Get(header) == shadow.headers.Get(header)
	}
	return result
}

func (d *Dispatcher) record(result Result) {
	d.resultsMu.Lock()
	if len(d.results) == d.resultCapacity {
		copy(d.results, d.results[1:])
		d.results[len(d.results)-1] = result
	} else {
		d.results = append(d.results, result)
	}
	observer := d.observer
	d.resultsMu.Unlock()
	if observer != nil {
		observer(result)
	}
}

func (d *Dispatcher) Results() []Result {
	d.resultsMu.Lock()
	defer d.resultsMu.Unlock()
	return append([]Result(nil), d.results...)
}

func (d *Dispatcher) Dropped() uint64 { return d.dropped.Load() }

func (d *Dispatcher) MaxBodyBytes() int64 { return d.config.MaxBodyBytes }

func (d *Dispatcher) SetObserver(observer func(Result)) {
	d.resultsMu.Lock()
	d.observer = observer
	d.resultsMu.Unlock()
}

func (d *Dispatcher) Marker() string { return d.marker }

func (d *Dispatcher) IsShadow(value string) bool {
	return subtle.ConstantTimeCompare([]byte(value), []byte(d.marker)) == 1
}

func selectHeaders(headers http.Header, names []string) http.Header {
	selected := make(http.Header, len(names))
	for _, name := range names {
		if values := headers.Values(name); len(values) > 0 {
			selected[http.CanonicalHeaderKey(name)] = append([]string(nil), values...)
		}
	}
	return selected
}

func removeHopHeaders(header http.Header) {
	for _, value := range header.Values("Connection") {
		for _, token := range strings.Split(value, ",") {
			header.Del(strings.TrimSpace(token))
		}
	}
	for _, name := range []string{"Connection", "Proxy-Connection", "Keep-Alive", "Proxy-Authenticate", "Proxy-Authorization", "Te", "Trailer", "Transfer-Encoding", "Upgrade"} {
		header.Del(name)
	}
}
