package proxy

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"hash"
	"io"
	"log"
	"log/slog"
	"net"
	"net/http"
	"net/http/httputil"
	"time"

	"github.com/faultgate/faultgate/internal/balancer"
	"github.com/faultgate/faultgate/internal/capture"
	"github.com/faultgate/faultgate/internal/config"
	"github.com/faultgate/faultgate/internal/health"
	"github.com/faultgate/faultgate/internal/observe"
	"github.com/faultgate/faultgate/internal/routing"
	"github.com/faultgate/faultgate/internal/shadow"
)

type contextKey uint8

const (
	routeKey contextKey = iota
	requestStateKey
)

type Options struct {
	ConnectTimeout        time.Duration
	ResponseHeaderTimeout time.Duration
	Capture               config.Capture
	Events                *observe.Hub
}

type Handler struct {
	router    *routing.Router
	logger    *slog.Logger
	transport *http.Transport
	health    *health.Manager
	capture   *capture.Store
	events    *observe.Hub
	proxy     *httputil.ReverseProxy
}

func NewHandler(router *routing.Router, logger *slog.Logger, configured ...Options) (*Handler, error) {
	options := Options{ConnectTimeout: 5 * time.Second, ResponseHeaderTimeout: 30 * time.Second}
	if len(configured) > 0 {
		options = configured[0]
	}
	transport := &http.Transport{
		Proxy:             http.ProxyFromEnvironment,
		DialContext:       (&net.Dialer{Timeout: options.ConnectTimeout, KeepAlive: 30 * time.Second}).DialContext,
		ForceAttemptHTTP2: true, MaxIdleConns: 200, MaxIdleConnsPerHost: 100,
		IdleConnTimeout: 90 * time.Second, TLSHandshakeTimeout: 10 * time.Second,
		ExpectContinueTimeout: time.Second, ResponseHeaderTimeout: options.ResponseHeaderTimeout,
		MaxResponseHeaderBytes: 1 << 20,
	}
	h := &Handler{router: router, logger: logger, transport: transport, events: options.Events}
	h.health = health.New(router.Routes(), options.ConnectTimeout, logger, h.observeHealth)
	if h.events != nil {
		for _, route := range router.Routes() {
			for _, upstream := range route.Upstreams {
				routeName, upstreamName := route.Name, upstream.Name
				upstream.ObserveCircuit(func(from, to string) {
					h.events.Publish(observe.Event{Type: observe.CircuitChanged, Route: routeName, Upstream: upstreamName, From: from, To: to})
				})
			}
			if route.Shadow != nil {
				routeName := route.Name
				route.Shadow.SetObserver(func(result shadow.Result) { h.observeShadow(routeName, result) })
			}
		}
	}
	if options.Capture.Enabled {
		store, err := capture.New(options.Capture, logger)
		if err != nil {
			return nil, err
		}
		h.capture = store
	}
	h.proxy = &httputil.ReverseProxy{
		Transport: &resilienceTransport{base: transport, logger: logger, events: options.Events},
		Rewrite:   h.rewrite, ErrorHandler: h.proxyError, FlushInterval: 100 * time.Millisecond,
		ErrorLog: log.New(slogWriter{logger: logger}, "", 0),
	}
	return h, nil
}

func (h *Handler) Start(ctx context.Context) {
	h.health.Start(ctx)
	if h.capture != nil {
		h.capture.Start()
	}
	for _, route := range h.router.Routes() {
		if route.Shadow != nil {
			route.Shadow.Start(ctx)
		}
	}
}

func (h *Handler) Close() {
	for _, route := range h.router.Routes() {
		if route.Shadow != nil {
			route.Shadow.Close()
		}
	}
	h.health.Close()
	if h.capture != nil {
		h.capture.Close()
	}
	h.transport.CloseIdleConnections()
}

func (h *Handler) CloseIdleConnections() { h.transport.CloseIdleConnections() }

func (h *Handler) ServeHTTP(w http.ResponseWriter, req *http.Request) {
	if !safeRequestPath(req.URL.Path) {
		http.Error(w, "ambiguous request path", http.StatusBadRequest)
		return
	}
	route := h.router.Match(req)
	if route == nil {
		http.Error(w, "no route matched", http.StatusNotFound)
		return
	}
	route.StartRequest()
	started := time.Now()
	recorder := newStatusRecorder(w)
	bodyPresent := req.Body != nil && req.Body != http.NoBody
	state := &requestState{bodyComplete: !bodyPresent, bodyPresent: bodyPresent, retryableBody: !bodyPresent}
	if h.events != nil {
		state.requestID = h.events.NewRequestID()
		h.events.Publish(observe.Event{Type: observe.RequestStarted, RequestID: state.requestID, Route: route.Name, Method: req.Method, Path: req.URL.Path})
	}
	defer h.finishRequest(route, recorder, req, state, started)

	if route.Limiter != nil {
		if !route.Limiter.Allow() {
			route.RecordRateLimited()
			state.policyRejected = true
			h.publish(observe.Event{Type: observe.RequestRateLimited, RequestID: state.requestID, Route: route.Name, Method: req.Method, Path: req.URL.Path, Status: http.StatusTooManyRequests})
			recorder.Header().Set("Retry-After", "1")
			http.Error(recorder, "rate limit exceeded", http.StatusTooManyRequests)
			return
		}
		h.publish(observe.Event{Type: observe.RateLimitPassed, RequestID: state.requestID, Route: route.Name, Method: req.Method, Path: req.URL.Path})
	}

	ctx := req.Context()
	var cancel context.CancelFunc
	if route.RequestTimeout > 0 {
		ctx, cancel = context.WithTimeout(ctx, route.RequestTimeout)
		defer cancel()
	}
	ctx = withRoute(ctx, route)
	ctx = withRequestState(ctx, state)
	req = req.WithContext(ctx)

	if route.Fault != nil {
		outcome := route.Fault.Decide(req)
		if outcome.Latency > 0 {
			route.RecordFault()
			state.faultInjected = true
			h.publish(observe.Event{Type: observe.FaultInjected, RequestID: state.requestID, Route: route.Name, Method: req.Method, Path: req.URL.Path, DurationMS: milliseconds(outcome.Latency), Detail: "latency"})
			recorder.Header().Add("X-FaultGate-Fault", "injected-latency")
			if err := route.Fault.Wait(req.Context(), outcome.Latency); err != nil {
				if errors.Is(err, context.DeadlineExceeded) {
					http.Error(recorder, "request timed out during injected latency", http.StatusGatewayTimeout)
				} else {
					http.Error(recorder, "client canceled request", 499)
				}
				return
			}
		}
		if outcome.Status != 0 {
			route.RecordFault()
			state.faultInjected = true
			state.policyRejected = true
			h.publish(observe.Event{Type: observe.FaultInjected, RequestID: state.requestID, Route: route.Name, Method: req.Method, Path: req.URL.Path, Status: outcome.Status, Detail: "http_error"})
			recorder.Header().Add("X-FaultGate-Fault", "injected-error")
			http.Error(recorder, http.StatusText(outcome.Status), outcome.Status)
			return
		}
		if outcome.ConnectionFailure {
			route.RecordFault()
			state.faultInjected = true
			state.policyRejected = true
			h.publish(observe.Event{Type: observe.FaultInjected, RequestID: state.requestID, Route: route.Name, Method: req.Method, Path: req.URL.Path, Status: http.StatusBadGateway, Detail: "connection_failure"})
			recorder.Header().Add("X-FaultGate-Fault", "injected-connection-failure")
			http.Error(recorder, "simulated upstream connection failure", http.StatusBadGateway)
			return
		}
	}

	retryRequested := route.Retry.Attempts > 1 && route.Retry.AllowsMethod(req.Method)
	if err := bufferRequestBody(req, state, h.maxBuffer(route, retryRequested)); err != nil {
		state.policyRejected = true
		http.Error(recorder, "read request body: "+err.Error(), http.StatusBadRequest)
		return
	}
	state.retryableBody = !state.bodyPresent || (state.bodyComplete && int64(len(state.body)) <= route.MaxBodyBytes)
	if retryRequested && !state.retryableBody {
		h.logger.Debug("request body is not replayable; retries disabled", "route", route.Name, "contentLength", req.ContentLength, "maxBodyBytes", route.MaxBodyBytes)
	}

	var shadowPrimary chan<- shadow.Primary
	if route.Shadow != nil && !route.Shadow.IsShadow(req.Header.Get("X-FaultGate-Shadow")) {
		shadowPrimary, _ = route.Shadow.Dispatch(shadow.Request{
			Method: req.Method, Path: route.RewritePath(req.URL.Path), RawPath: route.RewriteRawPath(req.URL.RawPath), RawQuery: req.URL.RawQuery,
			Header: req.Header, Body: state.body, BodyComplete: !state.bodyPresent || state.bodyComplete, RequestID: state.requestID,
		})
		if shadowPrimary != nil {
			route.RecordShadow()
			h.publish(observe.Event{Type: observe.ShadowStarted, RequestID: state.requestID, Route: route.Name, Method: req.Method, Path: req.URL.Path})
		}
	}

	h.proxy.ServeHTTP(recorder, req)
	if shadowPrimary != nil {
		shadowPrimary <- shadow.Primary{Status: recorder.status, Latency: time.Since(started), Headers: recorder.Header().Clone(), BodyHash: recorder.bodyHash()}
	}
}

func safeRequestPath(path string) bool {
	if path == "" || path[0] != '/' {
		return false
	}
	segmentStart := 1
	for i := 1; i <= len(path); i++ {
		if i < len(path) {
			character := path[i]
			if character == '\\' || character < 0x20 || character == 0x7f {
				return false
			}
			if character != '/' {
				continue
			}
		}
		segment := path[segmentStart:i]
		if segment == "." || segment == ".." {
			return false
		}
		segmentStart = i + 1
	}
	return true
}

func (h *Handler) maxBuffer(route *routing.Route, retryRequested bool) int64 {
	var maximum int64
	if retryRequested {
		maximum = route.MaxBodyBytes
	}
	if route.Shadow != nil && route.Shadow.MaxBodyBytes() > maximum {
		maximum = route.Shadow.MaxBodyBytes()
	}
	if h.capture != nil && h.capture.MaxBodyBytes() > maximum {
		maximum = h.capture.MaxBodyBytes()
	}
	return maximum
}

func (h *Handler) finishRequest(route *routing.Route, recorder *statusRecorder, req *http.Request, state *requestState, started time.Time) {
	latency := time.Since(started)
	success := recorder.status < http.StatusInternalServerError && !state.policyRejected
	route.FinishRequest(success, latency)
	if !success {
		h.logger.Debug("request failed", "route", route.Name, "status", recorder.status, "latency", latency)
	}
	h.publish(observe.Event{Type: observe.RequestCompleted, RequestID: state.requestID, Route: route.Name, Method: req.Method, Path: req.URL.Path, Upstream: state.selectedUpstream, Status: recorder.status, Attempt: state.retries + 1, DurationMS: milliseconds(latency)})
	if h.capture == nil {
		return
	}
	bodyCaptured := !state.bodyPresent || (state.bodyComplete && int64(len(state.body)) <= h.capture.MaxBodyBytes())
	id, err := h.capture.Add(capture.Record{
		Timestamp: started.UTC(), Method: req.Method, Path: req.URL.Path, RawPath: req.URL.RawPath, RawQuery: req.URL.RawQuery,
		Headers: req.Header, Body: state.body, BodyCaptured: bodyCaptured, Route: route.Name,
		Upstream: state.selectedUpstream, Status: recorder.status, Latency: latency, RetryCount: state.retries, FaultInjected: state.faultInjected,
	})
	if err != nil {
		h.logger.Error("capture request", "route", route.Name, "error", err)
		return
	}
	h.logger.Debug("request captured", "route", route.Name, "captureID", id)
}

func (h *Handler) publish(event observe.Event) {
	if h.events != nil {
		h.events.Publish(event)
	}
}

func (h *Handler) observeHealth(route, upstream string, healthy bool) {
	state := "unhealthy"
	if healthy {
		state = "healthy"
	}
	h.publish(observe.Event{Type: observe.HealthChanged, Route: route, Upstream: upstream, To: state})
}

func (h *Handler) observeShadow(route string, result shadow.Result) {
	headersMatched := true
	for _, matched := range result.HeaderMatches {
		headersMatched = headersMatched && matched
	}
	h.publish(observe.Event{Type: observe.ShadowCompared, RequestID: result.RequestID, Route: route, Shadow: &observe.ShadowComparison{
		PrimaryStatus: result.PrimaryStatus, ShadowStatus: result.ShadowStatus,
		PrimaryMS: milliseconds(result.PrimaryLatency), ShadowMS: milliseconds(result.ShadowLatency),
		StatusMatch: result.StatusMatch, BodyHashMatch: result.BodyHashMatch, HeadersMatched: headersMatched, Error: result.Error,
	}})
}

func milliseconds(duration time.Duration) float64 {
	return float64(duration) / float64(time.Millisecond)
}

func (h *Handler) rewrite(pr *httputil.ProxyRequest) {
	route := routeFromContext(pr.In.Context())
	pr.Out.URL.Path = route.RewritePath(pr.Out.URL.Path)
	pr.Out.URL.RawPath = route.RewriteRawPath(pr.Out.URL.RawPath)
	pr.Out.URL.Scheme = route.Upstreams[0].URL.Scheme
	pr.Out.URL.Host = route.Upstreams[0].URL.Host
	pr.Out.Host = ""
	pr.SetXForwarded()
}

func (h *Handler) proxyError(w http.ResponseWriter, req *http.Request, err error) {
	route := routeFromContext(req.Context())
	status, message := http.StatusBadGateway, "upstream unavailable"
	switch {
	case errors.Is(err, context.Canceled):
		status, message = 499, "client canceled request"
	case errors.Is(err, balancer.ErrNoUpstream):
		status, message = http.StatusServiceUnavailable, "no eligible upstream available"
	case errors.Is(err, context.DeadlineExceeded):
		status, message = http.StatusGatewayTimeout, "upstream request timed out"
	case isTimeout(err):
		status, message = http.StatusGatewayTimeout, "upstream response timed out"
	}
	if status == 499 {
		h.logger.Debug("client canceled request", "route", route.Name, "error", err)
	} else {
		h.logger.Warn("upstream request error", "route", route.Name, "status", status, "error", err)
	}
	http.Error(w, message, status)
}

func isTimeout(err error) bool {
	var netErr net.Error
	return errors.As(err, &netErr) && netErr.Timeout()
}

func bufferRequestBody(req *http.Request, state *requestState, limit int64) error {
	if !state.bodyPresent {
		return nil
	}
	if limit <= 0 || req.ContentLength > limit {
		state.bodyComplete = false
		req.GetBody = nil
		return nil
	}
	data, err := io.ReadAll(io.LimitReader(req.Body, limit+1))
	if err != nil {
		return err
	}
	if int64(len(data)) > limit {
		req.Body = &prefixedReadCloser{Reader: io.MultiReader(bytes.NewReader(data), req.Body), closer: req.Body}
		state.bodyComplete = false
		req.GetBody = nil
		return nil
	}
	if err := req.Body.Close(); err != nil {
		return fmt.Errorf("close original body: %w", err)
	}
	state.body, state.bodyComplete = append([]byte(nil), data...), true
	req.Body = io.NopCloser(bytes.NewReader(data))
	req.GetBody = func() (io.ReadCloser, error) { return io.NopCloser(bytes.NewReader(data)), nil }
	return nil
}

type prefixedReadCloser struct {
	io.Reader
	closer io.Closer
}

func (r *prefixedReadCloser) Close() error { return r.closer.Close() }

type slogWriter struct{ logger *slog.Logger }

func (w slogWriter) Write(message []byte) (int, error) {
	w.logger.Warn("reverse proxy error", "detail", string(bytes.TrimSpace(message)))
	return len(message), nil
}

type statusRecorder struct {
	http.ResponseWriter
	status      int
	wroteHeader bool
	hash        hash.Hash
}

func newStatusRecorder(w http.ResponseWriter) *statusRecorder {
	return &statusRecorder{ResponseWriter: w, status: http.StatusOK, hash: sha256.New()}
}
func (w *statusRecorder) WriteHeader(status int) {
	if w.wroteHeader {
		return
	}
	w.status, w.wroteHeader = status, true
	w.ResponseWriter.WriteHeader(status)
}
func (w *statusRecorder) Write(p []byte) (int, error) {
	if !w.wroteHeader {
		w.WriteHeader(http.StatusOK)
	}
	n, err := w.ResponseWriter.Write(p)
	if n > 0 {
		_, _ = w.hash.Write(p[:n])
	}
	return n, err
}
func (w *statusRecorder) Unwrap() http.ResponseWriter { return w.ResponseWriter }
func (w *statusRecorder) bodyHash() string            { return hex.EncodeToString(w.hash.Sum(nil)) }
