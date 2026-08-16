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
}

type Handler struct {
	router    *routing.Router
	logger    *slog.Logger
	transport *http.Transport
	health    *health.Manager
	capture   *capture.Store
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
	h := &Handler{router: router, logger: logger, transport: transport}
	h.health = health.New(router.Routes(), options.ConnectTimeout, logger)
	if options.Capture.Enabled {
		store, err := capture.New(options.Capture, logger)
		if err != nil {
			return nil, err
		}
		h.capture = store
	}
	h.proxy = &httputil.ReverseProxy{
		Transport: &resilienceTransport{base: transport, logger: logger},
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
	defer h.finishRequest(route, recorder, req, state, started)

	if route.Limiter != nil && !route.Limiter.Allow() {
		route.RecordRateLimited()
		state.policyRejected = true
		recorder.Header().Set("Retry-After", "1")
		http.Error(recorder, "rate limit exceeded", http.StatusTooManyRequests)
		return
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
			recorder.Header().Add("X-FaultGate-Fault", "injected-error")
			http.Error(recorder, http.StatusText(outcome.Status), outcome.Status)
			return
		}
		if outcome.ConnectionFailure {
			route.RecordFault()
			state.faultInjected = true
			state.policyRejected = true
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
			Header: req.Header, Body: state.body, BodyComplete: !state.bodyPresent || state.bodyComplete,
		})
		if shadowPrimary != nil {
			route.RecordShadow()
		}
	}

	h.proxy.ServeHTTP(recorder, req)
	if shadowPrimary != nil {
		shadowPrimary <- shadow.Primary{Status: recorder.status, Latency: time.Since(started), Headers: recorder.Header().Clone(), BodyHash: recorder.bodyHash()}
	}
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
