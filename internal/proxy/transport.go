package proxy

import (
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httputil"
	"net/url"
	"sync"
	"time"

	"github.com/faultgate/faultgate/internal/observe"
	"github.com/faultgate/faultgate/internal/retry"
)

const retryDrainLimit = 32 << 10

type resilienceTransport struct {
	base   http.RoundTripper
	logger *slog.Logger
	events *observe.Hub
}

func (t *resilienceTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	route := routeFromContext(req.Context())
	state := requestStateFromContext(req.Context())
	maxAttempts := route.Retry.Attempts
	if maxAttempts < 1 {
		maxAttempts = 1
	}
	if !route.Retry.AllowsMethod(req.Method) || !state.retryableBody {
		maxAttempts = 1
	}
	var lastErr error
	for attempt := 1; attempt <= maxAttempts; attempt++ {
		if attempt > 1 {
			delay := route.Retry.Delay(attempt - 1)
			t.publish(observe.Event{Type: observe.RetryAttempted, RequestID: state.requestID, Route: route.Name, Method: req.Method, Path: req.URL.Path, Attempt: attempt, DurationMS: milliseconds(delay), Detail: "backoff"})
			if err := retry.Sleep(req.Context(), delay); err != nil {
				return nil, err
			}
			route.RecordRetry()
			state.retries++
		}
		upstream, err := route.Balancer.Pick()
		if err != nil {
			t.publish(observe.Event{Type: observe.EligibilityChecked, RequestID: state.requestID, Route: route.Name, Method: req.Method, Path: req.URL.Path, Attempt: attempt, Status: http.StatusServiceUnavailable, Detail: "no_eligible_upstream"})
			return nil, err
		}
		t.publish(observe.Event{Type: observe.EligibilityChecked, RequestID: state.requestID, Route: route.Name, Method: req.Method, Path: req.URL.Path, Attempt: attempt, Detail: "eligible"})
		state.selectedUpstream = upstream.Name
		t.publish(observe.Event{Type: observe.BackendSelected, RequestID: state.requestID, Route: route.Name, Method: req.Method, Path: req.URL.Path, Upstream: upstream.Name, Attempt: attempt})
		attemptReq, err := requestForAttempt(req, upstream.URL, attempt)
		if err != nil {
			upstream.Release(false, 0)
			return nil, err
		}
		started := time.Now()
		resp, err := t.base.RoundTrip(attemptReq)
		if err != nil {
			latency := time.Since(started)
			upstream.Release(false, latency)
			t.publish(observe.Event{Type: observe.AttemptCompleted, RequestID: state.requestID, Route: route.Name, Method: req.Method, Path: req.URL.Path, Upstream: upstream.Name, Attempt: attempt, DurationMS: milliseconds(latency), Detail: "transport_error"})
			lastErr = err
			if attempt < maxAttempts && req.Context().Err() == nil {
				continue
			}
			return nil, err
		}
		status := resp.StatusCode
		resp.Body = &trackedBody{ReadCloser: resp.Body, finish: func(success bool) {
			latency := time.Since(started)
			upstream.Release(success, latency)
			detail := ""
			if !success && status < 500 {
				detail = "response_stream_error"
			}
			t.publish(observe.Event{Type: observe.AttemptCompleted, RequestID: state.requestID, Route: route.Name, Method: req.Method, Path: req.URL.Path, Upstream: upstream.Name, Attempt: attempt, Status: status, DurationMS: milliseconds(latency), Detail: detail})
		}, success: resp.StatusCode < 500}
		if resp.StatusCode < 500 || attempt == maxAttempts {
			return resp, nil
		}
		io.Copy(io.Discard, io.LimitReader(resp.Body, retryDrainLimit))
		resp.Body.Close()
		t.logger.Debug("retrying upstream response", "route", route.Name, "upstream", upstream.Name, "status", resp.StatusCode, "attempt", attempt)
	}
	return nil, lastErr
}

func (t *resilienceTransport) publish(event observe.Event) {
	if t.events != nil {
		t.events.Publish(event)
	}
}

func requestForAttempt(original *http.Request, targetURL *url.URL, attempt int) (*http.Request, error) {
	clone := original.Clone(original.Context())
	if attempt > 1 && original.Body != nil && original.Body != http.NoBody {
		body, err := original.GetBody()
		if err != nil {
			return nil, err
		}
		clone.Body = body
	}
	proxyRequest := httputil.ProxyRequest{In: original, Out: clone}
	proxyRequest.SetURL(targetURL)
	return clone, nil
}

type trackedBody struct {
	io.ReadCloser
	once    sync.Once
	finish  func(bool)
	success bool
}

func (b *trackedBody) Read(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p)
	if err != nil {
		success := b.success && errors.Is(err, io.EOF)
		b.once.Do(func() { b.finish(success) })
	}
	return n, err
}

func (b *trackedBody) Close() error {
	err := b.ReadCloser.Close()
	b.once.Do(func() { b.finish(b.success && err == nil) })
	return err
}
