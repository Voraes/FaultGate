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

	"github.com/faultgate/faultgate/internal/retry"
)

const retryDrainLimit = 32 << 10

type resilienceTransport struct {
	base   http.RoundTripper
	logger *slog.Logger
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
			if err := retry.Sleep(req.Context(), route.Retry.Delay(attempt-1)); err != nil {
				return nil, err
			}
			route.RecordRetry()
			state.retries++
		}
		upstream, err := route.Balancer.Pick()
		if err != nil {
			return nil, err
		}
		state.selectedUpstream = upstream.Name
		attemptReq, err := requestForAttempt(req, upstream.URL, attempt)
		if err != nil {
			upstream.Release(false, 0)
			return nil, err
		}
		started := time.Now()
		resp, err := t.base.RoundTrip(attemptReq)
		if err != nil {
			upstream.Release(false, time.Since(started))
			lastErr = err
			if attempt < maxAttempts && req.Context().Err() == nil {
				continue
			}
			return nil, err
		}
		resp.Body = &trackedBody{ReadCloser: resp.Body, finish: func(success bool) { upstream.Release(success, time.Since(started)) }, success: resp.StatusCode < 500}
		if resp.StatusCode < 500 || attempt == maxAttempts {
			return resp, nil
		}
		io.Copy(io.Discard, io.LimitReader(resp.Body, retryDrainLimit))
		resp.Body.Close()
		t.logger.Debug("retrying upstream response", "route", route.Name, "upstream", upstream.Name, "status", resp.StatusCode, "attempt", attempt)
	}
	return nil, lastErr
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
