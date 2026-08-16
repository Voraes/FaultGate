package retry

import (
	"context"
	"math"
	"math/rand/v2"
	"net/http"
	"time"
)

type Policy struct {
	Attempts     int
	Backoff      string
	InitialDelay time.Duration
	MaxDelay     time.Duration
	Jitter       float64
	RetryUnsafe  bool
}

func (p Policy) AllowsMethod(method string) bool {
	if p.RetryUnsafe {
		return true
	}
	switch method {
	case http.MethodGet, http.MethodHead, http.MethodOptions:
		return true
	default:
		return false
	}
}

func (p Policy) Delay(retryNumber int) time.Duration {
	if retryNumber < 1 {
		return 0
	}
	delay := p.InitialDelay
	if p.Backoff == "exponential" || p.Backoff == "exponential-jitter" {
		exponent := math.Pow(2, float64(retryNumber-1))
		if exponent >= float64(math.MaxInt64)/float64(max(delay, 1)) {
			delay = p.MaxDelay
		} else {
			delay *= time.Duration(exponent)
		}
	}
	if delay > p.MaxDelay {
		delay = p.MaxDelay
	}
	if p.Backoff == "exponential-jitter" && delay > 0 && p.Jitter > 0 {
		span := float64(delay) * p.Jitter
		factor := float64(delay) - span + rand.Float64()*(2*span)
		delay = time.Duration(factor)
		if delay < 0 {
			return 0
		}
		if delay > p.MaxDelay {
			delay = p.MaxDelay
		}
	}
	return delay
}

func Sleep(ctx context.Context, delay time.Duration) error {
	if delay <= 0 {
		return nil
	}
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}
