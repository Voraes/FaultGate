package fault

import (
	"context"
	cryptorand "crypto/rand"
	"encoding/binary"
	"math/rand/v2"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/faultgate/faultgate/internal/config"
)

type Outcome struct {
	Latency           time.Duration
	Status            int
	ConnectionFailure bool
}

type Engine struct {
	config  config.Fault
	methods map[string]struct{}
	mu      sync.Mutex
	random  *rand.Rand
}

func New(cfg config.Fault) *Engine {
	seed := cfg.Seed
	if seed == 0 {
		var bytes [8]byte
		if _, err := cryptorand.Read(bytes[:]); err == nil {
			seed = binary.LittleEndian.Uint64(bytes[:])
		} else {
			seed = uint64(time.Now().UnixNano())
		}
	}
	methods := make(map[string]struct{}, len(cfg.Match.Methods))
	for _, method := range cfg.Match.Methods {
		methods[method] = struct{}{}
	}
	return &Engine{config: cfg, methods: methods, random: rand.New(rand.NewPCG(seed, seed^0x9e3779b97f4a7c15))}
}

func (e *Engine) Decide(req *http.Request) Outcome {
	if !e.matches(req) {
		return Outcome{}
	}
	return Outcome{Latency: e.latency(), Status: e.status(), ConnectionFailure: e.sample(e.config.Connection.Probability)}
}

func (e *Engine) Wait(ctx context.Context, delay time.Duration) error {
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

func (e *Engine) matches(req *http.Request) bool {
	if len(e.methods) > 0 {
		if _, ok := e.methods[req.Method]; !ok {
			return false
		}
	}
	prefix := e.config.Match.PathPrefix
	if prefix != "" && prefix != "/" && req.URL.Path != prefix && !strings.HasPrefix(req.URL.Path, strings.TrimSuffix(prefix, "/")+"/") {
		return false
	}
	header := e.config.Match.Header
	if header.Name != "" {
		values, exists := req.Header[http.CanonicalHeaderKey(header.Name)]
		if !exists {
			return false
		}
		if header.Value != "" {
			matched := false
			for _, value := range values {
				if value == header.Value {
					matched = true
					break
				}
			}
			if !matched {
				return false
			}
		}
	}
	return true
}

func (e *Engine) latency() time.Duration {
	if e.sample(e.config.Latency.Probability) {
		return e.config.Latency.Delay
	}
	return 0
}

func (e *Engine) status() int {
	if e.sample(e.config.Error.Probability) {
		return e.config.Error.Status
	}
	return 0
}

func (e *Engine) sample(probability float64) bool {
	if probability <= 0 {
		return false
	}
	if probability >= 1 {
		return true
	}
	e.mu.Lock()
	value := e.random.Float64()
	e.mu.Unlock()
	return value < probability
}
