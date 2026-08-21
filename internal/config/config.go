package config

import (
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
)

const (
	defaultListen          = ":8080"
	defaultShutdownTimeout = 10 * time.Second
	maxConfigBytes         = 1 << 20
	maxRetryBodyBytes      = 64 << 20
	maxRetryAttempts       = 10
	maxCaptureBodyBudget   = 64 << 20
	maxCaptureMemoryBudget = 128 << 20
	maxCaptureHeaderBytes  = 32 << 10
)

type Config struct {
	Server        Server        `yaml:"server"`
	Transport     Transport     `yaml:"transport"`
	Observability Observability `yaml:"observability"`
	Capture       Capture       `yaml:"capture"`
	Routes        []Route       `yaml:"routes"`
}

type Server struct {
	Listen          string        `yaml:"listen"`
	ShutdownTimeout time.Duration `yaml:"-"`
	LogLevel        string        `yaml:"logLevel"`
	RawShutdown     string        `yaml:"shutdownTimeout"`
}

type Route struct {
	Name           string         `yaml:"name"`
	Match          Match          `yaml:"match"`
	Rewrite        Rewrite        `yaml:"rewrite"`
	Upstreams      []Upstream     `yaml:"upstreams"`
	LoadBalancing  LoadBalancing  `yaml:"loadBalancing"`
	Timeout        Timeout        `yaml:"timeout"`
	Retry          Retry          `yaml:"retry"`
	CircuitBreaker CircuitBreaker `yaml:"circuitBreaker"`
	RateLimit      RateLimit      `yaml:"rateLimit"`
	HealthCheck    HealthCheck    `yaml:"healthCheck"`
	Fault          Fault          `yaml:"fault"`
	Shadow         Shadow         `yaml:"shadow"`
}

type Capture struct {
	Enabled       bool     `yaml:"enabled"`
	File          string   `yaml:"file"`
	Capacity      int      `yaml:"capacity"`
	MaxBodyBytes  int64    `yaml:"maxBodyBytes"`
	RedactHeaders []string `yaml:"redactHeaders"`
}

type Observability struct {
	Listen        string `yaml:"listen"`
	EventCapacity int    `yaml:"eventCapacity"`
	Pprof         bool   `yaml:"pprof"`
}

type Fault struct {
	Enabled    bool            `yaml:"-"`
	Seed       uint64          `yaml:"seed"`
	Match      FaultMatch      `yaml:"match"`
	Latency    FaultLatency    `yaml:"latency"`
	Error      FaultError      `yaml:"error"`
	Connection FaultConnection `yaml:"connection"`
}

type FaultMatch struct {
	Methods    []string    `yaml:"methods"`
	PathPrefix string      `yaml:"pathPrefix"`
	Header     HeaderMatch `yaml:"header"`
}

type HeaderMatch struct {
	Name  string `yaml:"name"`
	Value string `yaml:"value"`
}

type FaultLatency struct {
	Probability float64       `yaml:"probability"`
	Delay       time.Duration `yaml:"-"`
	RawDelay    string        `yaml:"delay"`
}

type FaultError struct {
	Probability float64 `yaml:"probability"`
	Status      int     `yaml:"status"`
}

type FaultConnection struct {
	Probability float64 `yaml:"probability"`
}

type Shadow struct {
	Enabled          bool          `yaml:"-"`
	URL              string        `yaml:"url"`
	Percentage       float64       `yaml:"percentage"`
	ConcurrencyLimit int           `yaml:"concurrencyLimit"`
	Timeout          time.Duration `yaml:"-"`
	RawTimeout       string        `yaml:"timeout"`
	MaxBodyBytes     int64         `yaml:"maxBodyBytes"`
	CompareHeaders   []string      `yaml:"compareHeaders"`
}

type Transport struct {
	ConnectTimeout        time.Duration `yaml:"-"`
	ResponseHeaderTimeout time.Duration `yaml:"-"`
	RawConnect            string        `yaml:"connectTimeout"`
	RawResponseHeader     string        `yaml:"responseHeaderTimeout"`
}

type Timeout struct {
	Request    time.Duration `yaml:"-"`
	RawRequest string        `yaml:"request"`
}

type Retry struct {
	Attempts     int           `yaml:"attempts"`
	Backoff      string        `yaml:"backoff"`
	InitialDelay time.Duration `yaml:"-"`
	MaxDelay     time.Duration `yaml:"-"`
	RawInitial   string        `yaml:"initialDelay"`
	RawMax       string        `yaml:"maxDelay"`
	Jitter       float64       `yaml:"jitter"`
	RetryUnsafe  bool          `yaml:"retryUnsafe"`
	MaxBodyBytes int64         `yaml:"maxBodyBytes"`
}

type CircuitBreaker struct {
	Enabled          bool          `yaml:"-"`
	FailureThreshold int           `yaml:"failureThreshold"`
	OpenDuration     time.Duration `yaml:"-"`
	RawOpenDuration  string        `yaml:"openDuration"`
	HalfOpenProbes   int           `yaml:"halfOpenProbeLimit"`
}

type RateLimit struct {
	Enabled   bool          `yaml:"-"`
	Requests  int           `yaml:"requests"`
	Window    time.Duration `yaml:"-"`
	RawWindow string        `yaml:"window"`
	Burst     int           `yaml:"burst"`
}

type HealthCheck struct {
	Enabled            bool          `yaml:"-"`
	Path               string        `yaml:"path"`
	Interval           time.Duration `yaml:"-"`
	Timeout            time.Duration `yaml:"-"`
	RawInterval        string        `yaml:"interval"`
	RawTimeout         string        `yaml:"timeout"`
	HealthyThreshold   int           `yaml:"healthyThreshold"`
	UnhealthyThreshold int           `yaml:"unhealthyThreshold"`
}

type Match struct {
	Path       string   `yaml:"path"`
	PathPrefix string   `yaml:"pathPrefix"`
	Methods    []string `yaml:"methods"`
}

type Rewrite struct {
	StripPrefix string `yaml:"stripPrefix"`
}

type Upstream struct {
	Name   string `yaml:"name"`
	URL    string `yaml:"url"`
	Weight int    `yaml:"weight"`
}

type LoadBalancing struct {
	Strategy string `yaml:"strategy"`
}

func Load(path string) (*Config, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("read configuration: %w", err)
	}
	defer file.Close()
	b, err := io.ReadAll(io.LimitReader(file, maxConfigBytes+1))
	if err != nil {
		return nil, fmt.Errorf("read configuration: %w", err)
	}
	if len(b) > maxConfigBytes {
		return nil, fmt.Errorf("read configuration: file exceeds %d bytes", maxConfigBytes)
	}
	return parse(b)
}

func parse(b []byte) (*Config, error) {
	var cfg Config
	dec := yaml.NewDecoder(strings.NewReader(string(b)))
	dec.KnownFields(true)
	if err := dec.Decode(&cfg); err != nil {
		return nil, fmt.Errorf("parse configuration: %w", err)
	}
	var extra any
	if err := dec.Decode(&extra); !errors.Is(err, io.EOF) {
		if err != nil {
			return nil, fmt.Errorf("parse configuration: %w", err)
		}
		return nil, errors.New("parse configuration: multiple YAML documents are not supported")
	}
	cfg.defaults()
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	return &cfg, nil
}

func (c *Config) defaults() {
	if c.Server.Listen == "" {
		c.Server.Listen = defaultListen
	}
	if c.Server.RawShutdown == "" {
		c.Server.ShutdownTimeout = defaultShutdownTimeout
	} else if d, err := time.ParseDuration(c.Server.RawShutdown); err == nil {
		c.Server.ShutdownTimeout = d
	}
	if c.Server.LogLevel == "" {
		c.Server.LogLevel = "info"
	}
	if c.Transport.RawConnect == "" {
		c.Transport.RawConnect = "5s"
	}
	if c.Transport.RawResponseHeader == "" {
		c.Transport.RawResponseHeader = "30s"
	}
	c.Transport.ConnectTimeout, _ = time.ParseDuration(c.Transport.RawConnect)
	c.Transport.ResponseHeaderTimeout, _ = time.ParseDuration(c.Transport.RawResponseHeader)
	if c.Observability.Listen == "" {
		c.Observability.Listen = "127.0.0.1:9090"
	}
	if c.Observability.EventCapacity == 0 {
		c.Observability.EventCapacity = 1000
	}
	if c.Capture.Enabled {
		if c.Capture.File == "" {
			c.Capture.File = ".faultgate-captures.json"
		}
		if c.Capture.Capacity == 0 {
			c.Capture.Capacity = 1000
		}
		if c.Capture.MaxBodyBytes == 0 {
			c.Capture.MaxBodyBytes = 64 << 10
		}
		defaults := []string{"Authorization", "Cookie", "Set-Cookie", "X-API-Key", "X-FaultGate-Shadow"}
		c.Capture.RedactHeaders = append(defaults, c.Capture.RedactHeaders...)
	}
	for i := range c.Routes {
		r := &c.Routes[i]
		if r.LoadBalancing.Strategy == "" {
			r.LoadBalancing.Strategy = "round-robin"
		}
		for j := range r.Upstreams {
			u := &r.Upstreams[j]
			if u.Weight == 0 {
				u.Weight = 1
			}
			if u.Name == "" {
				u.Name = fmt.Sprintf("%s-%d", r.Name, j+1)
			}
		}
		for j := range r.Match.Methods {
			r.Match.Methods[j] = strings.ToUpper(r.Match.Methods[j])
		}
		if r.Timeout.RawRequest != "" {
			r.Timeout.Request, _ = time.ParseDuration(r.Timeout.RawRequest)
		}
		if r.Retry.Attempts == 0 {
			r.Retry.Attempts = 1
		}
		if r.Retry.Backoff == "" {
			r.Retry.Backoff = "fixed"
		}
		if r.Retry.RawInitial == "" {
			r.Retry.RawInitial = "50ms"
		}
		if r.Retry.RawMax == "" {
			r.Retry.RawMax = "500ms"
		}
		r.Retry.InitialDelay, _ = time.ParseDuration(r.Retry.RawInitial)
		r.Retry.MaxDelay, _ = time.ParseDuration(r.Retry.RawMax)
		if r.Retry.Jitter == 0 {
			r.Retry.Jitter = 0.2
		}
		if r.Retry.MaxBodyBytes == 0 {
			r.Retry.MaxBodyBytes = 1 << 20
		}

		r.CircuitBreaker.Enabled = r.CircuitBreaker.FailureThreshold != 0 || r.CircuitBreaker.RawOpenDuration != "" || r.CircuitBreaker.HalfOpenProbes != 0
		if r.CircuitBreaker.Enabled {
			if r.CircuitBreaker.FailureThreshold == 0 {
				r.CircuitBreaker.FailureThreshold = 5
			}
			if r.CircuitBreaker.RawOpenDuration == "" {
				r.CircuitBreaker.RawOpenDuration = "30s"
			}
			if r.CircuitBreaker.HalfOpenProbes == 0 {
				r.CircuitBreaker.HalfOpenProbes = 1
			}
			r.CircuitBreaker.OpenDuration, _ = time.ParseDuration(r.CircuitBreaker.RawOpenDuration)
		}

		r.RateLimit.Enabled = r.RateLimit.Requests != 0 || r.RateLimit.RawWindow != "" || r.RateLimit.Burst != 0
		if r.RateLimit.Enabled {
			if r.RateLimit.RawWindow == "" {
				r.RateLimit.RawWindow = "1s"
			}
			if r.RateLimit.Burst == 0 {
				r.RateLimit.Burst = r.RateLimit.Requests
			}
			r.RateLimit.Window, _ = time.ParseDuration(r.RateLimit.RawWindow)
		}

		r.HealthCheck.Enabled = r.HealthCheck.Path != "" || r.HealthCheck.RawInterval != "" || r.HealthCheck.RawTimeout != "" || r.HealthCheck.HealthyThreshold != 0 || r.HealthCheck.UnhealthyThreshold != 0
		if r.HealthCheck.Enabled {
			if r.HealthCheck.Path == "" {
				r.HealthCheck.Path = "/health"
			}
			if r.HealthCheck.RawInterval == "" {
				r.HealthCheck.RawInterval = "5s"
			}
			if r.HealthCheck.RawTimeout == "" {
				r.HealthCheck.RawTimeout = "1s"
			}
			if r.HealthCheck.HealthyThreshold == 0 {
				r.HealthCheck.HealthyThreshold = 2
			}
			if r.HealthCheck.UnhealthyThreshold == 0 {
				r.HealthCheck.UnhealthyThreshold = 3
			}
			r.HealthCheck.Interval, _ = time.ParseDuration(r.HealthCheck.RawInterval)
			r.HealthCheck.Timeout, _ = time.ParseDuration(r.HealthCheck.RawTimeout)
		}

		for j := range r.Fault.Match.Methods {
			r.Fault.Match.Methods[j] = strings.ToUpper(r.Fault.Match.Methods[j])
		}
		r.Fault.Enabled = r.Fault.Latency.Probability != 0 || r.Fault.Error.Probability != 0 || r.Fault.Connection.Probability != 0
		if r.Fault.Latency.RawDelay != "" {
			r.Fault.Latency.Delay, _ = time.ParseDuration(r.Fault.Latency.RawDelay)
		}
		if r.Fault.Error.Probability > 0 && r.Fault.Error.Status == 0 {
			r.Fault.Error.Status = http.StatusServiceUnavailable
		}

		r.Shadow.Enabled = r.Shadow.URL != "" || r.Shadow.Percentage != 0 || r.Shadow.ConcurrencyLimit != 0 || r.Shadow.RawTimeout != "" || r.Shadow.MaxBodyBytes != 0 || len(r.Shadow.CompareHeaders) != 0
		if r.Shadow.Enabled {
			if r.Shadow.Percentage == 0 {
				r.Shadow.Percentage = 100
			}
			if r.Shadow.ConcurrencyLimit == 0 {
				r.Shadow.ConcurrencyLimit = 10
			}
			if r.Shadow.RawTimeout == "" {
				r.Shadow.RawTimeout = "1s"
			}
			if r.Shadow.MaxBodyBytes == 0 {
				r.Shadow.MaxBodyBytes = 1 << 20
			}
			if len(r.Shadow.CompareHeaders) == 0 {
				r.Shadow.CompareHeaders = []string{"Content-Type"}
			}
			r.Shadow.Timeout, _ = time.ParseDuration(r.Shadow.RawTimeout)
		}
	}
}

func (c *Config) Validate() error {
	var errs []error
	var proxyPort string
	if c.Server.RawShutdown != "" {
		d, err := time.ParseDuration(c.Server.RawShutdown)
		if err != nil || d <= 0 {
			errs = append(errs, errors.New("server: shutdownTimeout must be a positive duration"))
		}
	}
	if c.Server.Listen == "" {
		errs = append(errs, errors.New("server: listen cannot be empty"))
	} else if _, port, err := net.SplitHostPort(c.Server.Listen); err != nil {
		errs = append(errs, fmt.Errorf("server: invalid listen address %q: %v", c.Server.Listen, err))
	} else if number, err := strconv.Atoi(port); err != nil || number < 1 || number > 65535 {
		errs = append(errs, fmt.Errorf("server: listen port must be a number from 1 to 65535"))
	} else {
		proxyPort = port
	}
	switch c.Server.LogLevel {
	case "debug", "info", "warn", "error":
	default:
		errs = append(errs, fmt.Errorf("server: unknown log level %q", c.Server.LogLevel))
	}
	validateDuration := func(label, raw string, allowZero bool) time.Duration {
		d, err := time.ParseDuration(raw)
		if err != nil || d < 0 || (!allowZero && d == 0) {
			errs = append(errs, fmt.Errorf("%s must be a positive duration", label))
		}
		return d
	}
	validateDuration("transport: connectTimeout", c.Transport.RawConnect, false)
	validateDuration("transport: responseHeaderTimeout", c.Transport.RawResponseHeader, true)
	if host, port, err := net.SplitHostPort(c.Observability.Listen); err != nil {
		errs = append(errs, fmt.Errorf("observability: invalid listen address %q: %v", c.Observability.Listen, err))
	} else {
		address := net.ParseIP(host)
		if host != "localhost" && (address == nil || !address.IsLoopback()) {
			errs = append(errs, errors.New("observability: listen must use a loopback address or localhost"))
		}
		if number, parseErr := strconv.Atoi(port); parseErr != nil || number < 1 || number > 65535 {
			errs = append(errs, errors.New("observability: listen port must be a number from 1 to 65535"))
		}
		if proxyPort != "" && port == proxyPort {
			errs = append(errs, errors.New("observability: listen port must differ from server.listen port"))
		}
	}
	if c.Observability.EventCapacity < 100 || c.Observability.EventCapacity > 10_000 {
		errs = append(errs, errors.New("observability: eventCapacity must be between 100 and 10000"))
	}
	if c.Capture.Enabled {
		if c.Capture.File == "" {
			errs = append(errs, errors.New("capture: file is required"))
		}
		if c.Capture.Capacity < 1 || c.Capture.Capacity > 10_000 {
			errs = append(errs, errors.New("capture: capacity must be between 1 and 10000"))
		}
		if c.Capture.MaxBodyBytes < 0 || c.Capture.MaxBodyBytes > 1<<20 {
			errs = append(errs, errors.New("capture: maxBodyBytes must be between 0 and 1048576"))
		}
		if int64(c.Capture.Capacity)*c.Capture.MaxBodyBytes > maxCaptureBodyBudget {
			errs = append(errs, fmt.Errorf("capture: capacity multiplied by maxBodyBytes cannot exceed %d", maxCaptureBodyBudget))
		}
		if int64(c.Capture.Capacity)*(c.Capture.MaxBodyBytes+maxCaptureHeaderBytes) > maxCaptureMemoryBudget {
			errs = append(errs, fmt.Errorf("capture: configured ring memory budget cannot exceed %d", maxCaptureMemoryBudget))
		}
		for _, header := range c.Capture.RedactHeaders {
			if !validHTTPToken(header) {
				errs = append(errs, fmt.Errorf("capture: invalid redacted header %q", header))
			}
		}
	}
	if len(c.Routes) == 0 {
		errs = append(errs, errors.New("no routes configured"))
	}
	names := make(map[string]struct{}, len(c.Routes))
	for i := range c.Routes {
		r := &c.Routes[i]
		label := fmt.Sprintf("route %d", i+1)
		if r.Name != "" {
			label = fmt.Sprintf("route %q", r.Name)
		}
		if r.Name == "" {
			errs = append(errs, fmt.Errorf("%s: name is required", label))
		} else if _, exists := names[r.Name]; exists {
			errs = append(errs, fmt.Errorf("%s: duplicate route name", label))
		} else {
			names[r.Name] = struct{}{}
		}
		if (r.Match.Path == "") == (r.Match.PathPrefix == "") {
			errs = append(errs, fmt.Errorf("%s: configure exactly one of match.path or match.pathPrefix", label))
		}
		if r.Match.Path != "" && !strings.HasPrefix(r.Match.Path, "/") {
			errs = append(errs, fmt.Errorf("%s: match.path must start with /", label))
		}
		if strings.ContainsAny(r.Match.Path+r.Match.PathPrefix, "?#") {
			errs = append(errs, fmt.Errorf("%s: match paths cannot contain a query or fragment", label))
		}
		if r.Match.PathPrefix != "" && !strings.HasPrefix(r.Match.PathPrefix, "/") {
			errs = append(errs, fmt.Errorf("%s: match.pathPrefix must start with /", label))
		}
		if r.Rewrite.StripPrefix != "" && !strings.HasPrefix(r.Rewrite.StripPrefix, "/") {
			errs = append(errs, fmt.Errorf("%s: rewrite.stripPrefix must start with /", label))
		}
		for _, method := range r.Match.Methods {
			if !validHTTPToken(method) {
				errs = append(errs, fmt.Errorf("%s: invalid HTTP method %q", label, method))
			}
		}
		if len(r.Upstreams) == 0 {
			errs = append(errs, fmt.Errorf("%s: no upstreams configured", label))
		}
		upstreamNames := make(map[string]struct{}, len(r.Upstreams))
		for j, upstream := range r.Upstreams {
			if _, exists := upstreamNames[upstream.Name]; exists {
				errs = append(errs, fmt.Errorf("%s: duplicate upstream name %q", label, upstream.Name))
			}
			upstreamNames[upstream.Name] = struct{}{}
			u, err := url.Parse(upstream.URL)
			if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" || u.User != nil || u.Fragment != "" {
				errs = append(errs, fmt.Errorf("%s: upstream %d has invalid HTTP URL %q", label, j+1, upstream.URL))
			}
			if upstream.Weight <= 0 {
				errs = append(errs, fmt.Errorf("%s: upstream %q weight must be positive", label, upstream.Name))
			}
		}
		switch r.LoadBalancing.Strategy {
		case "round-robin", "random", "least-connections", "weighted-round-robin":
		default:
			errs = append(errs, fmt.Errorf("%s: unknown load balancing strategy %q", label, r.LoadBalancing.Strategy))
		}
		if r.Timeout.RawRequest != "" {
			validateDuration(label+": timeout.request", r.Timeout.RawRequest, false)
		}
		if r.Retry.Attempts < 1 {
			errs = append(errs, fmt.Errorf("%s: retry attempts must be at least 1", label))
		} else if r.Retry.Attempts > maxRetryAttempts {
			errs = append(errs, fmt.Errorf("%s: retry attempts cannot exceed %d", label, maxRetryAttempts))
		}
		switch r.Retry.Backoff {
		case "fixed", "exponential", "exponential-jitter":
		default:
			errs = append(errs, fmt.Errorf("%s: unknown retry backoff %q", label, r.Retry.Backoff))
		}
		initial := validateDuration(label+": retry.initialDelay", r.Retry.RawInitial, true)
		maximum := validateDuration(label+": retry.maxDelay", r.Retry.RawMax, true)
		if maximum < initial {
			errs = append(errs, fmt.Errorf("%s: retry.maxDelay cannot be less than initialDelay", label))
		}
		if r.Retry.Jitter < 0 || r.Retry.Jitter > 1 {
			errs = append(errs, fmt.Errorf("%s: retry jitter must be between 0 and 1", label))
		}
		if r.Retry.MaxBodyBytes < 0 {
			errs = append(errs, fmt.Errorf("%s: retry maxBodyBytes cannot be negative", label))
		} else if r.Retry.MaxBodyBytes > maxRetryBodyBytes {
			errs = append(errs, fmt.Errorf("%s: retry maxBodyBytes cannot exceed %d", label, maxRetryBodyBytes))
		}
		if r.CircuitBreaker.Enabled {
			if r.CircuitBreaker.FailureThreshold < 1 {
				errs = append(errs, fmt.Errorf("%s: circuitBreaker failureThreshold must be positive", label))
			}
			validateDuration(label+": circuitBreaker.openDuration", r.CircuitBreaker.RawOpenDuration, false)
			if r.CircuitBreaker.HalfOpenProbes < 1 {
				errs = append(errs, fmt.Errorf("%s: circuitBreaker halfOpenProbeLimit must be positive", label))
			}
		}
		if r.RateLimit.Enabled {
			if r.RateLimit.Requests < 1 {
				errs = append(errs, fmt.Errorf("%s: rateLimit requests must be positive", label))
			}
			validateDuration(label+": rateLimit.window", r.RateLimit.RawWindow, false)
			if r.RateLimit.Burst < 1 {
				errs = append(errs, fmt.Errorf("%s: rateLimit burst must be positive", label))
			}
		}
		if r.HealthCheck.Enabled {
			if !strings.HasPrefix(r.HealthCheck.Path, "/") || strings.ContainsAny(r.HealthCheck.Path, "?#") {
				errs = append(errs, fmt.Errorf("%s: healthCheck.path must be an absolute path without query or fragment", label))
			}
			validateDuration(label+": healthCheck.interval", r.HealthCheck.RawInterval, false)
			validateDuration(label+": healthCheck.timeout", r.HealthCheck.RawTimeout, false)
			if r.HealthCheck.HealthyThreshold < 1 {
				errs = append(errs, fmt.Errorf("%s: healthCheck healthyThreshold must be positive", label))
			}
			if r.HealthCheck.UnhealthyThreshold < 1 {
				errs = append(errs, fmt.Errorf("%s: healthCheck unhealthyThreshold must be positive", label))
			}
		}
		validProbability := func(field string, probability float64) {
			if math.IsNaN(probability) || probability < 0 || probability > 1 {
				errs = append(errs, fmt.Errorf("%s: %s probability must be between 0 and 1", label, field))
			}
		}
		validProbability("fault.latency", r.Fault.Latency.Probability)
		validProbability("fault.error", r.Fault.Error.Probability)
		validProbability("fault.connection", r.Fault.Connection.Probability)
		if r.Fault.Latency.Probability > 0 {
			validateDuration(label+": fault.latency.delay", r.Fault.Latency.RawDelay, false)
		} else if r.Fault.Latency.RawDelay != "" {
			validateDuration(label+": fault.latency.delay", r.Fault.Latency.RawDelay, true)
		}
		if r.Fault.Error.Probability > 0 && (r.Fault.Error.Status < 400 || r.Fault.Error.Status > 599) {
			errs = append(errs, fmt.Errorf("%s: fault.error.status must be between 400 and 599", label))
		}
		if r.Fault.Match.PathPrefix != "" && (!strings.HasPrefix(r.Fault.Match.PathPrefix, "/") || strings.ContainsAny(r.Fault.Match.PathPrefix, "?#")) {
			errs = append(errs, fmt.Errorf("%s: fault.match.pathPrefix must be an absolute path", label))
		}
		for _, method := range r.Fault.Match.Methods {
			if !validHTTPToken(method) {
				errs = append(errs, fmt.Errorf("%s: invalid fault match method %q", label, method))
			}
		}
		if r.Fault.Match.Header.Name != "" && !validHTTPToken(r.Fault.Match.Header.Name) {
			errs = append(errs, fmt.Errorf("%s: invalid fault match header %q", label, r.Fault.Match.Header.Name))
		}
		if r.Fault.Match.Header.Name == "" && r.Fault.Match.Header.Value != "" {
			errs = append(errs, fmt.Errorf("%s: fault match header name is required when value is set", label))
		}
		if r.Shadow.Enabled {
			u, err := url.Parse(r.Shadow.URL)
			if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" || u.User != nil || u.Fragment != "" {
				errs = append(errs, fmt.Errorf("%s: shadow has invalid HTTP URL %q", label, r.Shadow.URL))
			}
			if math.IsNaN(r.Shadow.Percentage) || r.Shadow.Percentage <= 0 || r.Shadow.Percentage > 100 {
				errs = append(errs, fmt.Errorf("%s: shadow percentage must be greater than 0 and at most 100", label))
			}
			if r.Shadow.ConcurrencyLimit < 1 || r.Shadow.ConcurrencyLimit > 1000 {
				errs = append(errs, fmt.Errorf("%s: shadow concurrencyLimit must be between 1 and 1000", label))
			}
			validateDuration(label+": shadow.timeout", r.Shadow.RawTimeout, false)
			if r.Shadow.MaxBodyBytes < 0 || r.Shadow.MaxBodyBytes > 16<<20 {
				errs = append(errs, fmt.Errorf("%s: shadow maxBodyBytes must be between 0 and 16777216", label))
			}
			for _, header := range r.Shadow.CompareHeaders {
				if !validHTTPToken(header) {
					errs = append(errs, fmt.Errorf("%s: invalid shadow comparison header %q", label, header))
				}
			}
		}
	}
	return errors.Join(errs...)
}

func validHTTPToken(value string) bool {
	if value == "" {
		return false
	}
	for i := 0; i < len(value); i++ {
		c := value[i]
		if c <= 0x20 || c >= 0x7f || strings.ContainsRune(`()<>@,;:\"/[]?={}`, rune(c)) {
			return false
		}
	}
	return true
}
