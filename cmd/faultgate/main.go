package main

import (
	"bytes"
	"context"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/faultgate/faultgate/internal/capture"
	"github.com/faultgate/faultgate/internal/config"
	"github.com/faultgate/faultgate/internal/dashboard"
	"github.com/faultgate/faultgate/internal/observe"
	proxyserver "github.com/faultgate/faultgate/internal/proxy"
	"github.com/faultgate/faultgate/internal/routing"
)

var version = "dev"

func main() { os.Exit(run(os.Args[1:], os.Stdout, os.Stderr)) }

func run(args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		printUsage(stderr)
		return 2
	}
	switch args[0] {
	case "help", "-h", "--help":
		printUsage(stdout)
		return 0
	case "version", "--version":
		fmt.Fprintf(stdout, "faultgate %s\n", version)
		return 0
	case "validate":
		if len(args) != 2 {
			fmt.Fprintln(stderr, "usage: faultgate validate <config.yaml>")
			return 2
		}
		if _, err := config.Load(args[1]); err != nil {
			fmt.Fprintf(stderr, "invalid configuration:\n%v\n", err)
			return 1
		}
		fmt.Fprintf(stdout, "%s is valid\n", args[1])
		return 0
	case "run":
		if len(args) != 2 {
			fmt.Fprintln(stderr, "usage: faultgate run <config.yaml>")
			return 2
		}
		return runProxy(args[1], stdout, stderr)
	case "replay":
		return replay(args[1:], stdout, stderr)
	default:
		fmt.Fprintf(stderr, "unknown command %q\n\n", args[0])
		printUsage(stderr)
		return 2
	}
}

func replay(args []string, stdout, stderr io.Writer) int {
	flags := flag.NewFlagSet("replay", flag.ContinueOnError)
	flags.SetOutput(stderr)
	destination := flags.String("to", "", "base URL receiving the replay")
	confirmed := flags.Bool("confirm", false, "confirm intentional request replay")
	if err := flags.Parse(args); err != nil {
		return 2
	}
	if flags.NArg() != 2 || *destination == "" {
		fmt.Fprintln(stderr, "usage: faultgate replay --to <base-url> --confirm <config.yaml> <request-id>")
		return 2
	}
	if !*confirmed {
		fmt.Fprintln(stderr, "replay refused: pass --confirm to acknowledge possible request side effects")
		return 2
	}
	target, err := url.Parse(*destination)
	if err != nil || (target.Scheme != "http" && target.Scheme != "https") || target.Host == "" || target.User != nil || target.RawQuery != "" || target.Fragment != "" {
		fmt.Fprintln(stderr, "replay destination must be an HTTP(S) base URL without credentials")
		return 2
	}
	cfg, err := config.Load(flags.Arg(0))
	if err != nil {
		fmt.Fprintf(stderr, "invalid configuration:\n%v\n", err)
		return 1
	}
	if !cfg.Capture.Enabled {
		fmt.Fprintln(stderr, "replay unavailable: capture is not enabled in the configuration")
		return 1
	}
	store, err := capture.New(cfg.Capture, slog.New(slog.NewTextHandler(stderr, nil)))
	if err != nil {
		fmt.Fprintf(stderr, "open captures: %v\n", err)
		return 1
	}
	record, ok := store.Find(flags.Arg(1))
	if !ok {
		fmt.Fprintf(stderr, "capture %q not found\n", flags.Arg(1))
		return 1
	}
	if !record.BodyCaptured {
		fmt.Fprintln(stderr, "replay refused: the original request body was not captured completely")
		return 1
	}
	if record.HeadersTruncated {
		fmt.Fprintln(stderr, "replay refused: the original request headers were not captured completely")
		return 1
	}
	outURL := &url.URL{Scheme: target.Scheme, Host: target.Host, Path: record.Path, RawPath: record.RawPath, RawQuery: record.RawQuery}
	proxyRequest := httputil.ProxyRequest{Out: &http.Request{URL: outURL}}
	proxyRequest.SetURL(target)
	req, err := http.NewRequest(record.Method, proxyRequest.Out.URL.String(), bytes.NewReader(record.Body))
	if err != nil {
		fmt.Fprintf(stderr, "create replay request: %v\n", err)
		return 1
	}
	for name, values := range record.Headers {
		for _, value := range values {
			if value != "[REDACTED]" {
				req.Header.Add(name, value)
			}
		}
	}
	removeReplayHopHeaders(req.Header)
	req.Header.Set("X-FaultGate-Replay", record.ID)
	client := &http.Client{Timeout: 30 * time.Second, CheckRedirect: func(_ *http.Request, _ []*http.Request) error { return http.ErrUseLastResponse }}
	resp, err := client.Do(req)
	if err != nil {
		fmt.Fprintf(stderr, "replay request: %v\n", err)
		return 1
	}
	defer resp.Body.Close()
	fmt.Fprintf(stdout, "HTTP %d %s\n", resp.StatusCode, http.StatusText(resp.StatusCode))
	body, err := io.ReadAll(io.LimitReader(resp.Body, (1<<20)+1))
	if err != nil {
		fmt.Fprintf(stderr, "read replay response: %v\n", err)
		return 1
	}
	if len(body) > 1<<20 {
		body = body[:1<<20]
		fmt.Fprintln(stderr, "replay response truncated at 1048576 bytes")
	}
	if _, err := stdout.Write(body); err != nil {
		fmt.Fprintf(stderr, "write replay response: %v\n", err)
		return 1
	}
	return 0
}

func removeReplayHopHeaders(header http.Header) {
	for _, value := range header.Values("Connection") {
		for _, token := range strings.Split(value, ",") {
			header.Del(strings.TrimSpace(token))
		}
	}
	for _, name := range []string{"Connection", "Proxy-Connection", "Keep-Alive", "Proxy-Authenticate", "Proxy-Authorization", "Te", "Trailer", "Transfer-Encoding", "Upgrade"} {
		header.Del(name)
	}
	header.Del("Content-Length")
	header.Del("X-FaultGate-Shadow")
	header.Del("X-FaultGate-Replay")
}

func runProxy(path string, stdout, stderr io.Writer) int {
	cfg, err := config.Load(path)
	if err != nil {
		fmt.Fprintf(stderr, "invalid configuration:\n%v\n", err)
		return 1
	}
	level := new(slog.LevelVar)
	level.Set(parseLevel(cfg.Server.LogLevel))
	logger := slog.New(slog.NewTextHandler(stderr, &slog.HandlerOptions{Level: level}))
	router, err := routing.New(cfg.Routes)
	if err != nil {
		fmt.Fprintf(stderr, "initialize routes: %v\n", err)
		return 1
	}

	fmt.Fprintln(stdout, "Route\tUpstreams\tStrategy")
	for _, route := range router.Routes() {
		fmt.Fprintf(stdout, "%s\t%d healthy\t%s\n", route.Name, len(route.Upstreams), route.Strategy)
		if route.Fault != nil {
			logger.Warn("FAULT INJECTION ACTIVE", "route", route.Name)
		}
		if route.Shadow != nil {
			logger.Info("shadow traffic active", "route", route.Name)
		}
	}
	if cfg.Capture.Enabled {
		logger.Warn("request capture active", "file", cfg.Capture.File, "capacity", cfg.Capture.Capacity)
	}
	if cfg.Observability.Pprof {
		logger.Warn("pprof profiling active", "url", "http://"+cfg.Observability.Listen+"/debug/pprof/")
	}
	events, err := observe.New(cfg.Observability.EventCapacity)
	if err != nil {
		fmt.Fprintf(stderr, "initialize observability: %v\n", err)
		return 1
	}
	handler, err := proxyserver.NewHandler(router, logger, proxyserver.Options{
		ConnectTimeout:        cfg.Transport.ConnectTimeout,
		ResponseHeaderTimeout: cfg.Transport.ResponseHeaderTimeout,
		Capture:               cfg.Capture,
		Events:                events,
	})
	if err != nil {
		fmt.Fprintf(stderr, "initialize proxy: %v\n", err)
		return 1
	}
	server := proxyserver.NewServer(cfg.Server.Listen, cfg.Server.ShutdownTimeout, handler, logger)
	dashboardServer := dashboard.New(cfg.Observability, router, events, logger)
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	type serviceResult struct {
		name string
		err  error
	}
	results := make(chan serviceResult, 2)
	go func() { results <- serviceResult{name: "proxy", err: server.Run(runCtx)} }()
	go func() { results <- serviceResult{name: "dashboard", err: dashboardServer.Run(runCtx)} }()
	first := <-results
	cancel()
	second := <-results
	events.Close()
	if first.err != nil {
		logger.Error(first.name+" stopped with an error", "error", first.err)
		return 1
	}
	if second.err != nil {
		logger.Error(second.name+" stopped with an error", "error", second.err)
		return 1
	}
	return 0
}

func parseLevel(level string) slog.Level {
	switch strings.ToLower(level) {
	case "debug":
		return slog.LevelDebug
	case "warn":
		return slog.LevelWarn
	case "error":
		return slog.LevelError
	default:
		return slog.LevelInfo
	}
}

func printUsage(w io.Writer) {
	fmt.Fprintln(w, `FaultGate — programmable HTTP resilience proxy

Usage:
  faultgate run <config.yaml>       Start the proxy
  faultgate validate <config.yaml>  Validate configuration and exit
  faultgate replay --to <url> --confirm <config.yaml> <request-id>
  faultgate version                 Print the version
  faultgate help                    Show this help`)
}
