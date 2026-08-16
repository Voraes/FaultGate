package proxy

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"time"
)

type Server struct {
	server          *http.Server
	handler         *Handler
	shutdownTimeout time.Duration
	logger          *slog.Logger
}

func NewServer(address string, shutdownTimeout time.Duration, handler *Handler, logger *slog.Logger) *Server {
	return &Server{
		server: &http.Server{
			Addr: address, Handler: handler,
			ReadHeaderTimeout: 10 * time.Second,
			IdleTimeout:       60 * time.Second,
		},
		handler: handler, shutdownTimeout: shutdownTimeout, logger: logger,
	}
}

func (s *Server) Run(ctx context.Context) error {
	listener, err := net.Listen("tcp", s.server.Addr)
	if err != nil {
		return fmt.Errorf("listen on %s: %w", s.server.Addr, err)
	}
	return s.runListener(ctx, listener)
}

func (s *Server) runListener(ctx context.Context, listener net.Listener) error {
	s.logger.Info("proxy listening", "address", listener.Addr().String())
	s.handler.Start(ctx)
	defer s.handler.Close()

	errCh := make(chan error, 1)
	go func() { errCh <- s.server.Serve(listener) }()

	select {
	case err := <-errCh:
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return fmt.Errorf("serve HTTP: %w", err)
	case <-ctx.Done():
	}

	shutdownCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), s.shutdownTimeout)
	defer cancel()
	if err := s.server.Shutdown(shutdownCtx); err != nil {
		s.server.Close()
		<-errCh
		return fmt.Errorf("graceful shutdown: %w", err)
	}
	err := <-errCh
	if err != nil && !errors.Is(err, http.ErrServerClosed) {
		return fmt.Errorf("serve HTTP: %w", err)
	}
	s.logger.Info("proxy stopped")
	return nil
}
