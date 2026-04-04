package telemetry

import (
	"context"
	"net/http"

	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// ServerOption configures a Server.
type ServerOption func(*Server)

// Server provides a standard instrumented admin HTTP surface.
type Server struct {
	srv        *http.Server
	mux        *http.ServeMux
	readyCheck func() bool
}

// NewServer creates an admin server with /healthz, /readyz, and /metrics routes.
func NewServer(addr string, opts ...ServerOption) *Server {
	mux := http.NewServeMux()
	s := &Server{
		srv: &http.Server{Addr: addr},
		mux: mux,
	}
	for _, opt := range opts {
		opt(s)
	}

	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		w.Write([]byte("ok"))
	})

	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		if s.readyCheck != nil && !s.readyCheck() {
			w.WriteHeader(http.StatusServiceUnavailable)
			w.Write([]byte("not ready"))
			return
		}
		w.WriteHeader(http.StatusOK)
		w.Write([]byte("ok"))
	})

	mux.Handle("GET /metrics", promhttp.Handler())

	s.srv.Handler = Middleware(mux)
	return s
}

// ListenAndServe starts the admin server.
func (s *Server) ListenAndServe() error {
	return s.srv.ListenAndServe()
}

// Shutdown gracefully stops the admin server.
func (s *Server) Shutdown(ctx context.Context) error {
	return s.srv.Shutdown(ctx)
}

// WithReadyCheck sets a custom readiness check function.
func WithReadyCheck(fn func() bool) ServerOption {
	return func(s *Server) {
		s.readyCheck = fn
	}
}

// WithHandler registers an additional route on the admin mux.
func WithHandler(pattern string, handler http.Handler) ServerOption {
	return func(s *Server) {
		s.mux.Handle(pattern, handler)
	}
}
