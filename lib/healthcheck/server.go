package healthcheck

import (
	"context"
	"net/http"
	"time"

	"go.temporal.io/sdk/client"
)

// checkTimeout bounds a probe, so a stalled Temporal connection answers 503
// rather than holding it open.
const checkTimeout = 5 * time.Second

// Server answers /health and /ready with the Temporal connection's health.
type Server struct {
	temporal client.Client
}

func NewServer(c client.Client) *Server {
	return &Server{temporal: c}
}

func (s *Server) handler(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), checkTimeout)
	defer cancel()
	if _, err := s.temporal.CheckHealth(ctx, &client.CheckHealthRequest{}); err != nil {
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}
	w.WriteHeader(http.StatusOK)
}

func (s *Server) Run(addr string) error {
	mux := http.NewServeMux()
	mux.HandleFunc("/health", s.handler)
	mux.HandleFunc("/ready", s.handler)
	return http.ListenAndServe(addr, mux)
}
