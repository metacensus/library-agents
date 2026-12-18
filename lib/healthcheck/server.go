package healthcheck

import (
	"context"
	"net/http"
	"time"

	"go.temporal.io/sdk/client"
)

// checkTimeout bounds a probe, so a stalled Temporal connection can't hold it open.
const checkTimeout = 5 * time.Second

// Serve answers /health and /ready on addr with the Temporal connection's health.
func Serve(addr string, c client.Client) error {
	mux := http.NewServeMux()
	mux.HandleFunc("/health", handler(c))
	mux.HandleFunc("/ready", handler(c))
	return http.ListenAndServe(addr, mux)
}

func handler(c client.Client) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), checkTimeout)
		defer cancel()
		if _, err := c.CheckHealth(ctx, &client.CheckHealthRequest{}); err != nil {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
	}
}
