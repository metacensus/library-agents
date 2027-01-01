package healthcheck

import (
	"context"
	"net/http"
	"time"

	"go.temporal.io/sdk/client"
)

// checkTimeout bounds a probe, so a stalled Temporal connection can't hold it open.
const checkTimeout = 5 * time.Second

// Handler answers /health and /ready with the Temporal connection's health,
// and /metrics with metrics.
func Handler(c client.Client, metrics http.Handler) http.Handler {
	check := func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), checkTimeout)
		defer cancel()
		if _, err := c.CheckHealth(ctx, &client.CheckHealthRequest{}); err != nil {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
	}
	mux := http.NewServeMux()
	mux.HandleFunc("/health", check)
	mux.HandleFunc("/ready", check)
	mux.Handle("/metrics", metrics)
	return mux
}
