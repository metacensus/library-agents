// Command codec serves the Operant payload codec to a Temporal UI, so the UI
// shows compressed payloads decoded. It holds no credential: it only
// transforms the payloads a request carries.
//
// Configuration, from the environment:
//
//	CODEC_ADDR            listen address, default :8081
//	CODEC_ALLOWED_ORIGINS comma-separated origins of the UI that may call it
package main

import (
	"cmp"
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/metacensus/library-api/go/kit"

	"github.com/metacensus/library-agents/lib/codec/v1"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	log := kit.NewLogger(os.Stderr)
	if err := serve(ctx, log, cmp.Or(os.Getenv("CODEC_ADDR"), ":8081"), origins(os.Getenv("CODEC_ALLOWED_ORIGINS"))); err != nil {
		log.ErrorContext(ctx, "serve", "err", err)
		os.Exit(1)
	}
}

// origins splits a comma-separated list, dropping blanks.
func origins(list string) []string {
	var out []string
	for _, o := range strings.Split(list, ",") {
		if o = strings.TrimSpace(o); o != "" {
			out = append(out, o)
		}
	}
	return out
}

// handler serves behind the request id, the access log and panic recovery.
func handler(log *slog.Logger, allowed []string) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	mux.Handle("/", codec.Handler(allowed...))
	return kit.Handler(log, mux)
}

// serve answers on addr until ctx ends.
func serve(ctx context.Context, log *slog.Logger, addr string, allowed []string) error {
	srv := &http.Server{Addr: addr, Handler: handler(log, allowed), ReadHeaderTimeout: 5 * time.Second, IdleTimeout: time.Minute}
	done := make(chan error, 1)
	go func() {
		<-ctx.Done()
		shutdown, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		done <- srv.Shutdown(shutdown)
	}()
	if err := srv.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return <-done
}
