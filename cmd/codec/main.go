// Command codec serves the Operant payload codec to a Temporal UI, so the UI
// shows compressed payloads decoded. It holds no credential: it only
// transforms the payloads a request carries.
//
// Configuration, from the environment:
//
//	CODEC_ADDR            listen address, default :8081
//	CODEC_ALLOWED_ORIGINS comma-separated origins of the UI that may call it; required
//	CODEC_MAX_BODY        bytes one request body may hold, default 16777216 (16 MiB)
//	CODEC_MAX_INFLATED    bytes one request's compressed payloads may inflate to, together, default 33554432 (32 MiB)
//	CODEC_READ_TIMEOUT    time to read a whole request, a Go duration, default 30s
//	CODEC_WRITE_TIMEOUT   time to write a response, a Go duration, default 30s
package main

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/metacensus/library-api/go/kit"

	"github.com/metacensus/library-agents/lib/codec/v1"
)

// config is what the server runs under.
type config struct {
	Addr         string
	Origins      []string
	MaxBody      int64
	MaxInflated  int64
	ReadTimeout  time.Duration
	WriteTimeout time.Duration
}

// configure reads a config from env, which answers an environment variable's value, with the defaults where one is unset.
func configure(env func(string) string) (config, error) {
	cfg := config{
		Addr:         cmp.Or(env("CODEC_ADDR"), ":8081"),
		Origins:      origins(env("CODEC_ALLOWED_ORIGINS")),
		MaxBody:      16 << 20,
		MaxInflated:  codec.DefaultMaxInflated,
		ReadTimeout:  30 * time.Second,
		WriteTimeout: 30 * time.Second,
	}
	for _, v := range []struct {
		name string
		to   *int64
	}{{"CODEC_MAX_BODY", &cfg.MaxBody}, {"CODEC_MAX_INFLATED", &cfg.MaxInflated}} {
		if raw := env(v.name); raw != "" {
			n, err := strconv.ParseInt(raw, 10, 64)
			if err != nil || n <= 0 {
				return config{}, fmt.Errorf("%s is %q, want a positive number of bytes", v.name, raw)
			}
			*v.to = n
		}
	}
	for _, v := range []struct {
		name string
		to   *time.Duration
	}{{"CODEC_READ_TIMEOUT", &cfg.ReadTimeout}, {"CODEC_WRITE_TIMEOUT", &cfg.WriteTimeout}} {
		if raw := env(v.name); raw != "" {
			d, err := time.ParseDuration(raw)
			if err != nil || d <= 0 {
				return config{}, fmt.Errorf("%s is %q, want a positive duration such as 30s", v.name, raw)
			}
			*v.to = d
		}
	}
	return cfg, nil
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	log := kit.NewLogger(os.Stderr)
	if err := run(ctx, log, os.Getenv); err != nil {
		log.ErrorContext(ctx, "serve", "err", err)
		os.Exit(1)
	}
}

// run serves what env configures until ctx ends.
func run(ctx context.Context, log *slog.Logger, env func(string) string) error {
	cfg, err := configure(env)
	if err != nil {
		return err
	}
	if len(cfg.Origins) == 0 {
		return errors.New("CODEC_ALLOWED_ORIGINS names no origin")
	}
	ln, err := (&net.ListenConfig{}).Listen(ctx, "tcp", cfg.Addr)
	if err != nil {
		return err
	}
	return serve(ctx, log, ln, cfg)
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

// handler serves behind the request id, the access log and panic recovery, each request body held to cfg.MaxBody.
func handler(log *slog.Logger, cfg config) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	mux.Handle("/", http.MaxBytesHandler(codec.Handler(cfg.MaxInflated, cfg.Origins...), cfg.MaxBody))
	return kit.Handler(log, mux)
}

// serve answers on ln until ctx ends.
func serve(ctx context.Context, log *slog.Logger, ln net.Listener, cfg config) error {
	srv := &http.Server{
		Handler:           handler(log, cfg),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       cfg.ReadTimeout,
		WriteTimeout:      cfg.WriteTimeout,
		IdleTimeout:       time.Minute,
	}
	done := make(chan error, 1)
	go func() {
		<-ctx.Done()
		shutdown, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		done <- srv.Shutdown(shutdown)
	}()
	if err := srv.Serve(ln); !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return <-done
}
