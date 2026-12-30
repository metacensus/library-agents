package workers

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"os"
	"time"

	"github.com/metacensus/library-api/go/kit"
	"github.com/metacensus/library-api/go/kit/propagate"
	"go.temporal.io/sdk/client"
	temporallog "go.temporal.io/sdk/log"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	"go.uber.org/fx"

	"github.com/metacensus/library-agents/lib/codec/v1"
	"github.com/metacensus/library-agents/lib/healthcheck"
	"github.com/metacensus/library-agents/lib/workers/config"
)

// Module is what every worker binary shares; each worker adds its own
// registrations. It provides the *slog.Logger the worker logs through.
var Module = fx.Options(
	fx.Provide(config.FromEnv, newLogger, newClient, fx.Annotate(newWorker, fx.As(fx.Self()), fx.As(new(worker.ActivityRegistry)), fx.As(new(worker.WorkflowRegistry)))),
	fx.Invoke(startHealthcheck, run),
)

var dial = client.Dial

const (
	healthReadHeaderTimeout = 5 * time.Second
	healthIdleTimeout       = time.Minute
)

// A pod's network can come up seconds after its process starts, so newClient
// redials every dialEvery until dialBound passes. The bound stays well under a
// liveness probe's kill time, since the health port opens only after the client
// exists. Vars so a test can shorten them.
var (
	dialBound = time.Minute
	dialEvery = 2 * time.Second
)

func newLogger() *slog.Logger { return kit.NewLogger(os.Stderr) }

// newClient closes the client on stop, after every hook that uses it. It
// carries the request id from the context a workflow starts with into every
// activity and child workflow, and the SDK logs through log.
func newClient(lc fx.Lifecycle, cfg *config.Config, log *slog.Logger) (client.Client, error) {
	c, err := dialUntilBound(client.Options{
		HostPort:           cfg.Temporal.Address,
		Namespace:          cfg.Temporal.Namespace,
		ConnectionOptions:  client.ConnectionOptions{TLS: cfg.Temporal.TLS},
		DataConverter:      codec.Converter(),
		ContextPropagators: []workflow.ContextPropagator{propagate.RequestID()},
		Logger:             temporallog.NewStructuredLogger(log),
	}, log)
	if err != nil {
		return nil, err
	}
	lc.Append(fx.StopHook(c.Close))
	return c, nil
}

func dialUntilBound(opts client.Options, log *slog.Logger) (client.Client, error) {
	deadline := time.Now().Add(dialBound)
	for {
		c, err := dial(opts)
		if err == nil {
			return c, nil
		}
		if time.Now().Add(dialEvery).After(deadline) {
			return nil, err
		}
		log.Warn("reaching Temporal failed; retrying", "address", opts.HostPort, "every", dialEvery, "err", err)
		time.Sleep(dialEvery)
	}
}

func newWorker(c client.Client, cfg *config.Config, s fx.Shutdowner, log *slog.Logger) worker.Worker {
	return worker.New(c, cfg.TaskQueue, worker.Options{OnFatalError: fatal(s, log)})
}

// fatal ends the process with exit code 1 through fx, so the stop hooks run.
func fatal(s fx.Shutdowner, log *slog.Logger) func(error) {
	return func(err error) {
		log.Error("fatal", "err", err)
		_ = s.Shutdown(fx.ExitCode(1)) //nolint:errcheck // the fault is logged above; a refused Shutdown has nothing to add
	}
}

func newHealthServer(c client.Client) *http.Server {
	return &http.Server{Handler: healthcheck.Handler(c), ReadHeaderTimeout: healthReadHeaderTimeout, IdleTimeout: healthIdleTimeout}
}

func startHealthcheck(lc fx.Lifecycle, c client.Client, cfg *config.Config, s fx.Shutdowner, log *slog.Logger) {
	server := newHealthServer(c)
	lc.Append(fx.Hook{
		OnStart: func(ctx context.Context) error {
			l, err := (&net.ListenConfig{}).Listen(ctx, "tcp", cfg.HealthAddress)
			if err != nil {
				return err
			}
			go func() {
				if err := server.Serve(l); !errors.Is(err, http.ErrServerClosed) {
					fatal(s, log)(err)
				}
			}()
			return nil
		},
		OnStop: server.Shutdown,
	})
}

// run starts the worker after every fx.Invoke has registered on it.
func run(lc fx.Lifecycle, w worker.Worker, cfg *config.Config, log *slog.Logger) {
	lc.Append(fx.Hook{
		OnStart: func(context.Context) error {
			log.Info("polling task queue", "task_queue", cfg.TaskQueue)
			return w.Start()
		},
		OnStop: func(context.Context) error {
			w.Stop()
			return nil
		},
	})
}
