// Package workers is what every worker binary shares. Each serves Prometheus
// metrics at /metrics on its health address: the Temporal SDK's worker,
// workflow and activity series, and the library's, each named with the SDK's
// temporal_ prefix: temporal_agent_model_calls_total and
// temporal_agent_model_tokens_total (package agent), and temporal_operant_phase
// (package operant).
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
	prom "github.com/prometheus/client_golang/prometheus"
	"github.com/uber-go/tally/v4"
	"github.com/uber-go/tally/v4/prometheus"
	"go.temporal.io/sdk/client"
	sdktally "go.temporal.io/sdk/contrib/tally"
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
	fx.Provide(config.FromEnv, newLogger, newMetrics, newClient, fx.Annotate(newWorker, fx.As(fx.Self()), fx.As(new(worker.ActivityRegistry)), fx.As(new(worker.WorkflowRegistry)))),
	fx.Invoke(startHealthcheck, run),
)

var dial = client.Dial

const (
	healthReadHeaderTimeout = 5 * time.Second
	healthIdleTimeout       = time.Minute
	metricsEvery            = time.Second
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

// Metrics is what the worker measures: the SDK's series and the library's, by
// its client's handler, and the Prometheus text they are served as.
type Metrics struct {
	Handler client.MetricsHandler
	HTTP    http.Handler
}

// newMetrics makes the handler the client reports to, over a registry of its
// own, flushed to it every metricsEvery and closed on stop. The SDK's naming
// scope and the "temporal" prefix are the SDK's documented Prometheus setup.
func newMetrics(lc fx.Lifecycle) *Metrics {
	registry := prom.NewRegistry()
	reporter := prometheus.NewReporter(prometheus.Options{Registerer: registry})
	scope, closer := tally.NewRootScope(tally.ScopeOptions{
		CachedReporter:  reporter,
		Separator:       prometheus.DefaultSeparator,
		SanitizeOptions: &sdktally.PrometheusSanitizeOptions,
		Prefix:          "temporal",
	}, metricsEvery)
	lc.Append(fx.StopHook(closer.Close))
	return &Metrics{Handler: sdktally.NewMetricsHandler(sdktally.NewPrometheusNamingScope(scope)), HTTP: reporter.HTTPHandler()}
}

// newClient closes the client on stop, after every hook that uses it. It
// carries the request id from the context a workflow starts with into every
// activity and child workflow, reports to m, and the SDK logs through log.
func newClient(lc fx.Lifecycle, cfg *config.Config, log *slog.Logger, m *Metrics) (client.Client, error) {
	c, err := dialUntilBound(client.Options{
		HostPort:           cfg.Temporal.Address,
		Namespace:          cfg.Temporal.Namespace,
		ConnectionOptions:  client.ConnectionOptions{TLS: cfg.Temporal.TLS},
		DataConverter:      codec.Converter(),
		ContextPropagators: []workflow.ContextPropagator{propagate.RequestID()},
		Logger:             temporallog.NewStructuredLogger(log),
		MetricsHandler:     m.Handler,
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

func newHealthServer(c client.Client, m *Metrics) *http.Server {
	return &http.Server{Handler: healthcheck.Handler(c, m.HTTP), ReadHeaderTimeout: healthReadHeaderTimeout, IdleTimeout: healthIdleTimeout}
}

func startHealthcheck(lc fx.Lifecycle, c client.Client, m *Metrics, cfg *config.Config, s fx.Shutdowner, log *slog.Logger) {
	server := newHealthServer(c, m)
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
