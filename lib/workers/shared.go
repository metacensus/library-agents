package workers

import (
	"context"
	"errors"
	"log"
	"net"
	"net/http"
	"time"

	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"
	"go.uber.org/fx"

	"github.com/metacensus/library-agents/lib/healthcheck"
	"github.com/metacensus/library-agents/lib/workers/config"
)

// Module is what every worker binary shares; each worker adds its own registrations.
var Module = fx.Options(
	fx.Provide(config.FromEnv, newClient, fx.Annotate(newWorker, fx.As(fx.Self()), fx.As(new(worker.ActivityRegistry)), fx.As(new(worker.WorkflowRegistry)))),
	fx.Invoke(startHealthcheck, run),
)

var dial = client.Dial

// A pod's network can come up seconds after its process starts, so newClient
// dials again with a doubling delay until dialBound has passed. The bound is
// well under the minutes a liveness probe on the health port, which opens only
// once the client exists, usually allows before killing the container; a
// Temporal that stays unreachable still ends the process, and the restart
// follows. A var so a test can shorten them.
var (
	dialBound    = time.Minute
	dialDelay    = time.Second
	dialMaxDelay = 10 * time.Second
)

const (
	healthReadHeaderTimeout = 5 * time.Second
	healthIdleTimeout       = time.Minute
)

// newClient closes the client on stop, after every hook that uses it.
func newClient(lc fx.Lifecycle, cfg *config.Config) (client.Client, error) {
	c, err := dialWithBackoff(client.Options{HostPort: cfg.TemporalAddress, Namespace: cfg.TemporalNamespace})
	if err != nil {
		return nil, err
	}
	lc.Append(fx.StopHook(c.Close))
	return c, nil
}

// dialWithBackoff returns the last dial error once dialBound has passed.
func dialWithBackoff(opts client.Options) (client.Client, error) {
	deadline := time.Now().Add(dialBound)
	delay := dialDelay
	for {
		c, err := dial(opts)
		if err == nil {
			return c, nil
		}
		if time.Now().Add(delay).After(deadline) {
			return nil, err
		}
		log.Printf("reaching Temporal at %s failed, retrying in %s: %v", opts.HostPort, delay, err)
		time.Sleep(delay)
		delay = min(delay*2, dialMaxDelay)
	}
}

func newWorker(c client.Client, cfg *config.Config, s fx.Shutdowner) worker.Worker {
	return worker.New(c, cfg.TaskQueue, worker.Options{OnFatalError: fatal(s)})
}

// fatal ends the process with exit code 1 through fx, so the stop hooks run.
func fatal(s fx.Shutdowner) func(error) {
	return func(err error) {
		log.Println("fatal:", err)
		_ = s.Shutdown(fx.ExitCode(1))
	}
}

func newHealthServer(c client.Client) *http.Server {
	return &http.Server{Handler: healthcheck.Handler(c), ReadHeaderTimeout: healthReadHeaderTimeout, IdleTimeout: healthIdleTimeout}
}

func startHealthcheck(lc fx.Lifecycle, c client.Client, cfg *config.Config, s fx.Shutdowner) {
	server := newHealthServer(c)
	lc.Append(fx.Hook{
		OnStart: func(context.Context) error {
			l, err := net.Listen("tcp", cfg.HealthAddress)
			if err != nil {
				return err
			}
			go func() {
				if err := server.Serve(l); !errors.Is(err, http.ErrServerClosed) {
					fatal(s)(err)
				}
			}()
			return nil
		},
		OnStop: server.Shutdown,
	})
}

// run starts the worker after every fx.Invoke has registered on it.
func run(lc fx.Lifecycle, w worker.Worker, cfg *config.Config) {
	lc.Append(fx.Hook{
		OnStart: func(context.Context) error {
			log.Println("polling task queue", cfg.TaskQueue)
			return w.Start()
		},
		OnStop: func(context.Context) error {
			w.Stop()
			return nil
		},
	})
}
