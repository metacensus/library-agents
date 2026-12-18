package workers

import (
	"context"
	"log"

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

func newClient(cfg *config.Config) (client.Client, error) {
	return client.Dial(client.Options{HostPort: cfg.TemporalAddress, Namespace: cfg.TemporalNamespace})
}

func newWorker(c client.Client, cfg *config.Config) worker.Worker {
	return worker.New(c, cfg.TaskQueue, worker.Options{})
}

func startHealthcheck(lc fx.Lifecycle, c client.Client, cfg *config.Config) {
	lc.Append(fx.Hook{OnStart: func(context.Context) error {
		go func() {
			if err := healthcheck.Serve(cfg.HealthAddress, c); err != nil {
				log.Fatalln("healthcheck:", err)
			}
		}()
		return nil
	}})
}

// run starts the worker after every fx.Invoke has registered on it, and
// closes the client once the worker has stopped or failed to start.
func run(lc fx.Lifecycle, c client.Client, w worker.Worker, cfg *config.Config) {
	lc.Append(fx.StopHook(c.Close))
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
