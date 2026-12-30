package infra

import (
	"cmp"
	"context"
	"log/slog"

	"go.temporal.io/sdk/client"
	"go.uber.org/fx"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"

	kube "github.com/metacensus/library-temporal-kube/lib/kube/v1"

	"github.com/metacensus/library-agents/lib/workers/config"
)

// Module is the infra worker: it holds the cluster credentials, and reaps
// what sandboxes' teardowns kept.
var Module = fx.Module("infra-worker",
	fx.Provide(restConfig),
	kube.Module(kube.WithFieldManager("library-agents")),
	fx.Invoke(kube.RegisterActivities, startReaper),
)

func restConfig(cfg *config.Config) (*rest.Config, error) {
	return kube.LoadConfig(cfg.KubeconfigPath, "")
}

// startReaper runs the reaper beside the worker, and waits for its pass to end on stop.
func startReaper(lc fx.Lifecycle, cfg *config.Config, rc *rest.Config, c client.Client, s fx.Shutdowner, log *slog.Logger) error {
	typed, err := kubernetes.NewForConfig(rc)
	if err != nil {
		return err
	}
	r := newReaper(typed, c, cmp.Or(cfg.Sandbox.Namespace, "default"), s, log)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	lc.Append(fx.Hook{
		OnStart: func(context.Context) error {
			go func() {
				defer close(done)
				r.run(ctx)
			}()
			return nil
		},
		OnStop: func(stop context.Context) error {
			cancel()
			select {
			case <-done:
				return nil
			case <-stop.Done():
				return stop.Err()
			}
		},
	})
	return nil
}
