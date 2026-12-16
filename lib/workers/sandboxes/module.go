package sandboxes

import (
	"context"
	"io/fs"

	"go.temporal.io/sdk/client"
	"go.uber.org/fx"

	helm "github.com/metacensus/library-temporal-kube/lib/helm/v1"

	sandboxv1 "github.com/metacensus/library-agents/gen/sandbox/v1"
	charts "github.com/metacensus/library-agents/helm"
	sandbox "github.com/metacensus/library-agents/lib/sandbox/v1"
)

// Module is the sandbox provider. RenderChart is hosted here so each type's
// chart compiles into the same binary as the workflows that render it. Swap
// the helm and kube backed implementation without touching the operant worker.
var Module = fx.Module("sandboxes-worker",
	fx.Provide(func() fs.FS { return charts.FS }),
	helm.Module,
	sandbox.Module,
	fx.Invoke(sandbox.RegisterWorkflows, helm.RegisterActivities, startOrchestrator),
)

// startOrchestrator starts the SandboxOrchestrator; USE_EXISTING in
// sandbox.proto makes a second worker's start join the first's.
func startOrchestrator(lc fx.Lifecycle, c client.Client) {
	lc.Append(fx.Hook{OnStart: func(ctx context.Context) error {
		_, err := sandboxv1.NewSandboxesClient(c).SandboxOrchestratorAsync(ctx)
		return err
	}})
}
