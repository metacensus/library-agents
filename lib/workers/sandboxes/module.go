package sandboxes

import (
	"io/fs"

	"go.uber.org/fx"

	helm "github.com/metacensus/library-temporal-kube/lib/helm/v1"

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
	fx.Invoke(sandbox.RegisterWorkflows, helm.RegisterActivities),
)
