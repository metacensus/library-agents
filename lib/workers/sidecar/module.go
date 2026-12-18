package sidecar

import (
	"go.uber.org/fx"

	sandbox "github.com/metacensus/library-agents/lib/sandbox/v1"
)

// Module is the sidecar worker: it runs beside each sandbox and polls that
// sandbox's own queue. An application adds its own activities with fx.Invoke.
var Module = fx.Module("sidecar-worker",
	sandbox.Module,
	fx.Invoke(sandbox.RegisterActivities, sandbox.RegisterFileActivities),
)
