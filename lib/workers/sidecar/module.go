package sidecar

import (
	"go.uber.org/fx"

	sandbox "github.com/metacensus/library-agents/lib/sandbox/v1"
)

// Module runs beside each sandbox, polling that sandbox's own queue with the
// Command and Filesystem activities. An application adds its own with fx.Invoke.
var Module = fx.Module("sidecar-worker",
	sandbox.Module,
	fx.Invoke(sandbox.RegisterActivities),
)
