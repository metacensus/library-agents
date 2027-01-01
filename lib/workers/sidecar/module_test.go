package sidecar

import (
	"slices"
	"testing"

	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/worker"
	"go.uber.org/fx"
	"go.uber.org/fx/fxtest"

	sandboxv1 "github.com/metacensus/library-agents/gen/sandbox/v1"
	"github.com/metacensus/library-agents/lib/workers/config/configtest"
)

// registry records the activities registered on it.
type registry struct {
	worker.Worker
	names []string
}

func (r *registry) RegisterActivityWithOptions(_ any, options activity.RegisterOptions) {
	r.names = append(r.names, options.Name)
}

func TestModule_RegistersFileTransfers(t *testing.T) {
	cfg := configtest.New(t, map[string]string{"EXECD_ADDRESS": "unix:/nonexistent/execd.sock"})
	w := &registry{}
	fxtest.New(t, fx.Supply(fx.Annotate(w, fx.As(new(worker.Worker))), cfg), Module).RequireStart().RequireStop()
	for _, name := range []string{sandboxv1.PutFileActivityName, sandboxv1.GetFileActivityName} {
		if !slices.Contains(w.names, name) {
			t.Errorf("the sidecar registers %v, not %s", w.names, name)
		}
	}
}
