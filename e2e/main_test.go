//go:build integration

package e2e

import (
	"context"
	"testing"

	"go.temporal.io/sdk/worker"

	"github.com/metacensus/library-agents/e2e/harness"
	operant "github.com/metacensus/library-agents/lib/operant/v1"
	sandbox "github.com/metacensus/library-agents/lib/sandbox/v1"
)

var env harness.Env

func TestMain(m *testing.M) {
	harness.Main(m, harness.App{
		Operants: func(w worker.WorkflowRegistry) { operant.Register(w, afterOperant()) },
		Types: func(_ context.Context, started harness.Env) ([]harness.Type, error) {
			env = started
			return []harness.Type{{Name: "sealed", Chart: "sealed", Image: sandbox.BaseImage}}, nil
		},
	})
}
