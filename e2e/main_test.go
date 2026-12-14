//go:build integration

package e2e

import (
	"context"
	"os"
	"testing"

	"go.temporal.io/sdk/worker"

	"github.com/metacensus/library-agents/e2e/harness"
	operant "github.com/metacensus/library-agents/lib/operant/v1"
)

// The library's tests need the harness's built-in Operants and types, a type
// on chart sealed, and the Operant after_test.go runs there.
func TestMain(m *testing.M) {
	harness.Main(m, harness.App{
		Operants: func(w worker.WorkflowRegistry) { operant.Register(w, afterOperant()) },
		Types: func(context.Context, harness.Env) ([]harness.Type, error) {
			return []harness.Type{{Name: "sealed", Chart: "sealed", Image: os.Getenv("SANDBOX_IMAGE")}}, nil
		},
	})
}
