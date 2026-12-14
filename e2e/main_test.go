//go:build integration

package e2e

import (
	"testing"

	"go.temporal.io/sdk/worker"

	"github.com/metacensus/library-agents/e2e/harness"
)

// The library's tests need only the harness's built-in Operants and types.
func TestMain(m *testing.M) {
	harness.Main(m, harness.App{Operants: func(worker.WorkflowRegistry) {}})
}
