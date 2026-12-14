//go:build integration

package e2e

import (
	"testing"

	"go.temporal.io/sdk/worker"

	"github.com/metacensus/library-agents/e2e/harness"
	operant "github.com/metacensus/library-agents/lib/operant/v1"
)

// The library's tests need the harness's built-in Operants and types, and the
// Operant after_test.go runs.
func TestMain(m *testing.M) {
	harness.Main(m, harness.App{Operants: func(w worker.WorkflowRegistry) { operant.Register(w, afterOperant()) }})
}
