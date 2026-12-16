//go:build integration

package e2e

import (
	"testing"

	"github.com/metacensus/library-agents/e2e/harness"
)

// The harness starts no orchestrator: the sandboxes worker starts it, and a
// worker started beside one already serving joins it.
func TestSandboxesWorker_StartsItsOrchestrator(t *testing.T) {
	t.Parallel()
	s := harness.New(t)
	s.SandboxesWorker()
	if got := len(s.Agent(harness.Sh("true"), harness.Done()).ToolOutputs()); got != 1 {
		t.Errorf("the Operant ran %d commands in its leased sandbox, want 1", got)
	}
}
