//go:build integration

package e2e

import (
	"testing"

	"github.com/metacensus/library-agents/e2e/harness"
)

// A sandboxes worker started beside one already serving joins its
// orchestrator. Serial, so stopping it cancels no other test's task.
func TestSandboxesWorker_JoinsRunningOrchestrator(t *testing.T) {
	s := harness.New(t)
	s.SandboxesWorker()
	if got := len(s.Agent(harness.Sh("true"), harness.Done()).ToolOutputs()); got != 1 {
		t.Errorf("the Operant ran %d commands in its leased sandbox, want 1", got)
	}
}
