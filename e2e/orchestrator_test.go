//go:build integration

package e2e

import (
	"testing"

	"github.com/metacensus/library-agents/e2e/harness"
)

// Serial, so stopping the second worker cancels no other test's task.
func TestSandboxesWorker_StartsBesideRunningOrchestrator(t *testing.T) {
	s := harness.New(t)
	s.SandboxesWorker()
	if got := len(s.Agent(harness.Sh("true"), harness.Done()).ToolOutputs()); got != 1 {
		t.Errorf("the Operant ran %d commands in its leased sandbox, want 1", got)
	}
}
