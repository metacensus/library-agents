//go:build integration

package e2e

import (
	"testing"

	"github.com/metacensus/library-agents/e2e/harness"
)

func TestExecd_RestartsMidCommand(t *testing.T) {
	t.Parallel()
	s := harness.New(t)
	// One step, so the next command runs in the same sandbox: a finish
	// releases the lease, and a later Message would lease a new one.
	run := s.Agent(harness.Sh("sleep 600"), harness.Sh("pgrep -x sleep || echo none"), harness.Done())
	run.Heartbeat()
	s.Exec(run.SandboxID(), "sandbox", "pkill -KILL -P 1 execd")
	outputs := run.ToolOutputs()
	lost := outputs[0].GetOutput()
	next, _ := harness.Cut(outputs[1])

	tests := []struct {
		name  string
		holds bool
	}{
		{"success - the command's process reads lost", lost == "[lost; cwd unchanged: lost]"},
		{"success - a new server runs the next command, the lost one's process gone", next == "none\n"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if !tt.holds {
				t.Errorf("does not hold: the run reported %q; the next command printed %q", lost, next)
			}
		})
	}
}
