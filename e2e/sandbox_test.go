//go:build integration

package e2e

import (
	"strings"
	"testing"

	"github.com/metacensus/library-agents/e2e/harness"
)

func TestSandbox_ConfinesCommands(t *testing.T) {
	t.Parallel()
	const command = "id -u; ps -e"
	output := harness.New(t).Agent(harness.Sh(command), harness.Done()).ToolOutputs()[0].GetOutput()

	tests := []struct {
		name  string
		holds bool
	}{
		{"success - commands run as the chart's sandbox UID", strings.HasPrefix(output, "1000\n")},
		{"success - no sidecar process is visible to commands", !strings.Contains(output, "worker")},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if !tt.holds {
				t.Errorf("does not hold for %q's output:\n%s", command, output)
			}
		})
	}
}

func TestSandbox_IsolatesWorkspaces(t *testing.T) {
	t.Parallel()
	for _, file := range []string{"alpha", "bravo"} {
		t.Run("success - "+file+" lists only its own file", func(t *testing.T) {
			t.Parallel()
			outputs := harness.New(t).Agent(harness.Sh("touch /workspace/"+file), harness.Sh("ls /workspace"), harness.Done()).ToolOutputs()
			if got, _ := harness.Cut(outputs[1]); got != file+"\n" {
				t.Errorf("ls printed %q, want %q", got, file+"\n")
			}
		})
	}
}

func TestSandbox_OfflineLeavesOnlyTemporal(t *testing.T) {
	s := harness.New(t)
	s.Offline()
	// The policy reaches the network plugin a moment after it is applied.
	const probe = "for i in 1 2 3 4 5; do curl -sS -m 3 -o /dev/null http://1.1.1.1 || exit 1; sleep 2; done"
	printed, status := harness.Cut(s.Agent(harness.Sh(probe).With("wait", 60), harness.Done()).ToolOutputs()[0])
	if strings.HasPrefix(status, "[exited 0 ") {
		t.Errorf("curl still reached 1.1.1.1 from an offline sandbox after five tries: %q then %q", printed, status)
	}
}
