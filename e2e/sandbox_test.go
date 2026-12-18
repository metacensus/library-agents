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

// Every chart runs the sandbox on a read-only root, with HOME, /tmp and
// /workspace mounted for what a command writes.
func TestSandbox_WritesOnlyItsVolumes(t *testing.T) {
	t.Parallel()
	const command = `id -u; echo "$HOME"; for d in "$HOME" /tmp /workspace; do touch "$d/probe" && echo "wrote $d"; done; touch /probe 2>/dev/null || echo "root is read-only"`
	const want = "1000\n/home/sandbox\nwrote /home/sandbox\nwrote /tmp\nwrote /workspace\nroot is read-only\n"
	tests := []struct {
		name string
		run  func(*harness.Scenario, ...harness.Reply) harness.Run
	}{
		{"success - in a container", (*harness.Scenario).Agent},
		{"success - in a microVM", (*harness.Scenario).MicroVM},
		{"success - sealed", func(s *harness.Scenario, replies ...harness.Reply) harness.Run {
			return s.Sandbox("sealed", replies...)
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			if got, _ := harness.Cut(tt.run(harness.New(t), harness.Sh(command), harness.Done()).ToolOutputs()[0]); got != want {
				t.Errorf("%q printed %q, want %q", command, got, want)
			}
		})
	}
}
