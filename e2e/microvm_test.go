//go:build integration

package e2e

import (
	"strings"
	"testing"

	"github.com/metacensus/library-agents/e2e/harness"
)

func TestMicroVM_ServesOnlyItsSidecar(t *testing.T) {
	t.Parallel()
	s := harness.New(t)
	vm := s.MicroVM(harness.Sh("uname -r"), harness.Done())
	kernel, status := harness.Cut(vm.ToolOutputs()[0])
	node := s.NodeKernel()
	execd := s.Execd(vm.SandboxID())
	other := s.Agent(harness.Sh("wget -T 5 -O- http://"+execd), harness.Done()).ToolOutputs()[0]

	tests := []struct {
		name  string
		holds bool
	}{
		{"success - its sidecar runs a command on the VM's kernel, not the node's", strings.HasPrefix(status, "[exited 0 ") && strings.TrimSpace(kernel) != node},
		{"success - another sandbox's command is refused at execd's port", strings.Contains(other.GetOutput(), "Connection refused")},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if !tt.holds {
				t.Errorf("does not hold: the microVM printed %q then %q on a node of %q; the other sandbox, dialing %s, printed %q", kernel, status, node, execd, other.GetOutput())
			}
		})
	}
}
