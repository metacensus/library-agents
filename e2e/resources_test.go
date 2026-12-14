//go:build integration

package e2e

import (
	"fmt"
	"testing"

	"github.com/metacensus/library-agents/e2e/harness"
)

func TestResources_SizeTheMicroVM(t *testing.T) {
	t.Parallel()
	s := harness.New(t)
	vm := s.MicroVM(harness.Sh("nproc && awk '/^MemTotal:/ { print $2 }' /proc/meminfo && stat -f -c %T /workspace"), harness.Done())
	output := vm.ToolOutputs()[0].GetOutput()
	var vcpus, memoryKiB int
	var workspace string
	_, err := fmt.Sscan(output, &vcpus, &memoryKiB, &workspace)
	id := vm.SandboxID()
	const written = 64 << 20
	before := s.WorkspaceBytes(id)
	s.Exec(id, "sandbox", fmt.Sprintf("head -c %d /dev/urandom > /workspace/written && sync", written))
	grown := s.WorkspaceBytes(id) - before

	tests := []struct {
		name  string
		holds bool
	}{
		{"success - the VM has more vCPUs than Kata's default 1", err == nil && vcpus > 1},
		{"success - the VM has more memory than Kata's 2 GiB default", err == nil && memoryKiB > 2<<20},
		{"success - /workspace is not tmpfs", err == nil && workspace != "tmpfs"},
		{"success - what the sandbox writes to /workspace lands in the workspace emptyDir on the node", grown >= written},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if !tt.holds {
				t.Errorf("does not hold: the microVM printed %q; writing %d bytes grew its workspace on the node by %d", output, written, grown)
			}
		})
	}
}
