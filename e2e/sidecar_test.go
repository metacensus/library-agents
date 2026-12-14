//go:build integration

package e2e

import (
	"strings"
	"testing"

	"github.com/metacensus/library-agents/e2e/harness"
)

func TestSidecar_RestartsMidCommand(t *testing.T) {
	t.Parallel()
	s := harness.New(t)
	// The command blocks on its FIFO until the test writes it; a second run would fail at mkfifo.
	run := s.Agent(harness.Sh("echo before && mkfifo /workspace/go && cat /workspace/go"), harness.Done())
	id := run.SandboxID()
	s.Exec(id, "sandbox", "until [ -p /workspace/go ]; do sleep 0.1; done")
	s.Crash(id)
	s.Exec(id, "sandbox", "echo after > /workspace/go")

	const want = "before\nafter\n"
	if got, status := harness.Cut(run.ToolOutputs()[0]); got != want || !strings.HasPrefix(status, "[exited 0 ") {
		t.Errorf("got %q then %q, want %q then an exit 0", got, status, want)
	}
}
