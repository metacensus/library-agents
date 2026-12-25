package sandbox

import (
	"testing"

	pb "github.com/metacensus/library-agents/gen/sandbox/v1"
	"github.com/metacensus/library-agents/internal/histories"
)

// Histories come from real runs: `temporal workflow show --workflow-id <id> --output json`.
func TestSandboxesWorkflows_Replay(t *testing.T) {
	for _, file := range histories.Files(t, ".") {
		t.Run(file, func(t *testing.T) {
			histories.Read(t, file)
			replayer := histories.Replayer(t)
			pb.RegisterSandboxesWorkflows(replayer, Workflows{})
			if err := replayer.ReplayWorkflowHistoryFromJSONFile(nil, file); err != nil {
				t.Fatal(err)
			}
		})
	}
}
