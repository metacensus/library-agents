package sandbox

import (
	"path/filepath"
	"testing"

	"go.temporal.io/sdk/worker"

	pb "github.com/metacensus/library-agents/gen/sandbox/v1"
)

// Histories come from real runs: `temporal workflow show --workflow-id <id> --output json`.
func TestSandboxesWorkflows_Replay(t *testing.T) {
	files, err := filepath.Glob("testdata/replay*/*/*.json")
	if err != nil {
		t.Fatal(err)
	}
	if len(files) == 0 {
		t.Skip("no recorded histories under testdata/replay*")
	}
	for _, file := range files {
		t.Run(file, func(t *testing.T) {
			replayer := worker.NewWorkflowReplayer()
			pb.RegisterSandboxesWorkflows(replayer, Workflows{})
			if err := replayer.ReplayWorkflowHistoryFromJSONFile(nil, file); err != nil {
				t.Fatal(err)
			}
		})
	}
}
