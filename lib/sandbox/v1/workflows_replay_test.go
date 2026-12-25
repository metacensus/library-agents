package sandbox

import (
	"testing"

	"go.temporal.io/sdk/worker"

	pb "github.com/metacensus/library-agents/gen/sandbox/v1"
	"github.com/metacensus/library-agents/internal/histories"
	"github.com/metacensus/library-agents/lib/codec/v1"
)

// Histories come from real runs: `temporal workflow show --workflow-id <id> --output json`.
func TestSandboxesWorkflows_Replay(t *testing.T) {
	for _, file := range histories.Files(t, ".") {
		t.Run(file, func(t *testing.T) {
			histories.Read(t, file)
			replayer := codecReplayer(t)
			pb.RegisterSandboxesWorkflows(replayer, Workflows{})
			if err := replayer.ReplayWorkflowHistoryFromJSONFile(nil, file); err != nil {
				t.Fatal(err)
			}
		})
	}
}

// codecReplayer replays through the converter every client and worker installs.
func codecReplayer(t *testing.T) worker.WorkflowReplayer {
	t.Helper()
	replayer, err := worker.NewWorkflowReplayerWithOptions(worker.WorkflowReplayerOptions{DataConverter: codec.Converter()})
	if err != nil {
		t.Fatal(err)
	}
	return replayer
}
