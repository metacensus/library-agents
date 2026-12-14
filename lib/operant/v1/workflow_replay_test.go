package operant

import (
	"path/filepath"
	"testing"

	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"

	agentv1 "github.com/metacensus/library-agents/gen/agent/v1"
	sandboxv1 "github.com/metacensus/library-agents/gen/sandbox/v1"
	"github.com/metacensus/library-agents/lib/sandbox/v1/handle"
)

// Histories come from TestOperant_Record.
func TestOperant_Replay(t *testing.T) {
	files, err := filepath.Glob("testdata/replay/*/*.json")
	if err != nil {
		t.Fatal(err)
	}
	if len(files) == 0 {
		t.Fatal("no recorded histories under testdata/replay")
	}
	for _, file := range files {
		t.Run(file, func(t *testing.T) {
			replayer := worker.NewWorkflowReplayer()
			Register(replayer, recorded())
			if err := replayer.ReplayWorkflowHistoryFromJSONFile(nil, file); err != nil {
				t.Fatal(err)
			}
		})
	}
}

// recorded is the histories' definition, its After getting the first artifact.
func recorded() testOperant {
	op := definition()
	op.After = func(ctx workflow.Context, _ *agentv1.Task, result *Result[*agentv1.Instructions], sandbox *sandboxv1.Handle) error {
		_, err := handle.Get(ctx, sandbox, result.Artifacts[0])
		return err
	}
	return op
}
