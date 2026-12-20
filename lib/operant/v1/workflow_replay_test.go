package operant

import (
	"slices"
	"strings"
	"testing"

	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"

	agentv1 "github.com/metacensus/library-agents/gen/agent/v1"
	sandboxv1 "github.com/metacensus/library-agents/gen/sandbox/v1"
	"github.com/metacensus/library-agents/internal/histories"
	"github.com/metacensus/library-agents/lib/sandbox/v1/handle"
)

// Histories come from TestOperant_Record.
func TestOperant_Replay(t *testing.T) {
	for _, file := range histories.Files(t, ".") {
		t.Run(file, func(t *testing.T) {
			h := histories.Read(t, file)
			if strings.HasSuffix(file, "/asleep-continued-as-new.json") {
				checkAsleep(t, h)
			}
			if strings.Contains(file, "/Staged/") {
				checkStaged(t, h)
			}
			replayer := worker.NewWorkflowReplayer()
			Register(replayer, recorded(false))
			Register(replayer, recorded(true))
			Register(replayer, staged())
			Register(replayer, reviewedRecorded())
			if err := replayer.ReplayWorkflowHistoryFromJSONFile(nil, file); err != nil {
				t.Fatal(err)
			}
		})
	}
}

// recorded is the histories' definition, its After getting the first
// artifact a finish names; a one-shot's is named OneShot.
func recorded(oneShot bool) testOperant {
	op := definition()
	if oneShot {
		op.Name, op.OneShot = "OneShot", true
	}
	op.After = func(ctx workflow.Context, _ *agentv1.Task, result *Result[*agentv1.Instructions], sandbox *sandboxv1.Handle) error {
		if result.Quit != "" {
			return nil
		}
		_, err := handle.Get(ctx, sandbox, result.Artifacts[0])
		return err
	}
	return op
}

// staged is recorded's, with a second stage getting the first artifact a
// finish names; it is named Staged.
func staged() testOperant {
	op := recorded(false)
	op.Name = "Staged"
	gated(Check("artifact", func(ctx workflow.Context, round *testRound) error {
		_, err := handle.Get(ctx, round.Sandbox, round.Artifacts[0])
		return err
	}))(&op)
	return op
}

// reviewedRecorded is recorded's, with reader reviewing in a second stage;
// it is named Reviewed.
func reviewedRecorded() testOperant {
	op := recorded(false)
	op.Name = "Reviewed"
	gated(Review(reader()))(&op)
	return op
}

// checkStaged holds the history to one stages-v1 marker, though it concludes twice.
func checkStaged(t *testing.T, h *historypb.History) {
	t.Helper()
	markers := 0
	for _, e := range h.GetEvents() {
		if details := e.GetMarkerRecordedEventAttributes().GetDetails()["change-id"]; details != nil && strings.Contains(string(details.GetPayloads()[0].GetData()), stagesChange) {
			markers++
		}
	}
	if markers != 1 {
		t.Fatalf("the history records %s %d times, want once", stagesChange, markers)
	}
}

// checkAsleep holds the history to continue-as-new right after a timer fires.
func checkAsleep(t *testing.T, h *historypb.History) {
	t.Helper()
	var types []enumspb.EventType
	for _, e := range h.GetEvents() {
		if !strings.HasPrefix(e.GetEventType().String(), "WorkflowTask") {
			types = append(types, e.GetEventType())
		}
	}
	if !slices.Equal(types[max(len(types)-2, 0):], []enumspb.EventType{enumspb.EVENT_TYPE_TIMER_FIRED, enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_CONTINUED_AS_NEW}) {
		t.Fatalf("the history ends in %v, not a fired timer and continue-as-new", types[max(len(types)-2, 0):])
	}
}
