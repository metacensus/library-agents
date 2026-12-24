//go:build integration

package e2e

import (
	"slices"
	"strings"
	"sync"
	"testing"

	"go.temporal.io/sdk/workflow"

	"github.com/metacensus/library-agents/e2e/harness"
	agentv1 "github.com/metacensus/library-agents/gen/agent/v1"
	sandboxv1 "github.com/metacensus/library-agents/gen/sandbox/v1"
	agent "github.com/metacensus/library-agents/lib/agent/v1"
	operant "github.com/metacensus/library-agents/lib/operant/v1"
	"github.com/metacensus/library-agents/lib/sandbox/v1/handle"
)

const (
	afterInput  = "/workspace/input.txt"
	afterOutput = "/workspace/output.txt"
)

// afterRun is what an after Operant's Prepare and After saw, by its workflow ID.
type afterRun struct {
	prepared []string // the sandboxes Prepare ran on
	got      []string // the artifact After got, each finish
}

var (
	afterMu   sync.Mutex
	afterRuns = map[string]*afterRun{}
)

func record(ctx workflow.Context, fn func(*afterRun)) {
	if workflow.IsReplaying(ctx) {
		return
	}
	afterMu.Lock()
	defer afterMu.Unlock()
	id := workflow.GetInfo(ctx).WorkflowExecution.ID
	if afterRuns[id] == nil {
		afterRuns[id] = &afterRun{}
	}
	fn(afterRuns[id])
}

func recorded(id string) afterRun {
	afterMu.Lock()
	defer afterMu.Unlock()
	if r := afterRuns[id]; r != nil {
		return afterRun{prepared: slices.Clone(r.prepared), got: slices.Clone(r.got)}
	}
	return afterRun{}
}

func afterOperant() operant.Operant[*agentv1.Task, *agentv1.Instructions] {
	return operant.Operant[*agentv1.Task, *agentv1.Instructions]{
		Name: "after",
		Agent: agent.Def{
			Provider: "scripted",
			Model:    "claude-test",
			Sandbox:  "sealed",
			Tools:    []agent.Toolset{agent.Command},
			Prompt:   agent.Prompt{Fixed: "Use the run tool.", Charter: "{{.Scope}}"},
		},
		Prepare: func(ctx workflow.Context, charter *agentv1.Task, sandbox *sandboxv1.Handle) error {
			record(ctx, func(r *afterRun) { r.prepared = append(r.prepared, sandbox.GetSandboxId()) })
			return handle.Put(ctx, sandbox, afterInput, []byte(charter.GetScope()))
		},
		After: func(ctx workflow.Context, _ *agentv1.Task, result *operant.Result[*agentv1.Instructions], sandbox *sandboxv1.Handle) error {
			data, err := handle.Get(ctx, sandbox, result.Artifacts[0])
			if err != nil {
				return err
			}
			record(ctx, func(r *afterRun) { r.got = append(r.got, string(data)) })
			return nil
		},
	}
}

func TestAfter_GetsTheArtifactThenReleasesAndAMessageLeasesTheReleasedSandboxAgain(t *testing.T) {
	t.Parallel()
	_, run, first := afterReleased(t)

	run.Message("once more")
	run.Result()
	second := recorded(t.Name())
	if !slices.Equal(second.prepared, first.prepared) {
		t.Fatalf("Prepare ran on %q, want it to have run once, on the released sandbox", second.prepared)
	}
	if !slices.Equal(second.got, []string{"HELLO", "HELLO"}) {
		t.Errorf("After got %q, want HELLO each finish", second.got)
	}
	afterNotTold(t, run)
	var told bool
	for _, m := range run.Context().GetMessages() {
		told = told || strings.Contains(m.GetContent(), "This is the same sandbox you left: your files and working directory stand.")
	}
	if !told {
		t.Error("the Agent was not told its sandbox is the same")
	}
}

func TestAfter_AMessageAfterTheReleasedSandboxClosedLeasesANewSandbox(t *testing.T) {
	t.Parallel()
	s, run, first := afterReleased(t)
	if err := s.Temporal().CancelWorkflow(t.Context(), "sandbox/"+first.prepared[0], ""); err != nil {
		t.Fatal(err)
	}

	run.Message("once more")
	run.Result()
	second := recorded(t.Name())
	if len(second.prepared) != 2 || second.prepared[1] == second.prepared[0] {
		t.Fatalf("Prepare ran on %q, want a second, different sandbox", second.prepared)
	}
	if !slices.Equal(second.got, []string{"HELLO", "HELLO"}) {
		t.Errorf("After got %q, want HELLO each finish", second.got)
	}
	var told bool
	for _, m := range run.Context().GetMessages() {
		told = told || strings.Contains(m.GetContent(), "This is a new sandbox")
	}
	if !told {
		t.Error("the Agent was not told its sandbox is new")
	}
}

// afterReleased runs an after Operant to its first Result and the release that follows.
func afterReleased(t *testing.T) (*harness.Scenario, harness.Run, afterRun) {
	s := harness.New(t)
	finish := harness.Done().With("artifacts", []string{afterOutput})
	upcase := harness.Sh("tr a-z A-Z < " + afterInput + " > " + afterOutput)
	run := s.Operant("after", &agentv1.Task{Scope: "hello"}, upcase, finish, upcase, finish)

	run.Result()
	first := recorded(t.Name())
	if len(first.prepared) != 1 || !slices.Equal(first.got, []string{"HELLO"}) {
		t.Fatalf("Prepare ran on %q and After got %q, want one sandbox and HELLO", first.prepared, first.got)
	}
	s.Await(first.prepared[0], "release "+t.Name())
	if asleep := harness.Asleep[*agentv1.Instructions](run); !slices.Equal(asleep.Artifacts, []string{afterOutput}) {
		t.Fatalf("the Operant sleeps holding artifacts %q, want %q", asleep.Artifacts, afterOutput)
	}
	return s, run, first
}

// afterNotTold fails where the Agent was told its sandbox is new.
func afterNotTold(t *testing.T, run harness.Run) {
	for _, m := range run.Context().GetMessages() {
		if strings.Contains(m.GetContent(), "This is a new sandbox") {
			t.Error("the Agent was told its sandbox is new")
		}
	}
}
