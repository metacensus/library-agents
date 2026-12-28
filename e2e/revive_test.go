//go:build integration

package e2e

import (
	"testing"

	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"

	"github.com/metacensus/library-agents/e2e/harness"
)

// TestRevive_StartPolicies holds what operant.Revive's start rests on (spec
// Closing): a start that allows duplicates reuses the ID of an execution that
// closed in any state, and one that fails on a conflict, with the error on, is
// refused for a running ID.
func TestRevive_StartPolicies(t *testing.T) {
	t.Parallel()
	c := harness.New(t).Temporal()
	queue := t.Name()
	w := worker.New(c, queue, worker.Options{})
	w.RegisterWorkflowWithOptions(func(workflow.Context) error { return nil }, workflow.RegisterOptions{Name: "ends"})
	w.RegisterWorkflowWithOptions(func(ctx workflow.Context) error { ctx.Done().Receive(ctx, nil); return ctx.Err() }, workflow.RegisterOptions{Name: "waits"})
	if err := w.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(w.Stop)

	revive := func(id, name string) (client.WorkflowRun, error) {
		return c.ExecuteWorkflow(t.Context(), client.StartWorkflowOptions{
			ID: id, TaskQueue: queue,
			WorkflowIDReusePolicy:                    enumspb.WORKFLOW_ID_REUSE_POLICY_ALLOW_DUPLICATE,
			WorkflowIDConflictPolicy:                 enumspb.WORKFLOW_ID_CONFLICT_POLICY_FAIL,
			WorkflowExecutionErrorWhenAlreadyStarted: true,
		}, name)
	}

	t.Run("an execution that completed", func(t *testing.T) {
		first, err := revive(t.Name(), "ends")
		if err != nil {
			t.Fatal(err)
		}
		if err := first.Get(t.Context(), nil); err != nil {
			t.Fatal(err)
		}
		second, err := revive(t.Name(), "waits")
		if err != nil {
			t.Fatalf("the ID of a completed execution is refused: %v", err)
		}
		if second.GetRunID() == first.GetRunID() {
			t.Fatalf("both starts are run %s", first.GetRunID())
		}
	})

	t.Run("an execution that was terminated", func(t *testing.T) {
		first, err := revive(t.Name(), "waits")
		if err != nil {
			t.Fatal(err)
		}
		if err := c.TerminateWorkflow(t.Context(), t.Name(), first.GetRunID(), "test"); err != nil {
			t.Fatal(err)
		}
		if _, err := revive(t.Name(), "ends"); err != nil {
			t.Fatalf("the ID of a terminated execution is refused: %v", err)
		}
	})

	t.Run("an execution that is running", func(t *testing.T) {
		if _, err := revive(t.Name(), "waits"); err != nil {
			t.Fatal(err)
		}
		_, err := revive(t.Name(), "waits")
		if !temporal.IsWorkflowExecutionAlreadyStartedError(err) {
			t.Fatalf("a start under a running ID returned %v, not WorkflowExecutionAlreadyStarted", err)
		}
	})
}
