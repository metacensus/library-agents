package agent

import (
	"context"
	"errors"
	"testing"
	"time"

	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	agentv1 "github.com/metacensus/library-agents/gen/agent/v1"
)

// calls is a CallModel that never heartbeats itself.
type calls func(context.Context) error

func (c calls) CallModel(ctx context.Context, _ *agentv1.CallModelInput) (*agentv1.CallModelOutput, error) {
	return &agentv1.CallModelOutput{}, c(ctx)
}

func TestHeartbeating_CallModel(t *testing.T) {
	tests := []struct {
		name    string
		timeout time.Duration
		cancel  bool
	}{
		{name: "success - a call heartbeats until it returns", timeout: 3 * time.Second},
		{name: "success - a call scheduled without a heartbeat timeout is made"},
		{name: "error - a cancelled call's provider is cancelled", timeout: 3 * time.Second, cancel: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
			beats := make(chan struct{}, 100)
			env.SetOnActivityHeartbeatListener(func(*activity.Info, converter.EncodedValues) { beats <- struct{}{} })
			cancelled := make(chan struct{})
			agentv1.RegisterAgentsActivities(env, heartbeating{calls(func(ctx context.Context) error {
				if tt.cancel {
					env.CancelWorkflow()
					<-ctx.Done()
					close(cancelled)
					return ctx.Err()
				}
				if tt.timeout > 0 {
					<-beats
				}
				return nil
			})})
			env.ExecuteWorkflow(func(ctx workflow.Context) error {
				opts := workflow.ActivityOptions{ScheduleToCloseTimeout: time.Minute, HeartbeatTimeout: tt.timeout, WaitForCancellation: true}
				return workflow.ExecuteActivity(workflow.WithActivityOptions(ctx, opts), agentv1.CallModelActivityName, &agentv1.CallModelInput{}).Get(ctx, nil)
			})
			if err := env.GetWorkflowError(); tt.cancel != (err != nil) || tt.cancel && !temporal.IsCanceledError(err) {
				t.Fatalf("got error %v, want cancelled %t", err, tt.cancel)
			}
			// The environment ends the workflow before the next heartbeat
			// learns of the cancellation and cancels the provider.
			if tt.cancel {
				select {
				case <-cancelled:
				case <-time.After(2 * tt.timeout):
					t.Error("the provider's context is not cancelled")
				}
			}
		})
	}
}

// ChooseModel is not called: these tests choose no model.
func (calls) ChooseModel(context.Context, *agentv1.ChooseModelInput) (*agentv1.ModelChoice, error) {
	return nil, errors.New("ChooseModel is not served here")
}
