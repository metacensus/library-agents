package agent

import (
	"context"
	"errors"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/uber-go/tally/v4"
	"go.temporal.io/sdk/activity"
	sdktally "go.temporal.io/sdk/contrib/tally"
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

// answers is a CallModel that returns out and err.
type answers struct {
	calls
	out *agentv1.CallModelOutput
	err error
}

func (a answers) CallModel(context.Context, *agentv1.CallModelInput) (*agentv1.CallModelOutput, error) {
	return a.out, a.err
}

func TestHeartbeating_CallModel_CountsCallsAndTokens(t *testing.T) {
	usage := &agentv1.Usage{InputTokens: 1, CacheCreationInputTokens: 2, CacheReadInputTokens: 3, OutputTokens: 4}
	tests := []struct {
		name string
		out  *agentv1.CallModelOutput
		err  error
		want map[string]int64
	}{
		{
			name: "success - a call counts once with its tokens by kind",
			out:  &agentv1.CallModelOutput{Usage: usage},
			want: map[string]int64{
				"calls+model=m,outcome=success,provider=p":      1,
				"tokens+kind=input,model=m,provider=p":          1,
				"tokens+kind=cache_creation,model=m,provider=p": 2,
				"tokens+kind=cache_read,model=m,provider=p":     3,
				"tokens+kind=output,model=m,provider=p":         4,
			},
		},
		{
			name: "error - a failed call counts with its outcome and no tokens",
			err:  errors.New("overloaded"),
			want: map[string]int64{"calls+model=m,outcome=failure,provider=p": 1},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			scope := tally.NewTestScope("", nil)
			suite := &testsuite.WorkflowTestSuite{}
			suite.SetMetricsHandler(sdktally.NewMetricsHandler(scope))
			env := suite.NewTestWorkflowEnvironment()
			agentv1.RegisterAgentsActivities(env, heartbeating{answers{out: tt.out, err: tt.err}})
			env.ExecuteWorkflow(func(ctx workflow.Context) error {
				opts := workflow.ActivityOptions{StartToCloseTimeout: time.Minute, RetryPolicy: &temporal.RetryPolicy{MaximumAttempts: 1}}
				in := &agentv1.CallModelInput{Model: "m", Provider: "p"}
				return workflow.ExecuteActivity(workflow.WithActivityOptions(ctx, opts), agentv1.CallModelActivityName, in).Get(ctx, nil)
			})
			got := map[string]int64{}
			for _, c := range scope.Snapshot().Counters() {
				var name string
				switch c.Name() {
				case ModelCallsMetric:
					name = "calls"
				case ModelTokensMetric:
					name = "tokens"
				default:
					continue
				}
				tags := map[string]string{}
				for k, v := range c.Tags() {
					if k == ModelTag || k == ProviderTag || k == OutcomeTag || k == KindTag {
						tags[k] = v
					}
				}
				got[name+"+"+tagList(tags)] = c.Value()
			}
			if !maps.Equal(got, tt.want) {
				t.Errorf("counted %v, want %v", got, tt.want)
			}
		})
	}
}

func tagList(tags map[string]string) string {
	var parts []string
	for _, k := range slices.Sorted(maps.Keys(tags)) {
		parts = append(parts, k+"="+tags[k])
	}
	return strings.Join(parts, ",")
}
