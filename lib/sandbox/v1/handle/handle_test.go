package handle

import (
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/mock"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"
	"google.golang.org/protobuf/proto"

	execdv1 "github.com/metacensus/library-agents/gen/execd/v1"
	sandboxv1 "github.com/metacensus/library-agents/gen/sandbox/v1"
	sandboxmocks "github.com/metacensus/library-agents/mocks/sandbox/v1"
)

var (
	sandbox = &sandboxv1.Handle{SandboxId: "sb-1", TaskQueue: "sandbox-sb-1"}
	running = &execdv1.State{Status: execdv1.Status_STATUS_RUNNING}
	exited  = &execdv1.State{Status: execdv1.Status_STATUS_EXITED, Exit: 2}
)

func TestRun(t *testing.T) {
	tests := []struct {
		name    string
		timeout time.Duration
		// mock answers the command's Run, and what follows it.
		mock        func(*testsuite.TestWorkflowEnvironment, *sandboxmocks.MockCommandsActivities)
		want        *Exit
		wantErrType string
	}{
		{
			name:    "success - a command that ends at once answers its state and output",
			timeout: time.Minute,
			mock: func(_ *testsuite.TestWorkflowEnvironment, c *sandboxmocks.MockCommandsActivities) {
				c.EXPECT().Run(mock.Anything, equals(&sandboxv1.RunInput{Args: &sandboxv1.RunArgs{Command: "make"}})).
					Return(&sandboxv1.RunResult{Process: "p1", State: exited, Output: "out"}, nil).Once()
			},
			want: &Exit{State: exited, Output: "out", Pages: []string{"out"}},
		},
		{
			name:    "success - a command still running is followed from its cursor until it ends",
			timeout: time.Hour,
			mock: func(_ *testsuite.TestWorkflowEnvironment, c *sandboxmocks.MockCommandsActivities) {
				c.EXPECT().Run(mock.Anything, mock.Anything).Return(&sandboxv1.RunResult{Process: "p1", State: running, Output: "one", Cursor: 4}, nil).Once()
				c.EXPECT().Output(mock.Anything, equals(&sandboxv1.OutputInput{Args: &sandboxv1.OutputArgs{Process: "p1", Wait: outputWait}, Since: 4})).
					Return(&sandboxv1.OutputResult{State: exited, Output: "two", Cursor: 8}, nil).Once()
			},
			want: &Exit{State: exited, Output: "one\ntwo", Pages: []string{"one", "two"}, Span: 8},
		},
		{
			name:    "error - past its timeout the process is stopped, unretried as Timeout, each wait cut to the time left",
			timeout: 15 * time.Minute,
			mock: func(env *testsuite.TestWorkflowEnvironment, c *sandboxmocks.MockCommandsActivities) {
				c.EXPECT().Run(mock.Anything, mock.Anything).Return(&sandboxv1.RunResult{Process: "p1", State: running}, nil).Once()
				for _, wait := range []uint32{outputWait, 300} {
					env.OnActivity(sandboxv1.OutputActivityName, mock.Anything, equals(&sandboxv1.OutputInput{Args: &sandboxv1.OutputArgs{Process: "p1", Wait: wait}})).
						Return(&sandboxv1.OutputResult{State: running}, nil).After(time.Duration(wait) * time.Second).Once()
				}
				c.EXPECT().Stop(mock.Anything, equals(&sandboxv1.StopArgs{Process: "p1"})).Return(&sandboxv1.StopResult{}, nil).Once()
			},
			wantErrType: "Timeout",
		},
		{
			name:    "error - a Stop refused past the timeout still answers Timeout",
			timeout: time.Second,
			mock: func(env *testsuite.TestWorkflowEnvironment, c *sandboxmocks.MockCommandsActivities) {
				c.EXPECT().Run(mock.Anything, mock.Anything).Return(&sandboxv1.RunResult{Process: "p1", State: running}, nil).Once()
				env.OnActivity(sandboxv1.OutputActivityName, mock.Anything, mock.Anything).Return(&sandboxv1.OutputResult{State: running}, nil).After(time.Second).Once()
				c.EXPECT().Stop(mock.Anything, mock.Anything).Return(nil, temporal.NewNonRetryableApplicationError("no such process", "CODE_NOT_FOUND", nil)).Once()
			},
			wantErrType: "Timeout",
		},
		{
			name:    "error - a refused Run answers its refusal",
			timeout: time.Minute,
			mock: func(_ *testsuite.TestWorkflowEnvironment, c *sandboxmocks.MockCommandsActivities) {
				c.EXPECT().Run(mock.Anything, mock.Anything).Return(nil, temporal.NewNonRetryableApplicationError("bad cwd", "CODE_INVALID_ARGUMENT", nil)).Once()
			},
			wantErrType: "CODE_INVALID_ARGUMENT",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
			commands := sandboxmocks.NewMockCommandsActivities(t)
			sandboxv1.RegisterCommandsActivities(env, commands)
			tt.mock(env, commands)
			var got *Exit
			env.ExecuteWorkflow(func(ctx workflow.Context) error {
				var err error
				got, err = Run(ctx, sandbox, "make", tt.timeout)
				return err
			})
			err := env.GetWorkflowError()
			if tt.wantErrType != "" {
				var app *temporal.ApplicationError
				if !errors.As(err, &app) || app.Type() != tt.wantErrType || !app.NonRetryable() {
					t.Fatalf("want a non-retryable %q, got %v", tt.wantErrType, err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if !proto.Equal(got.State, tt.want.State) || got.Output != tt.want.Output || !slices.Equal(got.Pages, tt.want.Pages) || got.Span != tt.want.Span {
				t.Errorf("got %v, %q, %q, %d; want %v, %q, %q, %d", got.State, got.Output, got.Pages, got.Span, tt.want.State, tt.want.Output, tt.want.Pages, tt.want.Span)
			}
		})
	}
}

// TestPut_OverMaxFileBytes refuses before any activity is scheduled, so the
// bytes never reach history; the boundary itself is tested beside the
// activities, against execd.
func TestPut_OverMaxFileBytes(t *testing.T) {
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	env.ExecuteWorkflow(func(ctx workflow.Context) error {
		return Put(ctx, sandbox, "big.bin", make([]byte, MaxFileBytes+1))
	})
	var app *temporal.ApplicationError
	if err := env.GetWorkflowError(); !errors.As(err, &app) || !app.NonRetryable() || app.Message() != "big.bin is 1048577 bytes, over the 1048576 a file may move" {
		t.Fatalf("want a non-retryable refusal naming big.bin and its size, got %v", err)
	}
}

func equals[T proto.Message](want T) any {
	return mock.MatchedBy(func(got T) bool { return proto.Equal(got, want) })
}
