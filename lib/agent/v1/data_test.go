package agent

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/mock"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"
	"google.golang.org/protobuf/types/known/anypb"

	agentv1 "github.com/metacensus/library-agents/gen/agent/v1"
	sandboxv1 "github.com/metacensus/library-agents/gen/sandbox/v1"
	sandboxmocks "github.com/metacensus/library-agents/mocks/sandbox/v1"
)

const (
	appQueue = "app"
	digest   = "9f86d081884c7d659a2feaa0c55ad015a3bf4f1b2b0b822cd15d6c15b0f00a08"
)

type dataMocks struct {
	resolvers *sandboxmocks.MockResolversActivities
	grants    *sandboxmocks.MockGrantsActivities
	transfers *sandboxmocks.MockFileTransfersActivities
}

// ranOn fails t unless the activity runs on queue.
func ranOn[In any](t *testing.T, queue string) func(context.Context, In) {
	return func(ctx context.Context, _ In) {
		if got := activity.GetInfo(ctx).TaskQueue; got != queue {
			t.Errorf("ran on %q, want %q", got, queue)
		}
	}
}

func TestData_Call(t *testing.T) {
	refused := temporal.NewNonRetryableApplicationError("no input named rows/2027", "CODE_NOT_FOUND", nil)
	tests := []struct {
		name      string
		tool      string
		input     string
		setupMock func(t *testing.T, m dataMocks)
		want      string
		wantErr   string
	}{
		{
			name:  "success - a fetch resolves its reference and grants a read on the application's queue, then fetches in the sandbox",
			tool:  "fetch",
			input: `{"ref": "rows/2026", "path": "in.csv"}`,
			setupMock: func(t *testing.T, m dataMocks) {
				m.resolvers.EXPECT().Resolve(mock.Anything, equals(&sandboxv1.ResolveInput{Ref: "rows/2026"})).Run(ranOn[*sandboxv1.ResolveInput](t, appQueue)).
					Return(&sandboxv1.ResolveResult{Key: "rows/2026.csv", Sha256: digest, Size: 4}, nil).Once()
				m.grants.EXPECT().Grant(mock.Anything, equals(&sandboxv1.GrantInput{Key: "rows/2026.csv", Access: sandboxv1.GrantAccess_GRANT_ACCESS_READ})).Run(ranOn[*sandboxv1.GrantInput](t, appQueue)).
					Return(&sandboxv1.GrantResult{Url: "https://store/rows/2026.csv?sig"}, nil).Once()
				m.transfers.EXPECT().Fetch(mock.Anything, equals(&sandboxv1.FetchInput{Url: "https://store/rows/2026.csv?sig", Path: "/workspace/r/in.csv", Sha256: digest, Size: 4})).Run(onQueue[*sandboxv1.FetchInput](t)).
					Return(&sandboxv1.FetchResult{Path: "/workspace/r/in.csv"}, nil).Once()
			},
			want: "[fetched rows/2026 to /workspace/r/in.csv, 4 bytes]",
		},
		{
			name:  "success - a deposit takes the key the resolver places it at and grants a write, then deposits from the sandbox",
			tool:  "deposit",
			input: `{"path": "out.csv"}`,
			setupMock: func(t *testing.T, m dataMocks) {
				m.resolvers.EXPECT().Place(mock.Anything, equals(&sandboxv1.PlaceInput{Path: "/workspace/r/out.csv"})).Run(ranOn[*sandboxv1.PlaceInput](t, appQueue)).
					Return(&sandboxv1.PlaceResult{Key: "runs/op-1/out.csv"}, nil).Once()
				m.grants.EXPECT().Grant(mock.Anything, equals(&sandboxv1.GrantInput{Key: "runs/op-1/out.csv", Access: sandboxv1.GrantAccess_GRANT_ACCESS_WRITE})).Run(ranOn[*sandboxv1.GrantInput](t, appQueue)).
					Return(&sandboxv1.GrantResult{Url: "https://store/runs/op-1/out.csv?sig"}, nil).Once()
				m.transfers.EXPECT().Deposit(mock.Anything, equals(&sandboxv1.DepositInput{Path: "/workspace/r/out.csv", Url: "https://store/runs/op-1/out.csv?sig", Key: "runs/op-1/out.csv"})).Run(onQueue[*sandboxv1.DepositInput](t)).
					Return(&sandboxv1.DepositResult{Key: "runs/op-1/out.csv", Sha256: digest, Size: 4}, nil).Once()
			},
			want: "[deposited /workspace/r/out.csv as runs/op-1/out.csv, 4 bytes, sha256 " + digest + "]",
		},
		{
			name:  "error - a reference the resolver refuses is the call's error, granting nothing",
			tool:  "fetch",
			input: `{"ref": "rows/2027", "path": "in.csv"}`,
			setupMock: func(t *testing.T, m dataMocks) {
				m.resolvers.EXPECT().Resolve(mock.Anything, equals(&sandboxv1.ResolveInput{Ref: "rows/2027"})).Return(nil, refused).Once()
			},
			wantErr: "no input named rows/2027",
		},
		{
			name:  "error - a deposit the resolver refuses is the call's error, granting nothing",
			tool:  "deposit",
			input: `{"path": "/tmp/out.csv"}`,
			setupMock: func(t *testing.T, m dataMocks) {
				m.resolvers.EXPECT().Place(mock.Anything, equals(&sandboxv1.PlaceInput{Path: "/tmp/out.csv"})).
					Return(nil, temporal.NewNonRetryableApplicationError("deposits stay under /workspace", "CODE_INVALID_ARGUMENT", nil)).Once()
			},
			wantErr: "deposits stay under /workspace",
		},
	}
	set := Data(appQueue)
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
			m := dataMocks{sandboxmocks.NewMockResolversActivities(t), sandboxmocks.NewMockGrantsActivities(t), sandboxmocks.NewMockFileTransfersActivities(t)}
			sandboxv1.RegisterResolversActivities(env, m.resolvers)
			sandboxv1.RegisterGrantsActivities(env, m.grants)
			sandboxv1.RegisterFileTransfersActivities(env, m.transfers)
			tt.setupMock(t, m)

			tool := pick(set, tt.tool)[0]
			var got *agentv1.ToolOutput
			var callErr error
			env.ExecuteWorkflow(func(ctx workflow.Context) error {
				s := NewSession(&sandboxv1.Handle{SandboxId: "sb-1", TaskQueue: "sandbox-sb-1"}, map[string]*anypb.Any{})
				if err := s.Save(CwdKey, &agentv1.WorkingDirectory{Path: "/workspace/r"}); err != nil {
					return err
				}
				args, err := tool.Decode(tt.input)
				if err != nil {
					return err
				}
				got, callErr = tool.Call(ctx, s, args)
				return nil
			})
			if err := env.GetWorkflowError(); err != nil {
				t.Fatal(err)
			}
			if tt.wantErr != "" {
				var app *temporal.ApplicationError
				if !errors.As(callErr, &app) || !app.NonRetryable() || app.Message() != tt.wantErr {
					t.Fatalf("want the non-retryable refusal %q, got %v", tt.wantErr, callErr)
				}
				return
			}
			if callErr != nil || got.GetOutput() != tt.want {
				t.Fatalf("%s answered %q, %v; want %q", tt.tool, got.GetOutput(), callErr, tt.want)
			}
		})
	}
}

func TestData_Decode(t *testing.T) {
	tests := []struct {
		name, tool, input, wantErr string
	}{
		{name: "error - a fetch without its path", tool: "fetch", input: `{"ref": "rows/2026"}`, wantErr: "fetch needs path"},
		{name: "error - a fetch without its reference", tool: "fetch", input: `{"path": "in.csv"}`, wantErr: "fetch needs ref"},
		{name: "error - a deposit without its path", tool: "deposit", input: `{}`, wantErr: "deposit needs path"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if _, err := pick(Data(appQueue), tt.tool)[0].Decode(tt.input); err == nil || err.Error() != tt.wantErr {
				t.Errorf("Decode answered %v, want %q", err, tt.wantErr)
			}
		})
	}
}
