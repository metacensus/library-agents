package agent

import (
	"errors"
	"slices"
	"testing"

	"github.com/stretchr/testify/mock"
	enumspb "go.temporal.io/api/enums/v1"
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

const expiredMessage = "the store answered 403 Forbidden to fetch in.csv"

var expiredRefusal = temporal.NewNonRetryableApplicationError(expiredMessage, "CODE_FAILED_PRECONDITION", nil)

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
				m.transfers.EXPECT().Fetch(mock.Anything, equals(&sandboxv1.FetchInput{Url: "https://store/rows/2026.csv?sig", Path: "/workspace/r/in.csv", Sha256: digest, Size: 4})).Run(ranOn[*sandboxv1.FetchInput](t, "sandbox-sb-1")).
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
				m.transfers.EXPECT().Deposit(mock.Anything, equals(&sandboxv1.DepositInput{Path: "/workspace/r/out.csv", Url: "https://store/runs/op-1/out.csv?sig", Key: "runs/op-1/out.csv"})).Run(ranOn[*sandboxv1.DepositInput](t, "sandbox-sb-1")).
					Return(&sandboxv1.DepositResult{Key: "runs/op-1/out.csv", Sha256: digest, Size: 4}, nil).Once()
			},
			want: "[deposited /workspace/r/out.csv as runs/op-1/out.csv, 4 bytes, sha256 " + digest + "]",
		},
		{
			name:  "success - a fetch refused for an expired URL is granted a new one and lands",
			tool:  "fetch",
			input: `{"ref": "rows/2026", "path": "in.csv"}`,
			setupMock: func(t *testing.T, m dataMocks) {
				m.resolvers.EXPECT().Resolve(mock.Anything, equals(&sandboxv1.ResolveInput{Ref: "rows/2026"})).
					Return(&sandboxv1.ResolveResult{Key: "rows/2026.csv", Sha256: digest, Size: 4}, nil).Once()
				m.grants.EXPECT().Grant(mock.Anything, equals(&sandboxv1.GrantInput{Key: "rows/2026.csv", Access: sandboxv1.GrantAccess_GRANT_ACCESS_READ})).
					Return(&sandboxv1.GrantResult{Url: "https://store/old"}, nil).Once()
				m.grants.EXPECT().Grant(mock.Anything, equals(&sandboxv1.GrantInput{Key: "rows/2026.csv", Access: sandboxv1.GrantAccess_GRANT_ACCESS_READ})).
					Return(&sandboxv1.GrantResult{Url: "https://store/new"}, nil).Once()
				m.transfers.EXPECT().Fetch(mock.Anything, equals(&sandboxv1.FetchInput{Url: "https://store/old", Path: "/workspace/r/in.csv", Sha256: digest, Size: 4})).
					Return(nil, expiredRefusal).Once()
				m.transfers.EXPECT().Fetch(mock.Anything, equals(&sandboxv1.FetchInput{Url: "https://store/new", Path: "/workspace/r/in.csv", Sha256: digest, Size: 4})).
					Return(&sandboxv1.FetchResult{Path: "/workspace/r/in.csv"}, nil).Once()
			},
			want: "[fetched rows/2026 to /workspace/r/in.csv, 4 bytes]",
		},
		{
			name:  "success - a deposit refused for an expired URL is granted a new one and lands",
			tool:  "deposit",
			input: `{"path": "out.csv"}`,
			setupMock: func(t *testing.T, m dataMocks) {
				m.resolvers.EXPECT().Place(mock.Anything, equals(&sandboxv1.PlaceInput{Path: "/workspace/r/out.csv"})).
					Return(&sandboxv1.PlaceResult{Key: "runs/op-1/out.csv"}, nil).Once()
				m.grants.EXPECT().Grant(mock.Anything, equals(&sandboxv1.GrantInput{Key: "runs/op-1/out.csv", Access: sandboxv1.GrantAccess_GRANT_ACCESS_WRITE})).
					Return(&sandboxv1.GrantResult{Url: "https://store/old"}, nil).Once()
				m.grants.EXPECT().Grant(mock.Anything, equals(&sandboxv1.GrantInput{Key: "runs/op-1/out.csv", Access: sandboxv1.GrantAccess_GRANT_ACCESS_WRITE})).
					Return(&sandboxv1.GrantResult{Url: "https://store/new"}, nil).Once()
				m.transfers.EXPECT().Deposit(mock.Anything, equals(&sandboxv1.DepositInput{Path: "/workspace/r/out.csv", Url: "https://store/old", Key: "runs/op-1/out.csv"})).
					Return(nil, expiredRefusal).Once()
				m.transfers.EXPECT().Deposit(mock.Anything, equals(&sandboxv1.DepositInput{Path: "/workspace/r/out.csv", Url: "https://store/new", Key: "runs/op-1/out.csv"})).
					Return(&sandboxv1.DepositResult{Key: "runs/op-1/out.csv", Sha256: digest, Size: 4}, nil).Once()
			},
			want: "[deposited /workspace/r/out.csv as runs/op-1/out.csv, 4 bytes, sha256 " + digest + "]",
		},
		{
			name:  "error - a fetch refused for expiry again after its retry is the call's error, granting no third URL",
			tool:  "fetch",
			input: `{"ref": "rows/2026", "path": "in.csv"}`,
			setupMock: func(t *testing.T, m dataMocks) {
				m.resolvers.EXPECT().Resolve(mock.Anything, equals(&sandboxv1.ResolveInput{Ref: "rows/2026"})).
					Return(&sandboxv1.ResolveResult{Key: "rows/2026.csv", Sha256: digest, Size: 4}, nil).Once()
				m.grants.EXPECT().Grant(mock.Anything, mock.Anything).Return(&sandboxv1.GrantResult{Url: "https://store/u"}, nil).Twice()
				m.transfers.EXPECT().Fetch(mock.Anything, mock.Anything).Return(nil, expiredRefusal).Twice()
			},
			wantErr: expiredMessage,
		},
		{
			name:  "error - a fetch refused for another precondition is not retried",
			tool:  "fetch",
			input: `{"ref": "rows/2026", "path": "in.csv"}`,
			setupMock: func(t *testing.T, m dataMocks) {
				m.resolvers.EXPECT().Resolve(mock.Anything, equals(&sandboxv1.ResolveInput{Ref: "rows/2026"})).
					Return(&sandboxv1.ResolveResult{Key: "rows/2026.csv", Sha256: digest, Size: 4}, nil).Once()
				m.grants.EXPECT().Grant(mock.Anything, mock.Anything).Return(&sandboxv1.GrantResult{Url: "https://store/u"}, nil).Once()
				m.transfers.EXPECT().Fetch(mock.Anything, mock.Anything).
					Return(nil, temporal.NewNonRetryableApplicationError("in.csv arrived at another size or sha256 than named, so it was not written", "CODE_FAILED_PRECONDITION", nil)).Once()
			},
			wantErr: "in.csv arrived at another size or sha256 than named, so it was not written",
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
		{
			name:  "error - a resolver that fails every attempt is the call's error",
			tool:  "fetch",
			input: `{"ref": "rows/2027", "path": "in.csv"}`,
			setupMock: func(t *testing.T, m dataMocks) {
				m.resolvers.EXPECT().Resolve(mock.Anything, equals(&sandboxv1.ResolveInput{Ref: "rows/2027"})).Return(nil, errors.New("store unreachable")).Times(3)
			},
			wantErr: "the fetch call was refused",
		},
		{
			name:  "error - a fetch that fails with an internal refusal is a bare refusal, its message withheld",
			tool:  "fetch",
			input: `{"ref": "rows/2026", "path": "in.csv"}`,
			setupMock: func(t *testing.T, m dataMocks) {
				m.resolvers.EXPECT().Resolve(mock.Anything, equals(&sandboxv1.ResolveInput{Ref: "rows/2026"})).
					Return(&sandboxv1.ResolveResult{Key: "rows/2026.csv", Sha256: digest, Size: 4}, nil).Once()
				m.grants.EXPECT().Grant(mock.Anything, mock.Anything).Return(&sandboxv1.GrantResult{Url: "https://store/u"}, nil).Once()
				m.transfers.EXPECT().Fetch(mock.Anything, mock.Anything).
					Return(nil, temporal.NewNonRetryableApplicationError("fetch/1 exited 99; call again", "CODE_INTERNAL", nil)).Once()
			},
			wantErr: "the fetch call was refused",
		},
		{
			name:  "error - a deposit whose resolver fails every attempt is the call's error",
			tool:  "deposit",
			input: `{"path": "/tmp/out.csv"}`,
			setupMock: func(t *testing.T, m dataMocks) {
				m.resolvers.EXPECT().Place(mock.Anything, equals(&sandboxv1.PlaceInput{Path: "/tmp/out.csv"})).Return(nil, errors.New("store unreachable")).Times(3)
			},
			wantErr: "the deposit call was refused",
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

			got, callErr := callData(t, env, pick(set, tt.tool)[0], tt.input)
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

func TestProviderRefusal(t *testing.T) {
	scopes := []string{"papers/*", ""}
	tests := []struct {
		name string
		err  error
		want string
	}{
		{name: "success - a non-retryable refusal of an allowlisted type", err: temporal.NewNonRetryableApplicationError("no input named rows/2027", "CODE_NOT_FOUND", nil), want: "no input named rows/2027"},
		{name: "success - the first ApplicationError in the chain, wrapped", err: temporal.NewNonRetryableApplicationError("no input", "CODE_NOT_FOUND", temporal.NewApplicationError("deeper", "")), want: "no input"},
		{name: "error - a retryable error of an allowlisted type", err: temporal.NewApplicationError("no input", "CODE_NOT_FOUND")},
		{name: "error - a non-retryable error of another type", err: temporal.NewNonRetryableApplicationError("fetch/1 exited 99; call again", "CODE_INTERNAL", nil)},
		{name: "error - a refusal holding a URL", err: temporal.NewNonRetryableApplicationError("no object at https://store.test/k", "CODE_NOT_FOUND", nil)},
		{name: "error - a refusal naming a scope", err: temporal.NewNonRetryableApplicationError("nothing under papers/*", "CODE_NOT_FOUND", nil)},
		{name: "error - an empty refusal", err: temporal.NewNonRetryableApplicationError("", "CODE_NOT_FOUND", nil)},
		{name: "error - a timeout", err: temporal.NewTimeoutError(enumspb.TIMEOUT_TYPE_SCHEDULE_TO_START, nil)},
		{name: "error - a plain error", err: errors.New("store unreachable")},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, ok := ProviderRefusal(tt.err, scopes)
			if got != tt.want || ok != (tt.want != "") {
				t.Errorf("ProviderRefusal answered %q, %v; want %q", got, ok, tt.want)
			}
		})
	}
}

func TestData_Call_cancellation(t *testing.T) {
	d := data{}
	canceled := temporal.NewCanceledError()
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	var got error
	env.ExecuteWorkflow(func(ctx workflow.Context) error {
		got = d.refusal(ctx, "fetch", canceled)
		return nil
	})
	if got != error(canceled) {
		t.Errorf("a cancellation answered %v, want it unchanged", got)
	}
}

// callData calls tool with input in a workflow on env, its Session's cwd
// /workspace/r in sandbox sb-1.
func callData(t *testing.T, env *testsuite.TestWorkflowEnvironment, tool Tool, input string) (*agentv1.ToolOutput, error) {
	t.Helper()
	var got *agentv1.ToolOutput
	var callErr error
	env.ExecuteWorkflow(func(ctx workflow.Context) error {
		s := NewSession(&sandboxv1.Handle{SandboxId: "sb-1", TaskQueue: "sandbox-sb-1"}, map[string]*anypb.Any{})
		if err := s.Save(CwdKey, &agentv1.WorkingDirectory{Path: "/workspace/r"}); err != nil {
			return err
		}
		args, err := tool.Decode(input)
		if err != nil {
			return err
		}
		got, callErr = tool.Call(ctx, s, args)
		return nil
	})
	if err := env.GetWorkflowError(); err != nil {
		t.Fatal(err)
	}
	return got, callErr
}

func TestDataWithin_Tools(t *testing.T) {
	tests := []struct {
		name        string
		read, write []string
		want        []string
	}{
		{name: "success - read scopes offer fetch alone", read: []string{"papers/*"}, want: []string{"fetch"}},
		{name: "success - write scopes offer deposit alone", write: []string{"runs/op-1/**"}, want: []string{"deposit"}},
		{name: "success - both offer both", read: []string{"papers/*"}, write: []string{"runs/op-1/**"}, want: []string{"fetch", "deposit"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			set := DataWithin(appQueue, tt.read, tt.write)
			var got []string
			for _, tool := range set.Tools {
				got = append(got, tool.Name)
			}
			if set.Name != "data" || !slices.Equal(got, tt.want) {
				t.Errorf("DataWithin offers %s %v, want %s %v", set.Name, got, "data", tt.want)
			}
		})
	}
}

func TestGrantWithin(t *testing.T) {
	for _, scopes := range [][]string{nil, {}} {
		env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
		sandboxv1.RegisterGrantsActivities(env, sandboxmocks.NewMockGrantsActivities(t))
		env.ExecuteWorkflow(func(ctx workflow.Context) (string, error) {
			return GrantWithin(ctx, appQueue, "papers/p-17.pdf", sandboxv1.GrantAccess_GRANT_ACCESS_READ, scopes)
		})
		var app *temporal.ApplicationError
		if err := env.GetWorkflowError(); !errors.As(err, &app) || !app.NonRetryable() || app.Message() != "a scoped grant carries no scope" {
			t.Errorf("GrantWithin over %#v failed with %v, want the non-retryable refusal", scopes, err)
		}
	}
}

// A scoped toolset's call with no scope of its level is refused before any Grant.
func TestDataWithin_CallWithNoScope(t *testing.T) {
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	m := dataMocks{sandboxmocks.NewMockResolversActivities(t), sandboxmocks.NewMockGrantsActivities(t), sandboxmocks.NewMockFileTransfersActivities(t)}
	sandboxv1.RegisterResolversActivities(env, m.resolvers)
	sandboxv1.RegisterGrantsActivities(env, m.grants)
	sandboxv1.RegisterFileTransfersActivities(env, m.transfers)
	m.resolvers.EXPECT().Resolve(mock.Anything, equals(&sandboxv1.ResolveInput{Ref: "p-17"})).
		Return(&sandboxv1.ResolveResult{Key: "papers/p-17.pdf", Sha256: digest, Size: 4}, nil).Once()

	set := data{queue: appQueue, scoped: true, write: []string{"runs/op-1/**"}}.toolset()
	_, callErr := callData(t, env, pick(set, "fetch")[0], `{"ref": "p-17", "path": "in.pdf"}`)
	var app *temporal.ApplicationError
	if !errors.As(callErr, &app) || !app.NonRetryable() || app.Message() != "a scoped grant carries no scope" {
		t.Fatalf("want the non-retryable refusal, got %v", callErr)
	}
}

func TestDataWithin_Call(t *testing.T) {
	read, write := []string{"schemas/*", "papers/*"}, []string{"runs/op-1/**"}
	tests := []struct {
		name      string
		tool      string
		input     string
		setupMock func(t *testing.T, m dataMocks)
		want      string
		wantErr   string
	}{
		{
			name:  "success - a fetch's Grant carries the read scopes",
			tool:  "fetch",
			input: `{"ref": "p-17", "path": "in.pdf"}`,
			setupMock: func(t *testing.T, m dataMocks) {
				m.resolvers.EXPECT().Resolve(mock.Anything, equals(&sandboxv1.ResolveInput{Ref: "p-17"})).
					Return(&sandboxv1.ResolveResult{Key: "papers/p-17.pdf", Sha256: digest, Size: 4}, nil).Once()
				m.grants.EXPECT().Grant(mock.Anything, equals(&sandboxv1.GrantInput{Key: "papers/p-17.pdf", Access: sandboxv1.GrantAccess_GRANT_ACCESS_READ, Scopes: read})).Run(ranOn[*sandboxv1.GrantInput](t, appQueue)).
					Return(&sandboxv1.GrantResult{Url: "https://store.test/papers/p-17.pdf?sig", Scoped: true}, nil).Once()
				m.transfers.EXPECT().Fetch(mock.Anything, equals(&sandboxv1.FetchInput{Url: "https://store.test/papers/p-17.pdf?sig", Path: "/workspace/r/in.pdf", Sha256: digest, Size: 4})).
					Return(&sandboxv1.FetchResult{Path: "/workspace/r/in.pdf"}, nil).Once()
			},
			want: "[fetched p-17 to /workspace/r/in.pdf, 4 bytes]",
		},
		{
			name:  "success - a deposit's Grant carries the write scopes",
			tool:  "deposit",
			input: `{"path": "out.csv"}`,
			setupMock: func(t *testing.T, m dataMocks) {
				m.resolvers.EXPECT().Place(mock.Anything, equals(&sandboxv1.PlaceInput{Path: "/workspace/r/out.csv"})).
					Return(&sandboxv1.PlaceResult{Key: "runs/op-1/out.csv"}, nil).Once()
				m.grants.EXPECT().Grant(mock.Anything, equals(&sandboxv1.GrantInput{Key: "runs/op-1/out.csv", Access: sandboxv1.GrantAccess_GRANT_ACCESS_WRITE, Scopes: write})).
					Return(&sandboxv1.GrantResult{Url: "https://store.test/runs/op-1/out.csv?sig", Scoped: true}, nil).Once()
				m.transfers.EXPECT().Deposit(mock.Anything, equals(&sandboxv1.DepositInput{Path: "/workspace/r/out.csv", Url: "https://store.test/runs/op-1/out.csv?sig", Key: "runs/op-1/out.csv"})).
					Return(&sandboxv1.DepositResult{Key: "runs/op-1/out.csv", Sha256: digest, Size: 4}, nil).Once()
			},
			want: "[deposited /workspace/r/out.csv as runs/op-1/out.csv, 4 bytes, sha256 " + digest + "]",
		},
		{
			name:  "error - the key-holder's refusal is the call's error, fetching nothing",
			tool:  "fetch",
			input: `{"ref": "secret", "path": "in.pdf"}`,
			setupMock: func(t *testing.T, m dataMocks) {
				m.resolvers.EXPECT().Resolve(mock.Anything, equals(&sandboxv1.ResolveInput{Ref: "secret"})).
					Return(&sandboxv1.ResolveResult{Key: "x/y", Sha256: digest, Size: 4}, nil).Once()
				m.grants.EXPECT().Grant(mock.Anything, equals(&sandboxv1.GrantInput{Key: "x/y", Access: sandboxv1.GrantAccess_GRANT_ACCESS_READ, Scopes: read})).
					Return(nil, temporal.NewNonRetryableApplicationError("read is not permitted", "CODE_PERMISSION_DENIED", nil)).Once()
			},
			wantErr: "read is not permitted",
		},
		{
			name:  "error - a refusal naming a scope is a bare refusal, its message withheld",
			tool:  "fetch",
			input: `{"ref": "secret", "path": "in.pdf"}`,
			setupMock: func(t *testing.T, m dataMocks) {
				m.resolvers.EXPECT().Resolve(mock.Anything, equals(&sandboxv1.ResolveInput{Ref: "secret"})).
					Return(&sandboxv1.ResolveResult{Key: "x/y", Sha256: digest, Size: 4}, nil).Once()
				m.grants.EXPECT().Grant(mock.Anything, mock.Anything).
					Return(nil, temporal.NewNonRetryableApplicationError("x/y lies outside papers/*", "CODE_PERMISSION_DENIED", nil)).Once()
			},
			wantErr: "the fetch call was refused",
		},
		{
			name:  "error - a URL the key-holder did not check is the call's error, depositing nothing",
			tool:  "deposit",
			input: `{"path": "out.csv"}`,
			setupMock: func(t *testing.T, m dataMocks) {
				m.resolvers.EXPECT().Place(mock.Anything, equals(&sandboxv1.PlaceInput{Path: "/workspace/r/out.csv"})).
					Return(&sandboxv1.PlaceResult{Key: "runs/op-2/out.csv"}, nil).Once()
				m.grants.EXPECT().Grant(mock.Anything, equals(&sandboxv1.GrantInput{Key: "runs/op-2/out.csv", Access: sandboxv1.GrantAccess_GRANT_ACCESS_WRITE, Scopes: write})).
					Return(&sandboxv1.GrantResult{Url: "https://store.test/runs/op-2/out.csv?sig"}, nil).Once()
			},
			wantErr: "the granting worker did not check the grant's scope",
		},
	}
	set := DataWithin(appQueue, read, write)
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
			m := dataMocks{sandboxmocks.NewMockResolversActivities(t), sandboxmocks.NewMockGrantsActivities(t), sandboxmocks.NewMockFileTransfersActivities(t)}
			sandboxv1.RegisterResolversActivities(env, m.resolvers)
			sandboxv1.RegisterGrantsActivities(env, m.grants)
			sandboxv1.RegisterFileTransfersActivities(env, m.transfers)
			tt.setupMock(t, m)

			got, callErr := callData(t, env, pick(set, tt.tool)[0], tt.input)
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
