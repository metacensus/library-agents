package blob

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/stretchr/testify/mock"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"

	agentv1 "github.com/metacensus/library-agents/gen/agent/v1"
	sandboxv1 "github.com/metacensus/library-agents/gen/sandbox/v1"
	agent "github.com/metacensus/library-agents/lib/agent/v1"
	"github.com/metacensus/library-agents/lib/data"
	"github.com/metacensus/library-agents/lib/grant"
	s3grant "github.com/metacensus/library-agents/lib/sandbox/v1/grant"
	sandboxmocks "github.com/metacensus/library-agents/mocks/sandbox/v1"
)

const (
	appQueue = "app"
	digest   = "9f86d081884c7d659a2feaa0c55ad015a3bf4f1b2b0b822cd15d6c15b0f00a08"
)

var (
	handle = &sandboxv1.Handle{SandboxId: "sb-1", TaskQueue: "sandbox-sb-1"}
	papers = []grant.Access{
		{Kind: Name, Scope: "schemas/*", Level: grant.Read, Deliver: grant.Placed},
		{Kind: Name, Scope: "papers/*", Level: grant.Read, Deliver: grant.Placed},
	}
	asset = data.Asset{Set: "papers-read", Kind: Name, Ref: "p-17", Path: "paper.pdf"}
)

func equals[T proto.Message](want T) any {
	return mock.MatchedBy(func(got T) bool { return proto.Equal(got, want) })
}

// ranOn fails t unless the activity runs on queue.
func ranOn[In any](t *testing.T, queue string) func(context.Context, In) {
	return func(ctx context.Context, _ In) {
		if got := activity.GetInfo(ctx).TaskQueue; got != queue {
			t.Errorf("ran on %q, want %q", got, queue)
		}
	}
}

// containing is the containment check a kind's provider offers.
type containing interface {
	Contains(outer, inner string) bool
}

type mocks struct {
	resolvers *sandboxmocks.MockResolversActivities
	grants    *sandboxmocks.MockGrantsActivities
	transfers *sandboxmocks.MockFileTransfersActivities
}

func TestKind(t *testing.T) {
	k := Kind(appQueue)
	if k.Name != "blob" || k.Needs != "data" {
		t.Errorf("Kind is %s needing %q, want blob needing data", k.Name, k.Needs)
	}
	if _, ok := k.Provider.(containing); !ok {
		t.Error("the blob provider checks no containment")
	}
}

func TestProvider_Tools(t *testing.T) {
	tests := []struct {
		name string
		g    []grant.Access
		want []string
	}{
		{name: "success - no Access offers no toolset"},
		{name: "success - Read scopes offer fetch alone", g: []grant.Access{{Kind: Name, Scope: "papers/*", Level: grant.Read, Deliver: grant.OnRequest}}, want: []string{"fetch"}},
		{name: "success - Write scopes offer deposit alone", g: []grant.Access{{Kind: Name, Scope: "runs/op-1/**", Level: grant.Write, Deliver: grant.OnRequest}}, want: []string{"deposit"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			sets := Kind(appQueue).Tools(tt.g)
			if tt.want == nil {
				if sets != nil {
					t.Fatalf("Tools offers %v, want none", sets)
				}
				return
			}
			if len(sets) != 1 || sets[0].Name != "data" {
				t.Fatalf("Tools offers %v, want one data toolset", sets)
			}
			var got []string
			for _, tool := range sets[0].Tools {
				got = append(got, tool.Name)
			}
			if strings.Join(got, ",") != strings.Join(tt.want, ",") {
				t.Errorf("Tools offers %v, want %v", got, tt.want)
			}
		})
	}
}

func TestProvider_Admit(t *testing.T) {
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	env.ExecuteWorkflow(func(ctx workflow.Context) error {
		return Kind(appQueue).Admit(ctx, "op-1", papers)
	})
	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("Admit failed: %v", err)
	}
}

func TestProvider_Contains(t *testing.T) {
	c := Kind(appQueue).Provider.(containing)
	for _, pair := range [][2]string{{"a/**", "a/*"}, {"a/*", "a/**"}, {"a/*", "a/b"}, {"a/b", "a/*"}, {"p-*.pdf", "p-1.pdf"}} {
		if got, want := c.Contains(pair[0], pair[1]), s3grant.Contains(pair[0], pair[1]); got != want {
			t.Errorf("Contains(%q, %q) = %v, s3grant.Contains says %v", pair[0], pair[1], got, want)
		}
	}
}

func TestProvider_Check(t *testing.T) {
	tests := []struct{ scope, wantErr string }{
		{scope: "papers/*"},
		{scope: "runs/op-1/**"},
		{scope: "p-*.pdf", wantErr: `scope "p-*.pdf" is no key pattern`},
		{scope: "**/x", wantErr: `scope "**/x" is no key pattern`},
	}
	c := Kind(appQueue).Provider.(data.Checker)
	for _, tt := range tests {
		if err := c.Check(tt.scope); fmt.Sprint(err) != cmp.Or(tt.wantErr, "<nil>") {
			t.Errorf("Check(%q) = %v, want %s", tt.scope, err, cmp.Or(tt.wantErr, "<nil>"))
		}
	}
}

func TestProvider_Stage(t *testing.T) {
	const refusal = `read of key "papers/p-17.pdf" is outside the run's grant`
	refused := temporal.NewNonRetryableApplicationError(refusal, "CODE_PERMISSION_DENIED", nil)
	grantIn := &sandboxv1.GrantInput{Key: "papers/p-17.pdf", Access: sandboxv1.GrantAccess_GRANT_ACCESS_READ, Scopes: []string{"schemas/*", "papers/*"}}
	tests := []struct {
		name      string
		setupMock func(t *testing.T, m mocks)
		want      string
		wantErr   string
	}{
		{
			name: "success - a key inside the scope is granted within it and fetched to the asset's path",
			setupMock: func(t *testing.T, m mocks) {
				m.resolvers.EXPECT().Resolve(mock.Anything, equals(&sandboxv1.ResolveInput{Ref: "p-17"})).Run(ranOn[*sandboxv1.ResolveInput](t, appQueue)).
					Return(&sandboxv1.ResolveResult{Key: "papers/p-17.pdf", Sha256: digest, Size: 4}, nil).Once()
				m.grants.EXPECT().Grant(mock.Anything, equals(grantIn)).Run(ranOn[*sandboxv1.GrantInput](t, appQueue)).
					Return(&sandboxv1.GrantResult{Url: "https://store.test/papers/p-17.pdf?sig", Scoped: true}, nil).Once()
				m.transfers.EXPECT().Fetch(mock.Anything, equals(&sandboxv1.FetchInput{Url: "https://store.test/papers/p-17.pdf?sig", Path: "paper.pdf", Sha256: digest, Size: 4})).Run(ranOn[*sandboxv1.FetchInput](t, handle.GetTaskQueue())).
					Return(&sandboxv1.FetchResult{Path: "/workspace/paper.pdf"}, nil).Once()
			},
			want: "/workspace/paper.pdf",
		},
		{
			name: "error - a key outside the scope is refused, granting and fetching nothing",
			setupMock: func(t *testing.T, m mocks) {
				m.resolvers.EXPECT().Resolve(mock.Anything, equals(&sandboxv1.ResolveInput{Ref: "p-17"})).
					Return(&sandboxv1.ResolveResult{Key: "secrets/k", Sha256: digest, Size: 4}, nil).Once()
			},
			wantErr: `key "secrets/k" is outside its set's scope`,
		},
		{
			name: "error - the key-holder's refusal is returned, fetching nothing",
			setupMock: func(t *testing.T, m mocks) {
				m.resolvers.EXPECT().Resolve(mock.Anything, mock.Anything).Return(&sandboxv1.ResolveResult{Key: "papers/p-17.pdf", Sha256: digest, Size: 4}, nil).Once()
				m.grants.EXPECT().Grant(mock.Anything, equals(grantIn)).Return(nil, refused).Once()
			},
			wantErr: refusal,
		},
		{
			name: "error - a URL the key-holder did not check is refused, fetching nothing",
			setupMock: func(t *testing.T, m mocks) {
				m.resolvers.EXPECT().Resolve(mock.Anything, mock.Anything).Return(&sandboxv1.ResolveResult{Key: "papers/p-17.pdf", Sha256: digest, Size: 4}, nil).Once()
				m.grants.EXPECT().Grant(mock.Anything, equals(grantIn)).Return(&sandboxv1.GrantResult{Url: "https://store.test/papers/p-17.pdf?sig"}, nil).Once()
			},
			wantErr: "the granting worker did not check the grant's scope",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
			m := mocks{sandboxmocks.NewMockResolversActivities(t), sandboxmocks.NewMockGrantsActivities(t), sandboxmocks.NewMockFileTransfersActivities(t)}
			sandboxv1.RegisterResolversActivities(env, m.resolvers)
			sandboxv1.RegisterGrantsActivities(env, m.grants)
			sandboxv1.RegisterFileTransfersActivities(env, m.transfers)
			tt.setupMock(t, m)

			var placed data.Placed
			env.ExecuteWorkflow(func(ctx workflow.Context) error {
				var err error
				placed, err = Kind(appQueue).Stage(ctx, handle, papers, asset)
				return err
			})
			err := env.GetWorkflowError()
			if tt.wantErr != "" {
				var app *temporal.ApplicationError
				if !errors.As(err, &app) || !app.NonRetryable() || app.Message() != tt.wantErr {
					t.Fatalf("want the non-retryable %q, got %v", tt.wantErr, err)
				}
				if strings.Contains(app.Message(), "papers/*") || strings.Contains(app.Message(), "schemas/*") {
					t.Errorf("the refusal %q names a scope", app.Message())
				}
				return
			}
			if err != nil || placed.Path != tt.want {
				t.Fatalf("Stage placed %q, %v; want %q", placed.Path, err, tt.want)
			}
		})
	}
}

// TestProvider_Tools_Fetch calls fetch against the real key-holder, so the
// boundary, not a mirror of it, refuses a key outside the scope.
func TestProvider_Tools_Fetch(t *testing.T) {
	tests := []struct {
		name    string
		key     string
		wantErr string
	}{
		{name: "success - a key inside the scope is fetched", key: "papers/p-17.pdf"},
		{name: "error - a key outside the scope is refused by grant.S3, fetching nothing", key: "secrets/k", wantErr: `read of key "secrets/k" is outside the run's grant`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
			resolvers := sandboxmocks.NewMockResolversActivities(t)
			transfers := sandboxmocks.NewMockFileTransfersActivities(t)
			sandboxv1.RegisterResolversActivities(env, resolvers)
			sandboxv1.RegisterFileTransfersActivities(env, transfers)
			sandboxv1.RegisterGrantsActivities(env, &s3grant.S3{
				Bucket: "http://store.test/data", Region: "us-east-1", RequireScopes: true,
				Credentials: aws.CredentialsProviderFunc(func(context.Context) (aws.Credentials, error) {
					return aws.Credentials{AccessKeyID: "AKID", SecretAccessKey: "secret"}, nil
				}),
			})
			resolvers.EXPECT().Resolve(mock.Anything, equals(&sandboxv1.ResolveInput{Ref: "p-17"})).
				Return(&sandboxv1.ResolveResult{Key: tt.key, Sha256: digest, Size: 4}, nil).Once()
			if tt.wantErr == "" {
				transfers.EXPECT().Fetch(mock.Anything, mock.MatchedBy(func(in *sandboxv1.FetchInput) bool {
					return strings.HasPrefix(in.GetUrl(), "http://store.test/data/"+tt.key+"?") && in.GetPath() == "/workspace/in.pdf"
				})).Return(&sandboxv1.FetchResult{Path: "/workspace/in.pdf"}, nil).Once()
			}

			g := []grant.Access{{Kind: Name, Scope: "papers/*", Level: grant.Read, Deliver: grant.OnRequest}}
			fetch := Kind(appQueue).Tools(g)[0].Tools[0]
			var callErr error
			env.ExecuteWorkflow(func(ctx workflow.Context) error {
				s := agent.NewSession(handle, map[string]*anypb.Any{})
				if err := s.Save(agent.CwdKey, &agentv1.WorkingDirectory{Path: "/workspace"}); err != nil {
					return err
				}
				args, err := fetch.Decode(`{"ref": "p-17", "path": "in.pdf"}`)
				if err != nil {
					return err
				}
				_, callErr = fetch.Call(ctx, s, args)
				return nil
			})
			if err := env.GetWorkflowError(); err != nil {
				t.Fatal(err)
			}
			if tt.wantErr == "" {
				if callErr != nil {
					t.Fatalf("fetch failed: %v", callErr)
				}
				return
			}
			var app *temporal.ApplicationError
			if !errors.As(callErr, &app) || !app.NonRetryable() || app.Message() != tt.wantErr {
				t.Fatalf("want the non-retryable %q, got %v", tt.wantErr, callErr)
			}
		})
	}
}
