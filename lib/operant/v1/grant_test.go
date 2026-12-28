package operant

import (
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/emptypb"

	agentv1 "github.com/metacensus/library-agents/gen/agent/v1"
	operantv1 "github.com/metacensus/library-agents/gen/operant/v1"
	sandboxv1 "github.com/metacensus/library-agents/gen/sandbox/v1"
	agent "github.com/metacensus/library-agents/lib/agent/v1"
	"github.com/metacensus/library-agents/lib/data"
	"github.com/metacensus/library-agents/lib/grant"
)

// Each name, kind, scope, ref and path a mark of its own, so no other text holds one.
const (
	papersName  = "papers-m1q7"
	papersKind  = "blob-m2w4"
	papersScope = "papers-m3e9/*"
	pushScope   = "push-m4r2"
	paperRef    = "papers-m3e9/p-m5t6.pdf"
	paperPath   = "paper-m6y1.pdf"
	askScope    = "ask-m7u3/*"
	schemasName = "schemas-m8i5"
	schemaScope = "schemas-m9o2/*"
	schemaRef   = "schemas-m9o2/s-m0p4.json"
	schemaPath  = "schemas-m1a6/s.json"
	// needs is the toolset papersKind's provider stages through, which the test type serves.
	needs = "data"
	// narrowScope lies within papersScope, and askedScope within askScope, by container's grammar.
	narrowScope = "papers-m3e9/n-m2k8/*"
	askedScope  = "ask-m7u3/q-m4j1"
	narrowRef   = "papers-m3e9/n-m2k8/p-m9w3.pdf"
	wideName    = "wide-m5g3"
	// reposRoot holds every repository repos reads; elsewhereRoot lies outside every set.
	reposName     = "repos-m6h9"
	reposRoot     = "repos-m7v2/"
	elsewhereRoot = "elsewhere-m8b5/"
)

// grantMarks are what no input to the Agent may hold.
var grantMarks = []string{papersName, papersKind, papersScope, pushScope, paperRef, paperPath, askScope, schemasName, schemaScope, schemaRef, schemaPath, narrowScope, askedScope, narrowRef, wideName, reposName, reposRoot, elsewhereRoot}

// papers reads its scope placed, and pushes by custody.
var papers = grant.Set{Name: papersName, Access: []grant.Access{
	{Kind: papersKind, Scope: papersScope, Level: grant.Read, Deliver: grant.Placed},
	{Kind: papersKind, Scope: pushScope, Level: grant.Write, Deliver: grant.Custody},
}}

// paper is the asset placing picks.
var paper = data.Asset{Set: papersName, Kind: papersKind, Ref: paperRef, Path: paperPath}

// papersGrant is what a run granted papers, placing paper, records.
var papersGrant = &operantv1.Grant{
	Sets: []*operantv1.Set{{Name: papersName, Access: []*operantv1.Access{
		{Kind: papersKind, Scope: papersScope, Level: operantv1.Level_LEVEL_READ, Deliver: operantv1.Deliver_DELIVER_PLACED},
		{Kind: papersKind, Scope: pushScope, Level: operantv1.Level_LEVEL_WRITE, Deliver: operantv1.Deliver_DELIVER_CUSTODY},
	}}},
	Assets: []*operantv1.Asset{{Set: papersName, Kind: papersKind, Ref: paperRef, Path: paperPath}},
}

// granting sets the definition's Grants, and its Place to pick assets.
func granting(sets []grant.Set, assets ...data.Asset) func(*testOperant) {
	return func(op *testOperant) {
		op.Grants = sets
		if assets != nil {
			op.Place = func(*agentv1.Task) []data.Asset { return assets }
		}
	}
}

// placing grants papers and places paper, staged by fake.
var placing = providing(granting([]grant.Set{papers}, paper), fake{})

// staging is placing, fake's Stage failing with err.
func staging(err error) func(*testOperant) {
	return providing(granting([]grant.Set{papers}, paper), fake{fails: err})
}

// asking reads its scope on request; schemas reads its own scope placed, of papers' kind.
var (
	asking      = grant.Set{Name: "asking", Access: []grant.Access{{Kind: papersKind, Scope: askScope, Level: grant.Read, Deliver: grant.OnRequest}}}
	schemas     = grant.Set{Name: schemasName, Access: []grant.Access{{Kind: papersKind, Scope: schemaScope, Level: grant.Read, Deliver: grant.Placed}}}
	schemaAsset = data.Asset{Set: schemasName, Kind: papersKind, Ref: schemaRef, Path: schemaPath}
)

// delivering grants papers, schemas and asking, placing paper then schemaAsset,
// fake admitting through admitActivity.
var delivering = providing(granting([]grant.Set{papers, schemas, asking}, paper, schemaAsset), fake{admits: true})

// admitting is placing, fake admitting through admitActivity.
var admitting = providing(granting([]grant.Set{papers}, paper), fake{admits: true})

// narrowed reads narrowScope placed, and askNarrow askedScope on request.
var (
	narrowed  = grant.Access{Kind: papersKind, Scope: narrowScope, Level: grant.Read, Deliver: grant.Placed}
	askNarrow = grant.Access{Kind: papersKind, Scope: askedScope, Level: grant.Read, Deliver: grant.OnRequest}
	// wide reads narrowScope itself, so it holds narrowed by equality.
	wide = grant.Set{Name: wideName, Access: []grant.Access{narrowed}}
	// narrowedAsset lies within narrowScope, where paper does not.
	narrowedAsset = data.Asset{Set: papersName, Kind: papersKind, Ref: narrowRef, Path: paperPath}
)

// narrowingTo is edit, then a Narrow returning access, container as papersKind's provider.
func narrowingTo(edit func(*testOperant), access ...grant.Access) func(*testOperant) {
	return func(op *testOperant) {
		edit(op)
		op.Narrow = func(*agentv1.Task) []grant.Access { return access }
		op.Data = []data.Kind{{Name: papersKind, Needs: needs, Provider: container{}}}
	}
}

// narrowedPlacing grants papers and schemas, narrowed to narrowed and papers'
// push, and places narrowedAsset, container staging it.
var narrowedPlacing = narrowingTo(granting([]grant.Set{papers, schemas}, narrowedAsset), narrowed, papers.Access[1])

// verbatim is edit, then a Narrow returning every Access of its Grants, in order.
func verbatim(edit func(*testOperant)) func(*testOperant) {
	return func(op *testOperant) {
		edit(op)
		var all []grant.Access
		for _, s := range op.Grants {
			all = append(all, s.Access...)
		}
		op.Narrow = func(*agentv1.Task) []grant.Access { return slices.Clone(all) }
	}
}

// repos reads every repository under reposRoot placed.
var repos = grant.Set{Name: reposName, Access: []grant.Access{{Kind: papersKind, Scope: reposRoot + "*", Level: grant.Read, Deliver: grant.Placed}}}

// narrowing grants repos, narrowed to the repository the Charter's scope
// names, but one of elsewhere, which lies outside it.
func narrowing(op *testOperant) {
	op.Grants = []grant.Set{repos}
	op.Narrow = func(c *agentv1.Task) []grant.Access {
		root := reposRoot
		if c.GetScope() == "elsewhere" {
			root = elsewhereRoot
		}
		return []grant.Access{{Kind: papersKind, Scope: root + c.GetScope(), Level: grant.Read, Deliver: grant.Placed}}
	}
	op.Data = []data.Kind{{Name: papersKind, Needs: needs, Provider: container{}}}
}

// container is fake, its scopes patterns of a prefix and a trailing *, or
// panicking where panics holds. Its Stage refuses a Ref no scope of g holds.
type container struct {
	fake
	panics bool
}

func (c container) Stage(ctx workflow.Context, sb *sandboxv1.Handle, g []grant.Access, a data.Asset) (data.Placed, error) {
	if !slices.ContainsFunc(g, func(s grant.Access) bool { return s.Scope == a.Ref || c.Contains(s.Scope, a.Ref) }) {
		return data.Placed{}, temporal.NewNonRetryableApplicationError("the ref is outside its set's scope", "CODE_PERMISSION_DENIED", nil)
	}
	return c.fake.Stage(ctx, sb, g, a)
}

func (c container) Contains(outer, inner string) bool {
	if c.panics {
		panic("contains " + inner)
	}
	prefix, ok := strings.CutSuffix(outer, "*")
	return ok && strings.HasPrefix(inner, prefix)
}

// providing is edit, then fake as papersKind's provider.
func providing(edit func(*testOperant), f fake) func(*testOperant) {
	return func(op *testOperant) {
		edit(op)
		op.Data = []data.Kind{{Name: papersKind, Needs: needs, Provider: f}}
	}
}

// steps orders what a test's Prepare, After and provider did among the releases.
var steps []string

// admitActivity is the activity fake's Admit runs where admits holds, and
// admitted counts its runs.
const admitActivity = "test.Admit"

var admitted atomic.Int32

// toolsRead is the Access fake's Tools last read.
var toolsRead []grant.Access

// ofRead counts the Stage and Admit calls of fake that read a grant through grant.Of.
var ofRead int

// fake is papersKind's provider: Stage fetches an asset to its Path through
// the sandbox, or, where hangs holds, waits until it is cancelled and returns
// an error that is not a cancellation, or returns fails where set. Admit
// notes what it reads, then waits slow and notes admitted where slow is set,
// and runs admitActivity where admits holds, or refuses, naming a scope,
// where refuses does. Tools offers lookup.
type fake struct {
	admits, refuses, hangs bool
	slow                   time.Duration
	fails                  error
}

func (fake) Tools(g []grant.Access) []agent.Toolset {
	toolsRead = g
	look := func(workflow.Context, *agent.Session, *emptypb.Empty) (*agentv1.ToolOutput, error) {
		return &agentv1.ToolOutput{Output: "found"}, nil
	}
	return []agent.Toolset{{Name: "lookup", Tools: []agent.Tool{agent.New("lookup", "Looks a paper up.", `{"type":"object"}`, look)}}}
}

func (f fake) Stage(ctx workflow.Context, sb *sandboxv1.Handle, g []grant.Access, a data.Asset) (data.Placed, error) {
	if grant.Of(ctx) != nil {
		ofRead++
	}
	if f.hangs {
		err := workflow.Await(ctx, func() bool { return false })
		return data.Placed{}, fmt.Errorf("cut short: %v", err)
	}
	if f.fails != nil {
		return data.Placed{}, f.fails
	}
	in := &sandboxv1.FetchInput{Url: "fake://" + a.Ref, Path: a.Path}
	r, err := sandboxv1.Fetch(ctx, in, sandboxv1.NewFetchActivityOptions().WithTaskQueue(sb.GetTaskQueue()))
	if err != nil {
		return data.Placed{}, err
	}
	steps = append(steps, fmt.Sprintf("stage %s on %s reading %s", a.Path, sb.GetSandboxId(), scopes(g)))
	return data.Placed{Path: r.GetPath()}, nil
}

func (f fake) Admit(ctx workflow.Context, run string, g []grant.Access) error {
	if grant.Of(ctx) != nil {
		ofRead++
	}
	steps = append(steps, "admit "+scopes(g))
	if f.slow > 0 {
		if err := workflow.Sleep(ctx, f.slow); err != nil {
			return err
		}
		steps = append(steps, "admitted")
	}
	if f.refuses {
		return fmt.Errorf("refused %s", scopes(g))
	}
	if !f.admits {
		return nil
	}
	ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{StartToCloseTimeout: time.Minute})
	return workflow.ExecuteActivity(ctx, admitActivity, run).Get(ctx, nil)
}

// scopes is each Access's scope, in order.
func scopes(g []grant.Access) string {
	var all []string
	for _, a := range g {
		all = append(all, a.Scope)
	}
	return strings.Join(all, ",")
}

// grantedRecorded is recorded's, granted papers and placing paper; it is named Granted.
func grantedRecorded(edit func(*testOperant)) testOperant {
	op := recorded(false)
	op.Name = "Granted"
	if edit != nil {
		edit(&op)
	}
	return op
}

// heldGrant is the grant a Resume's Session holds, nil where it holds none.
func heldGrant(t *testing.T, r *operantv1.Resume) *operantv1.Grant {
	t.Helper()
	held := r.GetAgent().GetSession()[GrantKey]
	if held == nil {
		return nil
	}
	g := &operantv1.Grant{}
	if err := held.UnmarshalTo(g); err != nil {
		t.Fatal(err)
	}
	return g
}

// wantHeld fails unless r's Session holds want under GrantKey, or no key where want is nil.
func wantHeld(t *testing.T, r *operantv1.Resume, want *operantv1.Grant) {
	t.Helper()
	if got := heldGrant(t, r); (got == nil) != (want == nil) || !proto.Equal(got, want) {
		t.Errorf("the Session holds grant %v, want %v", got, want)
	}
}

func TestView(t *testing.T) {
	want := grant.Grant{Sets: []string{papersName}, Access: papers.Access}
	if got := view(papersGrant); !reflect.DeepEqual(got, want) {
		t.Errorf("view is %+v, want %+v", got, want)
	}
}

func TestStagingFailed(t *testing.T) {
	refused := temporal.NewNonRetryableApplicationError("no such object", "CODE_NOT_FOUND", nil)
	tests := []struct {
		name  string
		grant *operantv1.Grant
		err   error
		want  string
	}{
		{name: "success - a provider's non-retryable refusal follows the asset's place", grant: papersGrant, err: refused, want: "asset 2 was not placed: no such object"},
		{name: "success - a refusal wrapped is its own text, not its wrapping's", grant: papersGrant, err: fmt.Errorf("stage %s: %w", paperRef, refused), want: "asset 2 was not placed: no such object"},
		{name: "success - a grant recording an empty scope withholds no refusal for it", grant: &operantv1.Grant{Sets: []*operantv1.Set{{Name: papersName, Access: []*operantv1.Access{{Kind: papersKind}}}}}, err: refused, want: "asset 2 was not placed: no such object"},
		{name: "success - a refusal whose cause holds a mark is its own message alone", grant: papersGrant, err: temporal.NewNonRetryableApplicationError("no such object", "CODE_NOT_FOUND", temporal.NewNonRetryableApplicationError("bucket of "+paperRef+" denied", "CODE_PERMISSION_DENIED", nil)), want: "asset 2 was not placed: no such object"},
		{name: "success - a CODE_PERMISSION_DENIED refusal is told", grant: papersGrant, err: temporal.NewNonRetryableApplicationError("denied", "CODE_PERMISSION_DENIED", nil), want: "asset 2 was not placed: denied"},
		{name: "success - a CODE_INVALID_ARGUMENT refusal is told", grant: papersGrant, err: temporal.NewNonRetryableApplicationError("bad key", "CODE_INVALID_ARGUMENT", nil), want: "asset 2 was not placed: bad key"},
		{name: "success - a CODE_FAILED_PRECONDITION refusal is told", grant: papersGrant, err: temporal.NewNonRetryableApplicationError("grant a new URL", "CODE_FAILED_PRECONDITION", nil), want: "asset 2 was not placed: grant a new URL"},
		{name: "error - a retryable error wrapping a refusal is withheld, only the first ApplicationError counting", grant: papersGrant, err: temporal.NewApplicationErrorWithCause("store busy", "Unavailable", refused), want: "asset 2 was not placed"},
		{name: "error - a non-retryable CODE_INTERNAL is withheld", grant: papersGrant, err: temporal.NewNonRetryableApplicationError("fetch/1 exited 99; call again", "CODE_INTERNAL", nil), want: "asset 2 was not placed"},
		{name: "error - a non-retryable PanicError is withheld", grant: papersGrant, err: temporal.NewNonRetryableApplicationError("panic: index out of range", "PanicError", nil), want: "asset 2 was not placed"},
		{name: "error - a non-retryable type of the application's own is withheld", grant: papersGrant, err: temporal.NewNonRetryableApplicationError("resolver lost "+paperRef, "ResolverLost", nil), want: "asset 2 was not placed"},
		{name: "error - a refusal holding a URL is withheld", grant: papersGrant, err: temporal.NewNonRetryableApplicationError("no object at https://store.example/k?X-Amz-Signature=s", "CODE_NOT_FOUND", nil), want: "asset 2 was not placed"},
		{name: "error - a retryable allowlisted type is withheld", grant: papersGrant, err: temporal.NewApplicationError("no such object", "CODE_NOT_FOUND"), want: "asset 2 was not placed"},
		{name: "error - a retryable error is withheld", grant: papersGrant, err: temporal.NewApplicationError("store unreachable", "Unavailable"), want: "asset 2 was not placed"},
		{name: "error - an internal error is withheld", grant: papersGrant, err: errors.New("dial tcp: refused"), want: "asset 2 was not placed"},
		{name: "error - an empty refusal adds nothing", grant: papersGrant, err: temporal.NewNonRetryableApplicationError("", "CODE_NOT_FOUND", nil), want: "asset 2 was not placed"},
		{name: "error - a refusal holding a scope its set records is withheld", grant: papersGrant, err: temporal.NewNonRetryableApplicationError("nothing under "+papersScope, "CODE_NOT_FOUND", nil), want: "asset 2 was not placed"},
		{name: "error - a refusal holding a scope the grant records by custody, in another set, is withheld", grant: &operantv1.Grant{Sets: []*operantv1.Set{
			{Name: schemasName, Access: []*operantv1.Access{{Kind: papersKind, Scope: schemaScope}}},
			{Name: papersName, Access: []*operantv1.Access{{Kind: papersKind, Scope: pushScope, Deliver: operantv1.Deliver_DELIVER_CUSTODY}}},
		}}, err: temporal.NewNonRetryableApplicationError("no push to "+pushScope, "CODE_NOT_FOUND", nil), want: "asset 2 was not placed"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := stagingFailed(tt.grant, 2, tt.err)
			var app *temporal.ApplicationError
			if !errors.As(got, &app) || app.Type() != StagingFailedType || app.Message() != tt.want {
				t.Errorf("got %v, want %s %q", got, StagingFailedType, tt.want)
			}
			if !errors.Is(got, tt.err) {
				t.Errorf("got %v, want its cause %v kept for operators", got, tt.err)
			}
		})
	}
}
