package operant

import (
	"reflect"
	"testing"

	"google.golang.org/protobuf/proto"

	agentv1 "github.com/metacensus/library-agents/gen/agent/v1"
	operantv1 "github.com/metacensus/library-agents/gen/operant/v1"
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
	paperPath   = "/work/paper-m6y1.pdf"
)

// grantMarks are what no input to the Agent may hold.
var grantMarks = []string{papersName, papersKind, papersScope, pushScope, paperRef, paperPath}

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

// placing grants papers and places paper.
var placing = granting([]grant.Set{papers}, paper)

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
