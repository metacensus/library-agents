package operant

import (
	"context"
	"fmt"
	"slices"

	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/workflow"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"

	operantv1 "github.com/metacensus/library-agents/gen/operant/v1"
	grantkey "github.com/metacensus/library-agents/internal/granted"
	"github.com/metacensus/library-agents/lib/data"
	"github.com/metacensus/library-agents/lib/grant"
)

const (
	// GrantKey is the Session key an Operant holds its operantv1.Grant
	// under, written once at its first run's start, which a new sandbox keeps
	// and no Tool reads or writes.
	GrantKey = sessionPrefix + "grant"
	// GetGrantQueryName answers an operantv1.Grant.
	GetGrantQueryName = "GetGrant"
	// grantChange gates the grant's resolution (spec Conventions).
	grantChange = "grant-v1"
)

// GetGrant reads the Operant's recorded grant, through continue-as-new;
// empty where it holds none.
func GetGrant(ctx context.Context, c client.Client, workflowID string) (*operantv1.Grant, error) {
	value, err := c.QueryWorkflow(ctx, workflowID, "", GetGrantQueryName)
	if err != nil {
		return nil, err
	}
	var g *operantv1.Grant
	if err := value.Get(&g); err != nil {
		return nil, err
	}
	return g, nil
}

// places holds where a set delivers some Access placed.
func places(sets []grant.Set) bool {
	return slices.ContainsFunc(sets, func(s grant.Set) bool {
		return slices.ContainsFunc(s.Access, func(a grant.Access) bool { return a.Deliver == grant.Placed })
	})
}

// resolve is the grant a first run records over charter: the Grants, and
// Place's picks, each checked against them. refused is why a pick is outside
// them, or Place's panic. A provider's own checks are its, at staging.
func (op Operant[C, O]) resolve(charter C) (g *operantv1.Grant, refused string) {
	defer func() {
		if p := recover(); p != nil {
			g, refused = nil, fmt.Sprintf("Place panicked: %v", p)
		}
	}()
	g = &operantv1.Grant{}
	for _, s := range op.Grants {
		set := &operantv1.Set{Name: s.Name}
		for _, a := range s.Access {
			set.Access = append(set.Access, &operantv1.Access{Kind: a.Kind, Scope: a.Scope, Level: operantv1.Level(a.Level), Deliver: operantv1.Deliver(a.Deliver)})
		}
		g.Sets = append(g.Sets, set)
	}
	if op.Place == nil {
		return g, ""
	}
	for i, a := range op.Place(charter) {
		// Named by its place in Place's order alone: a sub's failure reaches its delegator's Agent, which reads no set of it.
		if why := placeable(op.Grants, a); why != "" {
			return nil, fmt.Sprintf("asset %d %s", i+1, why)
		}
		g.Assets = append(g.Assets, &operantv1.Asset{Set: a.Set, Kind: a.Kind, Ref: a.Ref, Path: a.Path})
	}
	return g, ""
}

// placeable is why a is outside sets, or "".
func placeable(sets []grant.Set, a data.Asset) string {
	switch i := slices.IndexFunc(sets, func(s grant.Set) bool { return s.Name == a.Set }); {
	case a.Ref == "":
		return "has no ref"
	case a.Path == "":
		return "has no path"
	case i < 0:
		return "names a set not granted"
	case !slices.ContainsFunc(sets[i].Access, func(g grant.Access) bool { return g.Kind == a.Kind && g.Deliver == grant.Placed }):
		return "is of a kind its set does not deliver placed"
	}
	return ""
}

// view is the recorded grant as grant.Grant: each set's name, and every
// set's Access, in order.
func view(g *operantv1.Grant) grant.Grant {
	var v grant.Grant
	for _, s := range g.GetSets() {
		v.Sets = append(v.Sets, s.GetName())
		for _, a := range s.GetAccess() {
			v.Access = append(v.Access, grant.Access{Kind: a.GetKind(), Scope: a.GetScope(), Level: grant.Level(a.GetLevel()), Deliver: grant.Deliver(a.GetDeliver())})
		}
	}
	return v
}

// withGrant is ctx holding the recorded grant for grant.Of, where the run holds one.
func (r *run[C, O]) withGrant(ctx workflow.Context) workflow.Context {
	if r.reaches == nil {
		return ctx
	}
	return workflow.WithValue(ctx, grantkey.Key{}, view(r.reaches))
}

// withoutGrant is ctx for the Agent's turn, whose Tools read no grant through grant.Of.
func withoutGrant(ctx workflow.Context) workflow.Context {
	return workflow.WithValue(ctx, grantkey.Key{}, nil)
}

// loadGrant reads the grant the Session holds, whatever the version: the key's presence is itself recorded state.
func (r *run[C, O]) loadGrant() error {
	held := r.agent.State().GetSession()[GrantKey]
	if held == nil {
		return nil
	}
	r.reaches = &operantv1.Grant{}
	return held.UnmarshalTo(r.reaches)
}

// saveGrant writes the recorded grant to the Session, once, where the run holds one.
func (r *run[C, O]) saveGrant() error {
	if r.reaches == nil {
		return nil
	}
	held := &anypb.Any{}
	if err := anypb.MarshalFrom(held, r.reaches, proto.MarshalOptions{Deterministic: true}); err != nil {
		return err
	}
	r.agent.State().Session[GrantKey] = held
	return nil
}

// grantOf is the run's recorded grant, empty where it holds none.
func (r *run[C, O]) grantOf() (*operantv1.Grant, error) {
	if r.reaches == nil {
		return &operantv1.Grant{}, nil
	}
	return r.reaches, nil
}
