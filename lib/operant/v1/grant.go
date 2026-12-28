package operant

import (
	"context"
	"fmt"
	"path"
	"slices"
	"strings"

	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"

	agentv1 "github.com/metacensus/library-agents/gen/agent/v1"
	operantv1 "github.com/metacensus/library-agents/gen/operant/v1"
	grantkey "github.com/metacensus/library-agents/internal/granted"
	agent "github.com/metacensus/library-agents/lib/agent/v1"
	"github.com/metacensus/library-agents/lib/data"
	"github.com/metacensus/library-agents/lib/grant"
)

const (
	// GrantKey holds the operantv1.Grant in the Session (spec Grant).
	GrantKey = sessionPrefix + "grant"
	// GetGrantQueryName answers an operantv1.Grant.
	GetGrantQueryName = "GetGrant"
	// grantChange gates the grant's resolution (spec Conventions).
	grantChange = "grant-v1"
	// deliverChange gates each provider's delivery of the grant (spec Conventions).
	deliverChange = "deliver-v1"
	// StagingFailedType fails a run whose first sandbox, or a relet whose new sandbox, an asset was not placed on.
	StagingFailedType = "StagingFailed"
	// AdmitFailedType fails a run a kind's provider did not admit.
	AdmitFailedType = "AdmitFailed"
	// NoProviderType fails a run whose recorded grant holds a kind, placed or on request, that the running definition provides none for.
	NoProviderType = "NoProvider"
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
	g = setsOf(op.Grants)
	if op.Place == nil {
		return g, ""
	}
	for i, a := range op.Place(charter) {
		// Named by its place in Place's order alone: a sub's failure reaches its delegator's Agent, which reads no set of it.
		if why := placeable(op.Grants, a); why != "" {
			return nil, fmt.Sprintf("asset %d %s", i+1, why)
		}
		if j := slices.IndexFunc(g.Assets, func(b *operantv1.Asset) bool { return overlaps(a.Path, b.GetPath()) }); j >= 0 {
			return nil, fmt.Sprintf("asset %d places a path asset %d places", i+1, j+1)
		}
		g.Assets = append(g.Assets, &operantv1.Asset{Set: a.Set, Kind: a.Kind, Ref: a.Ref, Path: a.Path})
	}
	return g, ""
}

// setsOf is sets as a grant records them, with no assets.
func setsOf(sets []grant.Set) *operantv1.Grant {
	g := &operantv1.Grant{}
	for _, s := range sets {
		set := &operantv1.Set{Name: s.Name}
		for _, a := range s.Access {
			set.Access = append(set.Access, &operantv1.Access{Kind: a.Kind, Scope: a.Scope, Level: operantv1.Level(a.Level), Deliver: operantv1.Deliver(a.Deliver)})
		}
		g.Sets = append(g.Sets, set)
	}
	return g
}

// overlaps holds where p and q are one path, or one lies under the other.
func overlaps(p, q string) bool {
	return p == q || strings.HasPrefix(p, q+"/") || strings.HasPrefix(q, p+"/")
}

// placeable is why a is outside sets, or "".
func placeable(sets []grant.Set, a data.Asset) string {
	switch i := slices.IndexFunc(sets, func(s grant.Set) bool { return s.Name == a.Set }); {
	case a.Ref == "":
		return "has no ref"
	case a.Path == "":
		return "has no path"
	case path.IsAbs(a.Path), path.Clean(a.Path) != a.Path, a.Path == ".", a.Path == "..", strings.HasPrefix(a.Path, "../"):
		return "has a path that is not clean and relative"
	case i < 0:
		return "names a set not granted"
	case !slices.ContainsFunc(sets[i].Access, func(g grant.Access) bool { return g.Kind == a.Kind && g.Deliver == grant.Placed }):
		return "is of a kind its set does not deliver placed"
	}
	return ""
}

// providers is each kind g delivers placed or on request, in the order g
// first names it, with its provider in op.Data; missing is the first kind
// with none. A kind delivered only by custody needs no provider.
func (op Operant[C, O]) providers(g *operantv1.Grant) (kinds []data.Kind, missing string) {
	for _, s := range g.GetSets() {
		for _, a := range s.GetAccess() {
			named := func(k data.Kind) bool { return k.Name == a.GetKind() }
			if a.GetDeliver() == operantv1.Deliver_DELIVER_CUSTODY || slices.ContainsFunc(kinds, named) {
				continue
			}
			i := slices.IndexFunc(op.Data, named)
			if i < 0 {
				return nil, a.GetKind()
			}
			kinds = append(kinds, op.Data[i])
		}
	}
	return kinds, ""
}

// accessOf is g's Access of kind, every set's in order, kept where keep holds.
func accessOf(g *operantv1.Grant, kind string, keep func(set string, a grant.Access) bool) []grant.Access {
	var of []grant.Access
	for _, s := range g.GetSets() {
		for _, a := range s.GetAccess() {
			access := grant.Access{Kind: a.GetKind(), Scope: a.GetScope(), Level: grant.Level(a.GetLevel()), Deliver: grant.Deliver(a.GetDeliver())}
			if access.Kind == kind && keep(s.GetName(), access) {
				of = append(of, access)
			}
		}
	}
	return of
}

func onRequest(_ string, a grant.Access) bool { return a.Deliver == grant.OnRequest }

// provided is each kind's toolsets over its OnRequest Access in g, in kinds' order.
func provided(kinds []data.Kind, g *operantv1.Grant) []agent.Toolset {
	var sets []agent.Toolset
	for _, k := range kinds {
		if on := accessOf(g, k.Name, onRequest); len(on) > 0 {
			sets = append(sets, k.Tools(on)...)
		}
	}
	return sets
}

// withTools is def, the toolsets given offered after its own.
func withTools(def agent.Def, sets []agent.Toolset) agent.Def {
	def.Tools = append(slices.Clone(def.Tools), sets...)
	return def
}

// deliver finds each provider of the recorded grant's kinds, where deliver-v1
// holds and the run holds a grant, and admits the run through each, at every
// run's start. A provider's error is the run's failure, its text kept from
// the message, which a delegator's Agent reads, as a staging failure's is.
func (r *run[C, O]) deliver(ctx workflow.Context) error {
	if !r.deliverV1 || r.reaches == nil {
		return nil
	}
	kinds, missing := r.op.providers(r.reaches)
	if missing != "" {
		// A later definition dropped a provider the recorded grant needs.
		return temporal.NewNonRetryableApplicationError("a kind the grant holds has no provider", NoProviderType, nil)
	}
	r.delivers, r.kinds = true, kinds
	for _, k := range kinds {
		err := k.Admit(ctx, r.me.GetWorkflowId(), accessOf(r.reaches, k.Name, func(string, grant.Access) bool { return true }))
		switch {
		case err == nil:
		case temporal.IsCanceledError(err):
			return err
		default:
			return temporal.NewApplicationErrorWithCause("the grant was not admitted", AdmitFailedType, err)
		}
	}
	return nil
}

// def is the Agent's Def, each provider's toolsets offered after its own where the run delivers.
func (r *run[C, O]) def() agent.Def {
	if !r.delivers {
		return r.op.Agent
	}
	return withTools(r.op.Agent, provided(r.kinds, r.reaches))
}

// stages holds where a new sandbox stages assets.
func (r *run[C, O]) stages() bool {
	return r.delivers && len(r.reaches.GetAssets()) > 0
}

// stage places each recorded asset on the leased sandbox, in order, through
// its kind's Stage, which reads only its own set's Placed Access of its kind.
// A failure names the asset by its place alone, as resolution does: an Agent
// reads the message, an operator the provider's cause in history.
func (r *run[C, O]) stage(ctx workflow.Context) error {
	for i, a := range r.reaches.GetAssets() {
		k := r.kinds[slices.IndexFunc(r.kinds, func(k data.Kind) bool { return k.Name == a.GetKind() })]
		own := accessOf(r.reaches, a.GetKind(), func(set string, g grant.Access) bool { return set == a.GetSet() && g.Deliver == grant.Placed })
		placed, err := k.Stage(ctx, r.handle(), own, data.Asset{Set: a.GetSet(), Kind: a.GetKind(), Ref: a.GetRef(), Path: a.GetPath()})
		switch {
		case err == nil:
		case temporal.IsCanceledError(err) || ctx.Err() != nil:
			return err
		default:
			return temporal.NewApplicationErrorWithCause(fmt.Sprintf("asset %d was not placed", i+1), StagingFailedType, err)
		}
		workflow.GetLogger(ctx).Info("the Operant placed an asset", "asset", i+1, "path", placed.Path)
	}
	return nil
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

// loadGrant reads the grant state's Session holds, whatever the version: the key's presence is itself recorded state.
func (r *run[C, O]) loadGrant(state *agentv1.State) error {
	held := state.GetSession()[GrantKey]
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
