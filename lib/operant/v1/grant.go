package operant

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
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
	// The error types delivery fails a run with (spec Grant).
	StagingFailedType = "StagingFailed"
	AdmitFailedType   = "AdmitFailed"
	NoProviderType    = "NoProvider"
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

// resolve is the grant a first run records over charter, as its
// deterministic marshal: the Grants, or Narrow's within them, and Place's
// picks, each checked against what the run holds. refused is why, prefixed
// narrow: or place:. Narrow reads a copy of charter of its own, Place
// charter. A provider's own checks are its, at staging.
func (op Operant[C, O]) resolve(charter C) (recorded []byte, refused string) {
	sets := op.Grants
	if op.Narrow != nil {
		var why string
		if sets, why = op.narrowed(proto.Clone(charter).(C)); why != "" {
			return nil, "narrow: " + why
		}
		if _, err := marshal(setsOf(sets)); err != nil {
			return nil, "narrow: the grant cannot be recorded: " + err.Error()
		}
	}
	g, why := placed(sets, op.Place, charter)
	if why != "" {
		return nil, "place: " + why
	}
	recorded, err := marshal(g)
	if err != nil {
		return nil, "place: the grant cannot be recorded: " + err.Error()
	}
	return recorded, ""
}

// marshal is g's deterministic marshal, as a run records it.
func marshal(g *operantv1.Grant) ([]byte, error) {
	return proto.MarshalOptions{Deterministic: true}.Marshal(g)
}

// narrowed is the sets Narrow holds over charter, or why it is outside the
// Grants. A panic's value is left out: a sub's failure reaches its
// delegator's Agent, and the value may print a scope.
func (op Operant[C, O]) narrowed(charter C) (sets []grant.Set, refused string) {
	defer func() {
		if p := recover(); p != nil {
			sets, refused = nil, "Narrow panicked"
		}
	}()
	return op.narrow(op.Narrow(charter))
}

// narrow is the sets a run holds under narrowed: each set of op.Grants,
// holding each Access of narrowed one of its own contains, once, in
// narrowed's order, a set holding none dropped; refused is why one is outside
// them all.
func (op Operant[C, O]) narrow(narrowed []grant.Access) (sets []grant.Set, refused string) {
	for i, a := range narrowed {
		// Named by its place in Narrow's order alone, as an asset is.
		if a.Scope == "" {
			return nil, fmt.Sprintf("access %d has no scope", i+1)
		}
		if !slices.ContainsFunc(op.Grants, func(s grant.Set) bool { return op.holds(s, a) }) {
			return nil, fmt.Sprintf("access %d is outside the sets", i+1)
		}
	}
	for _, s := range op.Grants {
		held := grant.Set{Name: s.Name}
		for _, a := range narrowed {
			if op.holds(s, a) && !slices.Contains(held.Access, a) {
				held.Access = append(held.Access, a)
			}
		}
		if len(held.Access) > 0 {
			sets = append(sets, held)
		}
	}
	return sets, ""
}

// holds is where some Access of s contains a.
func (op Operant[C, O]) holds(s grant.Set, a grant.Access) bool {
	return slices.ContainsFunc(s.Access, func(outer grant.Access) bool { return op.contains(outer, a) })
}

// contains holds where outer reaches inner: one kind, level and delivery, and
// inner's scope outer's own or within it by its kind's data.Container. A kind
// whose provider is none, or no Container, contains only its own scopes.
func (op Operant[C, O]) contains(outer, inner grant.Access) bool {
	switch {
	case outer.Kind != inner.Kind || outer.Level != inner.Level || outer.Deliver != inner.Deliver:
		return false
	case outer.Scope == inner.Scope:
		return true
	}
	i := slices.IndexFunc(op.Data, func(k data.Kind) bool { return k.Name == inner.Kind })
	if i < 0 {
		return false
	}
	c, ok := op.Data[i].Provider.(data.Container)
	return ok && c.Contains(outer.Scope, inner.Scope)
}

// placed is sets as a grant records them, with place's picks over charter,
// each checked against sets; refused is why a pick is outside them, or that
// place panicked, its value left out as Narrow's is.
func placed[C proto.Message](sets []grant.Set, place func(C) []data.Asset, charter C) (g *operantv1.Grant, refused string) {
	defer func() {
		if p := recover(); p != nil {
			g, refused = nil, "Place panicked"
		}
	}()
	g = setsOf(sets)
	if place == nil {
		return g, ""
	}
	for i, a := range place(charter) {
		// Named by its place in Place's order alone: a sub's failure reaches its delegator's Agent, which reads no set of it.
		if why := placeable(sets, a); why != "" {
			return nil, fmt.Sprintf("asset %d %s", i+1, why)
		}
		if j := slices.IndexFunc(g.Assets, func(b *operantv1.Asset) bool { return overlaps(a.Path, b.GetPath()) }); j >= 0 {
			return nil, fmt.Sprintf("asset %d places a path that overlaps asset %d's", i+1, j+1)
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
	case !fs.ValidPath(a.Path) || a.Path == ".":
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

// accessOf is g's Access of kind delivered one of the ways given, every set's
// in order, or only set's where set is not empty.
func accessOf(g *operantv1.Grant, kind, set string, deliver ...grant.Deliver) []grant.Access {
	var of []grant.Access
	for _, s := range g.GetSets() {
		for _, a := range s.GetAccess() {
			access := grant.Access{Kind: a.GetKind(), Scope: a.GetScope(), Level: grant.Level(a.GetLevel()), Deliver: grant.Deliver(a.GetDeliver())}
			if access.Kind == kind && (set == "" || s.GetName() == set) && slices.Contains(deliver, access.Deliver) {
				of = append(of, access)
			}
		}
	}
	return of
}

// provided is each kind's toolsets over its OnRequest Access in g, in kinds' order.
func provided(kinds []data.Kind, g *operantv1.Grant) []agent.Toolset {
	var sets []agent.Toolset
	for _, k := range kinds {
		if on := accessOf(g, k.Name, "", grant.OnRequest); len(on) > 0 {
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

// findProviders sets kinds to the providers of the recorded grant's kinds,
// where deliver-v1 holds and the run holds a grant.
func (r *run[C, O]) findProviders() error {
	if !r.deliverV1 || r.reaches == nil {
		return nil
	}
	kinds, missing := r.op.providers(r.reaches)
	if missing != "" {
		return temporal.NewNonRetryableApplicationError("a kind the grant holds has no provider", NoProviderType, nil)
	}
	r.kinds = kinds
	return nil
}

// admit tells each provider's authority what the run's sandbox may reach:
// its kind's Placed and OnRequest Access, never its Custody.
func (r *run[C, O]) admit(ctx workflow.Context) error {
	for _, k := range r.kinds {
		err := k.Admit(withoutGrant(ctx), r.me.GetWorkflowId(), accessOf(r.reaches, k.Name, "", grant.Placed, grant.OnRequest))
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

// def is the Agent's Def, each provider's toolsets offered after its own.
func (r *run[C, O]) def() agent.Def {
	if len(r.kinds) == 0 {
		return r.op.Agent
	}
	return withTools(r.op.Agent, provided(r.kinds, r.reaches))
}

// stages holds where a new sandbox stages assets.
func (r *run[C, O]) stages() bool {
	return len(r.kinds) > 0 && len(r.reaches.GetAssets()) > 0
}

// stage places each recorded asset on the leased sandbox, in order, through
// its kind's Stage, which reads only its own set's Placed Access of its kind.
func (r *run[C, O]) stage(ctx workflow.Context) error {
	for i, a := range r.reaches.GetAssets() {
		k := r.kinds[slices.IndexFunc(r.kinds, func(k data.Kind) bool { return k.Name == a.GetKind() })]
		own := accessOf(r.reaches, a.GetKind(), a.GetSet(), grant.Placed)
		placed, err := k.Stage(withoutGrant(ctx), r.handle(), own, data.Asset{Set: a.GetSet(), Kind: a.GetKind(), Ref: a.GetRef(), Path: a.GetPath()})
		switch {
		case err == nil:
		case temporal.IsCanceledError(err):
			return err
		case ctx.Err() != nil:
			return ctx.Err()
		default:
			workflow.GetLogger(ctx).Warn("the Operant did not place an asset", "asset", i+1, "error", err)
			return stagingFailed(r.reaches, i+1, err)
		}
		workflow.GetLogger(ctx).Info("the Operant placed an asset", "asset", i+1, "path", placed.Path)
	}
	return nil
}

// stagingFailed is asset n's StagingFailed, err its cause, telling its refusal where g and the spec allow (spec Grant).
func stagingFailed(g *operantv1.Grant, n int, err error) error {
	message := fmt.Sprintf("asset %d was not placed", n)
	if why, ok := stageRefusal(err); ok && why != "" && !strings.Contains(why, "://") && !namesScope(g, why) {
		message += ": " + why
	}
	return temporal.NewApplicationErrorWithCause(message, StagingFailedType, err)
}

// stageRefusals are the types of a Stage refusal the Agent may read.
var stageRefusals = []string{"CODE_PERMISSION_DENIED", "CODE_NOT_FOUND", "CODE_INVALID_ARGUMENT", "CODE_FAILED_PRECONDITION"}

// stageRefusal is the message of err's first ApplicationError, where it is
// non-retryable and of a type in stageRefusals.
func stageRefusal(err error) (string, bool) {
	var app *temporal.ApplicationError
	if errors.As(err, &app) && app.NonRetryable() && slices.Contains(stageRefusals, app.Type()) {
		return app.Message(), true
	}
	return "", false
}

// namesScope holds where text holds, verbatim, some scope g records.
func namesScope(g *operantv1.Grant, text string) bool {
	return slices.ContainsFunc(g.GetSets(), func(s *operantv1.Set) bool {
		return slices.ContainsFunc(s.GetAccess(), func(a *operantv1.Access) bool {
			return a.GetScope() != "" && strings.Contains(text, a.GetScope())
		})
	})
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

// withoutGrant is ctx for code that reads no grant through grant.Of (spec Grant).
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
