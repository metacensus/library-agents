package operant

import (
	"cmp"
	"errors"
	"maps"
	"slices"

	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	agentv1 "github.com/metacensus/library-agents/gen/agent/v1"
	operantv1 "github.com/metacensus/library-agents/gen/operant/v1"
	agent "github.com/metacensus/library-agents/lib/agent/v1"
)

const (
	// BudgetGrantSignalName takes an operantv1.BudgetGrant.
	BudgetGrantSignalName = "BudgetGrant"
	// BudgetRequestSignalName takes an operantv1.BudgetRequest, from a sub-Operant to its delegator.
	BudgetRequestSignalName = "BudgetRequest"
	budgetChange            = "budget-v1"
	// slicesVersion is where a delegator funds its subs from its own budget,
	// and a run waiting on a grant asks its delegator for one.
	slicesVersion = 2
	// limitsVersion is where a call the provider refuses at its spend limit
	// waits on a grant, as at zero, and a delegator holds a request not short
	// of tokens until a grant reaches it.
	limitsVersion = 3
	// carriedVersion is where a run carries its subs' requests, held lifts and
	// one-shot flags across a continue-as-new.
	carriedVersion = 4
)

// tokens is what one model call spent: its four counts summed, unweighted.
func tokens(u *agentv1.Usage) uint64 {
	return u.GetInputTokens() + u.GetCacheCreationInputTokens() + u.GetCacheReadInputTokens() + u.GetOutputTokens()
}

func (r *run[C, O]) funded() bool {
	budget := r.spend.GetBudget()
	return budget == nil || r.spend.GetSpent()+r.spend.GetReserved() < budget.GetTokens()
}

// remainder is what the budget holds past spent and reserved, 0 once a call overshot it.
func (r *run[C, O]) remainder() uint64 {
	held := r.spend.GetSpent() + r.spend.GetReserved()
	if tokens := r.spend.GetBudget().GetTokens(); tokens > held {
		return tokens - held
	}
	return 0
}

// ready is whether the next model call may run: the budget allows it, and no
// call waits at the provider's spend limit.
func (r *run[C, O]) ready() bool {
	return r.funded() && !r.limited
}

// spendLimited is whether err is the provider's refusal at its spend limit.
func spendLimited(err error) bool {
	var app *temporal.ApplicationError
	return errors.As(err, &app) && app.Type() == agent.SpendLimitType
}

// need holds while the run waits on a grant, for itself or for a sub's request.
func (r *run[C, O]) need() bool {
	return r.atZero || len(r.pending) > 0 || r.holdsLifts()
}

// requested is Spend.requested.
func (r *run[C, O]) requested() bool {
	return r.need() || r.held
}

// holdsLifts is whether a sub this run holds at the provider's limit is still open.
func (r *run[C, O]) holdsLifts() bool {
	return slices.ContainsFunc(r.lifts, func(id string) bool {
		sub := r.scope.subs[id]
		return sub != nil && !sub.GetClosed()
	})
}

// dropLift lets go of a sub held at the provider's limit.
func (r *run[C, O]) dropLift(id string) {
	r.lifts = slices.DeleteFunc(r.lifts, func(l string) bool { return l == id })
}

// readGrants adds each pending BudgetGrant to the budget. Any grant, of no
// tokens or to a run with no budget too, lifts a wait at the provider's spend
// limit, and the subs held at theirs.
func (r *run[C, O]) readGrants(ctx workflow.Context) {
	var grant *operantv1.BudgetGrant
	for r.grants.ReceiveAsync(&grant) {
		r.held = false
		lifts := r.limited || r.holdsLifts()
		r.limited, r.lifted = false, r.lifted || r.holdsLifts()
		if budget := r.spend.GetBudget(); budget != nil {
			budget.Tokens += grant.GetTokens()
			// A grant that leaves the run waiting asks again.
			r.asked, r.dirty = false, true
		} else if lifts {
			r.asked = false
		} else {
			workflow.GetLogger(ctx).Warn("a grant reached an Operant with no budget, which is unlimited", "from", grant.GetFrom())
		}
	}
}

// waitsAtZero records whether the run itself waits on a grant.
func (r *run[C, O]) waitsAtZero(at bool) {
	r.atZero = at
	r.spend.Requested = r.requested()
}

// fund holds the next model call until the budget allows it and no grant is
// owed for the provider's spend limit: the run waits, Spend.requested set,
// for a BudgetGrant, and continues as new past the sleep bound. A run resumed
// from a wait at the provider's limit calls the model again at once.
func (r *run[C, O]) fund(ctx workflow.Context, raw converter.RawValue) error {
	if !r.budgets {
		return nil
	}
	// A run resumed waiting may find its grant already pending.
	if r.readGrants(ctx); r.ready() {
		r.waitsAtZero(false)
		return nil
	}
	r.waitsAtZero(true)
	woke, err := sleep(ctx, cmp.Or(r.op.asleep, asleepPerRun), func() bool {
		if r.funds {
			// A sub's end, read after the Messages pending, returns its slice while the run waits.
			r.read()
		}
		r.readGrants(ctx)
		return r.ready() || r.closeAsked()
	})
	if err == nil && !woke {
		// Still waiting: the next run resumes with requested set.
		return r.continueAsNew(ctx, raw)
	}
	r.waitsAtZero(false)
	return err
}

// slice is what the definition's Slice funds a sub with from the remainder,
// recorded, so a new policy never reaches a run in flight.
func (r *run[C, O]) slice(ctx workflow.Context, live int) (uint64, error) {
	remainder := r.remainder()
	var n uint64
	err := workflow.SideEffect(ctx, func(workflow.Context) any { return min(r.op.slice(remainder, live), remainder) }).Get(&n)
	return n, err
}

// funding is what a sub's start records: its slice, and whether it is
// one-shot, so it ends on its Result.
type funding struct {
	Slice   uint64
	OneShot bool
}

// oneShot is whether name is registered on this worker as a one-shot Operant.
func oneShot(name string) bool {
	held, ok := oneShots.Load(name)
	return ok && held.(bool)
}

// reserve is the scope's fund: it reserves a slice of the remainder for the
// sub id about to start, nil where this run is unlimited. A slice still held
// under id, from a start whose end is not yet reported, is charged whole, as
// that report names another start and is dropped.
func (r *run[C, O]) reserve(ctx workflow.Context, id, name string) (*operantv1.Budget, func(), error) {
	if r.spend.GetBudget() == nil {
		return nil, func() {}, nil
	}
	// The sub about to start is not yet held as live, and charging a held
	// slice leaves the remainder as it is. Recorded, so a new policy or
	// definition never reaches a run in flight.
	remainder, live := r.remainder(), r.scope.live()+1
	var f funding
	err := workflow.SideEffect(ctx, func(workflow.Context) any {
		return funding{Slice: min(r.op.slice(remainder, live), remainder), OneShot: oneShot(name)}
	}).Get(&f)
	if err != nil {
		return nil, nil, err
	}
	held, had := r.spend.GetSlices()[id]
	ends, known := r.ends[id]
	if had {
		r.spend.Reserved -= held
		r.spend.Spent += held
		// The earlier start's request goes with its slice.
		r.pending = slices.DeleteFunc(r.pending, func(p request) bool { return p.id == id })
		r.dropLift(id)
	}
	if r.spend.Slices == nil {
		r.spend.Slices = map[string]uint64{}
	}
	r.spend.Slices[id] = f.Slice
	r.spend.Reserved += f.Slice
	r.ends[id] = f.OneShot
	undo := func() {
		r.spend.Reserved -= f.Slice
		delete(r.spend.Slices, id)
		delete(r.ends, id)
		if known {
			r.ends[id] = ends
		}
		if had {
			r.spend.Slices[id] = held
			r.spend.Reserved += held
			r.spend.Spent -= held
		}
	}
	return &operantv1.Budget{Tokens: f.Slice}, undo, nil
}

// takeHeld reads the requests, lifts and one-shot flags a resumed run's Spend
// carries, and leaves the run's own memory as the one place they live.
func (r *run[C, O]) takeHeld() {
	if !r.carries {
		return
	}
	for _, p := range r.spend.GetPending() {
		r.pending = append(r.pending, request{p.GetId(), p.GetDrawn()})
	}
	r.lifts = slices.Clone(r.spend.GetLifts())
	r.carried = maps.Clone(r.spend.GetOneShots())
	r.spend.Pending, r.spend.Lifts, r.spend.OneShots = nil, nil, nil
	// A request carried waits for the remainder the next run holds.
	r.dirty = len(r.pending) > 0
	r.lifted = len(r.lifts) > 0
}

// learnEnds records, for each sub holding a slice when a run resumes, whether
// it is one-shot: as its worker registers it, for a slice whose flag the
// resume does not carry.
func (r *run[C, O]) learnEnds(ctx workflow.Context) error {
	maps.Copy(r.ends, r.carried)
	names := map[string]string{}
	//workflowcheck:ignore each entry is written once, so the map comes out the same in any order
	for id := range r.spend.GetSlices() {
		if _, known := r.carried[id]; !known {
			names[id] = r.scope.subs[id].GetName()
		}
	}
	if len(names) == 0 {
		return nil
	}
	var learned map[string]bool
	err := workflow.SideEffect(ctx, func(workflow.Context) any {
		ends := map[string]bool{}
		//workflowcheck:ignore as above, inside a SideEffect
		for id, name := range names {
			ends[id] = oneShot(name)
		}
		return ends
	}).Get(&learned)
	maps.Copy(r.ends, learned)
	return err
}

// settle is the scope's: a sub's slice returns to the remainder at the
// report that ends it, a failed one, a one-shot sub's Result or a close, and
// what it reports spent is charged. ended is set for a one-shot sub's Result
// and a close, which close it.
func (r *run[C, O]) settle(in *operantv1.OperantResult) (ended bool) {
	id := in.GetFrom()
	held, ok := r.spend.GetSlices()[id]
	oneShotEnd := r.ends[id] && in.GetResult() != nil
	if !ok || in.GetFailed() == "" && !oneShotEnd && !in.GetClosed() {
		return false
	}
	delete(r.spend.Slices, id)
	delete(r.ends, id)
	r.spend.Reserved -= held
	r.spend.Spent += in.GetSpent()
	r.pending = slices.DeleteFunc(r.pending, func(p request) bool { return p.id == id })
	r.dropLift(id)
	r.dirty = true
	r.held = false
	return oneShotEnd || in.GetClosed()
}

// serve, from slicesVersion, answers the run's budget signals whatever the
// run is doing, until its context is cancelled: it funds each sub's request from the remainder where it can,
// and sends its own BudgetRequest to its delegator each time a wait on a
// grant begins, at zero, at the provider's limit or for a sub it cannot fund,
// and after each grant that leaves it waiting. A grant reaching it, from
// limitsVersion, lifts each sub held at the provider's limit. At a root the
// wait is Status.spend.requested, for a person. No Agent reads any of it.
func (r *run[C, O]) serve(ctx workflow.Context) {
	for {
		err := workflow.Await(ctx, func() bool {
			return r.requests.Len() > 0 || r.grants.Len() > 0 || r.dirty || r.lifted || r.spend.GetRequested() != r.requested() || r.need() && !r.asked
		})
		if err != nil {
			return
		}
		r.readRequests()
		r.readGrants(ctx)
		if r.lifted {
			r.lifted = false
			r.lift(ctx)
		}
		if r.dirty {
			r.dirty = false
			if err := r.fundPending(ctx); err != nil {
				workflow.GetLogger(ctx).Warn("a sub's request went unanswered", "error", err)
			}
		}
		if !r.need() {
			r.asked = false
		}
		r.spend.Requested = r.requested()
		if r.need() && !r.asked {
			r.asked = true
			if err := r.ask(ctx); err != nil {
				workflow.GetLogger(ctx).Warn("the delegator took no BudgetRequest", "delegator", r.origin.GetDelegator(), "error", err)
			}
		}
	}
}

// request is a sub's BudgetRequest the run holds, with what the sub reported drawn.
type request struct {
	id    string
	drawn uint64
}

// readRequests holds each pending BudgetRequest from a sub this run funds and
// has not closed, the latest of a sub's replacing its earlier; any other is
// dropped. From limitsVersion, a request from a sub of this run's that drew
// less than the slice it holds, or holds none, is not short of tokens: the
// sub waits at the provider's limit, and its request is held in lifts, never
// funded from the remainder.
func (r *run[C, O]) readRequests() {
	var in *operantv1.BudgetRequest
	for r.requests.ReceiveAsync(&in) {
		id := in.GetFrom()
		held, funded := r.spend.GetSlices()[id]
		if sub := r.scope.subs[id]; sub == nil || sub.GetClosed() {
			continue
		}
		r.pending = slices.DeleteFunc(r.pending, func(p request) bool { return p.id == id })
		r.dropLift(id)
		switch {
		case r.limits && (!funded || in.GetSpent() < held):
			r.lifts = append(r.lifts, id)
		case funded:
			r.pending = append(r.pending, request{id, in.GetSpent()})
			r.dirty = true
		}
	}
}

// asking is the BudgetRequest's spent: what the run has drawn where only the
// provider's limit holds it; short of tokens, from limitsVersion, at least
// its whole budget plus what each pending sub drew past its slice, so its
// delegator never reads it as at the provider's limit.
func (r *run[C, O]) asking() uint64 {
	drawn := r.spend.GetSpent() + r.spend.GetReserved()
	budget := r.spend.GetBudget()
	if !r.limits || budget == nil || r.funded() && len(r.pending) == 0 {
		return drawn
	}
	drawn = max(drawn, budget.GetTokens())
	for _, p := range r.pending {
		if held := r.spend.GetSlices()[p.id]; p.drawn > held {
			drawn += p.drawn - held
		}
	}
	return drawn
}

// lift answers each sub held at the provider's limit with a grant of no
// tokens, which lifts its wait. One unsent is asked again at the sub's next run.
func (r *run[C, O]) lift(ctx workflow.Context) {
	held := r.lifts
	r.lifts = nil
	for _, id := range held {
		if sub := r.scope.subs[id]; sub == nil || sub.GetClosed() {
			continue
		}
		if _, err := signal(ctx, id, BudgetGrantSignalName, &operantv1.BudgetGrant{From: r.me.GetWorkflowId()}); err != nil {
			workflow.GetLogger(ctx).Warn("a sub held at the provider's limit went unanswered", "sub", id, "error", err)
		}
	}
}

// fundPending grants each pending sub, in the order it asked, what it drew
// past its slice plus the slice the remainder funds, capped at the remainder,
// until one the remainder cannot lift past zero.
func (r *run[C, O]) fundPending(ctx workflow.Context) error {
	for len(r.pending) > 0 {
		p := r.pending[0]
		if sub := r.scope.subs[p.id]; sub == nil || sub.GetClosed() {
			r.pending = r.pending[1:]
			continue
		}
		var deficit uint64
		if held := r.spend.GetSlices()[p.id]; p.drawn > held {
			deficit = p.drawn - held
		}
		n, err := r.slice(ctx, r.scope.live())
		if err != nil {
			return err
		}
		n = min(deficit+n, r.remainder())
		if n <= deficit {
			return nil
		}
		// Reserved before the signal, which yields: a report read meanwhile
		// returns the grant with the slice, as does a sub that has ended.
		r.spend.Slices[p.id] += n
		r.spend.Reserved += n
		r.pending = r.pending[1:]
		if _, err := signal(ctx, p.id, BudgetGrantSignalName, &operantv1.BudgetGrant{From: r.me.GetWorkflowId(), Tokens: n}); err != nil {
			// Unsent: the grant is no longer reserved, and the request waits again.
			if _, held := r.spend.GetSlices()[p.id]; held {
				r.spend.Slices[p.id] -= n
				r.spend.Reserved -= n
				r.pending = append([]request{p}, r.pending...)
			}
			return err
		}
	}
	return nil
}

// ask sends the run's BudgetRequest to its delegator, where it has one.
func (r *run[C, O]) ask(ctx workflow.Context) error {
	if r.origin.GetDelegator() == "" {
		return nil
	}
	ended, err := signal(ctx, r.origin.GetDelegator(), BudgetRequestSignalName, &operantv1.BudgetRequest{From: r.me.GetWorkflowId(), Spent: r.asking()})
	if ended {
		workflow.GetLogger(ctx).Warn("the delegator has ended and took no BudgetRequest", "delegator", r.origin.GetDelegator())
	}
	return err
}
