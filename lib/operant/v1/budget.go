package operant

import (
	"cmp"
	"slices"

	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/workflow"

	agentv1 "github.com/metacensus/library-agents/gen/agent/v1"
	operantv1 "github.com/metacensus/library-agents/gen/operant/v1"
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

// need holds while the run waits on a grant, for itself or for a sub's request.
func (r *run[C, O]) need() bool {
	return r.atZero || len(r.pending) > 0
}

// readGrants adds each pending BudgetGrant to the budget.
func (r *run[C, O]) readGrants(ctx workflow.Context) {
	var grant *operantv1.BudgetGrant
	for r.grants.ReceiveAsync(&grant) {
		if budget := r.spend.GetBudget(); budget != nil {
			budget.Tokens += grant.GetTokens()
			// A grant that leaves the run waiting asks again.
			r.asked, r.dirty = false, true
		} else {
			workflow.GetLogger(ctx).Warn("a grant reached an Operant with no budget, which is unlimited", "from", grant.GetFrom())
		}
	}
}

// waitsAtZero records whether the run itself waits on a grant.
func (r *run[C, O]) waitsAtZero(at bool) {
	r.atZero = at
	r.spend.Requested = r.need()
}

// fund holds the next model call until the budget allows it: at zero the run
// waits, Spend.requested set, for a BudgetGrant, and continues as new past
// the sleep bound.
func (r *run[C, O]) fund(ctx workflow.Context, raw converter.RawValue) error {
	if !r.budgets {
		return nil
	}
	// A run resumed waiting may find its grant already pending.
	if r.readGrants(ctx); r.funded() {
		r.waitsAtZero(false)
		return nil
	}
	r.waitsAtZero(true)
	woke, err := sleep(ctx, cmp.Or(r.op.asleep, asleepPerRun), func() bool { r.readGrants(ctx); return r.funded() })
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

// reserve is the scope's fund: it reserves a slice of the remainder for the
// sub id about to start, nil where this run is unlimited. A slice still held
// under id, from a start whose end is not yet reported, is charged whole, as
// that report names another start and is dropped.
func (r *run[C, O]) reserve(ctx workflow.Context, id string) (*operantv1.Budget, func(), error) {
	if r.spend.GetBudget() == nil {
		return nil, func() {}, nil
	}
	held, had := r.spend.GetSlices()[id]
	if had {
		r.spend.Reserved -= held
		r.spend.Spent += held
		r.pending = slices.DeleteFunc(r.pending, func(p string) bool { return p == id })
	}
	// The sub about to start is not yet held as live.
	n, err := r.slice(ctx, r.scope.live()+1)
	if err != nil {
		return nil, nil, err
	}
	if r.spend.Slices == nil {
		r.spend.Slices = map[string]uint64{}
	}
	r.spend.Slices[id] = n
	r.spend.Reserved += n
	undo := func() {
		r.spend.Reserved -= n
		delete(r.spend.Slices, id)
		if had {
			r.spend.Slices[id] = held
			r.spend.Reserved += held
			r.spend.Spent -= held
		}
	}
	return &operantv1.Budget{Tokens: n}, undo, nil
}

// settle is the scope's: a closed sub's slice returns to the remainder, and
// what it reports spent is charged.
func (r *run[C, O]) settle(id string, spent uint64) {
	held, ok := r.spend.GetSlices()[id]
	if !ok {
		return
	}
	delete(r.spend.Slices, id)
	r.spend.Reserved -= held
	r.spend.Spent += spent
	r.pending = slices.DeleteFunc(r.pending, func(p string) bool { return p == id })
	r.dirty = true
}

// serve, from slicesVersion, answers the run's budget signals whatever the
// run is doing: it funds each sub's request from the remainder where it can,
// and sends its own BudgetRequest to its delegator each time a wait on a
// grant begins, at zero or for a sub it cannot fund, and after each grant
// that leaves it waiting. At a root the wait is Status.spend.requested, for a
// person. No Agent reads any of it.
func (r *run[C, O]) serve(ctx workflow.Context) {
	for {
		err := workflow.Await(ctx, func() bool {
			return r.requests.Len() > 0 || r.grants.Len() > 0 || r.dirty || r.spend.GetRequested() != r.need() || r.need() && !r.asked
		})
		if err != nil {
			return
		}
		r.readRequests()
		r.readGrants(ctx)
		if r.dirty {
			r.dirty = false
			if err := r.fundPending(ctx); err != nil {
				workflow.GetLogger(ctx).Warn("a sub's request went unanswered", "error", err)
				return
			}
		}
		if !r.need() {
			r.asked = false
		}
		r.spend.Requested = r.need()
		if r.need() && !r.asked {
			r.asked = true
			if err := r.ask(ctx); err != nil {
				workflow.GetLogger(ctx).Warn("the delegator took no BudgetRequest", "delegator", r.origin.GetDelegator(), "error", err)
				return
			}
		}
	}
}

// readRequests holds each pending BudgetRequest from a sub this run funds and
// has not closed; any other is dropped.
func (r *run[C, O]) readRequests() {
	var in *operantv1.BudgetRequest
	for r.requests.ReceiveAsync(&in) {
		id := in.GetFrom()
		_, funded := r.spend.GetSlices()[id]
		if sub := r.scope.subs[id]; sub == nil || sub.GetClosed() || !funded || slices.Contains(r.pending, id) {
			continue
		}
		r.pending = append(r.pending, id)
		r.dirty = true
	}
}

// fundPending grants each pending sub, in the order it asked, the slice the
// remainder funds, until one funds nothing.
func (r *run[C, O]) fundPending(ctx workflow.Context) error {
	for len(r.pending) > 0 {
		id := r.pending[0]
		if sub := r.scope.subs[id]; sub == nil || sub.GetClosed() {
			r.pending = r.pending[1:]
			continue
		}
		n, err := r.slice(ctx, r.scope.live())
		if err != nil || n == 0 {
			return err
		}
		// Reserved before the signal, so a sub that has ended returns it with its slice.
		r.spend.Slices[id] += n
		r.spend.Reserved += n
		r.pending = r.pending[1:]
		if _, err := signal(ctx, id, BudgetGrantSignalName, &operantv1.BudgetGrant{From: r.me.GetWorkflowId(), Tokens: n}); err != nil {
			return err
		}
	}
	return nil
}

// ask sends the run's BudgetRequest to its delegator, where it has one.
func (r *run[C, O]) ask(ctx workflow.Context) error {
	if !r.subsV1 || r.origin.GetDelegator() == "" {
		return nil
	}
	ended, err := signal(ctx, r.origin.GetDelegator(), BudgetRequestSignalName, &operantv1.BudgetRequest{From: r.me.GetWorkflowId(), Spent: r.spend.GetSpent()})
	if ended {
		workflow.GetLogger(ctx).Warn("the delegator has ended and took no BudgetRequest", "delegator", r.origin.GetDelegator())
	}
	return err
}
