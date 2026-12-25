package operant

import (
	"cmp"

	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/workflow"

	agentv1 "github.com/metacensus/library-agents/gen/agent/v1"
	operantv1 "github.com/metacensus/library-agents/gen/operant/v1"
)

const (
	// BudgetGrantSignalName takes an operantv1.BudgetGrant, which raises the
	// Operant's budget; it never reaches the inbox.
	BudgetGrantSignalName = "BudgetGrant"
	// budgetChange gates the spend a run counts and the wait at zero (spec Conventions).
	budgetChange = "budget-v1"
)

// tokens is what one model call spent: its four counts summed, unweighted.
func tokens(u *agentv1.Usage) uint64 {
	return u.GetInputTokens() + u.GetCacheCreationInputTokens() + u.GetCacheReadInputTokens() + u.GetOutputTokens()
}

// funded holds where no budget is set, or the budget exceeds what is spent and reserved.
func (r *run[C, O]) funded() bool {
	budget := r.spend.GetBudget()
	return budget == nil || r.spend.GetSpent()+r.spend.GetReserved() < budget.GetTokens()
}

// readGrants adds each pending BudgetGrant to the budget. A run with no
// budget is unlimited, and stays so.
func (r *run[C, O]) readGrants(ctx workflow.Context) {
	var grant *operantv1.BudgetGrant
	for r.grants.ReceiveAsync(&grant) {
		if budget := r.spend.GetBudget(); budget != nil {
			budget.Tokens += grant.GetTokens()
		} else {
			workflow.GetLogger(ctx).Warn("a grant reached an Operant with no budget, which is unlimited", "from", grant.GetFrom())
		}
	}
}

// fund holds the next model call until the budget allows it: at zero the run
// waits, Spend.requested set, for a BudgetGrant, and continues as new past
// the sleep bound.
func (r *run[C, O]) fund(ctx workflow.Context, raw converter.RawValue) error {
	if !r.budgets {
		return nil
	}
	if r.readGrants(ctx); r.funded() {
		return nil
	}
	r.spend.Requested = true
	woke, err := sleep(ctx, cmp.Or(r.op.asleep, asleepPerRun), func() bool { r.readGrants(ctx); return r.funded() })
	if err == nil && !woke {
		// Still waiting: the next run resumes with requested set.
		return r.continueAsNew(ctx, raw)
	}
	r.spend.Requested = false
	return err
}
