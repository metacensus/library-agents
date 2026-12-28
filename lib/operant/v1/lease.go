package operant

import (
	"cmp"
	"errors"
	"slices"
	"time"

	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	operantv1 "github.com/metacensus/library-agents/gen/operant/v1"
	sandboxv1 "github.com/metacensus/library-agents/gen/sandbox/v1"
	agent "github.com/metacensus/library-agents/lib/agent/v1"
)

// Every lease signal a run sends is sent from here: the request and its
// grant, the renewals and swaps of the lease coroutine keep starts, and the
// release.

func (r *run[C, O]) leaseSandbox(ctx workflow.Context) error {
	// An answer pending to an earlier request is not this one's.
	for r.deny.ReceiveAsync(nil) {
	}
	if r.reletSleeps {
		for r.assign.ReceiveAsync(nil) {
		}
		for r.grant.ReceiveAsync(nil) {
		}
	}
	deadline := workflow.Now(ctx).Add(leaseWait)
	r.readWrite = r.op.reviews()
	request := &sandboxv1.RequestInput{Requester: r.me, TypeName: r.op.Agent.Sandbox}
	if r.readWrite {
		request.Kind = sandboxv1.Kind_KIND_READ_WRITE
	}
	if r.namesToolsets {
		// An older worker cannot replay this marker (spec Conventions).
		same := func(a, b any) bool { return slices.Equal(a.([]string), b.([]string)) }
		if err := workflow.MutableSideEffect(ctx, toolsetsChange, func(workflow.Context) any { return r.toolsetNames() }, same).Get(&request.Toolsets); err != nil {
			return err
		}
	}
	err := sandboxv1.RequestExternal(ctx, orchestratorID, "", request)
	if err != nil {
		return err
	}
	for r.sandboxID == "" {
		err = r.await(ctx, r.assign, deadline, "no sandbox assigned", func(c workflow.ReceiveChannel) {
			var in *sandboxv1.SandboxAssignInput
			c.ReceiveAsync(&in)
			r.sandboxID = in.GetSandboxId()
		})
		if err != nil {
			return err
		}
	}
	if err := r.requestLease(ctx, r.sandboxID, sandboxv1.Mode_MODE_UNSPECIFIED); err != nil {
		return err
	}
	for r.lease == nil {
		if err := r.await(ctx, r.grant, deadline, "no answer to the lease request", r.granted); err != nil {
			return err
		}
	}
	return nil
}

// toolsetNames is every toolset the Agent and its reviewers offer, once
// each, the Agent's first, leaving out InWorkflow toolsets, which the sandbox
// does not serve; then, where the run delivers, each provider's toolsets, and
// the Needs of each kind an asset names, which its Stage reaches the store through.
func (r *run[C, O]) toolsetNames() []string {
	names := make([]string, 0, len(r.op.Agent.Tools))
	add := func(name string) {
		if !slices.Contains(names, name) {
			names = append(names, name)
		}
	}
	defs := []agent.Def{r.op.Agent}
	for _, rv := range r.op.reviewers() {
		defs = append(defs, rv.Agent)
	}
	if r.delivers {
		defs = append(defs, agent.Def{Tools: provided(r.kinds, r.reaches)})
	}
	for _, def := range defs {
		for _, set := range def.Tools {
			if !set.InWorkflow {
				add(set.Name)
			}
		}
	}
	for _, k := range r.kinds {
		if k.Needs != "" && slices.ContainsFunc(r.reaches.GetAssets(), func(a *operantv1.Asset) bool { return a.GetKind() == k.Name }) {
			add(k.Needs)
		}
	}
	return names
}

func (r *run[C, O]) release(ctx workflow.Context) {
	if r.unkeep != nil {
		r.unkeep()
	}
	r.sendRelease(ctx)
	r.released, r.sandboxID, r.lease, r.leftAt, r.lostLast = r.sandboxID, "", nil, workflow.Now(ctx), false
}

// leaseReleased asks the sandbox the last release let go for a lease on it,
// and only on it, and reports whether it was granted. The sandbox having
// closed, a deny, or no grant in warmWait leave the run without a sandbox,
// and the relet asks for a new one.
func (r *run[C, O]) leaseReleased(ctx workflow.Context) (bool, error) {
	id := r.released
	r.released = ""
	if !r.warms || id == "" {
		return false, nil
	}
	for r.deny.ReceiveAsync(nil) {
	}
	for r.grant.ReceiveAsync(nil) {
	}
	r.sandboxID = id
	err := r.requestLease(ctx, id, sandboxv1.Mode_MODE_UNSPECIFIED)
	var gone *temporal.UnknownExternalWorkflowExecutionError
	if errors.As(err, &gone) {
		r.sandboxID = ""
		return false, nil
	}
	if err != nil {
		return false, err
	}
	deadline := workflow.Now(ctx).Add(warmWait)
	for r.lease == nil && err == nil {
		err = r.await(ctx, r.grant, deadline, "no answer to the lease request", r.granted)
	}
	if err == nil {
		return true, nil
	}
	var app *temporal.ApplicationError
	if !errors.As(err, &app) || app.Type() != leaseTimeoutType && app.Type() != LeaseDeniedType {
		return false, err
	}
	if app.Type() == leaseTimeoutType {
		// The sandbox may still grant the request it kept waiting: that grant is released when it is read.
		r.sendRelease(ctx)
		r.late = id
	}
	r.sandboxID = ""
	return false, nil
}

// A sandbox that is gone holds nothing to release, and one that never granted
// ignores it.
func (r *run[C, O]) sendRelease(ctx workflow.Context) {
	r.sendReleaseTo(ctx, r.sandboxID)
}

func (r *run[C, O]) sendReleaseTo(ctx workflow.Context, sandboxID string) {
	ctx, _ = workflow.NewDisconnectedContext(ctx)
	_ = sandboxv1.LeaseReleaseExternal(ctx, sandboxWorkflowID(sandboxID), "", &sandboxv1.LeaseReleaseInput{Requester: r.me}) //nolint:errcheck // a sandbox that is gone holds nothing to release
}

// swap changes the lease's mode, through the lease coroutine, and returns
// once the sandbox grants it; a swap to the mode held sends nothing. A swap
// with no grant in leaseWait fails SandboxLeaseTimeout, and a deny fails it.
// Once the coroutine has ended, a swap waits on ctx alone, so its caller
// runs under working(ctx), which a lost lease cancels.
func (r *run[C, O]) swap(ctx workflow.Context, mode sandboxv1.Mode) error {
	if r.lease.GetMode() == mode {
		return nil
	}
	r.swapTo, r.swapped = mode, nil
	err := workflow.Await(ctx, func() bool { return r.swapTo == sandboxv1.Mode_MODE_UNSPECIFIED })
	return cmp.Or(err, r.swapped, ctx.Err())
}

// A run started before releaseChange renews on ctx, as its history records.
func (r *run[C, O]) keep(ctx workflow.Context, cancel workflow.CancelFunc) {
	if r.releases {
		ctx, r.unkeep = workflow.WithCancel(ctx)
	}
	workflow.Go(ctx, func(ctx workflow.Context) {
		err := r.renew(ctx)
		r.swapTo = sandboxv1.Mode_MODE_UNSPECIFIED
		switch {
		case ctx.Err() != nil:
		case r.swapped != nil:
			// The swap returns it, and the run fails.
		case r.hearsLoss:
			r.drop(ctx, err)
		default:
			r.lost = err
			cancel()
		}
	})
}

// renew renews the lease in the mode it holds, and makes each swap asked of it.
func (r *run[C, O]) renew(ctx workflow.Context) error {
	for {
		renewBefore := r.lease.GetRenewBefore().AsDuration()
		if err := r.untilRenewal(ctx, r.lease.GetExpiry().AsTime().Add(-renewBefore)); err != nil {
			return err
		}
		if r.swapTo != sandboxv1.Mode_MODE_UNSPECIFIED {
			r.swapped = r.swapLease(ctx, r.swapTo)
			r.swapTo = sandboxv1.Mode_MODE_UNSPECIFIED
			if r.swapped != nil {
				return r.swapped
			}
			continue
		}
		if err := r.requestLease(ctx, r.lease.GetSandboxId(), r.lease.GetMode()); err != nil {
			return err
		}
		deadline, before := workflow.Now(ctx).Add(renewBefore), r.lease
		for r.lease == before {
			if err := r.await(ctx, r.grant, deadline, "no answer to the lease request", r.granted); err != nil {
				return err
			}
		}
	}
}

// swapLease releases the lease, then requests it in mode: a holder's request
// renews in the mode it holds. A grant in another mode answers a request the
// sandbox read before the release, which it then applies, so it asks again.
func (r *run[C, O]) swapLease(ctx workflow.Context, mode sandboxv1.Mode) error {
	r.sendRelease(ctx)
	deadline := workflow.Now(ctx).Add(leaseWait)
	for r.lease.GetMode() != mode {
		if err := r.requestLease(ctx, r.sandboxID, mode); err != nil {
			return err
		}
		before := r.lease
		for r.lease == before {
			if err := r.await(ctx, r.grant, deadline, "no answer to the lease request", r.granted); err != nil {
				return err
			}
		}
	}
	return nil
}

// untilRenewal waits for renewAt, or for a swap asked of it, returning a deny
// naming the leased sandbox. A run started before lostChange swaps at renewAt.
func (r *run[C, O]) untilRenewal(ctx workflow.Context, renewAt time.Time) error {
	if !r.hearsLoss {
		return workflow.Sleep(ctx, renewAt.Sub(workflow.Now(ctx)))
	}
	for workflow.Now(ctx).Before(renewAt) && r.swapTo == sandboxv1.Mode_MODE_UNSPECIFIED {
		waitCtx, stopWait := workflow.WithCancel(ctx)
		woke, err := sleep(waitCtx, renewAt.Sub(workflow.Now(ctx)), func() bool {
			return r.deny.Len() > 0 || r.swapTo != sandboxv1.Mode_MODE_UNSPECIFIED
		})
		stopWait()
		if err != nil || !woke {
			return err
		}
		var in *sandboxv1.SandboxLeaseDenyInput
		if r.deny.ReceiveAsync(&in) && in.GetSandboxId() == r.sandboxID {
			return leaseDenied(in)
		}
	}
	return nil
}

func (r *run[C, O]) requestLease(ctx workflow.Context, sandboxID string, mode sandboxv1.Mode) error {
	return sandboxv1.LeaseRequestExternal(ctx, sandboxWorkflowID(sandboxID), "", &sandboxv1.LeaseRequestInput{Requester: r.me, Mode: mode})
}

// await hands answered the channel once ch holds the sandbox's answer: a deny,
// or none by deadline, fails.
func (r *run[C, O]) await(ctx workflow.Context, ch workflow.ReceiveChannel, deadline time.Time, waited string, answered func(workflow.ReceiveChannel)) error {
	timerCtx, cancelTimer := workflow.WithCancel(ctx)
	defer cancelTimer()
	var err error
	sel := workflow.NewSelector(ctx)
	sel.AddReceive(ch, func(c workflow.ReceiveChannel, _ bool) { answered(c) })
	sel.AddReceive(r.deny, func(c workflow.ReceiveChannel, _ bool) {
		var in *sandboxv1.SandboxLeaseDenyInput
		c.ReceiveAsync(&in)
		if r.reletSleeps && in.GetSandboxId() != r.sandboxID {
			return
		}
		err = leaseDenied(in)
	})
	sel.AddFuture(workflow.NewTimer(timerCtx, deadline.Sub(workflow.Now(ctx))), func(f workflow.Future) {
		// A cancelled run's timer answers its cancellation.
		if err = f.Get(ctx, nil); err == nil {
			err = temporal.NewNonRetryableApplicationError("sandbox lease timed out: "+waited, leaseTimeoutType, nil)
		}
	})
	sel.Select(ctx)
	if r.lateGranted {
		r.lateGranted = false
		r.sendReleaseTo(ctx, r.late)
	}
	return err
}

func leaseDenied(in *sandboxv1.SandboxLeaseDenyInput) error {
	return temporal.NewNonRetryableApplicationError("sandbox lease denied: "+in.GetReason(), LeaseDeniedType, nil, LeaseDenied{Cause: in.GetCause()})
}

// granted takes a grant only from the run's own sandbox: one from a sandbox
// it released is not this lease's answer, and one a warm relet gave up on is released.
func (r *run[C, O]) granted(c workflow.ReceiveChannel) {
	var in *sandboxv1.SandboxLeaseGrantInput
	c.ReceiveAsync(&in)
	switch id := in.GetLease().GetSandboxId(); {
	case id == r.sandboxID:
		r.lease = in.GetLease()
	case r.late != "" && id == r.late:
		// A warm relet's request, granted after the run asked for a new sandbox: nobody renews it.
		r.lateGranted = true
	}
}

// sandboxWorkflowID is the Sandbox workflow's id (sandbox.proto).
func sandboxWorkflowID(sandboxID string) string {
	return "sandbox/" + sandboxID
}
