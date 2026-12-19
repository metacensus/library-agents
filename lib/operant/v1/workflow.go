package operant

import (
	"cmp"
	"errors"
	"fmt"
	"slices"
	"time"

	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"

	agentv1 "github.com/metacensus/library-agents/gen/agent/v1"
	operantv1 "github.com/metacensus/library-agents/gen/operant/v1"
	sandboxv1 "github.com/metacensus/library-agents/gen/sandbox/v1"
	agent "github.com/metacensus/library-agents/lib/agent/v1"
	"github.com/metacensus/library-agents/lib/operant/v1/internal/loop"
)

const (
	// orchestratorID is the SandboxOrchestrator's fixed workflow id (sandbox.proto).
	orchestratorID = "sandboxes"
	// leaseWait outlasts the Sandbox's own creation caps, so a slow sandbox answers first.
	leaseWait = 15 * time.Minute
	// turnsPerRun bounds history before continue_as_new.
	turnsPerRun = 50
	// asleepPerRun bounds a sleeper's history, which grows by its renewals.
	asleepPerRun = 24 * time.Hour
	reminder     = "Stop by calling finish or quit."
	// maxRelets, each reletBackoff later than the last.
	maxRelets    = 3
	reletBackoff = time.Minute
	gaveUp       = "The sandbox %s was lost, and %d relets found none to replace it."
	// releaseChange gates After and the release on a stop (spec Conventions).
	releaseChange = "release-on-finish"
	reletChange   = "relet-sleeps-on-failure"
	lostChange    = "hear-lease-lost"
	oneShotChange = "one-shot-completes"
	boundChange   = "gate-feedback-bounded"
	// toolsetsChange names the version and the marker each Request's toolsets share.
	toolsetsChange = "toolsets"
	// leaseTimeoutType fails a lease with no answer in time.
	leaseTimeoutType = "SandboxLeaseTimeout"
	cutShort         = "Your sandbox closed and cut short what was running in it: "
	// stopLost takes the stop tool's name.
	stopLost = "Your sandbox closed during your %[1]s, so the %[1]s was not taken; make it again: "
)

// sleepCauses are the denies a later relet may not meet.
var sleepCauses = []sandboxv1.DenyCause{
	sandboxv1.DenyCause_DENY_CAUSE_LEASED, sandboxv1.DenyCause_DENY_CAUSE_SANDBOX_CLOSED, sandboxv1.DenyCause_DENY_CAUSE_START_FAILED,
}

type run[C, O proto.Message] struct {
	op      Operant[C, O]
	charter C
	me      *sandboxv1.Identity
	// sandboxID is set once assigned, so an end before the grant releases too.
	sandboxID string
	// lease is nil while asleep after a release.
	lease       *sandboxv1.Lease
	releases    bool
	oneShot     bool
	reletSleeps bool
	hearsLoss   bool
	bounds      bool
	// namesToolsets sends the Def's toolset names with each Request.
	namesToolsets bool
	// unkeep stops the renewals of the lease, where releases holds.
	unkeep workflow.CancelFunc
	lost   error
	// unwork cancels the step in flight on the lease, and lostWork is the
	// deny that cancelled it.
	unwork   workflow.CancelFunc
	lostWork error
	agent    *loop.Agent
	inbox    []string
	result   *operantv1.Result
	running  bool
	held     bool

	relets      int
	lostSandbox string

	assign, grant, deny workflow.ReceiveChannel
	messages            workflow.ReceiveChannel
}

// workflow takes the Charter raw, as a person's file sends it, so a run that
// cannot decode it fails as BadCharter. Resume is typed, and a worker that
// cannot decode it, one older than a field it carries among them, fails the run.
func (op Operant[C, O]) workflow(ctx workflow.Context, charter converter.RawValue, resume *operantv1.Resume) (*operantv1.Result, error) {
	r := &run[C, O]{
		op:       op,
		me:       &sandboxv1.Identity{WorkflowId: workflow.GetInfo(ctx).WorkflowExecution.ID},
		assign:   workflow.GetSignalChannel(ctx, sandboxv1.SandboxAssignSignalName),
		grant:    workflow.GetSignalChannel(ctx, sandboxv1.SandboxLeaseGrantSignalName),
		deny:     workflow.GetSignalChannel(ctx, sandboxv1.SandboxLeaseDenySignalName),
		messages: workflow.GetSignalChannel(ctx, MessageSignalName),
	}
	if err := workflow.SetQueryHandler(ctx, GetResultQueryName, func() (*operantv1.Result, error) { return r.result, nil }); err != nil {
		return nil, err
	}

	err := r.run(ctx, charter, resume)
	if err != nil && r.lost != nil {
		err = r.lost
	}
	if r.sandboxID != "" && !workflow.IsContinueAsNewError(err) {
		r.sendRelease(ctx)
	}
	if err != nil {
		return nil, err
	}
	return r.result, nil
}

func (r *run[C, O]) run(ctx workflow.Context, raw converter.RawValue, resume *operantv1.Resume) error {
	if err := converter.GetDefaultDataConverter().FromPayload(raw.Payload(), &r.charter); err != nil {
		return temporal.NewNonRetryableApplicationError(fmt.Sprintf("charter: %v", err), "BadCharter", nil)
	}
	r.reletSleeps = workflow.GetVersion(ctx, reletChange, workflow.DefaultVersion, 1) == 1
	r.hearsLoss = workflow.GetVersion(ctx, lostChange, workflow.DefaultVersion, 1) == 1
	r.bounds = workflow.GetVersion(ctx, boundChange, workflow.DefaultVersion, 1) == 1
	r.namesToolsets = workflow.GetVersion(ctx, toolsetsChange, workflow.DefaultVersion, 1) == 1
	if resume == nil {
		if err := r.start(ctx); err != nil {
			return err
		}
	} else {
		r.lease, r.inbox, r.held, r.result, r.running, r.oneShot = resume.GetLease(), resume.GetInbox(), resume.GetHeld(), resume.GetResult(), resume.GetRunning(), resume.GetOneShot()
		r.sandboxID = r.lease.GetSandboxId()
		r.agent = loop.NewAgent(r.op.Agent, resume.GetAgent(), r.handle())
	}

	r.releases = workflow.GetVersion(ctx, releaseChange, workflow.DefaultVersion, 1) == 1
	// Recorded once, so a later definition never reaches a run in flight or retained.
	if resume == nil && workflow.GetVersion(ctx, oneShotChange, workflow.DefaultVersion, 1) == 1 {
		// An older worker cannot replay this marker (spec Conventions).
		same := func(a, b any) bool { return a == b }
		if err := workflow.MutableSideEffect(ctx, oneShotChange, func(workflow.Context) any { return r.op.OneShot }, same).Get(&r.oneShot); err != nil {
			return err
		}
	}

	ctx, cancel := workflow.WithCancel(ctx)
	defer cancel()
	if r.lease != nil {
		r.keep(ctx, cancel)
	}

	if resume == nil {
		if err := r.prepare(ctx); !r.lostDuring(ctx, cutShort) && err != nil {
			return err
		}
	}

	for {
		retry := r.oneShot && r.lease == nil
		if retry && r.result != nil {
			return nil
		}
		// Asleep until input is unread, or a one-shot Operant without a lease
		// until its next relet is due: only a one-shot Operant completes.
		if !r.running {
			if retry && r.relets >= maxRelets {
				r.giveUp(ctx)
				return nil
			}
			wait := cmp.Or(r.op.asleep, asleepPerRun)
			if retry {
				wait = reletBackoff * time.Duration(r.relets)
			}
			woke, err := sleep(ctx, wait, func() bool { return len(r.inbox) > 0 && !r.held || r.messages.Len() > 0 })
			if err != nil {
				return err
			}
			if !woke && !retry {
				return r.continueAsNew(ctx, raw)
			}
		}
		if r.lease == nil {
			if r.oneShot {
				r.relets++
			}
			// Read first, so a Message the relet outlasts is told from the one that woke it.
			r.read()
			err := r.relet(ctx, cancel)
			if r.lostDuring(ctx, cutShort) {
				continue
			}
			if err != nil && (!r.reletSleeps || ctx.Err() != nil || !r.sleepsThrough(err)) {
				return err
			}
			if err != nil {
				r.sleepOn(ctx, err)
				continue
			}
			r.held = false
		}
		r.running = true
		stop, err := r.work(r.working(ctx), raw)
		if !workflow.IsContinueAsNewError(err) && r.lostDuring(ctx, cutShort) {
			continue
		}
		if err != nil {
			return err
		}
		r.running = false

		// Quit is a judgment returned to the delegator, and skips the gates, and
		// After where the Operant is not one-shot.
		if stop.quit != "" && !r.oneShot {
			r.result = &operantv1.Result{Quit: stop.quit}
		} else {
			set, err := r.finish(r.working(ctx), stop)
			note := ""
			if !set {
				note = fmt.Sprintf(stopLost, stop.name())
			}
			if r.lostDuring(ctx, note) {
				if set && r.oneShot {
					return nil
				}
				continue
			}
			if err != nil {
				return err
			}
			if !set {
				continue
			}
		}
		if r.releases {
			r.release(ctx)
		}
		if r.oneShot {
			return nil
		}
	}
}

// giveUp ends a one-shot run whose relets ran out as if its Agent had quit.
// After runs with no sandbox, and whatever error it returns, the run ends.
func (r *run[C, O]) giveUp(ctx workflow.Context) {
	r.result = &operantv1.Result{Quit: fmt.Sprintf(gaveUp, r.lostSandbox, maxRelets)}
	if r.op.After == nil {
		return
	}
	if err := r.op.After(ctx, r.charter, &Result[O]{Quit: r.result.GetQuit()}, r.handle()); err != nil {
		workflow.GetLogger(ctx).Error("After failed on a quit with no sandbox", "error", err)
	}
}

// sleep is workflow.AwaitWithTimeout without its leading yield, so command order, and with it replay of recorded histories, does not depend on the SDK.
func sleep(ctx workflow.Context, d time.Duration, wake func() bool) (bool, error) {
	timer := workflow.NewTimerWithOptions(ctx, d, workflow.TimerOptions{Summary: "AwaitWithTimeout"})
	if err := workflow.Await(ctx, func() bool { return wake() || timer.IsReady() }); err != nil {
		return false, err
	}
	if wake() {
		return true, nil
	}
	return false, ctx.Err()
}

// finish sets the Result once a finish's gates pass and, where it runs,
// After returns nil; otherwise their feedback waits in the inbox.
func (r *run[C, O]) finish(ctx workflow.Context, stop *stop[O]) (set bool, err error) {
	result := &operantv1.Result{Quit: stop.quit}
	if stop.quit == "" {
		failures, err := r.gates(ctx)
		if err != nil {
			return false, err
		}
		if len(failures) > 0 {
			r.inbox = append(r.inbox, failures...)
			return false, nil
		}
		// [] names none; nil keeps the last Result's.
		artifacts := stop.artifacts
		if artifacts == nil {
			artifacts = r.result.GetArtifacts()
		}
		output := &anypb.Any{}
		if err := anypb.MarshalFrom(output, stop.output, proto.MarshalOptions{Deterministic: true}); err != nil {
			return false, err
		}
		// LeftOut is the judge's, so empty until one runs.
		result = &operantv1.Result{Output: output, Artifacts: artifacts}
	}
	if r.releases && r.op.After != nil {
		err := r.op.After(ctx, r.charter, &Result[O]{Output: stop.output, Quit: stop.quit, Artifacts: result.GetArtifacts()}, r.handle())
		// A quit stands even when refused: the Agent could only quit again.
		var app *temporal.ApplicationError
		refused := errors.As(err, &app) && app.NonRetryable()
		if refused && stop.quit == "" {
			r.inbox = append(r.inbox, "Your finish was refused:\n"+app.Message())
			return false, nil
		}
		if err != nil && !refused {
			return false, err
		}
	}
	r.result = result
	return true, nil
}

func (r *run[C, O]) prepare(ctx workflow.Context) error {
	if r.op.Prepare == nil {
		return nil
	}
	return r.op.Prepare(r.working(ctx), r.charter, r.handle())
}

// working is ctx for a step on the lease, cancelled if the lease is lost.
func (r *run[C, O]) working(ctx workflow.Context) workflow.Context {
	if !r.hearsLoss {
		return ctx
	}
	ctx, r.unwork = workflow.WithCancel(ctx)
	return ctx
}

// drop lets a lost lease go, cancelling the step in flight on it.
func (r *run[C, O]) drop(denied error) {
	r.lostSandbox = r.sandboxID
	r.lease, r.sandboxID = nil, ""
	if r.unwork != nil {
		r.lostWork = denied
		r.unwork()
	}
}

// lostDuring ends a step on the lease. Where the lease was lost during it,
// the Agent's calls left unanswered are answered as interrupted, and the run
// sleeps, note and the loss left for the next Message unless note is empty.
func (r *run[C, O]) lostDuring(ctx workflow.Context, note string) bool {
	r.unwork = nil
	lost := r.lostWork
	if lost == nil || ctx.Err() != nil {
		return false
	}
	r.lostWork, r.running = nil, false
	r.agent.Interrupt("not run: the sandbox closed")
	if note != "" {
		r.leave(note + reason(lost))
	}
	return true
}

func (r *run[C, O]) release(ctx workflow.Context) {
	if r.unkeep != nil {
		r.unkeep()
	}
	r.sendRelease(ctx)
	r.sandboxID, r.lease = "", nil
}

// A sandbox that is gone holds nothing to release, and one that never granted
// ignores it.
func (r *run[C, O]) sendRelease(ctx workflow.Context) {
	ctx, _ = workflow.NewDisconnectedContext(ctx)
	_ = sandboxv1.LeaseReleaseExternal(ctx, sandboxWorkflowID(r.sandboxID), "", &sandboxv1.LeaseReleaseInput{Requester: r.me})
}

// sleepsThrough holds for a relet failing where the next may not: Prepare,
// once granted; no grant in time, once assigned; or a deny of a sleepCause.
func (r *run[C, O]) sleepsThrough(err error) bool {
	if r.lease != nil {
		return true
	}
	var app *temporal.ApplicationError
	if r.sandboxID == "" || !errors.As(err, &app) {
		return false
	}
	var denied LeaseDenied
	return app.Type() == leaseTimeoutType ||
		app.Type() == LeaseDeniedType && app.Details(&denied) == nil && slices.Contains(sleepCauses, denied.Cause)
}

// sleepOn leaves a failed relet's failure for the next Message, which retries;
// one that arrived during the relet retries at once.
func (r *run[C, O]) sleepOn(ctx workflow.Context, failure error) {
	if r.sandboxID != "" {
		r.release(ctx)
	}
	r.leave("No new sandbox was ready for the input above, so it waited for your next Message: " + reason(failure))
}

// leave puts note in the inbox, held for the next Message unless one arrived.
func (r *run[C, O]) leave(note string) {
	read := len(r.inbox)
	r.read()
	r.held = len(r.inbox) == read
	r.inbox = append(r.inbox, note)
}

func reason(err error) string {
	if app := (*temporal.ApplicationError)(nil); errors.As(err, &app) {
		return app.Message()
	}
	return err.Error()
}

func (r *run[C, O]) relet(ctx workflow.Context, cancel workflow.CancelFunc) error {
	if err := r.leaseSandbox(ctx); err != nil {
		return err
	}
	r.keep(ctx, cancel)
	if err := r.prepare(ctx); err != nil {
		return err
	}
	state := r.agent.State()
	state.Session = nil
	r.agent = loop.NewAgent(r.op.Agent, state, r.handle())
	note := "This is a new sandbox: the last was released, and what you left in it is gone."
	if r.op.Prepare != nil {
		note += " Its preparation has run again."
	}
	r.inbox = append([]string{note}, r.inbox...)
	return nil
}

// start renders the brief before any sandbox, so a Charter its template
// rejects costs none, then leases a new sandbox and records the Agent.
func (r *run[C, O]) start(ctx workflow.Context) error {
	def := r.op.Agent
	type rendered struct{ Text, Err string }
	var brief rendered
	err := workflow.SideEffect(ctx, func(workflow.Context) any {
		text, err := def.Prompt.Render(r.charter)
		if err != nil {
			return rendered{Err: err.Error()}
		}
		return rendered{Text: text}
	}).Get(&brief)
	if err != nil {
		return err
	}
	if brief.Err != "" {
		return temporal.NewNonRetryableApplicationError("charter: "+brief.Err, "BadCharter", nil)
	}

	if err := r.leaseSandbox(ctx); err != nil {
		return err
	}

	// Recorded once, so a new definition's offering never reaches a run in flight; its Tools' code does (spec Conventions).
	var state *agentv1.State
	err = workflow.SideEffect(ctx, func(workflow.Context) any {
		return &agentv1.State{
			Provider: def.Provider,
			Model:    def.Model,
			Tools:    &agentv1.Tools{Tools: append(def.Offered().GetTools(), stopTools[O]()...)},
			Context:  &agentv1.Context{Messages: []*agentv1.Message{{Role: "system", Content: def.Prompt.Fixed}}},
		}
	}).Get(&state)
	if err != nil {
		return err
	}
	r.agent = loop.NewAgent(def, state, r.handle())
	r.inbox = []string{brief.Text}
	return nil
}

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
	request := &sandboxv1.RequestInput{Requester: r.me, TypeName: r.op.Agent.Sandbox}
	if r.namesToolsets {
		// An older worker cannot replay this marker (spec Conventions).
		same := func(a, b any) bool { return slices.Equal(a.([]string), b.([]string)) }
		if err := workflow.MutableSideEffect(ctx, toolsetsChange, func(workflow.Context) any { return toolsetNames(r.op.Agent) }, same).Get(&request.Toolsets); err != nil {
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

func toolsetNames(def agent.Def) []string {
	names := make([]string, len(def.Tools))
	for i, set := range def.Tools {
		names[i] = set.Name
	}
	return names
}

// work runs the Agent's turns until it stops, or continues as new past the
// turn bound.
func (r *run[C, O]) work(ctx workflow.Context, raw converter.RawValue) (*stop[O], error) {
	var input []string
	for turns := 1; ; turns++ {
		r.read()
		input, r.inbox = append(input, r.inbox...), nil
		reply, call, err := r.agent.Turn(ctx, input, func(call *agentv1.ToolCall) (bool, error) {
			s, err := decodeStop[O](call)
			return s != nil, err
		})
		if err != nil {
			return nil, err
		}
		// A turn taken on a sandbox ends a run of failed relets.
		r.relets = 0
		input = nil
		if len(reply.GetToolCalls()) == 0 {
			input = []string{reminder}
		}
		if call != nil {
			r.read()
			if len(r.inbox) == 0 {
				r.agent.Answer(&agentv1.ToolOutput{ToolCallId: call.GetId(), Output: "{}"})
				return decodeStop[O](call)
			}
			r.agent.Answer(&agentv1.ToolOutput{ToolCallId: call.GetId(), Output: "input arrived: read it, then stop again", Error: true})
		}
		if turns >= turnsPerRun {
			// Compaction of context happens here, later. Pending input waits
			// in the inbox, so the next run's first call ends on it.
			r.inbox = append(input, r.inbox...)
			return nil, r.continueAsNew(ctx, raw)
		}
	}
}

// gates runs every gate at once, and answers each failure's feedback.
func (r *run[C, O]) gates(ctx workflow.Context) ([]string, error) {
	feedback := make([]string, len(r.op.Gates))
	var failed error
	wg := workflow.NewWaitGroup(ctx)
	for i, g := range r.op.Gates {
		wg.Add(1)
		workflow.Go(ctx, func(ctx workflow.Context) {
			defer wg.Done()
			var err error
			if feedback[i], err = g.run(ctx, r.charter, r.handle(), r.bounds); err != nil && failed == nil {
				failed = err
			}
		})
	}
	wg.Wait(ctx)
	if failed != nil {
		return nil, failed
	}
	return slices.DeleteFunc(feedback, func(f string) bool { return f == "" }), nil
}

func (r *run[C, O]) handle() *sandboxv1.Handle {
	return &sandboxv1.Handle{SandboxId: r.lease.GetSandboxId(), TaskQueue: r.lease.GetTaskQueue()}
}

// read moves each pending Message into the inbox where the workflow decides
// on it, so one that lands beside an activity's result is never late.
func (r *run[C, O]) read() {
	var in *operantv1.MessageInput
	for r.messages.ReceiveAsync(&in) {
		r.inbox = append(r.inbox, fmt.Sprintf("Message from %s:\n%s", in.GetFrom(), in.GetText()))
	}
}

// continueAsNew reads pending messages first, or they are dropped. A grant
// in flight is dropped: the next run's renewal is due at once.
func (r *run[C, O]) continueAsNew(ctx workflow.Context, raw converter.RawValue) error {
	r.read()
	// Raw too: the SDK sends only the raw values of arguments that mix both.
	resume, err := converter.GetDefaultDataConverter().ToPayload(&operantv1.Resume{
		Agent: r.agent.State(), Inbox: r.inbox, Lease: r.lease, Result: r.result, Running: r.running, Held: r.held, OneShot: r.oneShot,
	})
	if err != nil {
		return err
	}
	return workflow.NewContinueAsNewError(ctx, r.op.Name, raw, converter.NewRawValue(resume))
}

// A run started before releaseChange renews on ctx, as its history records.
func (r *run[C, O]) keep(ctx workflow.Context, cancel workflow.CancelFunc) {
	if r.releases {
		ctx, r.unkeep = workflow.WithCancel(ctx)
	}
	workflow.Go(ctx, func(ctx workflow.Context) {
		err := r.renew(ctx)
		switch {
		case ctx.Err() != nil:
		case r.hearsLoss:
			r.drop(err)
		default:
			r.lost = err
			cancel()
		}
	})
}

func (r *run[C, O]) renew(ctx workflow.Context) error {
	for {
		renewBefore := r.lease.GetRenewBefore().AsDuration()
		if err := r.untilRenewal(ctx, r.lease.GetExpiry().AsTime().Add(-renewBefore)); err != nil {
			return err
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

// untilRenewal waits for renewAt, returning a deny naming the leased sandbox.
func (r *run[C, O]) untilRenewal(ctx workflow.Context, renewAt time.Time) error {
	if !r.hearsLoss {
		return workflow.Sleep(ctx, renewAt.Sub(workflow.Now(ctx)))
	}
	for workflow.Now(ctx).Before(renewAt) {
		waitCtx, stopWait := workflow.WithCancel(ctx)
		woke, err := sleep(waitCtx, renewAt.Sub(workflow.Now(ctx)), func() bool { return r.deny.Len() > 0 })
		stopWait()
		if err != nil || !woke {
			return err
		}
		var in *sandboxv1.SandboxLeaseDenyInput
		r.deny.ReceiveAsync(&in)
		if in.GetSandboxId() == r.sandboxID {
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
	return err
}

func leaseDenied(in *sandboxv1.SandboxLeaseDenyInput) error {
	return temporal.NewNonRetryableApplicationError("sandbox lease denied: "+in.GetReason(), LeaseDeniedType, nil, LeaseDenied{Cause: in.GetCause()})
}

func (r *run[C, O]) granted(c workflow.ReceiveChannel) {
	var in *sandboxv1.SandboxLeaseGrantInput
	c.ReceiveAsync(&in)
	if in.GetLease().GetSandboxId() == r.sandboxID {
		r.lease = in.GetLease()
	}
}

// sandboxWorkflowID is the Sandbox workflow's id (sandbox.proto).
func sandboxWorkflowID(sandboxID string) string {
	return "sandbox/" + sandboxID
}
