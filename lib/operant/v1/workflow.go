package operant

import (
	"cmp"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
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
	"github.com/metacensus/library-agents/lib/data"
	"github.com/metacensus/library-agents/lib/operant/v1/internal/loop"
)

const (
	// orchestratorID is the SandboxOrchestrator's fixed workflow id (sandbox.proto).
	orchestratorID = "sandboxes"
	// leaseWait outlasts the Sandbox's own creation caps, so a slow sandbox answers first.
	leaseWait = 15 * time.Minute
	// turnsPerRun bounds history before continue_as_new.
	turnsPerRun = 50
	// concludedPerRun bounds the history conclusions add: past it, a run
	// continues as new before the Agent's next turn.
	concludedPerRun = 20
	// asleepPerRun bounds a sleeper's history, which grows by its renewals.
	asleepPerRun = 24 * time.Hour
	reminder     = "Stop by calling finish or quit."
	// maxRelets, each reletBackoff later than the last.
	maxRelets    = 3
	reletBackoff = time.Minute
	gaveUp       = "The sandbox %s was lost, and %d relets found none to replace it."
	// releaseChange gates After and the release on a stop (spec Conventions).
	releaseChange  = "release-on-finish"
	reletChange    = "relet-sleeps-on-failure"
	lostChange     = "hear-lease-lost"
	oneShotChange  = "one-shot-completes"
	boundChange    = "gate-feedback-bounded"
	toolsetsChange = "toolsets"
	stagesChange   = "stages-v1"
	warmChange     = "warm-relet"
	preparedChange = "warm-needs-prepare"
	prepareChange  = "warm-prepare"
	// leaseTimeoutType fails a lease with no answer in time.
	leaseTimeoutType = "SandboxLeaseTimeout"
	// warmWait is how long a warm relet waits for its grant before it asks for a new sandbox.
	warmWait    = time.Minute
	sameSandbox = "This is the same sandbox you left: your files and working directory stand."
	newSandbox  = "This is a new sandbox: the last was released, or had closed, and what you left in it is gone."
	cutShort    = "Your sandbox closed and cut short what was running in it: "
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
	// released is the sandbox a release let go after its Prepare completed, which a warm relet asks for first.
	released string
	// leftAt is when the sandbox was released or lost, and lostLast is set where it was lost, for the line each wake logs.
	leftAt   time.Time
	lostLast bool
	warms    bool
	// warmsPrepared is set from preparedChange: a sandbox is relet warm only where its Prepare completed.
	warmsPrepared bool
	// prepareWarm is set from prepareChange: a warm relet reruns Prepare where the Operant's PrepareWarm holds.
	prepareWarm bool
	// late is a sandbox a warm relet gave up on after no grant, and lateGranted is set where it granted.
	late        string
	lateGranted bool
	// lease is nil while asleep after a release.
	lease         *sandboxv1.Lease
	releases      bool
	oneShot       bool
	reletSleeps   bool
	hearsLoss     bool
	bounds        bool
	namesToolsets bool
	// unkeep stops the renewals of the lease, where releases holds.
	unkeep workflow.CancelFunc
	lost   error
	// unwork cancels the step in flight on the lease, and lostWork is the
	// deny that cancelled it.
	unwork   workflow.CancelFunc
	lostWork error
	agent    *loop.Agent
	phase    operantv1.Phase
	inbox    inbox
	result   *operantv1.Result
	// attempt counts the attempts since the Result was last set, conclusions
	// those over the Operant's life, and concluded those of this run.
	attempt, conclusions, concluded uint32
	// standing and settled are the reviewers' findings since the Result was
	// last set, leftOut the next Result's LeftOut, and next each reviewer's
	// next finding number.
	standing, settled []*operantv1.Standing
	leftOut           []string
	next              map[string]uint32

	relets      int
	lostSandbox string

	// readWrite is set where the run's sandbox is a ReadWriteSandbox.
	readWrite bool
	// swapTo is the mode a swap waits on the lease coroutine for, unset when
	// none waits, and swapped is the failure of the last swap.
	swapTo  sandboxv1.Mode
	swapped error

	assign, grant, deny workflow.ReceiveChannel
	messages            workflow.ReceiveChannel

	// subsV1 gates every command sub-Operants add, origin is the third
	// argument, nil at a root, and scope the sub-Operants this run holds.
	subsV1 bool
	// echoesStart is a sub that echoes its Origin's start in each OperantResult.
	echoesStart bool
	// waits gates the waiting on offered sub-Operants.
	waits  bool
	origin *operantv1.Origin
	scope  *scope
	// owes holds from a start or a wake until a Result is set: an end while
	// it holds, or a cancel, tells the delegator the sub ended without one.
	owes bool
	// escalation is the Operant's own, open until the next ANSWER, INFLUENCE or MESSAGE it receives.
	escalation *operantv1.Entry
	// waiting is Working without model calls, until an entry arrives.
	waiting bool
	// broke is why a Message could not be read or a call not recorded, which ends the run at its next step.
	broke error
	// budgets gates the spend counted and the wait at zero.
	budgets bool
	spend   *operantv1.Spend
	grants  workflow.ReceiveChannel
	// funds gates, from slicesVersion, a delegator's funding of its subs and
	// a run's BudgetRequest. requests is its BudgetRequest signals, and
	// pending each sub whose request waits, in run memory alone; atZero holds
	// while the run waits on a grant itself, asked once its BudgetRequest for
	// the wait went up, and dirty once the remainder may fund a request.
	// ends is whether each funded sub is one-shot, so its Result ends it.
	funds                bool
	requests             workflow.ReceiveChannel
	pending              []request
	ends                 map[string]bool
	atZero, asked, dirty bool
	// held is a request a resumed run holds, which Spend.requested keeps until a grant or a sub's end.
	held bool
	// limits gates, from limitsVersion, the wait at the provider's spend
	// limit: limited holds from a call the provider refused at its limit until
	// the next grant, and lifts is each sub whose request the run holds as not
	// short of tokens, answered at the next grant, lifted once it arrives.
	limits, limited, lifted bool
	lifts                   []string
	// reviews gates, from reviewsVersion, counting a reviewer's calls and its wait at the limit.
	reviews bool
	// crosses is crossingChange.
	crosses bool
	// ledger is the Agent's calls the run answered, from ledgerChange; nil before it.
	ledger *operantv1.Ledger
	// modelCalls records each model call into the ledger, from modelCallsChange.
	modelCalls bool
	// resolves is grantChange; reaches is the recorded grant, nil where none.
	resolves bool
	reaches  *operantv1.Grant
	// closeNotice and idle are the definition's Close
	// and Idle as the first run recorded them, which only a run that closes
	// holds. closer is its Close signals, heard once one is taken, and
	// asleepSince is when the idle clock last started, zero while it does not run.
	closeNotice string
	idle        time.Duration
	closer      workflow.ReceiveChannel
	heard       bool
	asleepSince time.Time
	// wraps is closingChange: a closable run takes a wrap-up turn before it archives.
	wraps bool
	// revives is reviveChange: a run resumed from an archive picks its definition again.
	revives bool
	// wrapping holds while the wrap-up turn's conclusion runs.
	wrapping bool
	// deliverV1 is deliverChange; kinds is each provider of the recorded
	// grant's kinds where it holds, in the order the grant first names them.
	deliverV1 bool
	kinds     []data.Kind
	// chooses is modelChoiceChange, and moves loop.RouteMoveChange.
	chooses, moves bool
}

func (op Operant[C, O]) newRun(ctx workflow.Context, origin *operantv1.Origin) *run[C, O] {
	id := workflow.GetInfo(ctx).WorkflowExecution.ID
	r := &run[C, O]{
		op:     op,
		origin: origin,
		scope:  newScope(id, origin.GetDepth(), nil),
		owes:   true,
		// Its brief, unread, wakes a first run at once, through the timer its history records.
		phase:    operantv1.Phase_PHASE_ASLEEP,
		me:       &sandboxv1.Identity{WorkflowId: id},
		assign:   workflow.GetSignalChannel(ctx, sandboxv1.SandboxAssignSignalName),
		grant:    workflow.GetSignalChannel(ctx, sandboxv1.SandboxLeaseGrantSignalName),
		deny:     workflow.GetSignalChannel(ctx, sandboxv1.SandboxLeaseDenySignalName),
		messages: workflow.GetSignalChannel(ctx, MessageSignalName),
		grants:   workflow.GetSignalChannel(ctx, BudgetGrantSignalName),
		requests: workflow.GetSignalChannel(ctx, BudgetRequestSignalName),
		closer:   workflow.GetSignalChannel(ctx, CloseSignalName),
	}
	r.scope.results = workflow.GetSignalChannel(ctx, ResultSignalName)
	r.scope.save = r.saveSubs
	r.scope.escalate = func(ctx workflow.Context, text string) (bool, error) { return r.escalate(ctx, text, nil) }
	return r
}

// workflow takes the Charter raw, as a person's file sends it, so a run that
// cannot decode it fails as BadCharter. Resume is typed, and a worker that
// cannot decode it, one older than a field it carries among them, fails the
// run. origin is nil at a root, and absent from every history recorded before it.
func (op Operant[C, O]) workflow(ctx workflow.Context, charter converter.RawValue, resume *operantv1.Resume, origin *operantv1.Origin) (*operantv1.Result, error) {
	r := op.newRun(ctx, origin)
	if err := workflow.SetQueryHandler(ctx, GetResultQueryName, func() (*operantv1.Result, error) { return r.result, nil }); err != nil {
		return nil, err
	}
	if err := workflow.SetQueryHandler(ctx, GetVerdictsQueryName, r.verdicts); err != nil {
		return nil, err
	}
	if err := workflow.SetQueryHandler(ctx, GetStatusQueryName, r.status); err != nil {
		return nil, err
	}
	if err := workflow.SetQueryHandler(ctx, GetLedgerQueryName, r.ledgered); err != nil {
		return nil, err
	}
	if err := workflow.SetQueryHandler(ctx, GetGrantQueryName, r.grantOf); err != nil {
		return nil, err
	}
	// Read first, so every command it gates follows its marker.
	subs := workflow.GetVersion(ctx, subsChange, workflow.DefaultVersion, echoesVersion)
	r.subsV1 = subs >= 1
	r.echoesStart = subs >= echoesVersion
	if r.subsV1 {
		ctx = workflow.WithValue(ctx, scopeKey{}, r.scope)
	}
	if subs >= waitsVersion {
		r.waitOnSubs()
	}

	err := r.run(ctx, charter, resume)
	r.reportPhase(ctx, operantv1.Phase_PHASE_UNSPECIFIED)
	if err != nil && r.lost != nil {
		err = r.lost
	}
	// A run that closes ends its subs as any end does, then archives, and completes with its last Result.
	closed := errors.Is(err, errClose)
	if closed {
		err = nil
	}
	if r.subsV1 && !workflow.IsContinueAsNewError(err) {
		r.end(ctx, err)
	}
	if closed {
		err = r.archive(ctx, charter)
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
	r.scope.charter = r.charter
	r.reletSleeps = workflow.GetVersion(ctx, reletChange, workflow.DefaultVersion, 1) == 1
	r.hearsLoss = workflow.GetVersion(ctx, lostChange, workflow.DefaultVersion, 1) == 1
	r.bounds = workflow.GetVersion(ctx, boundChange, workflow.DefaultVersion, 1) == 1
	r.namesToolsets = workflow.GetVersion(ctx, toolsetsChange, workflow.DefaultVersion, 1) == 1
	r.warms = workflow.GetVersion(ctx, warmChange, workflow.DefaultVersion, 1) == 1
	r.warmsPrepared = workflow.GetVersion(ctx, preparedChange, workflow.DefaultVersion, 1) == 1
	r.prepareWarm = workflow.GetVersion(ctx, prepareChange, workflow.DefaultVersion, 1) == 1
	budgets := workflow.GetVersion(ctx, budgetChange, workflow.DefaultVersion, reviewsVersion)
	r.budgets, r.funds, r.limits = budgets >= 1, budgets >= slicesVersion && r.subsV1, budgets >= limitsVersion
	r.reviews = budgets >= reviewsVersion
	if workflow.GetVersion(ctx, ledgerChange, workflow.DefaultVersion, 1) == 1 {
		r.ledger = &operantv1.Ledger{}
	}
	r.modelCalls = workflow.GetVersion(ctx, modelCallsChange, workflow.DefaultVersion, 1) == 1
	// Read on every run, whatever the definition holds (spec Conventions).
	r.resolves = workflow.GetVersion(ctx, grantChange, workflow.DefaultVersion, 1) == 1
	r.scope.closes = workflow.GetVersion(ctx, closeChange, workflow.DefaultVersion, 1) == 1
	r.wraps = workflow.GetVersion(ctx, closingChange, workflow.DefaultVersion, 1) == 1
	r.revives = workflow.GetVersion(ctx, reviveChange, workflow.DefaultVersion, 1) == 1
	r.deliverV1 = workflow.GetVersion(ctx, deliverChange, workflow.DefaultVersion, 1) == 1
	r.chooses = workflow.GetVersion(ctx, modelChoiceChange, workflow.DefaultVersion, 1) == 1
	r.moves = workflow.GetVersion(ctx, loop.RouteMoveChange, workflow.DefaultVersion, 1) == 1
	// A copy, so grants never reach the Origin the next run starts under.
	r.spend = &operantv1.Spend{Budget: proto.CloneOf(r.origin.GetBudget())}
	if resume == nil {
		if err := r.start(ctx); err != nil {
			return err
		}
	} else {
		// No run continues as new while Concluding, which holds its stop.
		switch p := resume.GetPhase(); p {
		case operantv1.Phase_PHASE_UNSPECIFIED, operantv1.Phase_PHASE_ASLEEP:
		case operantv1.Phase_PHASE_WORKING:
			r.phase = p
		default:
			return temporal.NewNonRetryableApplicationError(fmt.Sprintf("resume: phase %v", p), "BadResume", nil)
		}
		r.lease, r.inbox, r.result, r.oneShot = resume.GetLease(), resumeInbox(resume), resume.GetResult(), resume.GetOneShot()
		c := resume.GetConcluding()
		r.attempt, r.conclusions = c.GetAttempt(), c.GetConclusions()
		r.standing, r.settled, r.leftOut, r.next = c.GetStanding(), c.GetSettled(), c.GetLeftOut(), c.GetNext()
		r.sandboxID, r.readWrite = r.lease.GetSandboxId(), resume.GetReadWrite()
		// Read first, so the Agent is bound to what its providers deliver.
		if err := r.loadGrant(resume.GetAgent()); err != nil {
			return err
		}
		if err := r.findProviders(); err != nil {
			return err
		}
		switch {
		case r.revives && resume.GetRevivedFrom() != nil:
			if err := r.revive(ctx, resume); err != nil {
				return err
			}
		case r.chooses && resume.GetAgent().GetModelChoice() != nil:
			if err := r.rechoose(ctx, resume.GetAgent()); err != nil {
				return err
			}
		}
		if err := r.newAgent(ctx, resume.GetAgent()); err != nil {
			return err
		}
		r.owes = r.result == nil || r.phase == operantv1.Phase_PHASE_WORKING
		r.escalation, r.waiting = resume.GetEscalation(), resume.GetWaiting()
		if resume.GetSpend() != nil {
			r.spend = resume.GetSpend()
			// An asleep run waits on no grant of its own: what it requested is a sub's.
			r.held = r.spend.GetRequested() && r.phase == operantv1.Phase_PHASE_ASLEEP
		}
		r.closeNotice, r.idle = resume.GetClose(), resume.GetIdle().AsDuration()
		if resume.GetAsleepSince() != nil {
			r.asleepSince = resume.GetAsleepSince().AsTime()
		}
		if err := r.loadSubs(); err != nil {
			return err
		}
		if err := r.loadLedger(); err != nil {
			return err
		}
	}
	r.reportPhase(ctx, r.phase)
	ctx = r.withGrant(ctx)
	if r.funds {
		r.ends = map[string]bool{}
		if resume != nil {
			if err := r.learnEnds(ctx); err != nil {
				return err
			}
		}
		r.scope.fund, r.scope.settle = r.reserve, r.settle
		r.scope.watches = workflow.GetVersion(ctx, terminatedChange, workflow.DefaultVersion, 1) == 1
		r.crosses = workflow.GetVersion(ctx, crossingChange, workflow.DefaultVersion, 1) == 1
		workflow.Go(ctx, r.serve)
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
	r.hearClose(ctx, cancel)
	if r.lease != nil {
		r.keep(ctx, cancel)
	}
	// Under the lease's renewals, which a slow Admit would otherwise outlast.
	if resume != nil {
		if err := r.admit(ctx); err != nil {
			return err
		}
	}

	if resume == nil {
		if err := r.setUp(ctx); !r.lostDuring(ctx, cutShort) && err != nil {
			return err
		}
	}

	if err := r.loop(ctx, cancel, raw); !errors.Is(err, errClose) {
		return err
	}
	return r.wrapUp(ctx, cancel)
}

// loop is the run's phases, until it ends or is asked to close.
func (r *run[C, O]) loop(ctx workflow.Context, cancel workflow.CancelFunc, raw converter.RawValue) error {
	var stopped *stop[O] // what Concluding judges
	slept := false
	for {
		if r.broke != nil {
			return r.broke
		}
		switch r.phase {
		case operantv1.Phase_PHASE_ASLEEP:
			if r.closeAsked() {
				return errClose
			}
			// A one-shot Operant without a lease waits for its next relet's
			// time, not for input: only a one-shot Operant completes.
			retry := r.oneShot && r.lease == nil
			if retry && r.result != nil {
				return nil
			}
			if retry && r.relets >= maxRelets {
				return r.giveUp(ctx)
			}
			wait := cmp.Or(r.op.asleep, asleepPerRun)
			if retry {
				wait = reletBackoff * time.Duration(r.relets)
			}
			woke, idled, err := r.rests(ctx, wait)
			if err != nil {
				return err
			}
			if idled || r.closeAsked() {
				return errClose
			}
			if !woke && !retry {
				return r.continueAsNew(ctx, raw)
			}
			slept, r.owes, r.asleepSince = true, true, time.Time{}
			r.setPhase(ctx, operantv1.Phase_PHASE_WORKING)

		case operantv1.Phase_PHASE_WORKING:
			if r.closeAsked() {
				return errClose
			}
			// A conclusion never continues as new: a run that has concluded enough does so here, between two.
			if r.concluded >= concludedPerRun {
				return r.continueAsNew(ctx, raw)
			}
			if r.lease == nil {
				if r.oneShot {
					r.relets++
				}
				// Read first, so a Message the relet outlasts is told from the one that woke it.
				r.read()
				if r.broke != nil {
					return r.broke
				}
				err := r.relet(ctx, cancel)
				if r.lostDuring(ctx, cutShort) {
					continue
				}
				if err != nil && (!r.reletSleeps || ctx.Err() != nil || !r.sleepsThrough(err)) {
					return err
				}
				if err != nil {
					// A run resumed Working relets again at once until it first sleeps.
					r.sleepOn(ctx, err)
					if slept {
						r.setPhase(ctx, operantv1.Phase_PHASE_ASLEEP)
					}
					continue
				}
				r.inbox.held = false
			}
			stop, err := r.work(r.working(ctx), raw)
			if !workflow.IsContinueAsNewError(err) && r.lostDuring(ctx, cutShort) {
				continue
			}
			if err != nil {
				return err
			}
			// Quit is a judgment returned to the delegator, and skips the stages, and
			// After where the Operant is not one-shot.
			if stop.quit != "" && !r.oneShot {
				if err := r.setResult(ctx, &operantv1.Result{Quit: stop.quit}); err != nil {
					return err
				}
				r.rest(ctx)
				continue
			}
			stopped = stop
			r.setPhase(ctx, operantv1.Phase_PHASE_CONCLUDING)

		case operantv1.Phase_PHASE_CONCLUDING:
			concluded, err := r.conclude(r.working(ctx), stopped)
			note := ""
			if !concluded {
				note = fmt.Sprintf(stopLost, stopped.name())
			}
			if r.lostDuring(ctx, note) {
				if concluded && r.oneShot {
					return nil
				}
				continue
			}
			if err != nil {
				return err
			}
			if !concluded {
				// Its feedback wakes the Agent at once, through the timer its history records.
				r.setPhase(ctx, operantv1.Phase_PHASE_ASLEEP)
				continue
			}
			r.rest(ctx)
			if r.oneShot {
				return nil
			}
		}
	}
}

// PhaseMetric is the gauge each Operant sets for its phase, tagged by
// PhaseWorkflowTag and PhaseTag: 1 for the phase it is in, 0 for the others,
// and 0 for all once the run ends.
const (
	PhaseMetric      = "operant_phase"
	PhaseWorkflowTag = "workflow_id"
	PhaseTag         = "phase"
)

// phases are the phases the gauge reports, in the order the enum holds them.
var phases = []operantv1.Phase{operantv1.Phase_PHASE_WORKING, operantv1.Phase_PHASE_CONCLUDING, operantv1.Phase_PHASE_ASLEEP}

// setPhase is the only assignment of the phase, and reports it. The workflow's
// metrics handler records nothing during replay, so it adds no command.
func (r *run[C, O]) setPhase(ctx workflow.Context, p operantv1.Phase) {
	r.phase = p
	r.reportPhase(ctx, p)
}

// reportPhase sets the phase gauge to 1 for in and 0 for every other phase, so
// a phase outside phases, Unspecified at a run's end, leaves all at 0.
func (r *run[C, O]) reportPhase(ctx workflow.Context, in operantv1.Phase) {
	h := workflow.GetMetricsHandler(ctx).WithTags(map[string]string{PhaseWorkflowTag: r.me.GetWorkflowId()})
	for _, p := range phases {
		v := 0.0
		if p == in {
			v = 1
		}
		h.WithTags(map[string]string{PhaseTag: strings.ToLower(strings.TrimPrefix(p.String(), "PHASE_"))}).Gauge(PhaseMetric).Update(v)
	}
}

// rest ends the work a Result was set for: the lease is released, and the run sleeps.
func (r *run[C, O]) rest(ctx workflow.Context) {
	if r.releases {
		r.release(ctx)
	}
	r.setPhase(ctx, operantv1.Phase_PHASE_ASLEEP)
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

func (r *run[C, O]) prepare(ctx workflow.Context) error {
	if r.op.Prepare == nil {
		return nil
	}
	return r.op.Prepare(r.working(ctx), r.charter, r.handle())
}

// setUp readies a new sandbox: each recorded asset staged, then Prepare,
// which may read what was placed, each a step on the lease.
func (r *run[C, O]) setUp(ctx workflow.Context) error {
	if r.stages() {
		if err := r.stage(r.working(ctx)); err != nil {
			return err
		}
	}
	return r.prepare(ctx)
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
func (r *run[C, O]) drop(ctx workflow.Context, denied error) {
	r.lostSandbox, r.leftAt, r.lostLast = r.sandboxID, workflow.Now(ctx), true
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
	r.lostWork, r.waiting = nil, false
	r.setPhase(ctx, operantv1.Phase_PHASE_ASLEEP)
	if err := r.agent.Interrupt(ctx, "not run: the sandbox closed"); err != nil {
		r.broke = err
	}
	if note != "" {
		r.leave(note + reason(lost))
	}
	return true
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
		// A failed relet's Prepare never completed, so no warm relet may take its sandbox.
		if r.warmsPrepared {
			r.released = ""
		}
	}
	r.leave("No new sandbox was ready for the input above, so it waited for your next Message: " + reason(failure))
}

// leave puts note in the inbox, held for the next Message unless one arrived.
func (r *run[C, O]) leave(note string) {
	read := len(r.inbox.entries)
	r.read()
	r.inbox.held = len(r.inbox.entries) == read
	r.inbox.add(feedbackEntry(note))
}

// reason is err's text for an Agent, and none of the provider's at its spend limit.
func reason(err error) string {
	if spendLimited(err) {
		return "it stopped"
	}
	if app := (*temporal.ApplicationError)(nil); errors.As(err, &app) {
		return app.Message()
	}
	return err.Error()
}

// logWake logs the one line a wake leaves. The release time lives in memory, so a run that continued as new
// since, or resumed without a lease, reports the wake as new and omits sinceRelease.
func logWake(ctx workflow.Context, outcome, sandbox, previous string, since time.Duration, known bool) {
	args := []any{"outcome", outcome, "sandbox", sandbox, "previous", previous}
	if known {
		args = append(args, "sinceRelease", since)
	}
	workflow.GetLogger(ctx).Info("the Operant woke", args...)
}

func (r *run[C, O]) relet(ctx workflow.Context, cancel workflow.CancelFunc) error {
	previous, since := r.released, workflow.Now(ctx).Sub(r.leftAt)
	known := !r.leftAt.IsZero()
	lost := r.lostLast
	r.leftAt, r.lostLast = time.Time{}, false
	warm, err := r.leaseReleased(ctx)
	if err != nil {
		return err
	}
	if warm {
		// Its files, Session and cursors stand, and Prepare has run; it runs again where PrepareWarm holds.
		r.keep(ctx, cancel)
		note := sameSandbox
		if r.prepareWarm && r.op.PrepareWarm {
			if err := r.prepare(ctx); err != nil {
				return err
			}
			note += " Prepare ran again."
		}
		r.inbox.entries = append([]*operantv1.Entry{feedbackEntry(note)}, r.inbox.entries...)
		logWake(ctx, "warm", r.sandboxID, previous, since, known)
		return nil
	}
	if err := r.leaseSandbox(ctx); err != nil {
		return err
	}
	r.keep(ctx, cancel)
	if err := r.setUp(ctx); err != nil {
		return err
	}
	state := r.agent.State()
	maps.DeleteFunc(state.Session, func(key string, _ *anypb.Any) bool { return !strings.HasPrefix(key, sessionPrefix) }) //workflowcheck:ignore the predicate reads only the key, so the same keys go in any order
	if err := r.newAgent(ctx, state); err != nil {
		return err
	}
	note := newSandbox
	if r.op.Prepare != nil {
		note += " Prepare ran again."
	}
	outcome := "new"
	if lost {
		outcome, previous = "lost", r.lostSandbox
	}
	logWake(ctx, outcome, r.sandboxID, previous, since, known)
	r.inbox.entries = append([]*operantv1.Entry{feedbackEntry(note)}, r.inbox.entries...)
	return nil
}

// start renders the brief, resolves the grant and, where the definition names
// a job and pins no model, chooses one, before any sandbox, so a Charter its
// template rejects, a narrowing outside Grants, a Place pick outside what the
// run holds, or a job with no route, costs none, then leases a new sandbox and
// records the Agent.
func (r *run[C, O]) start(ctx workflow.Context) error {
	def := r.op.Agent
	// Grant is an operantv1.Grant's deterministic marshal; its JSON names are
	// recorded, as spec Conventions grant-v1, close-v1 and model-choice-v1 say.
	// Job is the definition's Job.Type where it pins no model.
	type rendered struct {
		Text, Err string
		Grant     []byte        `json:"Grant,omitempty"`
		Refused   string        `json:"Refused,omitempty"`
		Close     string        `json:"Close,omitempty"`
		Idle      time.Duration `json:"Idle,omitempty"`
		Job       string        `json:"Job,omitempty"`
		Model     string        `json:"Model,omitempty"`
	}
	var brief rendered
	err := workflow.SideEffect(ctx, func(workflow.Context) any {
		text, err := def.Prompt.Render(r.charter)
		if err != nil {
			return rendered{Err: err.Error()}
		}
		out := rendered{Text: text}
		if r.chooses && def.Provider == "" {
			out.Job, out.Model = def.Job.Type, def.Model
		}
		if r.scope.closes {
			out.Close, out.Idle = r.op.Close, r.op.Idle
		}
		if !r.resolves || len(r.op.Grants) == 0 {
			return out
		}
		// A copy, so a Place that edits its Charter never reaches the run's, which replay would not edit.
		out.Grant, out.Refused = r.op.resolve(proto.Clone(r.charter).(C))
		return out
	}).Get(&brief)
	if err != nil {
		return err
	}
	r.closeNotice, r.idle = brief.Close, brief.Idle
	if brief.Err != "" {
		return temporal.NewNonRetryableApplicationError("charter: "+brief.Err, "BadCharter", nil)
	}
	if brief.Refused != "" {
		return temporal.NewNonRetryableApplicationError(brief.Refused, "BadCharter", nil)
	}
	if len(brief.Grant) > 0 {
		r.reaches = &operantv1.Grant{}
		if err := proto.Unmarshal(brief.Grant, r.reaches); err != nil {
			return err
		}
	}
	// The recorded job, never the running definition, decides whether a run chooses.
	var choice *agentv1.ModelChoice
	if brief.Job != "" {
		if choice, err = chooseModel(ctx, agent.Job{Type: brief.Job, Allow: def.Job.Allow, Data: def.Job.Data}, brief.Model); err != nil {
			return err
		}
	}
	if err := r.findProviders(); err != nil {
		return err
	}
	if err := r.admit(ctx); err != nil {
		return err
	}

	if err := r.leaseSandbox(ctx); err != nil {
		return err
	}

	// Recorded once, so a new definition's offering never reaches a run in flight; its Tools' code does (spec Conventions).
	var state *agentv1.State
	err = workflow.SideEffect(ctx, func(workflow.Context) any {
		provider, model := def.Provider, def.Model
		if choice != nil {
			provider, model = choice.GetOrder()[0].GetProvider(), choice.GetOrder()[0].GetModel()
		}
		return &agentv1.State{
			Provider:    provider,
			Model:       model,
			Tools:       &agentv1.Tools{Tools: append(r.def().Offered().GetTools(), stopTools[O](r.op.reviews())...)},
			Context:     &agentv1.Context{Messages: []*agentv1.Message{{Role: "system", Content: def.Prompt.Fixed}}},
			ModelChoice: choice,
		}
	}).Get(&state)
	if err != nil {
		return err
	}
	if err := r.newAgent(ctx, state); err != nil {
		return err
	}
	if err := r.saveGrant(); err != nil {
		return err
	}
	if r.ledger != nil {
		if err := r.recordCanaries(ctx); err != nil {
			return err
		}
	}
	r.inbox.add(&operantv1.Entry{Kind: operantv1.Kind_KIND_BRIEF, Text: brief.Text})
	return nil
}

// newAgent makes the run's Agent over state, on the lease held, which tells
// the run of each call it answers where the run keeps a ledger.
func (r *run[C, O]) newAgent(ctx workflow.Context, state *agentv1.State) error {
	a, err := loop.NewAgent(ctx, r.def(), state, r.handle(), r.guardScope)
	if err != nil {
		return err
	}
	if r.ledger != nil {
		a.OnAnswer(r.record)
	}
	r.agent = a
	return nil
}

// work runs the Agent's turns until it stops, or continues as new past the
// turn bound.
func (r *run[C, O]) work(ctx workflow.Context, raw converter.RawValue) (*stop[O], error) {
	for turns := 1; ; turns++ {
		// A run asked to close ends between two turns, whatever it waits on.
		if r.closeAsked() {
			return nil, errClose
		}
		if r.waiting && !r.wakes() {
			woke, err := sleep(ctx, cmp.Or(r.op.asleep, asleepPerRun), r.wakes)
			if err != nil {
				return nil, err
			}
			if !woke {
				return nil, r.continueAsNew(ctx, raw)
			}
		}
		r.waiting = false
		if err := r.fund(ctx, raw); err != nil {
			return nil, err
		}
		if r.closeAsked() {
			return nil, errClose
		}
		r.read()
		if r.broke != nil {
			return nil, r.broke
		}
		var input []string
		for _, e := range r.inbox.entries {
			input = append(input, render(e))
		}
		r.inbox.entries = nil
		reply, call, err := r.agent.Turn(withoutGrant(ctx), input, func(call *agentv1.ToolCall) (bool, error) {
			s, err := decodeStop[O](call)
			return s != nil, err
		})
		// Counted before any error: a reply the model returned is spent, whatever fails after it.
		if r.budgets {
			r.spend.Spent += tokens(r.agent.Used())
		}
		if merr := r.recordModelCall(); merr != nil {
			return nil, merr
		}
		if r.limits && spendLimited(err) {
			// The turn's input stays in the context, which a failed call leaves unwritten, and the call runs again once a grant lifts the wait.
			r.limited = true
			continue
		}
		if err != nil {
			return nil, err
		}
		// A turn taken on a sandbox ends a run of failed relets.
		r.relets = 0
		if len(reply.GetToolCalls()) == 0 {
			r.waiting = r.waits && (len(r.scope.owed()) > 0 || r.escalation != nil)
			if !r.waiting {
				r.inbox.add(feedbackEntry(reminder))
			}
		}
		if call != nil {
			// An unreadable Message leaves its entry unread, which refuses the stop; the next read ends the run.
			ok, why := r.done()
			stop, err := decodeStop[O](call)
			if err != nil {
				return nil, err
			}
			if owed := r.scope.owed(); ok && r.waits && stop.quit == "" && len(owed) > 0 {
				ok, why = false, fmt.Sprintf("waiting on %d sub-Operants: %s", len(owed), strings.Join(owed, ", "))
				r.waiting = true
			}
			// A decline names a standing finding and gives a reason.
			if err := r.declines(stop.declined); ok && err != nil {
				ok, why = false, err.Error()
			}
			if ok {
				r.agent.Answer(&agentv1.ToolOutput{ToolCallId: call.GetId(), Output: "{}"})
				return stop, nil
			}
			r.agent.Answer(&agentv1.ToolOutput{ToolCallId: call.GetId(), Output: why, Error: true})
		}
		if turns >= turnsPerRun {
			// Compaction of context happens here, later. Pending input waits
			// in the inbox, so the next run's first call ends on it.
			return nil, r.continueAsNew(ctx, raw)
		}
	}
}

// done reports whether a stop may leave Working, and if not, why.
func (r *run[C, O]) done() (ok bool, why string) {
	r.read()
	if r.inbox.unread() {
		return false, "input arrived: read it, then stop again"
	}
	return true, ""
}

// escalate sends text to the delegator, with payload where it is not nil. sent
// is false when there is none, or when it has ended. The escalation stays in
// Status until the next ANSWER, INFLUENCE or MESSAGE, unless it is sent while
// Concluding, which nothing waits on.
func (r *run[C, O]) escalate(ctx workflow.Context, text string, payload proto.Message) (sent bool, err error) {
	open := &operantv1.Entry{Kind: operantv1.Kind_KIND_ESCALATION, From: r.me.GetWorkflowId(), Text: text}
	if r.phase == operantv1.Phase_PHASE_CONCLUDING {
		open = nil
	}
	if !r.subsV1 || r.origin.GetDelegator() == "" {
		r.escalation = cmp.Or(open, r.escalation)
		return false, nil
	}
	in := &operantv1.MessageInput{From: r.me.GetWorkflowId(), Text: text, Kind: operantv1.Kind_KIND_ESCALATION}
	if payload != nil {
		if in.Payload, err = anypb.New(payload); err != nil {
			return false, err
		}
	}
	ended, err := signal(ctx, r.origin.GetDelegator(), MessageSignalName, in)
	if err != nil {
		return false, err
	}
	if ended {
		workflow.GetLogger(ctx).Warn("the delegator has ended and took no escalation", "delegator", r.origin.GetDelegator())
	}
	r.escalation = cmp.Or(open, r.escalation)
	return !ended, nil
}

func (r *run[C, O]) guardScope(s *agent.Session) agent.Scope {
	return agent.NewScope(r.op.Name, r.me.GetWorkflowId(), r.charter, r.lease, s)
}

func (r *run[C, O]) handle() *sandboxv1.Handle {
	return &sandboxv1.Handle{SandboxId: r.lease.GetSandboxId(), TaskQueue: r.lease.GetTaskQueue()}
}

// read moves each pending Message, then each OperantResult, into the inbox
// where the workflow decides on it, so one that lands beside an activity's
// result is never late.
func (r *run[C, O]) read() {
	r.readMessages()
	r.scope.drain()
}

func (r *run[C, O]) readMessages() {
	var in *operantv1.MessageInput
	for r.broke == nil && r.messages.ReceiveAsync(&in) {
		entry, err := r.received(in)
		r.inbox.add(entry)
		r.broke = err
	}
}

// waitOnSubs makes the run wait on its offered subs, whose Results reach its
// inbox after every Message pending.
func (r *run[C, O]) waitOnSubs() {
	r.waits = true
	r.scope.read = r.readMessages
	r.scope.inbox = func(e *operantv1.Entry) { r.inbox.add(e) }
}

// wakes holds once an entry is unread or a Message is pending, an offered
// sub's Result read in where the run waits on its subs, or a closable run is asked to close.
func (r *run[C, O]) wakes() bool {
	if r.messages.Len() > 0 {
		return true
	}
	if r.waits {
		r.scope.drain()
	}
	return r.inbox.unread() || r.closeAsked()
}

// received is the entry a Message leaves. It keeps its kind only where the
// sender fits: ANSWER and INFLUENCE from the Origin's delegator, ESCALATION
// from a sub not closed, which then holds an escalation. Anything else is
// read as MESSAGE, with from as sent, since from is a claim.
func (r *run[C, O]) received(in *operantv1.MessageInput) (*operantv1.Entry, error) {
	kind, err := operantv1.Kind_KIND_MESSAGE, error(nil)
	switch from := in.GetFrom(); in.GetKind() {
	case operantv1.Kind_KIND_ANSWER, operantv1.Kind_KIND_INFLUENCE:
		if from != "" && from == r.origin.GetDelegator() {
			kind = in.GetKind()
		}
	case operantv1.Kind_KIND_ESCALATION:
		if sub := r.scope.subs[from]; sub != nil && !sub.GetClosed() {
			kind, sub.Escalated = in.GetKind(), true
			err = r.scope.save()
		}
	}
	if kind != operantv1.Kind_KIND_ESCALATION {
		r.escalation = nil
	}
	return &operantv1.Entry{Kind: kind, From: in.GetFrom(), Text: in.GetText(), Payload: in.GetPayload()}, err
}

// continueAsNew reads pending messages first, or they are dropped. A grant
// in flight is dropped: the next run's renewal is due at once. A run asked to
// close returns errClose instead.
func (r *run[C, O]) continueAsNew(ctx workflow.Context, raw converter.RawValue) error {
	if r.read(); r.broke != nil {
		return r.broke
	}
	// A Close pending is never dropped: the run closes in place of continuing as new.
	if r.closeAsked() {
		return errClose
	}
	r.readGrants(ctx)
	// Raw too: the SDK sends only the raw values of arguments that mix both.
	resume, err := converter.GetDefaultDataConverter().ToPayload(r.resume())
	if err != nil {
		return err
	}
	args := []any{raw, converter.NewRawValue(resume)}
	if r.origin != nil {
		origin, err := converter.GetDefaultDataConverter().ToPayload(r.origin)
		if err != nil {
			return err
		}
		args = append(args, converter.NewRawValue(origin))
	}
	return workflow.NewContinueAsNewError(ctx, r.op.Name, args...)
}

// ledgered is the run's Ledger, empty where it keeps none.
func (r *run[C, O]) ledgered() (*operantv1.Ledger, error) {
	if r.ledger == nil {
		return &operantv1.Ledger{}, nil
	}
	return r.ledger, nil
}

// verdicts is the Agent's recorded Verdicts.
func (r *run[C, O]) verdicts() (*agentv1.Verdicts, error) {
	if r.agent == nil {
		return &agentv1.Verdicts{}, nil
	}
	return &agentv1.Verdicts{Verdicts: r.agent.State().GetVerdicts()}, nil
}

func (r *run[C, O]) status() (*operantv1.Status, error) {
	st := &operantv1.Status{Phase: r.phase, Waiting: r.waiting, Delegator: r.origin.GetDelegator(), Result: r.result, Subs: &operantv1.Subs{Subs: r.scope.subs}, Escalation: r.escalation, Spend: r.recordedSpend()}
	// The Agent's state holds the ref of its latest call; a query reads state only, never the store.
	if r.agent != nil {
		st.Transcript = r.agent.State().GetTranscript()
	}
	return st, nil
}

// recordedSpend is the run's Spend, unset in a run before budget-v1.
func (r *run[C, O]) recordedSpend() *operantv1.Spend {
	if !r.budgets {
		return nil
	}
	return r.spend
}

// report signals the delegator, where the Origin names one. A signal it can
// no longer take, for it has ended, is logged and dropped.
func (r *run[C, O]) report(ctx workflow.Context, result *operantv1.Result, failed string) {
	r.send(ctx, &operantv1.OperantResult{Result: result, Failed: failed})
}

// send signals the delegator in, which it makes the run's own: who sent it,
// what the run has spent, and the start it echoes.
func (r *run[C, O]) send(ctx workflow.Context, in *operantv1.OperantResult) {
	if !r.subsV1 || r.origin.GetDelegator() == "" {
		return
	}
	ctx, _ = workflow.NewDisconnectedContext(ctx)
	in.From, in.Spent = r.me.GetWorkflowId(), r.recordedSpend().GetSpent()+r.recordedSpend().GetReserved()
	if r.echoesStart {
		in.Start = r.origin.GetStart()
	}
	if err := workflow.SignalExternalWorkflow(ctx, r.origin.GetDelegator(), "", ResultSignalName, in).Get(ctx, nil); err != nil {
		workflow.GetLogger(ctx).Warn("the delegator took no OperantResult", "delegator", r.origin.GetDelegator(), "error", err)
	}
}

// end is the last step of any end but continue-as-new, before the lease's
// release: each sub not closed is request-cancelled, then the delegator is
// told of a cancel, asleep or working, or of a failure with no Result for it.
func (r *run[C, O]) end(ctx workflow.Context, err error) {
	ctx, _ = workflow.NewDisconnectedContext(ctx)
	r.scope.close(ctx)
	switch {
	case temporal.IsCanceledError(err):
		r.report(ctx, nil, "cancelled")
	case r.owes && err != nil:
		r.report(ctx, nil, reason(err))
	}
}

func (r *run[C, O]) loadSubs() error {
	subs := &operantv1.Subs{}
	if held := r.agent.State().GetSession()[SubsKey]; held != nil {
		if err := held.UnmarshalTo(subs); err != nil {
			return err
		}
	}
	if subs.GetSubs() != nil {
		r.scope.subs = subs.GetSubs()
	}
	return nil
}

// saveSubs writes Subs to the Agent's Session, under SubsKey.
func (r *run[C, O]) saveSubs() error {
	held := &anypb.Any{}
	if err := anypb.MarshalFrom(held, &operantv1.Subs{Subs: r.scope.subs}, proto.MarshalOptions{Deterministic: true}); err != nil {
		return err
	}
	r.agent.State().Session[SubsKey] = held
	return nil
}
