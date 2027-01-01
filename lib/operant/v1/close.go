package operant

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"net/url"
	"slices"
	"strings"
	"time"

	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	agentv1 "github.com/metacensus/library-agents/gen/agent/v1"
	operantv1 "github.com/metacensus/library-agents/gen/operant/v1"
	transcript "github.com/metacensus/library-agents/lib/transcript/v1"
)

const (
	// CloseSignalName takes no input: it asks an Operant to close (spec Closing).
	CloseSignalName = "Close"
	// closeChange gates every command a close adds (spec Conventions).
	closeChange = "close-v1"
	// closingChange gates the wrap-up turn a closed run takes before it archives (spec Closing).
	closingChange = "closing-v1"
	// archiveTime is the layout of an archive record's key: UTC at a fixed
	// width, so keys sort in time order.
	archiveTime = "2006-01-02T15:04:05.000000000Z"
)

// errClose ends a run that closes: its workflow archives it in place of
// failing or continuing as new, and completes with its last Result.
var errClose = errors.New("the Operant closed")

// Close asks the Operant id to wrap up, archive and end. One whose definition
// sets neither Close nor Idle ends as a cancel ends it.
func Close(ctx context.Context, c client.Client, id string) error {
	return c.SignalWorkflow(ctx, id, "", CloseSignalName, nil)
}

// ArchiveKey is where an Operant's archive record of archivedAt is kept in the
// transcript store, beside its transcripts: the workflow ID escaped into one
// segment, as a transcript's is, then archive, then the time, so the records
// of one ID list in time order under one prefix.
func ArchiveKey(workflowID string, archivedAt time.Time) string {
	return archivePrefix(workflowID) + archivedAt.UTC().Format(archiveTime)
}

// archivePrefix is what the archive keys of one workflow ID share.
func archivePrefix(workflowID string) string {
	return url.PathEscape(workflowID) + "/archive/"
}

type archives struct{ store transcript.Store }

// RegisterActivities registers the activity an Operant that closes writes its
// archive record through, over store, which the operant worker alone writes.
func RegisterActivities(w worker.Worker, store transcript.Store) {
	operantv1.RegisterArchivesActivities(w, archives{store})
}

func (a archives) WriteArchive(ctx context.Context, in *operantv1.Archive) (*operantv1.WriteArchiveOutput, error) {
	data, err := proto.MarshalOptions{Deterministic: true}.Marshal(in)
	if err != nil {
		return nil, err
	}
	key := ArchiveKey(activity.GetInfo(ctx).WorkflowExecution.ID, in.GetArchivedAt().AsTime())
	if err := a.store.Put(ctx, key, data); err != nil {
		return nil, err
	}
	return &operantv1.WriteArchiveOutput{Key: key}, nil
}

// closable holds for a run whose definition recorded a Close or an Idle,
// which a Close signal and the idle clock archive. Any other run ends on a
// Close as a cancel ends it.
func (r *run[C, O]) closable() bool {
	return r.closeNotice != "" || r.idle > 0
}

// closeAsked reports whether a closable run has been asked to close, taking the
// first Close pending: a second is dropped.
func (r *run[C, O]) closeAsked() bool {
	if !r.heard && r.closable() && r.closer.ReceiveAsync(nil) {
		r.heard = true
	}
	return r.heard
}

// hearClose ends a run that is not closable, as a cancel does, on its first Close.
func (r *run[C, O]) hearClose(ctx workflow.Context, cancel workflow.CancelFunc) {
	if r.closable() {
		return
	}
	workflow.Go(ctx, func(ctx workflow.Context) {
		if workflow.Await(ctx, func() bool { return r.closer.Len() > 0 }) != nil {
			return
		}
		r.closer.ReceiveAsync(nil)
		cancel()
	})
}

// wrapUp takes the one turn a closed run makes before it archives (spec Closing).
func (r *run[C, O]) wrapUp(ctx workflow.Context, cancel workflow.CancelFunc) error {
	if !r.wraps || !r.closable() {
		return errClose
	}
	if r.budgets {
		r.readGrants(ctx)
		if !r.ready() {
			return errClose
		}
	}
	if err := r.closingTurn(ctx, cancel); err != nil && ctx.Err() != nil {
		return err
	} else if err != nil {
		workflow.GetLogger(ctx).Warn("the Operant took no wrap-up turn", "error", err)
	}
	r.setPhase(ctx, operantv1.Phase_PHASE_ASLEEP)
	return errClose
}

// closingTurn leases a sandbox where the run holds none, then makes the one
// model call. The inbox is the Agent's only once the call is made.
func (r *run[C, O]) closingTurn(ctx workflow.Context, cancel workflow.CancelFunc) error {
	r.read()
	if r.broke != nil {
		return r.broke
	}
	if r.lease == nil {
		if err := r.relet(ctx, cancel); err != nil {
			return err
		}
	}
	r.setPhase(ctx, operantv1.Phase_PHASE_WORKING)
	r.inbox.add(&operantv1.Entry{Kind: operantv1.Kind_KIND_CLOSING, From: r.me.GetWorkflowId(), Text: r.closeNotice})
	var input []string
	for _, e := range r.inbox.entries {
		input = append(input, render(e))
	}
	r.inbox.entries = nil
	working := r.working(ctx)
	_, call, err := r.agent.Turn(withoutGrant(working), input, func(call *agentv1.ToolCall) (bool, error) {
		s, err := decodeStop[O](call)
		return s != nil, err
	})
	if r.budgets {
		r.spend.Spent += tokens(r.agent.Used())
	}
	if merr := r.recordModelCall(); merr != nil {
		return merr
	}
	if r.lostDuring(ctx, "") {
		return errors.New("the sandbox closed")
	}
	if err != nil || call == nil {
		return err
	}
	stop, err := decodeStop[O](call)
	if err != nil {
		return err
	}
	if stop.quit != "" {
		r.agent.Answer(&agentv1.ToolOutput{ToolCallId: call.GetId(), Output: "{}"})
		return nil
	}
	// The checks a stop passes in work.
	ok, why := r.done()
	if owed := r.scope.owed(); ok && r.waits && len(owed) > 0 {
		ok, why = false, fmt.Sprintf("waiting on %d sub-Operants: %s", len(owed), strings.Join(owed, ", "))
	}
	if err := r.declines(stop.declined); ok && err != nil {
		ok, why = false, err.Error()
	}
	if !ok {
		r.agent.Answer(&agentv1.ToolOutput{ToolCallId: call.GetId(), Output: why, Error: true})
		return nil
	}
	r.agent.Answer(&agentv1.ToolOutput{ToolCallId: call.GetId(), Output: "{}"})
	return r.concludeClosing(ctx, working, stop)
}

// concludeClosing runs the wrap-up's finish as any is run, but for what no one
// reads: its findings are dropped, the Result it sets reaches the delegator in
// the closed report alone, and where it sets none the conclusion's state stands as it was.
func (r *run[C, O]) concludeClosing(ctx, working workflow.Context, stop *stop[O]) error {
	held, result, read := r.concluding(), r.result, len(r.inbox.entries)
	r.setPhase(ctx, operantv1.Phase_PHASE_CONCLUDING)
	r.wrapping = true
	_, err := r.conclude(working, stop)
	r.wrapping = false
	r.inbox.entries = r.inbox.entries[:read]
	if r.result == result {
		r.restore(held)
	}
	if err != nil {
		return err
	}
	if r.lostDuring(ctx, "") {
		return errors.New("the sandbox closed")
	}
	return nil
}

// concluding is what a conclusion keeps between attempts, copied.
type concluding struct {
	attempt, conclusions uint32
	standing, settled    []*operantv1.Standing
	leftOut              []string
	next                 map[string]uint32
}

func (r *run[C, O]) concluding() concluding {
	clone := func(in []*operantv1.Standing) []*operantv1.Standing {
		var out []*operantv1.Standing
		for _, s := range in {
			out = append(out, proto.CloneOf(s))
		}
		return out
	}
	return concluding{r.attempt, r.conclusions, clone(r.standing), clone(r.settled), slices.Clone(r.leftOut), maps.Clone(r.next)}
}

func (r *run[C, O]) restore(c concluding) {
	r.attempt, r.conclusions, r.standing, r.settled, r.leftOut, r.next = c.attempt, c.conclusions, c.standing, c.settled, c.leftOut, c.next
}

// idles holds while the idle clock runs: Idle is set, and the run is asleep
// with a Result set, none owed, no inbox held for a failed relet, and none
// of the three open states GetStatus shows: its own escalation, a sub that
// escalated and has not closed, and a request for a grant.
func (r *run[C, O]) idles() bool {
	return r.idle > 0 && r.phase == operantv1.Phase_PHASE_ASLEEP && r.result != nil && !r.owes && !r.inbox.held &&
		r.escalation == nil && !r.scope.escalated() && !r.spend.GetRequested()
}

// rests is the sleep of an asleep run: until it wakes, or wait is over, or,
// where Idle is set, until the clock is over, which reports idled. The clock
// starts as eligibility begins and again each time it changes; wait counts
// from the call.
func (r *run[C, O]) rests(ctx workflow.Context, wait time.Duration) (woke, idled bool, err error) {
	if r.idle == 0 {
		woke, err = sleep(ctx, wait, r.wakes)
		return woke, false, err
	}
	deadline := workflow.Now(ctx).Add(wait)
	for {
		idling := r.idles()
		d := deadline.Sub(workflow.Now(ctx))
		if idling {
			if r.asleepSince.IsZero() {
				r.asleepSince = workflow.Now(ctx)
			}
			left := r.asleepSince.Add(r.idle).Sub(workflow.Now(ctx))
			if left <= 0 {
				return false, true, nil
			}
			d = min(d, left)
		} else {
			r.asleepSince = time.Time{}
		}
		if d <= 0 {
			return false, false, nil
		}
		timerCtx, stop := workflow.WithCancel(ctx)
		timer := workflow.NewTimerWithOptions(timerCtx, d, workflow.TimerOptions{Summary: "AwaitWithTimeout"})
		err := workflow.Await(ctx, func() bool { return r.wakes() || timer.IsReady() || r.idles() != idling })
		stop()
		if err != nil {
			return false, false, err
		}
		switch {
		case r.wakes():
			return true, false, nil
		case timer.IsReady():
			return false, idling && !r.asleepSince.Add(r.idle).After(workflow.Now(ctx)), nil
		}
	}
}

func (s *scope) escalated() bool {
	//workflowcheck:ignore whether any sub escalated is the same in any order
	for _, sub := range s.subs {
		if sub.GetEscalated() && !sub.GetClosed() {
			return true
		}
	}
	return false
}

// archive is the end of a run that closed, once its subs are: it writes the
// archive record, tells the delegator, and leaves the run to complete with its
// last Result. Its context is disconnected, so a cancel does not cut it short.
func (r *run[C, O]) archive(ctx workflow.Context, raw converter.RawValue) error {
	ctx, _ = workflow.NewDisconnectedContext(ctx)
	record, err := r.archiveRecord(ctx, raw)
	if err == nil {
		options := operantv1.NewWriteArchiveActivityOptions().WithTaskQueue(workflow.GetInfo(ctx).TaskQueueName)
		_, err = operantv1.WriteArchive(ctx, record, options)
	}
	if err != nil {
		r.report(ctx, nil, reason(err))
		return err
	}
	r.send(ctx, &operantv1.OperantResult{Result: r.result, Closed: true})
	return nil
}

// archiveRecord is the run's archive: its Resume as a continue-as-new would carry
// it, normalized to the state a reader finds it in.
func (r *run[C, O]) archiveRecord(ctx workflow.Context, raw converter.RawValue) (*operantv1.Archive, error) {
	if r.read(); r.broke != nil {
		return nil, r.broke
	}
	r.readGrants(ctx)
	charter := &anypb.Any{}
	if err := anypb.MarshalFrom(charter, raw.Payload(), proto.MarshalOptions{Deterministic: true}); err != nil {
		return nil, err
	}
	//workflowcheck:ignore every sub is marked, whatever the order
	for _, sub := range r.scope.subs {
		sub.Closed = true
	}
	if err := r.saveSubs(); err != nil {
		return nil, err
	}
	if r.spend != nil {
		// A slice not reported back is charged whole, as reserve charges one.
		r.spend.Spent += r.spend.Reserved
		r.spend.Reserved, r.spend.Slices, r.spend.Requested = 0, nil, false
	}
	resume := r.resume()
	resume.Phase, resume.Waiting, resume.Lease, resume.AsleepSince = operantv1.Phase_PHASE_ASLEEP, false, nil, nil
	return &operantv1.Archive{
		Name:       r.op.Name,
		Charter:    charter,
		TaskQueue:  workflow.GetInfo(ctx).TaskQueueName,
		Origin:     r.origin,
		Resume:     resume,
		Result:     r.result,
		ArchivedAt: timestamppb.New(workflow.Now(ctx)),
	}, nil
}

func (r *run[C, O]) resume() *operantv1.Resume {
	resume := &operantv1.Resume{
		Agent: r.agent.State(), Entries: r.inbox.entries, Held: r.inbox.held, Phase: r.phase, Lease: r.lease, Result: r.result, OneShot: r.oneShot,
		Concluding: &operantv1.Concluding{Attempt: r.attempt, Conclusions: r.conclusions, Standing: r.standing, Settled: r.settled, LeftOut: r.leftOut, Next: r.next},
		ReadWrite:  r.readWrite, Escalation: r.escalation, Waiting: r.waiting, Spend: r.recordedSpend(), Close: r.closeNotice,
	}
	if r.idle > 0 {
		resume.Idle = durationpb.New(r.idle)
	}
	if !r.asleepSince.IsZero() {
		resume.AsleepSince = timestamppb.New(r.asleepSince)
	}
	return resume
}

// shut signals the sub id Close, whatever the scope holds of it, and marks
// it closed where it holds it. A sub that has ended holds nothing to close.
func (s *scope) shut(ctx workflow.Context, id string) error {
	if _, err := signal(ctx, id, CloseSignalName, nil); err != nil {
		return err
	}
	if sub := s.subs[id]; sub != nil {
		sub.Closed = true
	}
	return nil
}
