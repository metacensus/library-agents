package operant

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"regexp"
	"slices"
	"strings"
	"sync"

	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"

	operantv1 "github.com/metacensus/library-agents/gen/operant/v1"
	"github.com/metacensus/library-agents/internal/toolset"
)

const (
	// ResultSignalName takes an operantv1.OperantResult, from a sub-Operant to its delegator.
	ResultSignalName = "OperantResult"
	// GetStatusQueryName answers an operantv1.Status.
	GetStatusQueryName = "GetStatus"
	// sessionPrefix begins every Session key an Operant keeps for itself,
	// which a new sandbox keeps; no toolset's name holds a /.
	sessionPrefix = toolset.OperantPrefix
	// SubsKey is the Session key an Operant holds its operantv1.Subs under.
	SubsKey = sessionPrefix + "subs"
	// subsChange gates every command sub-Operants add (spec Conventions),
	// and from waitsVersion an Operant's waiting on its subs too.
	subsChange   = "subs-v1"
	waitsVersion = 2
	// echoesVersion is where a sub echoes its start in each OperantResult.
	echoesVersion = 3

	// The fan-out bounds (spec Sub-Operants).
	maxLiveSubs = 16
	maxDepth    = 4
	maxSubs     = 64
)

// The types of the ApplicationErrors Start and Sub refuse with, each non-retryable.
const (
	NotDelegatorType      = "NotDelegator"
	SubNotRegisteredType  = "SubNotRegistered"
	SubKeyType            = "SubKey"
	SubAlreadyStartedType = "SubAlreadyStarted"
	SubLimitType          = "SubLimit"
	SubDepthType          = "SubDepth"
	SubMessageKindType    = "SubMessageKind"
	SubEndedType          = "SubEnded"
	SubBudgetType         = "SubBudget"
)

type Kind = operantv1.Kind

var subKey = regexp.MustCompile(`^[A-Za-z0-9._-]{1,64}$`)

// registered is each Operant's Charter and Output type, by name, as Register records them.
var registered sync.Map

// oneShots is each Operant's OneShot, by name, as Register records them.
var oneShots sync.Map

type types struct{ charter, output string }

func typesOf[C, O proto.Message]() types {
	return types{string(newMessage[C]().ProtoReflect().Descriptor().FullName()), string(newMessage[O]().ProtoReflect().Descriptor().FullName())}
}

type scopeKey struct{}

// scope is a delegator's: the sub-Operants it started, and where their signals land.
type scope struct {
	id    string
	depth int32
	subs  map[string]*operantv1.Sub
	// plain is a plain workflow's scope, which drops a closed sub and has no lifetime cap.
	plain  bool
	closes bool
	// charter is an Operant's Charter, which an offered sub's pre-fill reads.
	charter proto.Message
	// results is an Operant's signal channel, drained wherever it decides;
	// a plain workflow's goroutine drains its own.
	results workflow.ReceiveChannel
	// starts counts the starts under each ID a plain delegator closed, whose
	// entries are gone; an entry held carries its own.
	starts map[string]int32
	// heard counts each sub's OperantResult signals, so a handle knows which it has returned.
	heard map[string]int
	// save writes subs where they outlast the run: an Operant's Session.
	save func() error
	// escalate sends an Operant's own escalation, which its messaging tool reaches.
	escalate func(ctx workflow.Context, text string) (sent bool, err error)
	// read and inbox are an Operant's, once it waits on its subs: read takes
	// its pending Messages before a Result changes the sub that sent them, so
	// a sub's escalation is read first, and inbox takes an offered sub's
	// OperantResult as an entry.
	read  func()
	inbox func(*operantv1.Entry)
	// fund and settle are an Operant's, from budget-v1 version 2: fund
	// reserves the slice the sub id of Operant name starts with, nil where it is unlimited,
	// and undo gives it back if the start fails; settle returns a
	// sub's slice at the report that ends it, charging what it reports spent,
	// and ended closes a one-shot sub its Result ends.
	fund   func(ctx workflow.Context, id, name string) (budget *operantv1.Budget, undo func(), err error)
	settle func(*operantv1.OperantResult) (ended bool)
	// watches is terminatedChange: each funded sub's close is read where it
	// is a termination, which reports nothing, and settled as a failure.
	watches bool
}

func newScope(id string, depth int32, subs map[string]*operantv1.Sub) *scope {
	if subs == nil {
		subs = map[string]*operantv1.Sub{}
	}
	return &scope{id: id, depth: depth, subs: subs, starts: map[string]int32{}, heard: map[string]int{}, save: func() error { return nil }}
}

// Delegator makes a plain workflow able to start sub-Operants: it returns a
// context holding the receiver of their signals, which takes the workflow's
// OperantResult, Message and BudgetRequest signals and drops every Message
// and BudgetRequest. An Operant's own workflow has one already. Call it once,
// before the first Start. A plain delegator Closes each sub before it
// returns, as an Operant's end closes its own.
func Delegator(ctx workflow.Context) workflow.Context {
	if _, ok := ctx.Value(scopeKey{}).(*scope); ok {
		return ctx
	}
	s := newScope(workflow.GetInfo(ctx).WorkflowExecution.ID, 0, nil)
	s.plain = true
	s.closes = workflow.GetVersion(ctx, closeChange, workflow.DefaultVersion, 1) == 1
	results, messages, requests := workflow.GetSignalChannel(ctx, ResultSignalName), workflow.GetSignalChannel(ctx, MessageSignalName), workflow.GetSignalChannel(ctx, BudgetRequestSignalName)
	workflow.Go(ctx, func(ctx workflow.Context) {
		sel := workflow.NewSelector(ctx)
		sel.AddReceive(results, func(c workflow.ReceiveChannel, _ bool) {
			var in *operantv1.OperantResult
			c.Receive(ctx, &in)
			s.take(in)
		})
		// An escalation waits in the sub's own Status (spec Sub-Operants).
		sel.AddReceive(messages, func(c workflow.ReceiveChannel, _ bool) { c.Receive(ctx, nil) })
		// A sub at zero waits, as a root does, for a person's grant (spec Sub-Operants).
		sel.AddReceive(requests, func(c workflow.ReceiveChannel, _ bool) { c.Receive(ctx, nil) })
		for {
			sel.Select(ctx)
		}
	})
	return workflow.WithValue(ctx, scopeKey{}, s)
}

// drain takes each pending OperantResult.
func (s *scope) drain() {
	if s.results == nil {
		return
	}
	var in *operantv1.OperantResult
	for s.results.ReceiveAsync(&in) {
		s.take(in)
	}
}

// take records a sub's Result, or its end; one from a sub not held, or naming another start, is dropped.
func (s *scope) take(in *operantv1.OperantResult) {
	if s.read != nil {
		s.read()
	}
	sub := s.subs[in.GetFrom()]
	if sub == nil {
		return
	}
	if in.GetStart() != 0 && in.GetStart() != sub.GetStart() {
		return
	}
	s.heard[in.GetFrom()]++
	if in.GetResult() != nil {
		sub.Result = in.GetResult()
	}
	sub.Concluded, sub.Failed = in.GetFailed() == "", in.GetFailed()
	sub.Closed = sub.Closed || in.GetFailed() != "" || in.GetClosed()
	if s.settle != nil && s.settle(in) {
		sub.Closed = true
	}
	if err := s.save(); err != nil {
		panic(err) // a marshal of a message just decoded
	}
	if s.inbox != nil && sub.GetOffered() {
		payload := &anypb.Any{}
		if err := anypb.MarshalFrom(payload, in, proto.MarshalOptions{Deterministic: true}); err != nil {
			panic(err) // as above
		}
		s.inbox(&operantv1.Entry{Kind: operantv1.Kind_KIND_SUB_RESULT, From: in.GetFrom(), Payload: payload})
	}
}

// owed is each offered sub, by ID, that owes a Result: none has arrived since
// its Charter or its last Influence, and it is not closed, as one that failed is.
func (s *scope) owed() []string {
	var ids []string
	subs := slices.Sorted(maps.Keys(s.subs)) //workflowcheck:ignore the keys are sorted, so every replay lists them in one order
	for _, id := range subs {
		if sub := s.subs[id]; sub.GetOffered() && !sub.GetConcluded() && !sub.GetClosed() {
			ids = append(ids, id)
		}
	}
	return ids
}

func (s *scope) live() int {
	n := 0
	//workflowcheck:ignore live counts the subs not yet closed; the count is the same in any order
	for _, sub := range s.subs {
		if !sub.GetClosed() {
			n++
		}
	}
	return n
}

type StartOptions struct {
	// Key ends the sub's ID, <delegator ID>/<name>-<key>: [A-Za-z0-9._-]{1,64}.
	Key string
	// Budget is a plain workflow's sub's Origin.budget; an Operant refuses
	// it, since its definition's Slice sizes each sub it starts.
	Budget *operantv1.Budget
}

// Start starts the registered Operant name on charter as a sub-Operant of
// this workflow, and returns once the child has started. An Operant starts
// its subs from its Agent's tools, a check or After, not from Prepare, which
// runs once per sandbox.
func Start[C, O proto.Message](ctx workflow.Context, name string, charter C, opts StartOptions) (Sub[O], error) {
	s, ok := ctx.Value(scopeKey{}).(*scope)
	if !ok {
		return Sub[O]{}, refuse(NotDelegatorType, "no delegator: call operant.Delegator(ctx) before Start")
	}
	s.drain()
	if strings.Contains(name, "/") || !subKey.MatchString(opts.Key) {
		return Sub[O]{}, refuse(SubKeyType, fmt.Sprintf("name %q or key %q: a name holds no /, and a key matches %s", name, opts.Key, subKey))
	}
	if opts.Budget != nil && !s.plain {
		return Sub[O]{}, refuse(SubBudgetType, "an Operant funds each sub with the slice its Slice sizes, and takes no StartOptions.Budget")
	}
	// Recorded, so a worker that stops serving name never reaches a run in flight.
	var unserved string
	err := workflow.SideEffect(ctx, func(workflow.Context) any {
		held, ok := registered.Load(name)
		switch want := typesOf[C, O](); {
		case !ok:
			return fmt.Sprintf("%q is not registered on this worker", name)
		case held.(types) != want:
			return fmt.Sprintf("%q is registered over %s and %s, not %s and %s", name, held.(types).charter, held.(types).output, want.charter, want.output)
		}
		return ""
	}).Get(&unserved)
	if err != nil {
		return Sub[O]{}, err
	}
	id := s.id + "/" + name + "-" + opts.Key
	switch {
	case unserved != "":
		return Sub[O]{}, refuse(SubNotRegisteredType, unserved)
	case s.depth+1 > maxDepth:
		return Sub[O]{}, refuse(SubDepthType, fmt.Sprintf("a sub-Operant nests at most %d deep", maxDepth))
	case s.subs[id] != nil && !s.subs[id].GetClosed():
		return Sub[O]{}, refuse(SubAlreadyStartedType, id+" is started and not closed")
	case s.live() >= maxLiveSubs:
		return Sub[O]{}, refuse(SubLimitType, fmt.Sprintf("a delegator holds at most %d sub-Operants not closed", maxLiveSubs))
	case !s.plain && s.subs[id] == nil && len(s.subs) >= maxSubs:
		return Sub[O]{}, refuse(SubLimitType, fmt.Sprintf("an Operant starts at most %d sub-Operants in its life", maxSubs))
	}
	held := &anypb.Any{}
	if err := anypb.MarshalFrom(held, charter, proto.MarshalOptions{Deterministic: true}); err != nil {
		return Sub[O]{}, err
	}
	budget := opts.Budget
	undo := func() {}
	if s.fund != nil {
		if budget, undo, err = s.fund(ctx, id, name); err != nil {
			return Sub[O]{}, err
		}
	}
	// Disconnected, so the delegator's own cancel reaches its subs only as its end sends it.
	child, _ := workflow.NewDisconnectedContext(ctx)
	child = workflow.WithChildOptions(child, workflow.ChildWorkflowOptions{
		WorkflowID:        id,
		TaskQueue:         workflow.GetInfo(ctx).TaskQueueName,
		ParentClosePolicy: enumspb.PARENT_CLOSE_POLICY_ABANDON,
	})
	// Held before the start, so a signal the child sends at once finds it.
	was, heard, starts := s.subs[id], s.heard[id], s.starts[id]
	s.starts[id] = max(starts, was.GetStart()) + 1
	s.subs[id], s.heard[id] = &operantv1.Sub{Name: name, Charter: held, Start: s.starts[id]}, 0
	var resume *operantv1.Resume
	started := workflow.ExecuteChildWorkflow(child, name, charter, resume, &operantv1.Origin{Delegator: s.id, Depth: s.depth + 1, Start: s.starts[id], Budget: budget})
	if err := started.GetChildWorkflowExecution().Get(ctx, nil); err != nil {
		undo()
		s.starts[id] = starts
		if was != nil {
			s.subs[id], s.heard[id] = was, heard
		} else {
			delete(s.subs, id)
			delete(s.heard, id)
		}
		if temporal.IsWorkflowExecutionAlreadyStartedError(err) {
			return Sub[O]{}, refuse(SubAlreadyStartedType, id+" is running")
		}
		return Sub[O]{}, err
	}
	if s.watches && budget != nil {
		start := s.starts[id]
		workflow.Go(ctx, func(ctx workflow.Context) {
			var terminated *temporal.TerminatedError
			if errors.As(started.Get(ctx, nil), &terminated) {
				s.terminated(id, start)
			}
		})
	}
	return Sub[O]{id: id, scope: s, taken: new(int)}, s.save()
}

// terminated settles the start of sub id an operator terminated, which sends
// no OperantResult, as a failure reporting nothing spent.
func (s *scope) terminated(id string, start int32) {
	s.drain()
	if sub := s.subs[id]; sub != nil && sub.GetStart() == start && !sub.GetClosed() {
		s.take(&operantv1.OperantResult{From: id, Start: start, Failed: "terminated"})
	}
}

// Sub is a handle on a sub-Operant this workflow started.
type Sub[O proto.Message] struct {
	id    string
	scope *scope
	// taken counts the signals this handle has read past.
	taken *int
}

func (s Sub[O]) ID() string { return s.id }

// Result blocks until the sub next sets a Result this handle has not returned,
// or ends without one (*SubError).
func (s Sub[O]) Result(ctx workflow.Context) (*Result[O], error) {
	for {
		s.scope.drain()
		sub := s.scope.subs[s.id]
		if sub == nil {
			return nil, &SubError{ID: s.id, Reason: "closed"}
		}
		if s.scope.heard[s.id] > *s.taken {
			*s.taken = s.scope.heard[s.id]
			if sub.GetFailed() != "" {
				return nil, &SubError{ID: s.id, Reason: sub.GetFailed()}
			}
			return resultOf[O](sub.GetResult())
		}
		heard := s.scope.heard[s.id]
		err := workflow.Await(ctx, func() bool {
			return s.scope.heard[s.id] != heard || s.scope.subs[s.id] == nil || s.scope.results != nil && s.scope.results.Len() > 0
		})
		if err != nil {
			return nil, err
		}
	}
}

// Message sends kind KIND_ANSWER or KIND_INFLUENCE; any other is refused.
func (s Sub[O]) Message(ctx workflow.Context, kind Kind, text string) error {
	if kind != operantv1.Kind_KIND_ANSWER && kind != operantv1.Kind_KIND_INFLUENCE {
		return refuse(SubMessageKindType, fmt.Sprintf("a delegator sends %v or %v, not %v", operantv1.Kind_KIND_ANSWER, operantv1.Kind_KIND_INFLUENCE, kind))
	}
	ended, err := s.scope.message(ctx, s.id, kind, text)
	if ended {
		return refuse(SubEndedType, s.id+" has ended")
	}
	return err
}

// message signals the sub id a kind of Message and records what it changes in
// subs. A sub that has ended is marked closed, and ended is true.
func (s *scope) message(ctx workflow.Context, id string, kind Kind, text string) (ended bool, err error) {
	in := &operantv1.MessageInput{From: s.id, Text: text, Kind: kind}
	if ended, err = signal(ctx, id, MessageSignalName, in); err != nil {
		return false, err
	}
	sub := s.subs[id]
	switch {
	case sub == nil:
	case ended:
		sub.Closed = true
	case kind == operantv1.Kind_KIND_ANSWER:
		sub.Escalated = false
	default:
		sub.Concluded = false
	}
	return ended, s.save()
}

// signal sends in to id as the signal name. ended is true where no such workflow is running.
func signal(ctx workflow.Context, id, name string, in proto.Message) (ended bool, err error) {
	err = workflow.SignalExternalWorkflow(ctx, id, "", name, in).Get(ctx, nil)
	var gone *temporal.UnknownExternalWorkflowExecutionError
	if errors.As(err, &gone) {
		return true, nil
	}
	return false, err
}

// Close asks the sub to close and marks it closed. From close-v1 it signals
// Close, which archives a sub that holds a Close or an Idle and ends any other
// as a cancel does; before it, it request-cancels the sub, which cancels its
// own subs and releases its lease.
func (s Sub[O]) Close(ctx workflow.Context) error {
	s.scope.drain()
	ctx, _ = workflow.NewDisconnectedContext(ctx)
	if s.scope.closes {
		if err := s.scope.shut(ctx, s.id); err != nil {
			return err
		}
	} else {
		s.scope.cancel(ctx, s.id)
	}
	if s.scope.plain {
		delete(s.scope.subs, s.id)
		delete(s.scope.heard, s.id)
	}
	return s.scope.save()
}

// close ends a delegator: each sub not closed is request-cancelled, by its ID.
func (s *scope) close(ctx workflow.Context) {
	s.drain()
	subs := slices.Sorted(maps.Keys(s.subs)) //workflowcheck:ignore the keys are sorted, so every replay cancels in one order
	for _, id := range subs {
		s.cancel(ctx, id)
	}
}

// cancel request-cancels the sub id where it is held and not closed, and marks it closed.
func (s *scope) cancel(ctx workflow.Context, id string) {
	if sub := s.subs[id]; sub != nil && !sub.GetClosed() {
		_ = workflow.RequestCancelExternalWorkflow(ctx, id, "").Get(ctx, nil) //nolint:errcheck // one that has ended holds nothing to cancel
		sub.Closed = true
	}
}

// SubError is a sub-Operant's end without a Result.
type SubError struct{ ID, Reason string }

func (e *SubError) Error() string { return e.ID + " ended without a Result: " + e.Reason }

// GetStatus reads an Operant's Status, a closed run's included.
func GetStatus(ctx context.Context, c client.Client, workflowID string) (*operantv1.Status, error) {
	value, err := c.QueryWorkflow(ctx, workflowID, "", GetStatusQueryName)
	if err != nil {
		return nil, err
	}
	var status *operantv1.Status
	if err := value.Get(&status); err != nil {
		return nil, err
	}
	return status, nil
}

func refuse(typ, message string) error {
	return temporal.NewNonRetryableApplicationError(message, typ, nil)
}

func resultOf[O proto.Message](res *operantv1.Result) (*Result[O], error) {
	if res == nil {
		return nil, nil
	}
	out := &Result[O]{LeftOut: res.GetLeftOut(), Quit: res.GetQuit(), Artifacts: res.GetArtifacts()}
	if res.GetOutput() != nil {
		out.Output = newMessage[O]()
		if err := res.GetOutput().UnmarshalTo(out.Output); err != nil {
			return nil, err
		}
	}
	return out, nil
}
