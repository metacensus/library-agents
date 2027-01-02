// Package operant is one Agent, harnessed to deliver one Charter, as
// spec/operant/v1/operant.md pins it; its workflow is twf/operant/v1/operant.twf.
// Its Ledger, under LedgerKey, is the surface for protection and control flow:
// what the workflow acts on. The transcript is the surface for visibility and
// history, and no decision is derived from it.
//
// Each run sets the gauge PhaseMetric, tagged workflow_id and phase, to 1 for
// the phase it is in, working, concluding or asleep, and to 0 for the others,
// and to 0 for all once it ends. The worker serves it at /metrics as
// temporal_operant_phase.
package operant

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"

	agentv1 "github.com/metacensus/library-agents/gen/agent/v1"
	operantv1 "github.com/metacensus/library-agents/gen/operant/v1"
	sandboxv1 "github.com/metacensus/library-agents/gen/sandbox/v1"
	"github.com/metacensus/library-agents/internal/toolset"
	agent "github.com/metacensus/library-agents/lib/agent/v1"
	"github.com/metacensus/library-agents/lib/data"
	"github.com/metacensus/library-agents/lib/grant"
	"github.com/metacensus/library-agents/lib/workers/config"
)

// The handlers every Operant's workflow holds, named plainly, as a person
// reads them in Temporal UI.
const (
	// MessageSignalName takes an operantv1.MessageInput, and wakes the Agent.
	MessageSignalName = "Message"
	// GetResultQueryName answers an operantv1.Result.
	GetResultQueryName = "GetResult"
	// GetVerdictsQueryName answers an agentv1.Verdicts.
	GetVerdictsQueryName = "GetVerdicts"
)

type Operant[C, O proto.Message] struct {
	Name    string
	Agent   agent.Def
	Prepare func(ctx workflow.Context, charter C, sandbox *sandboxv1.Handle) error
	// PrepareWarm reruns Prepare on a warm wake, on the sandbox the Operant
	// released, before its Agent's next turn. Register refuses it without Prepare.
	PrepareWarm bool
	// Conclude is the stages a finish must pass, in order. Empty, a finish
	// stands at once. quit skips it.
	Conclude []Stage[C, O]
	// After runs once every stage has passed, before the Result is set, with
	// the sandbox the Agent worked in, and reads that Result, which it does
	// not edit; its Output is the passing Round's. nil skips it. A
	// non-retryable ApplicationError from it, one from an activity it calls
	// included, is a finding, as a gate's is; any other error fails the
	// Operant. Where OneShot holds it runs on a quit too, its refusal ignored,
	// and on a quit for a lost sandbox, with Result.Quit set and the handle's
	// sandbox id empty, where handle.Get fails.
	After func(ctx workflow.Context, charter C, result *Result[O], sandbox *sandboxv1.Handle) error
	// OneShot completes the workflow once its Result is set, the workflow's
	// value that Result (spec/operant/v1/operant.md).
	OneShot bool
	// Slice sizes what a sub-Operant is funded with from the remainder of
	// this Operant's budget, at its start and at each request it makes: live
	// counts the sub-Operants not closed, the one funded included. nil
	// divides the remainder by live plus one, this Operant's own share. A
	// slice past the remainder is the remainder; one of 0 funds nothing.
	Slice func(remainder uint64, live int) uint64
	// Canaries are what the run detects its Agent's calls by (spec Ledger).
	Canaries []*operantv1.Canary
	// Grants are the sets this Operant may reach, resolved once at a run's start.
	Grants []grant.Set
	// Place picks, from the Charter alone, what is placed before the first turn, within the sets Narrow leaves.
	Place func(charter C) []data.Asset
	// Narrow is, from the Charter alone, what this run holds in place of Grants (spec Grant).
	Narrow func(charter C) []grant.Access
	// Close, set, or with Idle, makes the Operant take one wrap-up turn and
	// archive on a close rather than end as a cancel; its text is the notice
	// the Agent reads on that turn, which it may use to write down what it
	// would need to come back with its context.
	Close string
	// Idle is how long a run sleeps with its Result set and no escalation
	// open before it closes itself. Zero never closes it.
	Idle time.Duration
	// Data are the providers of the kinds Grants hold, one per kind.
	Data []data.Kind

	// asleep, where set, is how long a sleeping run waits before it continues
	// as new, in place of asleepPerRun.
	asleep time.Duration
}

type Result[O proto.Message] struct {
	Output    O
	LeftOut   []string
	Quit      string
	Artifacts []string
	// Provider and Model are the route the run held where After read the
	// Result, as its recorded model choice holds it at current; empty on a Result read
	// from a Sub.
	Provider, Model string
}

// LeaseDeniedType is the type of the ApplicationError an Operant denied a sandbox fails with.
const LeaseDeniedType = "SandboxLeaseDenied"

// LeaseDenied is the details of a SandboxLeaseDenied error.
type LeaseDenied struct {
	Cause sandboxv1.DenyCause `json:"cause"`
}

// Register panics, as RegisterWorkflow does, on a definition its workflow
// cannot run: one Validate refuses, a Stage with no Gate, a Gate with neither
// a command nor a check, a gate name used twice, a template that does not
// parse or names a field C or O lacks, a reviewer its workflow cannot run, a
// canary without a name, a tag or a mark, a canary name used twice, an empty
// mark, Grants grant.Validate refuses, a Place without a set that delivers
// placed, a Narrow without Grants, Data validateData refuses (spec Type), a
// negative Idle, Close or Idle on a one-shot Operant, or, where
// cfg's Model lists the providers this worker serves, a pinned provider it
// leaves out. Each reviewer's workflow is registered beside the Operant's,
// as <Name>/review/<Reviewer.Name>. It records the name over C and O, which
// Start checks.
func Register[C, O proto.Message](w worker.WorkflowRegistry, cfg *config.Config, op Operant[C, O]) {
	if err := op.validate(); err != nil {
		panic(fmt.Sprintf("operant %q: %v", op.Name, err))
	}
	if _, replayer := w.(worker.WorkflowReplayer); !replayer {
		providers := []string{op.Agent.Provider}
		for _, rv := range op.reviewers() {
			providers = append(providers, rv.Agent.Provider)
		}
		// A definition that names a job and pins no model is checked by ChooseModel, at its run's start.
		var served []string
		for _, p := range cfg.Model.Providers {
			served = append(served, p.Name)
		}
		for _, provider := range providers {
			if provider != "" && len(served) > 0 && !slices.Contains(served, provider) {
				panic(fmt.Sprintf("operant %q: provider %q is not in MODEL_PROVIDERS (%s)", op.Name, provider, strings.Join(served, ",")))
			}
		}
	}
	registered.Store(op.Name, typesOf[C, O]())
	oneShots.Store(op.Name, op.OneShot)
	w.RegisterWorkflowWithOptions(op.workflow, workflow.RegisterOptions{Name: op.Name})
	for _, rv := range op.reviewers() {
		w.RegisterWorkflowWithOptions(rv.workflow, workflow.RegisterOptions{Name: reviewWorkflow(op.Name, rv.Name)})
	}
}

// slice is Slice, or its default.
func (op Operant[C, O]) slice(remainder uint64, live int) uint64 {
	if op.Slice != nil {
		return op.Slice(remainder, live)
	}
	return remainder / uint64(live+1)
}

// reviewers is the Reviewer of each Review gate, in the order Conclude lists them.
func (op Operant[C, O]) reviewers() []Reviewer[C, O] {
	var all []Reviewer[C, O]
	for _, stage := range op.Conclude {
		for _, g := range stage.Gates {
			if g.review != nil {
				all = append(all, *g.review)
			}
		}
	}
	return all
}

// reviews holds where the definition holds a Review.
func (op Operant[C, O]) reviews() bool {
	return len(op.reviewers()) > 0
}

func (op Operant[C, O]) validate() error {
	if op.Name == "" {
		return errors.New("no name")
	}
	if op.PrepareWarm && op.Prepare == nil {
		return errors.New("PrepareWarm without Prepare")
	}
	if err := validateCanaries(op.Canaries); err != nil {
		return err
	}
	if err := grant.Validate(op.Grants); err != nil {
		return err
	}
	if op.Place != nil && !places(op.Grants) {
		return errors.New("a Place without a set that delivers placed")
	}
	if op.Narrow != nil && len(op.Grants) == 0 {
		return errors.New("a Narrow without Grants")
	}
	if op.Idle < 0 {
		return errors.New("a negative Idle")
	}
	if op.OneShot && (op.Close != "" || op.Idle != 0) {
		return errors.New("Close or Idle on a one-shot Operant")
	}
	// The Def a run offers: each provider's tools over its kind's OnRequest Access added.
	g := setsOf(op.Grants)
	kinds, err := op.validateData(g)
	if err != nil {
		return err
	}
	if err := withTools(op.Agent, provided(kinds, g)).Validate(); err != nil {
		return err
	}
	filled := fill(newMessage[C]().ProtoReflect(), map[protoreflect.FullName]bool{}).Interface().(C)
	if _, err := op.Agent.Prompt.Render(filled); err != nil {
		return fmt.Errorf("charter template: %w", err)
	}
	round := &Round[C, O]{
		Charter: filled, Output: fill(newMessage[O]().ProtoReflect(), map[protoreflect.FullName]bool{}).Interface().(O),
		Artifacts: []string{""}, Sandbox: &sandboxv1.Handle{}, N: 1, Notes: map[string]string{"": ""},
	}
	names := map[string]bool{}
	for i, stage := range op.Conclude {
		if len(stage.Gates) == 0 {
			return fmt.Errorf("stage %d has no gate", i+1)
		}
		for _, g := range stage.Gates {
			if names[g.name] {
				return fmt.Errorf("gate %s is named twice", g.name)
			}
			names[g.name] = true
			if _, err := g.render(filled); err != nil {
				return err
			}
			switch {
			case g.review != nil:
				if err := g.review.validate(round, g.brief); err != nil {
					return err
				}
			case g.command == nil && g.check == nil:
				return fmt.Errorf("gate %q has neither a command nor a check", g.name)
			}
		}
	}
	return nil
}

// validateData refuses what Register refuses of Data (spec Type), and is the
// providers of the kinds g delivers.
func (op Operant[C, O]) validateData(g *operantv1.Grant) ([]data.Kind, error) {
	names := map[string]bool{}
	for i, k := range op.Data {
		switch {
		case k.Name == "":
			return nil, fmt.Errorf("data kind %d has no name", i+1)
		case names[k.Name]:
			return nil, fmt.Errorf("data kind %s is named twice", k.Name)
		case k.Provider == nil:
			return nil, fmt.Errorf("data kind %s has no provider", k.Name)
		}
		names[k.Name] = true
		if k.Needs == "" {
			continue
		}
		if err := toolset.CheckName(k.Needs); err != nil {
			return nil, fmt.Errorf("data kind %s: %w", k.Name, err)
		}
	}
	kinds, missing := op.providers(g)
	if missing != "" {
		return nil, fmt.Errorf("kind %s in Grants has no provider in Data", missing)
	}
	for _, s := range op.Grants {
		for j, a := range s.Access {
			i := slices.IndexFunc(op.Data, func(k data.Kind) bool { return k.Name == a.Kind })
			if i < 0 {
				continue
			}
			if c, ok := op.Data[i].Provider.(data.Checker); ok {
				if err := c.Check(a.Scope); err != nil {
					return nil, fmt.Errorf("set %s, access %d: %w", s.Name, j+1, err)
				}
			}
		}
	}
	for _, k := range op.Data {
		held := slices.ContainsFunc(op.Grants, func(s grant.Set) bool {
			return slices.ContainsFunc(s.Access, func(a grant.Access) bool { return a.Kind == k.Name })
		})
		if !held || k.Needs == "" {
			continue
		}
		needed := func(t agent.Toolset) bool { return t.Name == k.Needs }
		if slices.ContainsFunc(op.Agent.Tools, needed) {
			return nil, fmt.Errorf("the Agent offers toolset %s, which kind %s's provider reaches its store through", k.Needs, k.Name)
		}
		for _, rv := range op.reviewers() {
			if slices.ContainsFunc(rv.Agent.Tools, needed) {
				return nil, fmt.Errorf("reviewer %s offers toolset %s, which kind %s's provider reaches its store through", rv.Name, k.Needs, k.Name)
			}
		}
	}
	return kinds, nil
}

// fill sets every message field, and gives every list one element and every
// map one entry under its key's zero value, each message type once on a path:
// a template that fails over it names a field the Charter lacks, never a nil
// or empty one, but for an index with a literal key.
func fill(m protoreflect.Message, path map[protoreflect.FullName]bool) protoreflect.Message {
	name := m.Descriptor().FullName()
	path[name] = true
	defer delete(path, name)
	fields := m.Descriptor().Fields()
	for i := range fields.Len() {
		f := fields.Get(i)
		msg := f.Message()
		if f.IsMap() {
			msg = f.MapValue().Message()
		}
		filled := func(v protoreflect.Value) protoreflect.Value {
			if msg == nil {
				return v
			}
			return protoreflect.ValueOfMessage(fill(v.Message(), path))
		}
		switch {
		case msg != nil && path[msg.FullName()]:
		case f.IsMap():
			entries := m.Mutable(f).Map()
			entries.Set(f.MapKey().Default().MapKey(), filled(entries.NewValue()))
		case f.IsList():
			list := m.Mutable(f).List()
			list.Append(filled(list.NewElement()))
		case msg != nil:
			m.Set(f, filled(m.NewField(f)))
		}
	}
	return m
}

func GetResult[O proto.Message](ctx context.Context, c client.Client, workflowID string) (*Result[O], error) {
	value, err := c.QueryWorkflow(ctx, workflowID, "", GetResultQueryName)
	if err != nil {
		return nil, err
	}
	var res *operantv1.Result
	if err := value.Get(&res); err != nil {
		return nil, err
	}
	return resultOf[O](res)
}

// GetVerdicts reads every Verdict the Operant's Agent has recorded.
func GetVerdicts(ctx context.Context, c client.Client, workflowID string) ([]*agentv1.Verdict, error) {
	value, err := c.QueryWorkflow(ctx, workflowID, "", GetVerdictsQueryName)
	if err != nil {
		return nil, err
	}
	var res *agentv1.Verdicts
	if err := value.Get(&res); err != nil {
		return nil, err
	}
	return res.GetVerdicts(), nil
}

func newMessage[M proto.Message]() M {
	var zero M
	return zero.ProtoReflect().New().Interface().(M)
}
