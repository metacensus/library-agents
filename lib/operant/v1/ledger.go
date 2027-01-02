package operant

import (
	"context"
	"fmt"
	"math"
	"strings"
	"unicode/utf8"

	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/workflow"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/durationpb"

	agentv1 "github.com/metacensus/library-agents/gen/agent/v1"
	operantv1 "github.com/metacensus/library-agents/gen/operant/v1"
	agent "github.com/metacensus/library-agents/lib/agent/v1"
)

const (
	// LedgerKey is the Session key an Operant holds its operantv1.Ledger
	// under, which a new sandbox keeps and no Tool reads or writes.
	LedgerKey = sessionPrefix + "ledger"
	// GetLedgerQueryName answers an operantv1.Ledger.
	GetLedgerQueryName = "GetLedger"
	// ledgerChange gates the ledger (spec Conventions).
	ledgerChange = "ledger-v1"
	// modelCallsChange gates the ledger's model calls (spec Conventions).
	modelCallsChange = "model-calls-v1"
	// headBytes is the most of each string field of its arguments an entry keeps.
	headBytes = 1 << 10
)

// GetLedger reads the Operant's Ledger, through continue-as-new.
func GetLedger(ctx context.Context, c client.Client, workflowID string) (*operantv1.Ledger, error) {
	value, err := c.QueryWorkflow(ctx, workflowID, "", GetLedgerQueryName)
	if err != nil {
		return nil, err
	}
	var ledger *operantv1.Ledger
	if err := value.Get(&ledger); err != nil {
		return nil, err
	}
	return ledger, nil
}

// loadLedger reads the Ledger the Session holds, where the run keeps one.
func (r *run[C, O]) loadLedger() error {
	if r.ledger == nil {
		return nil
	}
	if held := r.agent.State().GetSession()[LedgerKey]; held != nil {
		return held.UnmarshalTo(r.ledger)
	}
	return nil
}

// recordModelCall appends the last turn's model call to the Ledger (spec
// Ledger), where the run records them and the call answered, and writes the
// Ledger to the Session. Its route is the recorded choice's current one, which
// the run called: the first until the run moves.
func (r *run[C, O]) recordModelCall() error {
	called := r.agent.Called()
	if r.ledger == nil || !r.modelCalls || called == nil {
		return nil
	}
	r.ledger.ModelCalls = append(r.ledger.ModelCalls, &operantv1.ModelCall{
		Route:    r.agent.State().GetModelChoice().GetCurrent(),
		Served:   called.Served,
		Usage:    called.Usage,
		MicroUsd: microUSD(called.Usage, r.agent.State().GetModelChoice()),
		Took:     durationpb.New(called.Took),
	})
	return r.saveLedger()
}

// microUSD is usage's cost at the price of choice's current route, in millionths
// of a dollar: each token count times its price per million, summed and
// rounded. A route with no price, or none, costs zero.
func microUSD(usage *agentv1.Usage, choice *agentv1.ModelChoice) uint64 {
	price := agent.CurrentRoute(choice).GetPrice()
	if price == nil {
		return 0
	}
	cost := float64(usage.GetInputTokens())*price.GetInput() +
		float64(usage.GetCacheCreationInputTokens())*price.GetCacheWrite() +
		float64(usage.GetCacheReadInputTokens())*price.GetCacheRead() +
		float64(usage.GetOutputTokens())*price.GetOutput()
	return uint64(math.Round(max(cost, 0)))
}

// validateCanaries refuses a canary without a name, a tag or a mark, a name
// used twice, and an empty mark.
func validateCanaries(canaries []*operantv1.Canary) error {
	names := map[string]bool{}
	for i, c := range canaries {
		switch {
		case c.GetName() == "":
			return fmt.Errorf("canary %d has no name", i+1)
		case names[c.GetName()]:
			return fmt.Errorf("canary %s is named twice", c.GetName())
		case c.GetTag() == operantv1.Tag_TAG_UNSPECIFIED:
			return fmt.Errorf("canary %s has no tag", c.GetName())
		case len(c.GetMarks()) == 0:
			return fmt.Errorf("canary %s has no marks", c.GetName())
		}
		names[c.GetName()] = true
		for _, mark := range c.GetMarks() {
			if mark == "" {
				return fmt.Errorf("canary %s has an empty mark", c.GetName())
			}
		}
	}
	return nil
}

// recordCanaries records the definition's canaries into the Ledger (spec
// Ledger), and writes the Ledger to the Session where it holds one.
func (r *run[C, O]) recordCanaries(ctx workflow.Context) error {
	var recorded *operantv1.Ledger
	err := workflow.SideEffect(ctx, func(workflow.Context) any {
		return &operantv1.Ledger{Canaries: r.op.Canaries}
	}).Get(&recorded)
	if err != nil {
		return err
	}
	r.ledger.Canaries = recorded.GetCanaries()
	if len(r.ledger.Canaries) == 0 {
		return nil
	}
	return r.saveLedger()
}

// record appends one call's entry to the Ledger, with its Detections, acts on
// them (spec Ledger), and writes it to the Session. The stop tools keep none.
func (r *run[C, O]) record(ctx workflow.Context, call *agentv1.ToolCall, args proto.Message, ran bool, out *agentv1.ToolOutput) error {
	if call.GetName() == "finish" || call.GetName() == "quit" {
		return nil
	}
	detections, err := r.detect(ctx, call, args, out)
	if err != nil {
		return err
	}
	entry := &operantv1.LedgerEntry{
		CallId:      call.GetId(),
		Tool:        call.GetName(),
		Error:       out.GetError(),
		OutputBytes: uint32(len(out.GetOutput()) + len(out.GetImage().GetData())),
		Detections:  detections,
	}
	if !ran {
		entry.Refusal = out.GetOutput()
	}
	if args != nil {
		kept := proto.Clone(args)
		head(kept.ProtoReflect())
		entry.Args = &anypb.Any{}
		if err := anypb.MarshalFrom(entry.Args, kept, proto.MarshalOptions{Deterministic: true}); err != nil {
			return err
		}
	}
	r.ledger.Entries = append(r.ledger.Entries, entry)
	for _, d := range detections {
		if d.GetTag() == operantv1.Tag_TAG_CONSEQUENTIAL {
			text := fmt.Sprintf("Detection: canary %s (consequential), touched by %s call %s.", d.GetCanary(), call.GetName(), call.GetId())
			r.escalation = &operantv1.Entry{Kind: operantv1.Kind_KIND_ESCALATION, From: r.me.GetWorkflowId(), Text: text}
		}
	}
	// Written at each append, so a guard's Scope.Load reads every call before its own.
	return r.saveLedger()
}

// saveLedger writes the Ledger to the Session.
func (r *run[C, O]) saveLedger() error {
	held := &anypb.Any{}
	if err := anypb.MarshalFrom(held, r.ledger, proto.MarshalOptions{Deterministic: true}); err != nil {
		return err
	}
	r.agent.State().Session[LedgerKey] = held
	return nil
}

// detect is call's Detections, recorded where the run holds canaries (spec Ledger).
func (r *run[C, O]) detect(ctx workflow.Context, call *agentv1.ToolCall, args proto.Message, out *agentv1.ToolOutput) ([]*operantv1.Detection, error) {
	if len(r.ledger.GetCanaries()) == 0 {
		return nil, nil
	}
	var names []string
	err := workflow.SideEffect(ctx, func(workflow.Context) any {
		return touched(r.ledger.GetCanaries(), call.GetInput(), args, out)
	}).Get(&names)
	if err != nil {
		return nil, err
	}
	tags := map[string]operantv1.Tag{}
	for _, c := range r.ledger.GetCanaries() {
		tags[c.GetName()] = c.GetTag()
	}
	var detections []*operantv1.Detection
	for _, name := range names {
		detections = append(detections, &operantv1.Detection{Canary: name, Tag: tags[name]})
	}
	return detections, nil
}

// touched is the name of each canary a call touched, of input decoded to args
// and answered out, as spec Ledger defines a touch.
func touched(canaries []*operantv1.Canary, input string, args proto.Message, out *agentv1.ToolOutput) []string {
	read := []string{out.GetOutput()}
	if args != nil {
		read = stringsOf(args.ProtoReflect(), read)
	} else {
		read = append(read, input)
	}
	names := []string{}
	for _, c := range canaries {
		if touches(c, read) {
			names = append(names, c.GetName())
		}
	}
	return names
}

func touches(c *operantv1.Canary, read []string) bool {
	for _, mark := range c.GetMarks() {
		for _, s := range read {
			if strings.Contains(s, mark) {
				return true
			}
		}
	}
	return false
}

// stringsOf appends each string m holds, as touched reads them, to read.
func stringsOf(m protoreflect.Message, read []string) []string {
	if held, ok := m.Interface().(*anypb.Any); ok {
		if inner, err := held.UnmarshalNew(); err == nil {
			read = stringsOf(inner.ProtoReflect(), read)
		}
		return read
	}
	m.Range(func(fd protoreflect.FieldDescriptor, v protoreflect.Value) bool {
		switch {
		case fd.IsList():
			list := v.List()
			for i := range list.Len() {
				read = stringOf(fd, list.Get(i), read)
			}
		case fd.IsMap():
			v.Map().Range(func(k protoreflect.MapKey, v protoreflect.Value) bool {
				if fd.MapKey().Kind() == protoreflect.StringKind {
					read = append(read, k.String())
				}
				read = stringOf(fd.MapValue(), v, read)
				return true
			})
		default:
			read = stringOf(fd, v, read)
		}
		return true
	})
	return read
}

func stringOf(fd protoreflect.FieldDescriptor, v protoreflect.Value, read []string) []string {
	switch fd.Kind() {
	case protoreflect.StringKind:
		return append(read, v.String())
	case protoreflect.MessageKind, protoreflect.GroupKind:
		return stringsOf(v.Message(), read)
	}
	return read
}

// head cuts each string field of m, at any depth, inside an Any of a type this
// worker knows too, to its first headBytes, ending on a whole UTF-8 character.
// An Any of a type it does not know is kept whole.
func head(m protoreflect.Message) {
	if held, ok := m.Interface().(*anypb.Any); ok {
		headAny(held)
		return
	}
	// Range lets f set the field it is given, and f sets no other.
	m.Range(func(fd protoreflect.FieldDescriptor, v protoreflect.Value) bool {
		switch {
		case fd.IsList():
			list := v.List()
			for i := range list.Len() {
				list.Set(i, headValue(fd, list.Get(i)))
			}
		case fd.IsMap():
			entries := v.Map()
			entries.Range(func(k protoreflect.MapKey, v protoreflect.Value) bool {
				entries.Set(k, headValue(fd.MapValue(), v))
				return true
			})
		default:
			m.Set(fd, headValue(fd, v))
		}
		return true
	})
}

// headAny cuts what held holds, and holds it again; a marshal that fails
// leaves held as it was.
func headAny(held *anypb.Any) {
	inner, err := held.UnmarshalNew()
	if err != nil {
		return
	}
	head(inner.ProtoReflect())
	cut := &anypb.Any{}
	if anypb.MarshalFrom(cut, inner, proto.MarshalOptions{Deterministic: true}) == nil {
		held.Value = cut.GetValue()
	}
}

func headValue(fd protoreflect.FieldDescriptor, v protoreflect.Value) protoreflect.Value {
	switch fd.Kind() {
	case protoreflect.StringKind:
		return protoreflect.ValueOfString(headOf(v.String()))
	case protoreflect.MessageKind, protoreflect.GroupKind:
		head(v.Message())
	}
	return v
}

// headOf is s's first headBytes, backed off to a character's start.
func headOf(s string) string {
	if len(s) <= headBytes {
		return s
	}
	n := headBytes
	for n > 0 && !utf8.RuneStart(s[n]) {
		n--
	}
	return s[:n]
}
