package operant

import (
	"context"
	"unicode/utf8"

	"go.temporal.io/sdk/client"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/known/anypb"

	agentv1 "github.com/metacensus/library-agents/gen/agent/v1"
	operantv1 "github.com/metacensus/library-agents/gen/operant/v1"
)

const (
	// LedgerKey is the Session key an Operant holds its operantv1.Ledger
	// under, which a new sandbox keeps and no Tool reads or writes.
	LedgerKey = sessionPrefix + "ledger"
	// GetLedgerQueryName answers an operantv1.Ledger.
	GetLedgerQueryName = "GetLedger"
	// ledgerChange gates the ledger (spec Conventions).
	ledgerChange = "ledger-v1"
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

// record appends one call's entry to the Ledger, and writes it to the
// Session. The stop tools keep none.
func (r *run[C, O]) record(call *agentv1.ToolCall, args proto.Message, ran bool, out *agentv1.ToolOutput) error {
	if call.GetName() == "finish" || call.GetName() == "quit" {
		return nil
	}
	entry := &operantv1.LedgerEntry{
		CallId:      call.GetId(),
		Tool:        call.GetName(),
		Error:       out.GetError(),
		OutputBytes: uint32(len(out.GetOutput()) + len(out.GetImage().GetData())),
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
	// Written at each append, so a guard's Scope.Load reads every call before its own.
	held := &anypb.Any{}
	if err := anypb.MarshalFrom(held, r.ledger, proto.MarshalOptions{Deterministic: true}); err != nil {
		return err
	}
	r.agent.State().Session[LedgerKey] = held
	return nil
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
