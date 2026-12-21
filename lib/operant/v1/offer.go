package operant

import (
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"unicode"

	"go.temporal.io/sdk/workflow"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/known/anypb"

	agentv1 "github.com/metacensus/library-agents/gen/agent/v1"
	agent "github.com/metacensus/library-agents/lib/agent/v1"
)

// Offer is a Tool that starts op as a sub-Operant. The Agent supplies only the
// Charter fields agentFills names (proto field names, top level); prefill
// supplies the rest from the delegator's Charter and a copy of the Agent's
// fill, and the workflow enforces it. The Tool is named start_<snake(Name)>,
// and its Description may be set over the generated one. Offer panics on a
// nil prefill, and on an agentFills name that is not a top-level field of C
// or is given twice.
func Offer[C, O proto.Message](op Operant[C, O], prefill func(delegatorCharter proto.Message, fill C) C, agentFills ...string) agent.Tool {
	name := "start_" + snake(op.Name)
	if prefill == nil {
		panic(fmt.Sprintf("tool %s: no prefill", name))
	}
	md := newMessage[C]().ProtoReflect().Descriptor()
	fills := make([]protoreflect.FieldDescriptor, 0, len(agentFills))
	for _, field := range agentFills {
		f := md.Fields().ByName(protoreflect.Name(field))
		switch {
		case f == nil:
			panic(fmt.Sprintf("tool %s: %s is not a field of %s", name, field, md.FullName()))
		case slices.Contains(fills, f):
			panic(fmt.Sprintf("tool %s: %s is given twice", name, field))
		}
		fills = append(fills, f)
	}
	o := offer[C, O]{name: op.Name, prefill: prefill, fills: fills}
	tool := agent.New(name, o.description(), o.schema(md), o.call)
	decode := tool.Decode
	tool.Decode = func(input string) (proto.Message, error) {
		if err := o.only(input); err != nil {
			return nil, fmt.Errorf("%s: %w", name, err)
		}
		return decode(input)
	}
	return tool
}

// Fixed is a pre-fill that ignores the delegator's Charter and the fill.
func Fixed[C proto.Message](c C) func(proto.Message, C) C {
	return func(proto.Message, C) C { return proto.Clone(c).(C) }
}

// Offered is the toolset "operants" holding the offered tools.
func Offered(tools ...agent.Tool) agent.Toolset {
	return agent.Toolset{Name: "operants", Tools: tools, InWorkflow: true}
}

// prefillType is the ApplicationError type of a call whose pre-fill failed.
const prefillType = "Prefill"

type offer[C, O proto.Message] struct {
	name    string
	prefill func(proto.Message, C) C
	fills   []protoreflect.FieldDescriptor
}

func (o offer[C, O]) description() string {
	if len(o.fills) == 0 {
		return fmt.Sprintf("Starts a %s sub-Operant, its Charter set for you. Its Result arrives as input.", o.name)
	}
	names := make([]string, len(o.fills))
	for i, f := range o.fills {
		names[i] = string(f.Name())
	}
	return fmt.Sprintf("Starts a %s sub-Operant: you fill its Charter's %s, and the rest is set for you. Its Result arrives as input.", o.name, strings.Join(names, ", "))
}

// schema is finish's schema of C, cut to the fields the Agent fills, each required.
func (o offer[C, O]) schema(md protoreflect.MessageDescriptor) string {
	full := schema(md, nil)
	all := full["properties"].(map[string]any)
	properties, required := map[string]any{}, make([]string, 0, len(o.fills))
	for _, f := range o.fills {
		properties[string(f.Name())] = all[string(f.Name())]
		required = append(required, string(f.Name()))
	}
	full["properties"], full["required"] = properties, required
	out, _ := json.Marshal(full)
	return string(out)
}

// only refuses an input naming a field of C the Agent does not fill.
func (o offer[C, O]) only(input string) error {
	var keys map[string]json.RawMessage
	if err := json.Unmarshal([]byte(input), &keys); err != nil {
		return err
	}
	for _, key := range slices.Sorted(maps.Keys(keys)) {
		if !slices.ContainsFunc(o.fills, func(f protoreflect.FieldDescriptor) bool { return key == string(f.Name()) || key == f.JSONName() }) {
			return fmt.Errorf("%s is not yours to fill", key)
		}
	}
	return nil
}

// fill is prefill's Charter, each field the Agent fills set from fill, absent where fill lacks it.
func (o offer[C, O]) fill(delegator proto.Message, fill C) C {
	filled := o.prefill(proto.Clone(delegator), proto.Clone(fill).(C))
	if filled.ProtoReflect().IsValid() {
		filled = proto.Clone(filled).(C)
	} else {
		filled = newMessage[C]()
	}
	from, to := proto.Clone(fill).ProtoReflect(), filled.ProtoReflect()
	for _, f := range o.fills {
		if from.Has(f) {
			to.Set(f, from.Get(f))
		} else {
			to.Clear(f)
		}
	}
	return filled
}

// filling is a filled Charter as recorded: its deterministic marshal, or why
// there is none. Panicked is separate because a panic value may be empty; a
// history recorded before it holds Panic alone.
type filling struct {
	Charter       []byte
	Panicked      bool
	Panic         string
	Unmarshalable string
}

// refusal is why the call refuses, or "" where it holds a Charter.
func (f filling) refusal() string {
	switch {
	case f.Panicked || f.Panic != "":
		return "the pre-fill failed: " + f.Panic
	case f.Unmarshalable != "":
		return "the filled Charter cannot be recorded: " + f.Unmarshalable
	}
	return ""
}

// filled runs the pre-fill over the delegator's Charter, recording the Charter
// it fills, or the pre-fill's panic.
func (o offer[C, O]) filled(delegator proto.Message, fill C) (f filling) {
	defer func() {
		if p := recover(); p != nil {
			f = filling{Panicked: true, Panic: fmt.Sprint(p)}
		}
	}()
	filled := o.fill(delegator, fill)
	// A marshal that fails is not the pre-fill's panic.
	out, err := proto.MarshalOptions{Deterministic: true}.Marshal(filled)
	if err != nil {
		return filling{Unmarshalable: err.Error()}
	}
	return filling{Charter: out}
}

// call starts the sub, its filled Charter recorded once, so a new pre-fill
// never reaches a run in flight.
func (o offer[C, O]) call(ctx workflow.Context, _ *agent.Session, fill C) (*agentv1.ToolOutput, error) {
	s, ok := ctx.Value(scopeKey{}).(*scope)
	if !ok || s.plain {
		return nil, refuse(NotDelegatorType, "no Operant's run: an offered Operant starts from an Operant's Agent")
	}
	s.drain()
	var recorded filling
	err := workflow.SideEffect(ctx, func(workflow.Context) any { return o.filled(s.charter, fill) }).Get(&recorded)
	if err != nil {
		return nil, err
	}
	if why := recorded.refusal(); why != "" {
		return nil, refuse(prefillType, why)
	}
	charter := newMessage[C]()
	if err := proto.Unmarshal(recorded.Charter, charter); err != nil {
		return nil, err
	}
	held := &anypb.Any{}
	if err := anypb.MarshalFrom(held, charter, proto.MarshalOptions{Deterministic: true}); err != nil {
		return nil, err
	}
	for _, id := range slices.Sorted(maps.Keys(s.subs)) {
		if sub := s.subs[id]; sub.GetName() == o.name && !sub.GetClosed() && proto.Equal(sub.GetCharter(), held) {
			return nil, refuse(SubAlreadyStartedType, id+" is started on this Charter and not closed")
		}
	}
	// The first ordinal free: a sub of the name started with a numeric key may hold one.
	n := 1
	for s.subs[s.id+"/"+o.name+"-"+strconv.Itoa(n)] != nil {
		n++
	}
	sub, err := Start[C, O](ctx, o.name, charter, StartOptions{Key: strconv.Itoa(n)})
	if err != nil {
		return nil, err
	}
	s.subs[sub.ID()].Offered = true
	if err := s.save(); err != nil {
		return nil, err
	}
	id, _ := json.Marshal(map[string]string{"id": sub.ID()})
	return &agentv1.ToolOutput{Output: string(id) + "\nIts Result arrives as input. End your turn to wait for it."}, nil
}

// snake is name, a Go identifier, in snake case: LeadWorker is lead_worker.
func snake(name string) string {
	runes := []rune(name)
	var b strings.Builder
	for i, c := range runes {
		switch {
		case unicode.IsUpper(c):
			if i > 0 && (unicode.IsLower(runes[i-1]) || unicode.IsDigit(runes[i-1])) {
				b.WriteByte('_')
			}
			b.WriteRune(unicode.ToLower(c))
		case unicode.IsLetter(c), unicode.IsDigit(c):
			b.WriteRune(c)
		default:
			b.WriteByte('_')
		}
	}
	return b.String()
}
