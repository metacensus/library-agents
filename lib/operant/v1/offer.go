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
// Charter fields agentFills names, each a path of proto field names joined by
// dots through singular message fields, as issue.number; prefill supplies the
// rest from the delegator's Charter and a copy of the Agent's fill, and the
// workflow enforces it. The Tool is named start_<snake(Name)>, and its
// Description may be set over the generated one. Offer panics on a nil prefill,
// and on an agentFills path that names no field of C, passes through a repeated,
// map or non-message field or a Timestamp or Duration, or overlaps another, as
// issue does issue.number.
func Offer[C, O proto.Message](op Operant[C, O], prefill func(delegatorCharter proto.Message, fill C) C, agentFills ...string) agent.Tool {
	name := "start_" + snake(op.Name)
	if prefill == nil {
		panic(fmt.Sprintf("tool %s: no prefill", name))
	}
	md := newMessage[C]().ProtoReflect().Descriptor()
	fills := make([]fillPath, 0, len(agentFills))
	for _, field := range agentFills {
		path, err := parsePath(md, field)
		if err != nil {
			panic(fmt.Sprintf("tool %s: %v", name, err))
		}
		for _, other := range fills {
			if n := min(len(path), len(other)); slices.Equal(path[:n], other[:n]) {
				panic(fmt.Sprintf("tool %s: %s overlaps %s", name, field, other))
			}
		}
		fills = append(fills, path)
	}
	o := offerOf(op, prefill, fills)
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

// The ApplicationError types of a call whose pre-fill failed, and of one
// whose filled Charter the sub's resolution refuses.
const (
	prefillType = "Prefill"
	narrowType  = "Narrow"
)

type offer[C, O proto.Message] struct {
	name    string
	prefill func(proto.Message, C) C
	fills   []fillPath
	// resolves is the sub's resolution's refusal over a Charter, or ""; nil
	// where the sub holds no Grants.
	resolves func(C) string
}

// offerOf is the offering of op, its resolution run where op holds Grants.
func offerOf[C, O proto.Message](op Operant[C, O], prefill func(proto.Message, C) C, fills []fillPath) offer[C, O] {
	o := offer[C, O]{name: op.Name, prefill: prefill, fills: fills}
	if len(op.Grants) > 0 {
		o.resolves = func(charter C) string {
			_, refused := op.resolve(charter)
			return refused
		}
	}
	return o
}

// fillPath is a field the Agent fills, each field one of the message the field
// before it holds.
type fillPath []protoreflect.FieldDescriptor

func (p fillPath) String() string {
	names := make([]string, len(p))
	for i, f := range p {
		names[i] = string(f.Name())
	}
	return strings.Join(names, ".")
}

// parsePath is the fillPath that field, dotted proto field names, names in md.
func parsePath(md protoreflect.MessageDescriptor, field string) (fillPath, error) {
	var path fillPath
	for name := range strings.SplitSeq(field, ".") {
		if len(path) > 0 {
			through := path[len(path)-1]
			if through.IsList() || through.IsMap() || through.Message() == nil || schema(through.Message(), nil)["properties"] == nil {
				return nil, fmt.Errorf("%s passes through %s, which is not a singular message of fields", field, through.Name())
			}
			md = through.Message()
		}
		f := md.Fields().ByName(protoreflect.Name(name))
		if f == nil {
			return nil, fmt.Errorf("%s is not a field of %s", field, md.FullName())
		}
		path = append(path, f)
	}
	return path, nil
}

// heads is each first field of paths, in order, and under each the rest of the
// paths it starts, none for a field the Agent fills whole.
func heads(paths []fillPath) ([]protoreflect.FieldDescriptor, map[protoreflect.FieldDescriptor][]fillPath) {
	var order []protoreflect.FieldDescriptor
	rest := map[protoreflect.FieldDescriptor][]fillPath{}
	for _, p := range paths {
		if _, ok := rest[p[0]]; !ok {
			order = append(order, p[0])
			rest[p[0]] = nil
		}
		if len(p) > 1 {
			rest[p[0]] = append(rest[p[0]], p[1:])
		}
	}
	return order, rest
}

func (o offer[C, O]) description() string {
	if len(o.fills) == 0 {
		return fmt.Sprintf("Starts a %s sub-Operant, its Charter set for you. Its Result arrives as input.", o.name)
	}
	return fmt.Sprintf("Starts a %s sub-Operant: you fill its Charter's %s, and the rest is set for you. Its Result arrives as input.", o.name, o.fields())
}

// fields is the fields the Agent fills, in order.
func (o offer[C, O]) fields() string {
	names := make([]string, len(o.fills))
	for i, p := range o.fills {
		names[i] = p.String()
	}
	return strings.Join(names, ", ")
}

// outside is the refusal of a fill the sub's resolution refuses. It names
// the fields the Agent fills, the only part of the Charter it chose, and no
// set, kind or scope.
func (o offer[C, O]) outside() string {
	if len(o.fills) == 0 {
		return "the pre-fill's Charter: outside what this sub may reach"
	}
	return o.fields() + ": outside what this sub may reach"
}

// schema is finish's schema of C, cut to the fields the Agent fills, each required.
func (o offer[C, O]) schema(md protoreflect.MessageDescriptor) string {
	out, _ := json.Marshal(cut(md, o.fills)) //nolint:errcheck // cut builds maps of strings, slices and maps, which always marshal
	return string(out)
}

// cut is finish's schema of md cut to paths, each field on them required.
func cut(md protoreflect.MessageDescriptor, paths []fillPath) map[string]any {
	full := schema(md, nil)
	all := full["properties"].(map[string]any)
	order, rest := heads(paths)
	properties, required := map[string]any{}, make([]string, 0, len(order))
	for _, f := range order {
		properties[string(f.Name())] = all[string(f.Name())]
		if inner := rest[f]; inner != nil {
			properties[string(f.Name())] = cut(f.Message(), inner)
		}
		required = append(required, string(f.Name()))
	}
	full["properties"], full["required"] = properties, required
	return full
}

// only refuses an input naming a field of C the Agent does not fill, or
// leaving out one it fills.
func (o offer[C, O]) only(input string) error {
	return only(json.RawMessage(input), o.fills, "")
}

// only refuses an object input, at path under C, naming a field off paths, or,
// below the top level, leaving one out.
func only(input json.RawMessage, paths []fillPath, path string) error {
	var keys map[string]json.RawMessage
	if err := json.Unmarshal(input, &keys); err != nil {
		return err
	}
	order, rest := heads(paths)
	names := slices.Sorted(maps.Keys(keys)) //workflowcheck:ignore the keys are sorted, so every replay checks them in one order
	for _, key := range names {
		if !slices.ContainsFunc(order, func(f protoreflect.FieldDescriptor) bool { return key == string(f.Name()) || key == f.JSONName() }) {
			return fmt.Errorf("%s%s is not yours to fill", path, key)
		}
	}
	for _, f := range order {
		value, ok := keys[string(f.Name())]
		if !ok {
			value, ok = keys[f.JSONName()]
		}
		switch {
		case (!ok || string(value) == "null") && path == "":
			continue // Decode refuses a top-level field left out
		case !ok || string(value) == "null":
			return fmt.Errorf("needs %s%s", path, f.Name())
		}
		if inner := rest[f]; inner != nil {
			if err := only(value, inner, path+string(f.Name())+"."); err != nil {
				return err
			}
		}
	}
	return nil
}

// fill is prefill's Charter, each field the Agent fills set from fill, absent
// where fill lacks it, every other field of its message as prefill left it.
func (o offer[C, O]) fill(delegator proto.Message, fill C) C {
	filled := o.prefill(proto.Clone(delegator), proto.Clone(fill).(C))
	if filled.ProtoReflect().IsValid() {
		filled = proto.Clone(filled).(C)
	} else {
		filled = newMessage[C]()
	}
	from, to := proto.Clone(fill).ProtoReflect(), filled.ProtoReflect()
	for _, path := range o.fills {
		leaf, src, dst := path[len(path)-1], from, to
		for _, f := range path[:len(path)-1] {
			src = src.Get(f).Message()
		}
		set := src.Has(leaf)
		for _, f := range path[:len(path)-1] {
			if !set && !dst.Has(f) {
				dst = nil // nothing to clear
				break
			}
			dst = dst.Mutable(f).Message()
		}
		switch {
		case set:
			dst.Set(leaf, src.Get(leaf))
		case dst != nil:
			dst.Clear(leaf)
		}
	}
	return filled
}

// filling is a filled Charter as recorded: its deterministic marshal, or why
// there is none. Panicked is separate because a panic value may be empty; a
// history recorded before it holds Panic alone. Outside is whether the sub's
// resolution refuses the Charter, omitted where it does not, so an offering
// of a sub without Grants records what it recorded before.
type filling struct {
	Charter       []byte
	Panicked      bool
	Panic         string
	Unmarshalable string
	Outside       bool `json:",omitempty"`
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
// it fills, or the pre-fill's panic, and whether the sub's resolution refuses it.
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
	// Resolved after its marshal, so nothing the sub's Place edits is recorded.
	return filling{Charter: out, Outside: o.resolves != nil && o.resolves(filled) != ""}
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
	if recorded.Outside {
		return nil, refuse(narrowType, o.outside())
	}
	charter := newMessage[C]()
	if err := proto.Unmarshal(recorded.Charter, charter); err != nil {
		return nil, err
	}
	held := &anypb.Any{}
	if err := anypb.MarshalFrom(held, charter, proto.MarshalOptions{Deterministic: true}); err != nil {
		return nil, err
	}
	subs := slices.Sorted(maps.Keys(s.subs)) //workflowcheck:ignore the keys are sorted, so every replay checks them in one order
	for _, id := range subs {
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
	id, _ := json.Marshal(map[string]string{"id": sub.ID()}) //nolint:errcheck // a map of strings always marshals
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
