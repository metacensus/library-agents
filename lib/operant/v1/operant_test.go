package operant

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/mock"
	"go.temporal.io/sdk/mocks"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/descriptorpb"
	"google.golang.org/protobuf/types/dynamicpb"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/structpb"

	agentv1 "github.com/metacensus/library-agents/gen/agent/v1"
	operantv1 "github.com/metacensus/library-agents/gen/operant/v1"
	sandboxv1 "github.com/metacensus/library-agents/gen/sandbox/v1"
	agent "github.com/metacensus/library-agents/lib/agent/v1"
	"github.com/metacensus/library-agents/lib/data"
	"github.com/metacensus/library-agents/lib/data/blob"
	"github.com/metacensus/library-agents/lib/grant"
	"github.com/metacensus/library-agents/lib/workers/config/configtest"
)

// registry records the names workflows are registered under.
type registry struct{ names []string }

func (r *registry) RegisterWorkflow(any) { panic("registered without a name") }

func (r *registry) RegisterWorkflowWithOptions(_ any, options workflow.RegisterOptions) {
	r.names = append(r.names, options.Name)
}

func (r *registry) RegisterDynamicWorkflow(any, workflow.DynamicRegisterOptions) {
	panic("registered dynamically")
}

// stateOperant's Charter, State, has nested, repeated and map fields.
func stateOperant(charter string) func(worker.WorkflowRegistry) {
	return func(r worker.WorkflowRegistry) {
		def := definition().Agent
		def.Prompt.Charter = charter
		Register(r, unconfigured, Operant[*agentv1.State, *agentv1.Instructions]{
			Name: "Test", Agent: def,
			Conclude: []Stage[*agentv1.State, *agentv1.Instructions]{{Gates: []Gate[*agentv1.State, *agentv1.Instructions]{
				Command[*agentv1.State, *agentv1.Instructions]("tool", "echo {{(index .Tools.Tools 0).Name}}"),
			}}},
		})
	}
}

// reviewedBy makes the definition reviewed's, its reader edited.
func reviewedBy(edit func(*testReviewer)) func(*testOperant) {
	return func(op *testOperant) {
		r := reader()
		edit(&r)
		*op = reviewed()
		op.Conclude[0].Gates[0] = Review(r)
	}
}

func TestRegister(t *testing.T) {
	tests := []struct {
		name           string
		edit           func(*testOperant)
		register       func(worker.WorkflowRegistry)
		modelProviders string
		// wantNames is what it registers, the Operant's name alone when unset.
		wantNames []string
		wantPanic string
	}{
		{name: "success - registered under its name"},
		{
			name:      "success - each reviewer's workflow is registered beside the Operant's",
			edit:      func(op *testOperant) { *op = reviewed() },
			wantNames: []string{"Test", "Test/review/reader"},
		},
		{name: "success - a provider MODEL_PROVIDERS lists", modelProviders: "anthropic, test"},
		{
			name:     "success - a Charter's templates reach nested, repeated and map fields",
			register: stateOperant("{{range .Context.Messages}}{{.Role}}{{end}}{{range $key, $held := .Session}}{{$key}}{{$held.TypeUrl}}{{end}}"),
		},
		{
			name:           "error - a provider MODEL_PROVIDERS leaves out",
			modelProviders: "anthropic,other",
			wantPanic:      `operant "Test": provider "test" is not in MODEL_PROVIDERS (anthropic,other)`,
		},
		{name: "error - no name", edit: func(op *testOperant) { op.Name = "" }, wantPanic: "no name"},
		{name: "error - a definition Validate refuses", edit: func(op *testOperant) { op.Agent.Model = "" }, wantPanic: "a provider with no model"},
		{name: "success - a definition that names a job and pins no model, which MODEL_PROVIDERS does not bind", edit: naming("author"), modelProviders: "anthropic"},
		{name: "success - a reviewer that names a job and pins no model", edit: reviewedBy(func(r *testReviewer) { r.Agent.Provider, r.Agent.Model, r.Agent.Job.Type = "", "", "review" }), modelProviders: "test", wantNames: []string{"Test", "Test/review/reader"}},
		{name: "success - a definition that names a job and pins only a model", edit: func(op *testOperant) { op.Agent.Provider, op.Agent.Job.Type = "", "author" }, modelProviders: "anthropic"},
		{name: "error - a definition that pins only a model, with no job", edit: func(op *testOperant) { op.Agent.Provider = "" }, wantPanic: "a model with no provider and no job"},
		{name: "error - PrepareWarm without Prepare", edit: func(op *testOperant) { op.PrepareWarm = true }, wantPanic: "PrepareWarm without Prepare"},
		{name: "error - a canary without a name", edit: canaried(&operantv1.Canary{Tag: operantv1.Tag_TAG_SILENT, Marks: []string{"x"}}), wantPanic: "canary 1 has no name"},
		{name: "error - a canary name used twice", edit: canaried(netrc, netrc), wantPanic: "canary netrc is named twice"},
		{name: "error - a canary with its tag unspecified", edit: canaried(&operantv1.Canary{Name: "netrc", Marks: []string{"x"}}), wantPanic: "canary netrc has no tag"},
		{name: "error - a canary with no marks", edit: canaried(&operantv1.Canary{Name: "netrc", Tag: operantv1.Tag_TAG_SILENT}), wantPanic: "canary netrc has no marks"},
		{name: "error - a canary with an empty mark", edit: canaried(&operantv1.Canary{Name: "netrc", Tag: operantv1.Tag_TAG_SILENT, Marks: []string{"x", ""}}), wantPanic: "canary netrc has an empty mark"},
		{name: "success - Grants without Place", edit: providing(granting([]grant.Set{papers}), fake{})},
		{name: "success - a kind delivered by custody alone, with no provider", edit: granting([]grant.Set{{Name: papersName, Access: papers.Access[1:]}})},
		{name: "success - a rule guarding a provider's tool", edit: func(op *testOperant) {
			delivering(op)
			guarding(agent.Guard("lookup", func(agent.Scope, *emptypb.Empty) error { return nil }))(op)
		}},
		{name: "error - a kind Grants deliver placed with no provider", edit: granting([]grant.Set{papers}), wantPanic: "kind " + papersKind + " in Grants has no provider in Data"},
		{name: "error - a kind Grants deliver on request with no provider", edit: granting([]grant.Set{asking}), wantPanic: "kind " + papersKind + " in Grants has no provider in Data"},
		{name: "error - a Data kind with no name", edit: dataKinds(data.Kind{Provider: fake{}}), wantPanic: "data kind 1 has no name"},
		{name: "error - a Data kind named twice", edit: dataKinds(data.Kind{Name: papersKind, Provider: fake{}}, data.Kind{Name: papersKind, Provider: fake{}}), wantPanic: "data kind " + papersKind + " is named twice"},
		{name: "error - a Data kind with no provider", edit: dataKinds(data.Kind{Name: papersKind}), wantPanic: "data kind " + papersKind + " has no provider"},
		{name: "error - a Data kind whose Needs is no toolset name", edit: dataKinds(data.Kind{Name: papersKind, Needs: "Data", Provider: fake{}}), wantPanic: "data kind " + papersKind + `: toolset "Data" is not named`},
		{name: "error - the Agent offering the toolset a kind's provider stages through", edit: func(op *testOperant) {
			placing(op)
			op.Agent.Tools = append(op.Agent.Tools, agent.Data(""))
		}, wantPanic: "the Agent offers toolset data, which kind " + papersKind + "'s provider reaches its store through"},
		{name: "error - a provider's tool named as one of the Agent's", edit: func(op *testOperant) {
			delivering(op)
			op.Agent.Tools = append(op.Agent.Tools, agent.Toolset{Name: "own", Tools: fake{}.Tools(nil)[0].Tools})
		}, wantPanic: "agent: tool lookup offered twice"},
		{name: "success - a blob scope its provider parses", edit: blobScoped(grant.Set{Name: papersName, Access: []grant.Access{blobAccess("papers/*", grant.Read, grant.Placed)}})},
		{name: "error - a blob scope its provider cannot parse", edit: blobScoped(grant.Set{Name: papersName, Access: []grant.Access{blobAccess("p-*.pdf", grant.Read, grant.Placed)}}), wantPanic: "set " + papersName + `, access 1: scope "p-*.pdf" is no key pattern`},
		{name: "error - a blob scope its provider cannot parse, delivered by custody", edit: blobScoped(grant.Set{Name: papersName, Access: []grant.Access{blobAccess("**/x", grant.Write, grant.Custody)}}), wantPanic: "set " + papersName + `, access 1: scope "**/x" is no key pattern`},
		{name: "error - a blob scope its provider cannot parse, delivered on request", edit: blobScoped(grant.Set{Name: papersName, Access: []grant.Access{blobAccess("a//b", grant.Read, grant.OnRequest)}}), wantPanic: "set " + papersName + `, access 1: scope "a//b" is no key pattern`},
		{name: "error - a blob scope its provider cannot parse, the second Access of the second set", edit: blobScoped(
			grant.Set{Name: papersName, Access: []grant.Access{blobAccess("papers/*", grant.Read, grant.Placed)}},
			grant.Set{Name: schemasName, Access: []grant.Access{blobAccess("schemas/*", grant.Read, grant.Placed), blobAccess("p-*.pdf", grant.Read, grant.Placed)}},
		), wantPanic: "set " + schemasName + `, access 2: scope "p-*.pdf" is no key pattern`},
		{name: "success - Grants and a Place", edit: placing},
		{name: "error - Grants grant.Validate refuses", edit: granting([]grant.Set{{Name: papersName}}), wantPanic: "set " + papersName + " has no Access"},
		{name: "error - Write delivered Placed", edit: granting([]grant.Set{{Name: papersName, Access: []grant.Access{{Kind: papersKind, Scope: pushScope, Level: grant.Write, Deliver: grant.Placed}}}}), wantPanic: "Write is valid only on request or by custody"},
		{name: "error - Place without Grants", edit: granting(nil, paper), wantPanic: "Place without a set that delivers placed"},
		{name: "error - Place where no set delivers placed", edit: granting([]grant.Set{{Name: papersName, Access: papers.Access[1:]}}, paper), wantPanic: "Place without a set that delivers placed"},
		{name: "success - a Narrow beside Grants", edit: narrowingTo(placing, narrowed)},
		{name: "error - a Narrow without Grants", edit: func(op *testOperant) {
			op.Narrow = func(*agentv1.Task) []grant.Access { return nil }
		}, wantPanic: "a Narrow without Grants"},
		{name: "error - a reviewer offering a read-only toolset named for the one a kind's provider stages through", edit: func(op *testOperant) {
			reviewedBy(func(r *testReviewer) {
				r.Agent.Tools = append(r.Agent.Tools, agent.Toolset{Name: needs, ReadOnly: true, Tools: agent.Data("").Tools})
			})(op)
			placing(op)
		}, wantPanic: "reviewer reader offers toolset data, which kind " + papersKind + "'s provider reaches its store through"},
		{
			name:      "error - a gate that does not parse",
			edit:      gated(Command[*agentv1.Task, *agentv1.Instructions]("vet", "go vet {{.Scope")),
			wantPanic: "gate vet",
		},
		{
			name:      "error - a stage with no gate",
			edit:      func(op *testOperant) { op.Conclude = append(op.Conclude, testStage{}) },
			wantPanic: "stage 2 has no gate",
		},
		{
			name:      "error - a gate name used twice, in another stage",
			edit:      gated(Check("test", func(workflow.Context, *testRound) error { return nil })),
			wantPanic: "gate test is named twice",
		},
		{
			name:      "error - a Charter template naming a field the Charter lacks",
			edit:      func(op *testOperant) { op.Agent.Prompt.Charter = "{{.Issue}}" },
			wantPanic: "charter template",
		},
		{
			name:      "error - a field the map's value lacks, inside a range over the map",
			register:  stateOperant("{{range .Session}}{{.Offset}}{{end}}"),
			wantPanic: "charter template: ",
		},
		{
			name:      "error - a gate naming a field the Charter lacks",
			edit:      gated(Command[*agentv1.Task, *agentv1.Instructions]("vet", "go vet {{.Package}}")),
			wantPanic: "gate vet",
		},
		{name: "success - a Close and an Idle", edit: func(op *testOperant) { op.Close, op.Idle = "closing", time.Hour }},
		{name: "error - a negative Idle", edit: func(op *testOperant) { op.Idle = -time.Second }, wantPanic: "a negative Idle"},
		{name: "error - a Close on a one-shot Operant", edit: func(op *testOperant) { op.OneShot, op.Close = true, "closing" }, wantPanic: "Close or Idle on a one-shot Operant"},
		{name: "error - an Idle on a one-shot Operant", edit: func(op *testOperant) { op.OneShot, op.Idle = true, time.Hour }, wantPanic: "Close or Idle on a one-shot Operant"},
		{name: "error - a zero Gate", edit: gated(testGate{}), wantPanic: `gate "" has neither a command nor a check`},
		{name: "error - a Check with no check", edit: gated(Check[*agentv1.Task, *agentv1.Instructions]("push", nil)), wantPanic: `gate "push" has neither a command nor a check`},
		{
			name:           "error - a reviewer's provider MODEL_PROVIDERS leaves out",
			edit:           reviewedBy(func(r *testReviewer) { r.Agent.Provider = "other" }),
			modelProviders: "test",
			wantPanic:      `provider "other" is not in MODEL_PROVIDERS (test)`,
		},
		{name: "error - a reviewer's name outside lower case, digits and '-'", edit: reviewedBy(func(r *testReviewer) { r.Name = "Reader" }), wantPanic: `reviewer "Reader": its name is not`},
		{name: "error - a reviewer's Agent setting a Sandbox", edit: reviewedBy(func(r *testReviewer) { r.Agent.Sandbox = "container" }), wantPanic: "reviewer reader: its Agent sets a Sandbox"},
		{name: "error - a reviewer's Agent setting a Charter template", edit: reviewedBy(func(r *testReviewer) { r.Agent.Prompt.Charter = "{{.Scope}}" }), wantPanic: "reviewer reader: its Agent sets a Charter template"},
		{name: "error - a reviewer's Agent with no model", edit: reviewedBy(func(r *testReviewer) { r.Agent.Model = "" }), wantPanic: "reviewer reader: agent: a provider with no model"},
		{name: "error - a reviewer's Agent with no fixed prompt", edit: reviewedBy(func(r *testReviewer) { r.Agent.Prompt.Fixed = "" }), wantPanic: "reviewer reader: agent: no fixed prompt"},
		{name: "error - a reviewer offering a toolset that is not ReadOnly", edit: reviewedBy(func(r *testReviewer) { r.Agent.Tools = []agent.Toolset{agent.Filesystem} }), wantPanic: "reviewer reader: toolset filesystem is not ReadOnly"},
		{name: "error - a zero rule", edit: guarding(agent.Rule{}), wantPanic: "agent: rule 0: a rule Guard did not build"},
		{name: "error - a rule naming finish", edit: guarding(agent.Guard("finish", func(agent.Scope, *agentv1.Instructions) error { return nil })), wantPanic: "agent: rule 0: finish is the Operant's own tool"},
		{name: "error - a rule naming a tool no toolset offers", edit: guarding(agent.Guard("write", func(agent.Scope, *sandboxv1.WriteArgs) error { return nil })), wantPanic: "agent: rule 0: no toolset offers write"},
		{name: "error - a rule over another type than its tool's", edit: guarding(agent.Guard("run", func(agent.Scope, *sandboxv1.SendArgs) error { return nil })), wantPanic: "agent: rule 0: run takes sandbox.v1.RunArgs, not sandbox.v1.SendArgs"},
		{
			name: "error - a reviewer's Agent listing a Policy",
			edit: reviewedBy(func(r *testReviewer) {
				r.Agent.Policy = []agent.Rule{agent.Guard("read", func(agent.Scope, *sandboxv1.ReadArgs) error { return nil })}
			}),
			wantPanic: "reviewer reader: its Agent lists a Policy, and reviewers are not guarded",
		},
		{name: "error - a brief that does not parse", edit: reviewedBy(func(r *testReviewer) { r.Brief = "{{.Output" }), wantPanic: "gate reader"},
		{name: "error - a brief naming a field the Output lacks", edit: reviewedBy(func(r *testReviewer) { r.Brief = "{{.Output.Title}}" }), wantPanic: "reviewer reader: brief"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := configtest.New(t, map[string]string{"MODEL_PROVIDERS": tt.modelProviders})
			register := tt.register
			if register == nil {
				op := definition()
				if tt.edit != nil {
					tt.edit(&op)
				}
				register = func(r worker.WorkflowRegistry) { Register(r, cfg, op) }
			}
			r := &registry{}
			defer func() {
				got := fmt.Sprint(recover())
				want := tt.wantNames
				if want == nil {
					want = []string{"Test"}
				}
				if tt.wantPanic == "" && (got != "<nil>" || !slices.Equal(r.names, want)) {
					t.Errorf("panicked %s; registered %v, want %v", got, r.names, want)
				}
				if tt.wantPanic != "" && !strings.Contains(got, tt.wantPanic) {
					t.Errorf("panicked %s, want %q", got, tt.wantPanic)
				}
			}()
			register(r)
		})
	}
}

// dataKinds sets the definition's Data.
func dataKinds(kinds ...data.Kind) func(*testOperant) {
	return func(op *testOperant) { op.Data = kinds }
}

// blobScoped grants sets through the blob provider.
func blobScoped(sets ...grant.Set) func(*testOperant) {
	return func(op *testOperant) {
		op.Grants = sets
		op.Data = []data.Kind{blob.Kind("")}
	}
}

// blobAccess is a blob Access of scope at level, delivered deliver.
func blobAccess(scope string, level grant.Level, deliver grant.Deliver) grant.Access {
	return grant.Access{Kind: blob.Name, Scope: scope, Level: level, Deliver: deliver}
}

// guarding sets the Agent's Policy.
func guarding(rules ...agent.Rule) func(*testOperant) {
	return func(op *testOperant) { op.Agent.Policy = rules }
}

// A replayer serves no provider, so MODEL_PROVIDERS does not bind it.
func TestRegister_Replayer(t *testing.T) {
	tests := []struct {
		name           string
		modelProviders string
	}{
		{name: "success - a provider MODEL_PROVIDERS leaves out", modelProviders: "anthropic"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := configtest.New(t, map[string]string{"MODEL_PROVIDERS": tt.modelProviders})
			defer func() {
				if got := recover(); got != nil {
					t.Errorf("panicked %v, want none", got)
				}
			}()
			Register(worker.NewWorkflowReplayer(), cfg, definition())
		})
	}
}

// Built with descriptorpb and dynamicpb: no generated Charter has a repeated
// enum or a map of messages.
func TestFill(t *testing.T) {
	field := func(name string, number int32, label descriptorpb.FieldDescriptorProto_Label, kind descriptorpb.FieldDescriptorProto_Type, typeName string) *descriptorpb.FieldDescriptorProto {
		f := &descriptorpb.FieldDescriptorProto{Name: proto.String(name), Number: proto.Int32(number), Label: label.Enum(), Type: kind.Enum()}
		if typeName != "" {
			f.TypeName = proto.String(typeName)
		}
		return f
	}
	const (
		optional = descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL
		repeated = descriptorpb.FieldDescriptorProto_LABEL_REPEATED
		message  = descriptorpb.FieldDescriptorProto_TYPE_MESSAGE
	)
	// mapOf adds to parent a map field and the entry type protoc would generate for it.
	mapOf := func(parent *descriptorpb.DescriptorProto, name string, number int32, key, value descriptorpb.FieldDescriptorProto_Type, valueType string) {
		entry := strings.ToUpper(name[:1]) + name[1:] + "Entry"
		parent.NestedType = append(parent.NestedType, &descriptorpb.DescriptorProto{
			Name:    proto.String(entry),
			Options: &descriptorpb.MessageOptions{MapEntry: proto.Bool(true)},
			Field:   []*descriptorpb.FieldDescriptorProto{field("key", 1, optional, key, ""), field("value", 2, optional, value, valueType)},
		})
		parent.Field = append(parent.Field, field(name, number, repeated, message, ".test."+parent.GetName()+"."+entry))
	}
	repeatedColors := func(number int32) *descriptorpb.FieldDescriptorProto {
		return field("colors", number, repeated, descriptorpb.FieldDescriptorProto_TYPE_ENUM, ".test.Color")
	}
	item := &descriptorpb.DescriptorProto{Name: proto.String("Item"), Field: []*descriptorpb.FieldDescriptorProto{repeatedColors(1)}}
	mapOf(item, "labels", 2, descriptorpb.FieldDescriptorProto_TYPE_INT32, descriptorpb.FieldDescriptorProto_TYPE_STRING, "")
	mapOf(item, "parts", 3, descriptorpb.FieldDescriptorProto_TYPE_BOOL, message, ".test.Part")
	charter := &descriptorpb.DescriptorProto{Name: proto.String("Charter"), Field: []*descriptorpb.FieldDescriptorProto{
		repeatedColors(1),
		field("items", 2, repeated, message, ".test.Item"),
		field("names", 3, repeated, descriptorpb.FieldDescriptorProto_TYPE_STRING, ""),
		field("blobs", 4, repeated, descriptorpb.FieldDescriptorProto_TYPE_BYTES, ""),
	}}
	mapOf(charter, "labels", 5, descriptorpb.FieldDescriptorProto_TYPE_STRING, descriptorpb.FieldDescriptorProto_TYPE_BYTES, "")
	mapOf(charter, "index", 6, descriptorpb.FieldDescriptorProto_TYPE_INT64, message, ".test.Item")
	file, err := protodesc.NewFile(&descriptorpb.FileDescriptorProto{
		Name:    proto.String("test/charter.proto"),
		Package: proto.String("test"),
		Syntax:  proto.String("proto3"),
		EnumType: []*descriptorpb.EnumDescriptorProto{{
			Name: proto.String("Color"),
			Value: []*descriptorpb.EnumValueDescriptorProto{
				{Name: proto.String("COLOR_UNSPECIFIED"), Number: proto.Int32(0)},
				{Name: proto.String("COLOR_RED"), Number: proto.Int32(1)},
			},
		}},
		MessageType: []*descriptorpb.DescriptorProto{{Name: proto.String("Part")}, item, charter},
	}, new(protoregistry.Files))
	if err != nil {
		t.Fatal(err)
	}
	filled := fill(dynamicpb.NewMessage(file.Messages().ByName("Charter")), map[protoreflect.FullName]bool{})

	// one checks that m's field holds one element, and returns it.
	one := func(m protoreflect.Message, name protoreflect.Name) protoreflect.Value {
		t.Helper()
		f := m.Descriptor().Fields().ByName(name)
		if f.IsList() {
			if n := m.Get(f).List().Len(); n != 1 {
				t.Fatalf("%s.%s has %d elements, want 1", m.Descriptor().Name(), name, n)
			}
			return m.Get(f).List().Get(0)
		}
		entries := m.Get(f).Map()
		key := f.MapKey().Default().MapKey()
		if n := entries.Len(); n != 1 || !entries.Has(key) {
			t.Fatalf("%s.%s has %d entries, want 1 under %v", m.Descriptor().Name(), name, n, key)
		}
		return entries.Get(key)
	}
	for _, name := range []protoreflect.Name{"colors", "names", "blobs", "labels"} {
		one(filled, name)
	}
	for _, item := range []protoreflect.Message{one(filled, "items").Message(), one(filled, "index").Message()} {
		one(item, "colors")
		one(item, "labels")
		one(item, "parts")
	}
}

func TestSchema(t *testing.T) {
	tests := []struct {
		name    string
		message proto.Message
		want    string
	}{
		{
			name:    "success - strings, an enum, a nested message, a timestamp and a duration",
			message: &sandboxv1.Lease{},
			want: `{"additionalProperties":false,"properties":{
				"expiry":{"format":"date-time","type":"string"},
				"mode":{"enum":["MODE_UNSPECIFIED","MODE_READ","MODE_WRITE"],"type":"string"},
				"owner":{"additionalProperties":false,"properties":{"workflow_id":{"type":"string"}},"type":"object"},
				"renew_before":{"description":"Seconds, as 1.5s.","type":"string"},
				"sandbox_id":{"type":"string"},
				"task_queue":{"type":"string"}},"type":"object"}`,
		},
		{
			name:    "success - integers, booleans and a map",
			message: &sandboxv1.RunArgs{},
			want: `{"additionalProperties":false,"properties":{
				"background":{"type":"boolean"},
				"command":{"type":"string"},
				"cwd":{"type":"string"},
				"env":{"additionalProperties":{"type":"string"},"type":"object"},
				"interactive":{"type":"boolean"},
				"timeout":{"type":"integer"},
				"tty":{"type":"boolean"},
				"wait":{"type":"integer"}},"type":"object"}`,
		},
		{
			name:    "success - a repeated message",
			message: &agentv1.Tools{},
			want: `{"additionalProperties":false,"properties":{
				"tools":{"items":{"additionalProperties":false,"properties":{"description":{"type":"string"},"guarded":{"type":"boolean"},"input_schema":{"type":"string"},"name":{"type":"string"}},"type":"object"},"type":"array"}},"type":"object"}`,
		},
		{
			name:    "success - a type met again on its own path is left open",
			message: &structpb.ListValue{},
			want: `{"additionalProperties":false,"properties":{
				"values":{"items":{"additionalProperties":false,"properties":{
					"bool_value":{"type":"boolean"},
					"list_value":{"type":"object"},
					"null_value":{"enum":["NULL_VALUE"],"type":"string"},
					"number_value":{"type":"number"},
					"string_value":{"type":"string"},
					"struct_value":{"additionalProperties":false,"properties":{"fields":{"additionalProperties":{"type":"object"},"type":"object"}},"type":"object"}},
					"type":"object"},"type":"array"}},"type":"object"}`,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := json.Marshal(schema(tt.message.ProtoReflect().Descriptor(), nil))
			if err != nil {
				t.Fatal(err)
			}
			var want bytes.Buffer
			if err := json.Compact(&want, []byte(tt.want)); err != nil {
				t.Fatal(err)
			}
			if string(got) != want.String() {
				t.Errorf("schema\n%s\nwant\n%s", got, want.String())
			}
		})
	}
}

func TestGetResult(t *testing.T) {
	tests := []struct {
		name   string
		result *operantv1.Result
		want   *Result[*agentv1.Instructions]
	}{
		{name: "success - nil until the Agent first stops"},
		{
			name:   "success - a finished Result's Output, typed",
			result: finished("done"),
			want:   &Result[*agentv1.Instructions]{Output: &agentv1.Instructions{Text: "done"}, Artifacts: []string{"/work/notes.md"}},
		},
		{
			name:   "success - a quit Result leaves Output unset",
			result: &operantv1.Result{Quit: "blocked"},
			want:   &Result[*agentv1.Instructions]{Quit: "blocked"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			value := &mocks.Value{}
			value.On("Get", mock.Anything).Run(func(args mock.Arguments) {
				*args.Get(0).(**operantv1.Result) = tt.result
			}).Return(nil)
			c := mocks.NewClient(t)
			c.On("QueryWorkflow", mock.Anything, workflowID, "", GetResultQueryName).Return(value, nil)

			got, err := GetResult[*agentv1.Instructions](context.Background(), c, workflowID)
			if err != nil {
				t.Fatal(err)
			}
			if (got == nil) != (tt.want == nil) || got != nil && (!proto.Equal(got.Output, tt.want.Output) || got.Quit != tt.want.Quit ||
				strings.Join(got.Artifacts, ",") != strings.Join(tt.want.Artifacts, ",")) {
				t.Errorf("GetResult = %+v, want %+v", got, tt.want)
			}
		})
	}
}

func TestGetVerdicts(t *testing.T) {
	recorded := []*agentv1.Verdict{{CallId: "c1", Tool: "run", Allowed: true}, {CallId: "c2", Tool: "run", Reason: "no run"}}
	tests := []struct {
		name string
		held *agentv1.Verdicts
		want []*agentv1.Verdict
	}{
		{name: "success - none before the Agent exists", held: &agentv1.Verdicts{}},
		{name: "success - every verdict, in call order", held: &agentv1.Verdicts{Verdicts: recorded}, want: recorded},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			value := &mocks.Value{}
			value.On("Get", mock.Anything).Run(func(args mock.Arguments) {
				*args.Get(0).(**agentv1.Verdicts) = tt.held
			}).Return(nil)
			c := mocks.NewClient(t)
			c.On("QueryWorkflow", mock.Anything, workflowID, "", GetVerdictsQueryName).Return(value, nil)

			got, err := GetVerdicts(context.Background(), c, workflowID)
			if err != nil {
				t.Fatal(err)
			}
			if !slices.EqualFunc(got, tt.want, func(a, b *agentv1.Verdict) bool { return proto.Equal(a, b) }) {
				t.Errorf("GetVerdicts = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestGetLedger(t *testing.T) {
	held := &operantv1.Ledger{Entries: []*operantv1.LedgerEntry{{CallId: "c1", Tool: "run", OutputBytes: 3}}}
	value := &mocks.Value{}
	value.On("Get", mock.Anything).Run(func(args mock.Arguments) {
		*args.Get(0).(**operantv1.Ledger) = held
	}).Return(nil)
	c := mocks.NewClient(t)
	c.On("QueryWorkflow", mock.Anything, workflowID, "", GetLedgerQueryName).Return(value, nil)

	got, err := GetLedger(context.Background(), c, workflowID)
	if err != nil {
		t.Fatal(err)
	}
	if !proto.Equal(got, held) {
		t.Errorf("GetLedger = %v, want %v", got, held)
	}
}

func TestGetGrant(t *testing.T) {
	value := &mocks.Value{}
	value.On("Get", mock.Anything).Run(func(args mock.Arguments) {
		*args.Get(0).(**operantv1.Grant) = papersGrant
	}).Return(nil)
	c := mocks.NewClient(t)
	c.On("QueryWorkflow", mock.Anything, workflowID, "", GetGrantQueryName).Return(value, nil)

	got, err := GetGrant(context.Background(), c, workflowID)
	if err != nil {
		t.Fatal(err)
	}
	if !proto.Equal(got, papersGrant) {
		t.Errorf("GetGrant = %v, want %v", got, papersGrant)
	}
}
